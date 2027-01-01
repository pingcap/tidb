#![cfg(test)]

use crate::tests_support::mask_durations;
use tidb_stats_handle::catalog_statistics::CatalogStatistics;
use crate::tests_support::*;
use crate::*;

/// Go `mockStatsTable`/`mockStatsHistogram`: each integer in [0, NDV)
/// occupies one bucket, and table StatsVer deliberately remains zero while
/// the individual columns and indexes use version 2.
fn install_cardinality_mock_statistics(session: &Session, row_count: i64, columns: &[(i64, i64)]) {
    install_cardinality_mock_statistics_for_table(session, "t", row_count, columns);
}

fn install_cardinality_mock_statistics_for_table(
    session: &Session,
    table_name: &str,
    row_count: i64,
    columns: &[(i64, i64)],
) {
    use tidb_stats::histogram::Histogram;

    let shared = session.shared_catalog();
    let catalog = shared.lock().unwrap();
    let tidb_infoschema::TableEntry::Kv(table) = catalog.table_in("test", table_name).unwrap() else {
        panic!("{table_name} must be a KV table");
    };
    assert_eq!(columns.len(), table.columns().len());
    let table_id = table.table_id();
    let histogram = |id, ndv: i64, repeat: i64, index| {
        let tp = tidb_datatype::FieldType::new(if index {
            tidb_datatype::FieldTypeCode::Blob
        } else {
            tidb_datatype::FieldTypeCode::LongLong
        });
        let mut histogram = Histogram::new(id, ndv, 0, 0, &tp, ndv as usize, 0);
        for value in 0..ndv {
            let datum = if index {
                Datum::Bytes(tidb_codec::encode_key(&[Datum::Int(value)]).unwrap())
            } else {
                Datum::Int(value)
            };
            histogram.append_bucket(datum.clone(), datum, (value + 1) * repeat, repeat);
        }
        histogram
    };
    let mut statistics = tidb_stats::Table::default();
    statistics.hist_coll.realtime_count = row_count;
    for (column, &(ndv, repeat)) in table.columns().iter().zip(columns) {
        statistics.set_col(
            column.read().id,
            tidb_stats::column::Column {
                histogram: histogram(column.read().id, ndv, repeat, false),
                top_n: None,
                cmsketch: None,
                stats_version: 2,
                ..Default::default()
            },
        );
    }
    for index in table
        .indexes()
        .iter()
        .filter(|index| !index.clustered_primary)
    {
        // Go TestOrderingIdxSelectivityRatioForApply deliberately installs
        // one-component histogram keys even for its composite ibc index.
        let (ndv, repeat) = columns[index.column_offsets[0]];
        statistics.set_idx(
            index.read().id,
            tidb_stats::index::Index {
                histogram: histogram(index.read().id, ndv, repeat, true),
                top_n: None,
                cmsketch: None,
                stats_version: 2,
                info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                    columns: (vec![String::new(); index.column_offsets.len()])
                        .into_iter()
                        .map(|name: String| tidb_model::IndexColumn {
                            name: tidb_ast::CiString::new(name),
                            ..Default::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    unique: index.read().unique,
                    ..tidb_model::IndexInfo::default()
                })),
                ..Default::default()
            },
        );
    }
    session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
}

fn check_cardinality_query_fixture(session: &mut Session, name: &str) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../pkg/planner/cardinality/testdata/cardinality_suite_out.json"
    ))
    .unwrap();
    let cases = fixture
        .as_array()
        .unwrap()
        .iter()
        .find(|section| section["Name"] == name)
        .unwrap()["Cases"]
        .as_array()
        .unwrap();
    let mut mismatches = Vec::new();
    for case in cases {
        let sql = case["Query"].as_str().unwrap();
        if case["Result"].is_null() {
            session.run(sql).unwrap();
            continue;
        }
        let actual = row_text(session.run(sql))
            .iter()
            .map(|row| row.join(" "))
            .collect::<Vec<_>>();
        let expected = case["Result"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row.as_str().unwrap())
            .collect::<Vec<_>>();
        if actual != expected {
            mismatches.push(format!(
                "{sql}\nactual: {actual:#?}\nexpected: {expected:#?}"
            ));
        }
    }
    assert!(
        mismatches.is_empty(),
        "{name}: {} mismatches\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// Go `TestIndexJoinInnerRowCountUpperBound`: Fix44855 caps each probe's
/// scan estimate using loaded join-key NDV, separately from the access floor.
#[test]
fn index_join_inner_row_count_upper_bound_matches_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT, b INT, INDEX idx(b))")
        .unwrap();
    install_cardinality_mock_statistics(&session, 500_000, &[(500, 1000), (500, 1000)]);
    check_cardinality_query_fixture(&mut session, "TestIndexJoinInnerRowCountUpperBound");
}

/// Go `TestIndexJoinInnerRowCountUsesUsableJoinKeys` (19a41f0d4a3, issue
/// 69974): the clustered PK can only use the `k1` join key, so each probe
/// scans ~1000 rows, while `idx_k1_k2` covers both join keys and reads one
/// row per probe. Costed with the post-join cardinality the PK path won;
/// `44855:OFF` restores that estimation.
#[test]
fn index_join_inner_row_count_uses_usable_join_keys() {
    let mut session = Session::new();
    session.run("create table t1 (k1 int not null, k2 int not null)").unwrap();
    session
        .run(
            "create table t2 (k1 int not null, id int not null, k2 int not null, pad varchar(100), \
             primary key (k1, id) clustered, key idx_k1_k2 (k1, k2))",
        )
        .unwrap();
    session.run("insert into t1 values (1, 1), (2, 1)").unwrap();
    // For each k1 value, 1000 rows share the same primary-key prefix; only
    // one row matches each k2.
    for k1 in [1, 2] {
        let values: Vec<String> = (1..=1000).map(|n| format!("({k1}, {n}, {n}, repeat('x', 50))")).collect();
        session.run(&format!("insert into t2 values {}", values.join(","))).unwrap();
    }
    session.run("analyze table t1, t2").unwrap();
    let query = "select /*+ inl_hash_join(i) */ o.k1, i.pad from t1 o join t2 i on i.k1 = o.k1 and i.k2 = o.k2";
    let plan = |session: &mut Session| format!("{:?}", row_text(session.run(&format!("explain format='plan_tree' {query}"))));
    let with_fix = plan(&mut session);
    assert!(with_fix.contains("idx_k1_k2"), "{with_fix}");
    session.run("set tidb_opt_fix_control = '44855:OFF'").unwrap();
    let without_fix = plan(&mut session);
    assert!(!without_fix.contains("idx_k1_k2"), "{without_fix}");
    session.run("set tidb_opt_fix_control = ''").unwrap();

    // The same floor on a secondary index that uses only `k1`: each probe
    // reads the ~1000 rows of its k1 prefix (gorun-master estRows: 2000 over
    // two outer rows; 4 with 44855:OFF).
    session.run("create table t3 (k1 int not null, id int not null, k2 int not null, pad varchar(100), primary key (id) nonclustered, key idx_k1 (k1))").unwrap();
    for k1 in [1, 2] {
        let values: Vec<String> =
            (1..=1000).map(|n| format!("({k1}, {}, {n}, repeat('x', 50))", k1 * 1000 + n)).collect();
        session.run(&format!("insert into t3 values {}", values.join(","))).unwrap();
    }
    session.run("analyze table t3").unwrap();
    let probe_rows = |session: &mut Session| -> Vec<(String, String)> {
        row_text(session.run(
            "explain format='brief' select /*+ inl_join(i) */ o.k1, i.pad from t1 o join t3 i on i.k1 = o.k1 and i.k2 = o.k2",
        ))
        .into_iter()
        .filter(|row| row[0].contains("IndexLookUp") || row[0].contains("IndexRangeScan") || row[0].contains("TableRowIDScan"))
        .map(|row| (row[0].trim_start_matches(['│', '├', '└', '─', ' ']).to_owned(), row[1].clone()))
        .collect()
    };
    let expected = |rows: &str| {
        vec![
            ("IndexLookUp(Probe)".to_owned(), rows.to_owned()),
            ("IndexRangeScan(Build)".to_owned(), rows.to_owned()),
            ("TableRowIDScan(Probe)".to_owned(), rows.to_owned()),
        ]
    };
    assert_eq!(probe_rows(&mut session), expected("2000.00"));
    session.run("set tidb_opt_fix_control = '44855:OFF'").unwrap();
    assert_eq!(probe_rows(&mut session), expected("4.00"));
    session.run("set tidb_opt_fix_control = ''").unwrap();
}

#[test]
fn ordering_index_selectivity_threshold_matches_go_fixture() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT PRIMARY KEY, b INT, c INT, d INT, INDEX ib(b), INDEX ic(c))")
        .unwrap();
    install_cardinality_mock_statistics(
        &session,
        100_000,
        &[(100_000, 1), (10_000, 10), (10_000, 10), (10_000, 10)],
    );
    check_cardinality_query_fixture(&mut session, "TestOrderingIdxSelectivityThreshold");
}

#[test]
fn index_merge_disjuncts_use_their_own_ranges_and_union_overlap() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT PRIMARY KEY,b INT,c INT,d INT,INDEX ib(b),INDEX ic(c))")
        .unwrap();
    install_cardinality_mock_statistics(
        &session,
        100_000,
        &[(100_000, 1), (10_000, 10), (10_000, 10), (10_000, 10)],
    );
    for hint in ["/*+ USE_INDEX_MERGE(t,ib,ic) */", ""] {
        let rows = row_text(session.run(&format!("EXPLAIN FORMAT='brief' SELECT {hint} * FROM t WHERE (b>=0 AND b<=50) OR (c>=0 AND c<=50)")));
        assert_eq!(rows[0][0], "IndexMerge", "{rows:?}");
        assert_eq!(rows[0][1], "1017.40", "{rows:?}");
        assert_eq!(rows[1][1], "510.00", "{rows:?}");
        assert_eq!(rows[2][1], "510.00", "{rows:?}");
        assert_eq!(rows[3][1], "1017.40", "{rows:?}");
    }
    session.run("INSERT INTO t VALUES (1,1,100,0),(2,2,90,0),(3,9,10,0),(4,9,20,0),(5,3,30,0),(6,9,200,0)").unwrap();
    for direction in ["ASC", "DESC"] {
        let suffix = format!("WHERE b<=3 OR c<=30 ORDER BY c {direction} LIMIT 2 OFFSET 1");
        let expected = row_text(session.run(&format!("SELECT * FROM t USE INDEX() {suffix}")));
        let actual = row_text(session.run(&format!(
            "SELECT /*+ USE_INDEX_MERGE(t,ib,ic) */ * FROM t {suffix}"
        )));
        assert_eq!(actual, expected, "merge advisory order {direction}");
    }
}

#[test]
fn ordering_index_selectivity_ratio_matches_go_fixture() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT PRIMARY KEY, b INT, c INT, INDEX ib(b), INDEX ic(c))")
        .unwrap();
    install_cardinality_mock_statistics(&session, 1000, &[(1000, 1), (1000, 1), (1000, 1)]);
    check_cardinality_query_fixture(&mut session, "TestOrderingIdxSelectivityRatio");
}

/// Index lookup must apply table predicates before LIMIT and obtain table
/// columns before sorting; index readers must restore datasource column order.
#[test]
fn index_lookup_limit_and_topn_preserve_table_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT PRIMARY KEY, b INT, c INT, INDEX ib(b), INDEX ic(c))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,0,10),(2,900,40),(3,901,30),(4,902,20)")
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT a,b,c FROM t FORCE INDEX(ic) WHERE b>=900 ORDER BY c LIMIT 1",
            vec![vec!["4", "902", "20"]],
        ),
        (
            "SELECT a,b,c FROM t FORCE INDEX(ic) WHERE b>=900 ORDER BY c LIMIT 1 OFFSET 1",
            vec![vec!["3", "901", "30"]],
        ),
        (
            "SELECT a,b,c FROM t FORCE INDEX(ib) WHERE b>=900 ORDER BY c LIMIT 1",
            vec![vec!["4", "902", "20"]],
        ),
        (
            "SELECT a,b FROM t FORCE INDEX(ib) WHERE b>=900 ORDER BY b LIMIT 1",
            vec![vec!["2", "900"]],
        ),
    ] {
        assert_eq!(row_text(session.run(sql)), expected, "{sql}");
    }
}

/// Go `CollectPlanStatsVersion` publishes each scan's
/// `StatsInfo().StatsVersion`, which `initStats` takes from the table
/// `GetStatsTable` planned from: `statistics.PseudoVersion` (zero) once a
/// zero `stats_meta` count makes rule 2 answer with a `PseudoTable`, never the
/// cached table's `stats_meta` version.
#[test]
fn process_stats_info_reports_the_get_stats_table_version() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE stats_info_src (a BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO stats_info_src VALUES (1),(2),(3)")
        .unwrap();
    session.run("ANALYZE TABLE stats_info_src").unwrap();
    let table_id = {
        let shared = session.shared_catalog();
        let catalog = shared.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "stats_info_src").unwrap()
        else {
            panic!("stats_info_src is not a stored table");
        };
        let table_id = table.table_id();
        let mut statistics = catalog
            .table_statistics_in(&shared.stats_handle(), table_id)
            .unwrap()
            .copy_as(tidb_stats::CopyIntent::AllDataWritable);
        statistics.version = 77;
        statistics.last_analyze_version = 77;
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
        table_id
    };
    // Go `ProcessInfo.StatsInfo`, which the session's process row shows.
    let stats_info = |session: &mut Session| {
        session.run("SELECT * FROM stats_info_src").unwrap();
        session
            .process_plan_info
            .lock()
            .unwrap()
            .published.stats_info
            .get("stats_info_src")
            .copied()
    };
    assert_eq!(stats_info(&mut session), Some(77));

    // An emptied table: the cached object keeps its version, but the plan
    // comes from a fresh `PseudoTable`.
    {
        let shared = session.shared_catalog();
        let catalog = shared.lock().unwrap();
        let mut statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap().copy_as(tidb_stats::CopyIntent::AllDataWritable);
        statistics.hist_coll.realtime_count = 0;
        statistics.hist_coll.modify_count = 3;
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
    }
    assert_eq!(stats_info(&mut session), Some(0));
}

/// Go reads `StatsInfo(info.Plan)` from the process row's plan. A binary
/// EXECUTE publishes none (`currentPlan` nil): its row reads no statistics
/// of its own, and once a text statement left a valid plan the row keeps
/// that plan (`SetProcessInfo`) and reports that plan's tables.
#[test]
fn a_binary_execute_row_reports_the_stats_of_the_plan_it_keeps() {
    let mut session = Session::new();
    session.run("CREATE TABLE stats_kept (a BIGINT)").unwrap();
    session.run("CREATE TABLE stats_binary (a BIGINT PRIMARY KEY)").unwrap();
    let prepared = session.prepare_stmt("SELECT a FROM stats_binary WHERE a > ?").unwrap();
    let values = [tidb_param::PreparedValue::SignedLongLong(1)];
    let row = |session: &Session| session.process_plan_info.lock().unwrap().published.stats_info.clone();
    session.execute_prepared_stmt(&prepared, &values).unwrap();
    assert!(row(&session).is_empty(), "a binary EXECUTE's row has no plan: {:?}", row(&session));
    session.run("SELECT * FROM stats_kept").unwrap();
    session.execute_prepared_stmt(&prepared, &values).unwrap();
    let stats = row(&session);
    assert!(
        stats.contains_key("stats_kept") && !stats.contains_key("stats_binary"),
        "the row keeps the text statement's plan: {stats:?}"
    );
}

/// Go `SetProcessInfo` builds `BriefBinaryPlan` before it publishes the
/// process info: encoding it holds no lock that the statement's RPC
/// taggers or a processlist reader take.
#[test]
fn the_brief_plan_is_encoded_outside_the_process_plan_lock() {
    let session = Session::new();
    let cell = Arc::clone(&session.process_plan_info);
    let probe = Arc::clone(&cell);
    let encodings = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&encodings);
    {
        let mut locked = cell.lock().unwrap();
        locked.published.brief_binary_plan = tidb_stmtctx::process_plan::BriefPlan::text("start".to_owned());
        locked.brief_plan_source = Some(tidb_stmtctx::BriefPlanSource::from_fn(move || {
            assert!(probe.try_lock().is_ok(), "the process plan cell is locked while the brief plan encodes");
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            "plan".to_owned()
        }));
    }
    session.materialize_brief_binary_plan_if_pending();
    // Go `SetProcessInfo`'s retention check asks for emptiness under the
    // lock: it must not encode.
    assert!(!cell.lock().unwrap().published.brief_binary_plan.is_empty());
    let published = cell.lock().unwrap().published.brief_binary_plan.clone();
    assert_eq!(&*published.get(), "plan");
    assert_eq!(&*published.get(), "plan");
    assert_eq!(encodings.load(std::sync::atomic::Ordering::Relaxed), 1, "encoded once, by the first reader");

    // An empty start text stays empty: the re-encoding never runs.
    let session = Session::new();
    session.process_plan_info.lock().unwrap().brief_plan_source =
        Some(tidb_stmtctx::BriefPlanSource::from_fn(|| panic!("an empty brief plan must not re-encode")));
    session.materialize_brief_binary_plan_if_pending();
    assert!(session.process_plan_info.lock().unwrap().published.brief_binary_plan.is_empty());
}

#[test]
fn ordinary_execution_publishes_the_brief_binary_plan() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(
        41,
        "root".to_owned(),
        "127.0.0.1:4000".to_owned(),
        "test".to_owned(),
        None,
    );
    session.attach_process(41, guard);
    session
        .run("CREATE TABLE src (a BIGINT, INDEX ia(a))")
        .unwrap();
    session.run("CREATE TABLE dst (a BIGINT)").unwrap();
    session.run("INSERT INTO src VALUES (1)").unwrap();

    session.run("SELECT * FROM src USE INDEX ()").unwrap();
    let select_info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 41)
        .expect("registered process");
    let select_plan = select_info.brief_binary_plan.get().to_string();
    let select_rows =
        tidb_plancodec::decode_binary_plan_for_connection(select_plan, "row", true).unwrap();
    assert!(
        select_rows
            .iter()
            .any(|row| row.first().is_some_and(|id| id.contains("TableReader"))),
        "ordinary SELECT must publish its retained physical plan: {select_rows:?}"
    );
    assert_eq!(select_info.table_ids.len(), 1);
    assert_eq!(select_info.index_names, Vec::<String>::new());
    assert_eq!(select_info.stats_info.get("src"), Some(&0));

    session
        .run("SELECT a FROM src USE INDEX (ia) WHERE a > 0")
        .unwrap();
    let index_info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 41)
        .expect("registered process");
    assert_eq!(index_info.index_names, ["src:ia"]);

    session.run("INSERT INTO dst SELECT a FROM src").unwrap();
    let insert_plan = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 41)
        .expect("registered process")
        .brief_binary_plan
        .get()
        .to_string();
    let insert_rows =
        tidb_plancodec::decode_binary_plan_for_connection(insert_plan, "row", true).unwrap();
    assert!(
        insert_rows
            .first()
            .and_then(|row| row.first())
            .is_some_and(|id| id.contains("Insert")),
        "ordinary INSERT must publish its DML physical root: {insert_rows:?}"
    );
}

/// `EXPLAIN <select>` reports the plan this tier would run, in Go's five
/// columns, without executing anything.
///
/// Every row here was compared against a `testkit.CreateMockStore`
/// capture of real TiDB's `EXPLAIN` on the same schema with no analyzed
/// statistics. Where a row differs, the divergence is named in the
/// assertion's own comment and in `tidb_executor::explain`'s module doc.
#[test]
fn explain_select() {
    let mut session = Session::new();
    session.set_connection_id(41);
    // Go-TPC deliverySelectNewOrder, planned through EXPLAIN with a domain.
    session.run("CREATE TABLE explain_new_order(no_w_id INT, no_d_id INT, no_o_id INT, PRIMARY KEY(no_w_id, no_d_id, no_o_id))").unwrap();
    let plan = row_text(session.run("EXPLAIN SELECT no_o_id FROM explain_new_order WHERE no_w_id = 1 AND no_d_id = 1 ORDER BY no_o_id ASC LIMIT 1 FOR UPDATE"));
    assert!(!plan.is_empty());
    // Go TestPointGetWithSelectLock plans locking reads through the same
    // domain as ordinary execution, including the EXPLAIN wrapper.
    session
        .run("CREATE TABLE explain_lock(c INT UNIQUE, d INT)")
        .unwrap();
    session.run("BEGIN").unwrap();
    for sql in [
        "EXPLAIN SELECT c, d FROM explain_lock WHERE c = 1 FOR UPDATE",
        "EXPLAIN SELECT c, d FROM explain_lock WHERE (c = 1 OR c = 2) AND d = 1 FOR UPDATE",
    ] {
        let plan = row_text(session.run(sql));
        assert!(!plan.is_empty(), "{sql}");
    }
    session.run("ROLLBACK").unwrap();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(64), c INT, INDEX ub(b))")
        .unwrap();

    // An exact handle predicate takes Go's fast-plan path and replaces the
    // ordinary projection/filter pipeline with the point-get itself.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT * FROM t WHERE a = 1")),
        vec![vec![
            "Point_Get_1".to_owned(),
            "1.00".to_owned(),
            "root".to_owned(),
            "table:t".to_owned(),
            "handle:1".to_owned(),
        ]]
    );

    // Go's batch fast plan consumes the exact key-only IN just like the
    // single-point path above. The Batch_Point_Get row itself matches the
    // capture byte for byte:
    //   Batch_Point_Get_1 | 3.00 | root | table:t |
    //     handle:[1 2 3], keep order:false, desc:false
    let plan = row_text(session.run("EXPLAIN SELECT * FROM t WHERE a IN (1,2,3)"));
    assert_eq!(
        plan.iter()
            .find(|row| row[0].contains("Batch_Point_Get"))
            .expect("batch point row"),
        &vec![
            "Batch_Point_Get_1".to_owned(),
            "3.00".to_owned(),
            "root".to_owned(),
            "table:t".to_owned(),
            "handle:[1 2 3], keep order:false, desc:false".to_owned(),
        ]
    );

    session
        .run(
            "CREATE TABLE composite_point (id BIGINT PRIMARY KEY, a BIGINT, b VARCHAR(8), \
             UNIQUE KEY ab (a, b))",
        )
        .unwrap();
    session
        .run("INSERT INTO composite_point VALUES (1, 10, 'x'), (2, 20, 'y')")
        .unwrap();
    let plan = row_text(session.run(
        "EXPLAIN SELECT id FROM composite_point \
                 WHERE (b, a) IN (('y', 20), ('x', 10), ('missing', 30))",
    ));
    let batch = plan
        .iter()
        .find(|row| row[0].contains("Batch_Point_Get"))
        .unwrap_or_else(|| panic!("the composite key must reach the batch-point path: {plan:?}"));
    assert_eq!(
        &batch[1..],
        [
            "3.00",
            "root",
            "table:composite_point, index:ab(a, b)",
            "keep order:false, desc:false"
        ]
    );
    let forced_table = row_text(session.run(
        "EXPLAIN SELECT id FROM composite_point USE INDEX () \
         WHERE (a, b) IN ((10, 'x'), (20, 'y'))",
    ));
    assert!(
        forced_table
            .iter()
            .all(|row| !row[0].contains("Batch_Point_Get")),
        "Go's index hint removes the composite index fast path: {forced_table:?}"
    );
    let mut forced_ids = row_text(session.run(
        "SELECT id FROM composite_point USE INDEX () \
         WHERE (a, b) IN ((10, 'x'), (20, 'y'))",
    ));
    forced_ids.sort();
    assert_eq!(forced_ids, [vec!["1".to_owned()], vec!["2".to_owned()]]);
    let mut ids =
        row_text(session.run(
            "SELECT id FROM composite_point WHERE (b, a) IN (('y', 20), ('x', 10), ('y', 20))",
        ));
    ids.sort();
    assert_eq!(ids, [vec!["1".to_owned()], vec!["2".to_owned()]]);
    session
        .run(
            "CREATE TABLE common_point (a BIGINT, b VARCHAR(8), v BIGINT, \
             PRIMARY KEY (a, b))",
        )
        .unwrap();
    session
        .run("INSERT INTO common_point VALUES (10, 'x', 1), (20, 'y', 2)")
        .unwrap();
    let plan = row_text(
        session.run("EXPLAIN SELECT v FROM common_point WHERE (b, a) IN (('y', 20), ('x', 10))"),
    );
    let batch = plan
        .iter()
        .find(|row| row[0].contains("Batch_Point_Get"))
        .unwrap_or_else(|| panic!("the common key must reach the batch-point path: {plan:?}"));
    assert_eq!(
        &batch[3..],
        [
            "table:common_point, clustered index:PRIMARY(a, b)",
            "keep order:false, desc:false"
        ]
    );
    let mut common_values = row_text(session.run(
        "SELECT v FROM common_point USE INDEX (PRIMARY) \
             WHERE (b, a) IN (('y', 20), ('x', 10), ('y', 20))",
    ));
    common_values.sort();
    assert_eq!(common_values, [vec!["1".to_owned()], vec!["2".to_owned()]]);
    let no_common_primary = row_text(session.run(
        "EXPLAIN SELECT v FROM common_point USE INDEX () \
         WHERE (b, a) IN (('y', 20), ('x', 10))",
    ));
    // Go's ordinary table path can recover clustered BatchPointGet even
    // after USE INDEX() makes the fast common-index path unavailable.
    let batch = no_common_primary
        .iter()
        .find(|row| row[0].contains("Batch_Point_Get"))
        .expect("Go retains clustered table point ranges");
    assert_eq!(batch[1], "2.00");
    for (values, operator, estimate) in [
        ("(10, 'x'), (20, 'y'), (10, 'x')", "Batch_Point_Get", "2.00"),
        ("(10, 'x')", "Point_Get", "1.00"),
    ] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN SELECT v FROM common_point USE INDEX () WHERE (a,b) IN ({values})"
        )));
        let point = rows.iter().find(|row| row[0].contains(operator)).unwrap();
        assert_eq!(point[1], estimate, "{rows:?}");
    }

    // `tryWhereIn2BatchPointGet` itself declines any generated column, but
    // Go's ordinary optimizer recovers the exact query as BatchPointGet. Its
    // checked-in generated_columns.result pins this final plan, so Rust's one
    // access-path decision must do the same rather than exposing the helper's
    // temporary refusal.
    session
        .run(
            "CREATE TABLE generated_point (a BIGINT, b BIGINT, \
             c BIGINT GENERATED ALWAYS AS (a + b) VIRTUAL, UNIQUE KEY uk(c))",
        )
        .unwrap();
    session
        .run("INSERT INTO generated_point (a, b) VALUES (1, 2), (4, 5)")
        .unwrap();
    let generated_plan =
        row_text(session.run("EXPLAIN SELECT a, c FROM generated_point WHERE c IN (3, 9, 3)"));
    let generated_batch = generated_plan
        .iter()
        .find(|row| row[0].contains("Batch_Point_Get"))
        .unwrap_or_else(|| {
            panic!("generated unique key must use batch point get: {generated_plan:?}")
        });
    assert_eq!(
        &generated_batch[3..],
        [
            "table:generated_point, index:uk(c)",
            "keep order:false, desc:false"
        ]
    );
    let mut generated_rows =
        row_text(session.run("SELECT a, c FROM generated_point WHERE c IN (3, 9, 3)"));
    generated_rows.sort();
    assert_eq!(
        generated_rows,
        [
            vec!["1".to_owned(), "3".to_owned()],
            vec!["4".to_owned(), "9".to_owned()]
        ]
    );

    // TiDB prints
    //   TableReader_5 | 10000.00 | root | | data:TableFullScan_4
    //   └─TableFullScan_4 | 10000.00 | cop[tikv] | table:t | keep order:false, stats:pseudo
    // and so does this tier now: `convertToTableScan` puts every base-table
    // read in a `CopTask` and `ConvertToRootTask` caps it with a freshly
    // allocated reader (`pkg/planner/core/find_best_task.go:2953`,
    // `pkg/planner/core/operator/physicalop/task_base.go:504`). Go's physical
    // post-optimizer removes the identity projection over `SELECT *`.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT * FROM t")),
        vec![
            vec![
                "TableReader_5".to_owned(),
                "10000.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "data:TableFullScan_4".to_owned(),
            ],
            vec![
                "└─TableFullScan_4".to_owned(),
                "10000.00".to_owned(),
                "cop[tikv]".to_owned(),
                "table:t".to_owned(),
                "keep order:false, stats:pseudo".to_owned(),
            ],
        ]
    );

    // A filter on an INDEXED column that real TiDB nevertheless answers with
    // a FULL SCAN. Captured from a live v8.5.6 playground on this exact
    // schema, with no analyzed statistics:
    //
    //   TableReader_7        3333.33  root                 data:Selection_6
    //   └─Selection_6        3333.33  cop[tikv]            gt(ac.t.b, "x")
    //     └─TableFullScan_5  10000.00 cop[tikv]  table:t   keep order:false, stats:pseudo
    //
    // `SELECT *` needs `c`, which `ub(b)` does not store, so the index path
    // is an `IndexLookUp` and pays Go's double-read request cost
    // (`indexRows / IndexLookupSize * 32 * tidb_request_factor`, 6e6 per
    // task) -- which a 3333-row range cannot repay. This assertion is the
    // receipt for the cost-based choice: the earlier "first index whose
    // leading column is constrained" rule printed `IndexRangeScan` here and
    // did NOT match Go.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT * FROM t WHERE b > 'x'")),
        vec![
            vec![
                "TableReader_7".to_owned(),
                "3333.33".to_owned(),
                "root".to_owned(),
                String::new(),
                "data:Selection_6".to_owned(),
            ],
            vec![
                "└─Selection_6".to_owned(),
                "3333.33".to_owned(),
                "cop[tikv]".to_owned(),
                String::new(),
                // Go's own function-call rendering, captured:
                // gt(test.t.b, "x").
                "gt(test.t.b, \"x\")".to_owned(),
            ],
            vec![
                "  └─TableFullScan_5".to_owned(),
                "10000.00".to_owned(),
                "cop[tikv]".to_owned(),
                "table:t".to_owned(),
                "keep order:false, stats:pseudo".to_owned(),
            ],
        ]
    );

    // ORDER BY + LIMIT: the fused TopN, Go's `topn_push_down` rule. Real
    // TiDB prints (captured with `gorun`, on a `c` with no index)
    //
    //   TopN_7             10.00     root                test.t.b, offset:0, count:10
    //   └─TableReader_17   10.00     root                data:TopN_16
    //     └─TopN_16        10.00     cop[tikv]           test.t.b, offset:0, count:10
    //       └─TableFullScan_15 10000.00 cop[tikv] table:t keep order:false, stats:pseudo
    //
    // The root/cop TopN pair, reader boundary, row estimates, and operator
    // details below are the captured Go shape. The identity projection is
    // eliminated.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT * FROM t ORDER BY c LIMIT 10")),
        vec![
            vec![
                "TopN_7".to_owned(),
                "10.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "test.t.c, offset:0, count:10".to_owned(),
            ],
            vec![
                "└─TableReader_17".to_owned(),
                "10.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "data:TopN_16".to_owned(),
            ],
            vec![
                "  └─TopN_16".to_owned(),
                "10.00".to_owned(),
                "cop[tikv]".to_owned(),
                String::new(),
                "test.t.c, offset:0, count:10".to_owned(),
            ],
            vec![
                "    └─TableFullScan_15".to_owned(),
                "10000.00".to_owned(),
                "cop[tikv]".to_owned(),
                "table:t".to_owned(),
                "keep order:false, stats:pseudo".to_owned(),
            ],
        ]
    );

    // ORDER BY with no LIMIT above it still builds a plain Sort: there is
    // nothing for the rule to fuse, so nothing enters the cop task and the
    // reader caps a bare scan.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT * FROM t ORDER BY c"))
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec![
            "Sort_4".to_owned(),
            "└─TableReader_8".to_owned(),
            "  └─TableFullScan_7".to_owned(),
        ]
    );

    // GROUP BY. The 8000.00 is Go's stats-less distinctFactor result. The
    // projection, root/coprocessor aggregate pair, and reader boundary match
    // the current Go plan.
    assert_eq!(
        row_text(session.run("EXPLAIN SELECT c, COUNT(*) FROM t GROUP BY c")),
        vec![
            vec![
                "Projection_4".to_owned(),
                "8000.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "test.t.c, Column#5".to_owned(),
            ],
            vec![
                "└─HashAgg_9".to_owned(),
                "8000.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "group by:test.t.c, funcs:count(Column#6)->Column#5, \
                 funcs:firstrow(test.t.c)->test.t.c"
                    .to_owned(),
            ],
            vec![
                "  └─TableReader_10".to_owned(),
                "8000.00".to_owned(),
                "root".to_owned(),
                String::new(),
                "data:HashAgg_5".to_owned(),
            ],
            vec![
                "    └─HashAgg_5".to_owned(),
                "8000.00".to_owned(),
                "cop[tikv]".to_owned(),
                String::new(),
                "group by:test.t.c, funcs:count(1)->Column#6".to_owned(),
            ],
            vec![
                "      └─TableFullScan_8".to_owned(),
                "10000.00".to_owned(),
                "cop[tikv]".to_owned(),
                "table:t".to_owned(),
                "keep order:false, stats:pseudo".to_owned(),
            ],
        ]
    );
}

/// Go `detachCondAndBuildRangeForPath` (`core/stats.go`): the integer
/// handle appended to a secondary index narrows its execution range; the
/// estimate ranges are pruned to the declared column and the handle range is
/// then credited (`AdjustRowCountForAppendedHandleColumns`, Go master
/// 12d24af9894): 100 rows for `a = 1`, 100 * sqrt(10/100) = 31.62 with the
/// handle range (Go master testkit).
#[test]
fn appended_integer_handle_range_keeps_the_declared_index_estimate() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE appended_handle_estimate (
                id BIGINT PRIMARY KEY,
                a BIGINT NOT NULL,
                payload BIGINT,
                KEY ia(a)
            )",
        )
        .unwrap();
    let values = (1..=100)
        .map(|id| format!("({id}, 1, {id})"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO appended_handle_estimate VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE appended_handle_estimate")
        .unwrap();

    let index_scan_estimate = |session: &mut Session, predicate: &str| {
        let rows = row_text(session.run(&format!(
            "EXPLAIN SELECT payload FROM appended_handle_estimate USE INDEX (ia) WHERE {predicate}"
        )));
        rows.iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .unwrap_or_else(|| panic!("missing index scan for {predicate}: {rows:?}"))[1]
            .parse::<f64>()
            .unwrap()
    };

    assert_eq!(index_scan_estimate(&mut session, "a = 1"), 100.0);
    assert_eq!(
        index_scan_estimate(&mut session, "a = 1 AND id BETWEEN 10 AND 19"),
        31.62
    );
}

/// Go `TestIndexRangeEstimationWithAppendedHandleColumn`: estimation must
/// remain aligned with the declared index columns when only column
/// histograms are available and a signed integer handle is appended to the
/// execution range.
#[test]
fn appended_handle_range_uses_partial_column_statistics() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE appended_partial_stats (
                id INT PRIMARY KEY, a INT, b INT, c INT, KEY idx_ab(a,b)
            )",
        )
        .unwrap();
    let values = (1..=100)
        .map(|id| format!("({id}, {id}, {id}, {id})"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO appended_partial_stats VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE appended_partial_stats ALL COLUMNS")
        .unwrap();

    let shared = session.shared_catalog();
    let (table_id, index_id) = {
        let catalog = shared.lock().unwrap();
        let table = match catalog.table_in("test", "appended_partial_stats").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table,
            _ => panic!("appended_partial_stats is not a KV table"),
        };
        let index_id = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("idx_ab"))
            .expect("idx_ab")
            .read()
            .id;
        (
            table.table_id(),
            index_id,
        )
    };
    {
        let catalog = shared.lock().unwrap();
        let statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap().copy_as(tidb_stats::CopyIntent::AllDataWritable);
        statistics.delete_index(index_id);
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
    }

    let rows = row_text(session.run(
        "EXPLAIN SELECT * FROM appended_partial_stats USE INDEX (idx_ab) \
         WHERE a = 3 AND b = 3 AND id = 3",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing index range scan: {rows:?}"));
    assert!(scan[4].contains("range:[3 3 3,3 3 3]"), "{scan:?}");
    assert_eq!(scan[1], "1.00", "{rows:?}");
    assert!(
        scan[4].contains("stats:partial[idx_ab:missing]"),
        "{scan:?}"
    );
}

/// Go `TestNewIndexWithColumnStats`: an index created after ANALYZE must use
/// existing column statistics when its own index histogram is absent.
#[test]
fn newly_created_index_estimates_from_existing_column_statistics() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE indexed_after_analyze (a INT)")
        .unwrap();
    session
        .run("CREATE TABLE indexed_without_stats (a INT, KEY idxa(a))")
        .unwrap();
    let values = (1..=500)
        .map(|value| format!("({})", value % 250))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO indexed_after_analyze VALUES {values}"
        ))
        .unwrap();
    session
        .run(&format!(
            "INSERT INTO indexed_without_stats VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE indexed_after_analyze ALL COLUMNS")
        .unwrap();
    session
        .run("CREATE INDEX idxa ON indexed_after_analyze(a)")
        .unwrap();

    let with_column_stats = row_text(session.run(
        "EXPLAIN ANALYZE SELECT * FROM indexed_after_analyze USE INDEX (idxa) \
         WHERE a > 5 AND a < 25",
    ));
    let without_stats = row_text(session.run(
        "EXPLAIN SELECT * FROM indexed_without_stats USE INDEX (idxa) \
         WHERE a > 5 AND a < 25",
    ));
    let analyzed_scan = with_column_stats
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing analyzed index range scan: {with_column_stats:?}"));
    let pseudo_scan = without_stats
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing pseudo index range scan: {without_stats:?}"));
    assert_eq!(analyzed_scan[2], "38", "{with_column_stats:?}");
    assert!(
        (analyzed_scan[1].parse::<f64>().unwrap() - 38.0).abs() < 0.1,
        "column stats should estimate the actual 38 rows: {with_column_stats:?}"
    );
    assert_ne!(analyzed_scan[1], pseudo_scan[1], "{without_stats:?}");
}

/// Go `TestNewIndexWithoutStats`: skyline planning should favor analyzed
/// statistics when equality coverage ties, but prefer a newly-created index
/// when it covers more equality/range predicates.
#[test]
fn new_index_without_stats_skyline_choice_matches_go() {
    let mut session = Session::new();
    session
        .run("SET SESSION tidb_opt_table_full_scan_cost_factor = 1000")
        .unwrap();
    session
        .run("CREATE TABLE new_index_skyline (a INT, b INT, c INT, KEY idxa(a), KEY idxca(c,a))")
        .unwrap();
    let values = (1..=500)
        .map(|value| format!("({}, {}, {})", value % 250, value % 10, value % 100))
        .chain(std::iter::once("(1, 1, 1)".to_owned()))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO new_index_skyline VALUES {values}"))
        .unwrap();
    session.run("ANALYZE TABLE new_index_skyline").unwrap();
    session
        .run("CREATE INDEX idxb ON new_index_skyline(b)")
        .unwrap();

    let assert_index = |session: &mut Session, predicate: &str, expected: &str| {
        let sql =
            format!("EXPLAIN FORMAT='brief' SELECT * FROM new_index_skyline WHERE {predicate}");
        let plan = row_text(session.run(&sql));
        let plan_text = plan
            .iter()
            .map(|row| row.join(" "))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan_text.contains(expected),
            "expected {expected} for `{predicate}`, got:\n{plan_text}"
        );
    };

    // A fresh index without statistics loses when it ties idxa's equality
    // coverage. Once analyzed, the same tie still resolves to idxa.
    assert_index(&mut session, "a = 5 AND b = 5", "index:idxa(a)");
    session.run("ANALYZE TABLE new_index_skyline").unwrap();
    assert_index(&mut session, "a = 5 AND b = 5", "index:idxa(a)");

    // A fresh composite index wins when its leading columns cover more
    // predicates, even before that index has its own histogram.
    session
        .run("CREATE INDEX idxab ON new_index_skyline(a, b)")
        .unwrap();
    assert_index(&mut session, "a = 5 AND b = 5", "index:idxab(a, b)");
    assert_index(&mut session, "a > 5 AND b > 5", "index:idxab(a, b)");
    assert_index(
        &mut session,
        "a = 5 AND b > 5 AND c > 5",
        "index:idxab(a, b)",
    );
    assert_index(
        &mut session,
        "a = 5 AND b > 5 AND c = 5",
        "index:idxca(c, a)",
    );
    // The missing-statistics rules do not depend on tidb_opt_prefer_range_scan.
    session.run("SET @@tidb_opt_prefer_range_scan = 0").unwrap();
    assert_index(&mut session, "a = 5 AND b = 5", "index:idxab(a, b)");
    assert_index(
        &mut session,
        "a = 5 AND b > 5 AND c = 5",
        "index:idxca(c, a)",
    );
}

/// Go `TestIssue57948`: a lone index created after ANALYZE is still a valid
/// access path using its column statistics and must not be pruned.
#[test]
fn single_new_index_with_column_stats_is_chosen() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE issue_57948 (a INT, b INT, c INT)")
        .unwrap();
    let values = (1..=500)
        .map(|value| format!("({}, {}, {})", value % 250, value % 10, value % 100))
        .chain(std::iter::once("(1, 1, 1)".to_owned()))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO issue_57948 VALUES {values}"))
        .unwrap();
    // Leave column b without statistics, so the new index has no statistics
    // to estimate from.
    session.run("ANALYZE TABLE issue_57948 COLUMNS a, c").unwrap();
    session.run("CREATE INDEX idxb ON issue_57948(b)").unwrap();

    let plan =
        row_text(session.run("EXPLAIN FORMAT='brief' SELECT * FROM issue_57948 WHERE b = 5"));
    let plan_text = plan
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    let forced_plan = row_text(
        session
            .run("EXPLAIN FORMAT='brief' SELECT * FROM issue_57948 USE INDEX (idxb) WHERE b = 5"),
    );
    let forced_plan_text = forced_plan
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("index:idxb(b)"),
        "the sole newly created index must remain a candidate using column stats:\n{plan_text}\nforced index plan:\n{forced_plan_text}"
    );
}

fn brief_plan_text(session: &mut Session, sql: &str) -> String {
    row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")))
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `insert into t select ... from (with recursive x ... a < 1000)`: the
/// values `row(a)` gives for a = 1..=1000.
fn values_1_to_1000(row: impl Fn(i64) -> String) -> String {
    (1..=1000).map(|a| format!("({})", row(a))).collect::<Vec<_>>().join(",")
}

/// Go `TestMissingStatsIndexUsesColumnStats`: an index without statistics,
/// whose access columns all have column statistics, is compared on its
/// estimates instead of by the missing-statistics heuristics.
#[test]
fn test_missing_stats_index_uses_column_stats() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT, c INT, d INT)").unwrap();
    session.run("SET @@tidb_analyze_version = 2").unwrap();
    // a, b and c are fully correlated with 2 distinct values each. d is unique.
    let values = values_1_to_1000(|a| format!("{}, {}, {}, {a}", a % 2, a % 2, a % 2));
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("CREATE INDEX idx_abc ON t(a, b, c)").unwrap();
    session.run("CREATE INDEX idx_d ON t(d)").unwrap();
    for prefer_range in ["0", "1"] {
        session.run(&format!("SET @@tidb_opt_prefer_range_scan = {prefer_range}")).unwrap();
        // Half of the table matches. The extra equal predicates of idx_abc
        // must not prune the full table scan.
        let plan = brief_plan_text(&mut session, "SELECT * FROM t WHERE a = 1 AND b = 1 AND c = 1");
        assert!(plan.contains("TableFullScan"), "prefer_range={prefer_range}:\n{plan}");
        // A selective index is still chosen.
        let plan = brief_plan_text(&mut session, "SELECT * FROM t WHERE d = 5");
        assert!(plan.contains("idx_d(d)"), "prefer_range={prefer_range}:\n{plan}");
    }
}

/// Go `TestNewIndexWithLowNDVColumnStats`: an index without statistics whose
/// fully correlated columns each have a low NDV is estimated by exponential
/// backoff, not by assuming independence.
#[test]
fn test_new_index_with_low_ndv_column_stats() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT, c INT)").unwrap();
    session.run("SET @@tidb_analyze_version = 2").unwrap();
    let values = values_1_to_1000(|a| format!("{}, {}, {}", a % 10, a % 10, a % 10));
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("CREATE INDEX idx_abc ON t(a, b, c)").unwrap();
    let rows = row_text(session.run(
        "EXPLAIN FORMAT='brief' SELECT * FROM t USE INDEX(idx_abc) WHERE a = 1 AND b = 1 AND c = 1",
    ));
    let est_rows: f64 = rows
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("no IndexRangeScan: {rows:?}"))[1]
        .parse()
        .unwrap();
    // Actual row count is 100. Independence would estimate 1000 * 0.1^3 = 1,
    // while exponential backoff estimates 1000 * 0.1 * 0.1^(1/2) * 0.1^(1/4)
    // ~= 17.8.
    assert!(est_rows > 10.0, "{rows:?}");
}

/// Go `TestMissingStatsIndexWithVirtualColumn`: an index without statistics
/// on a virtual column (which has no column statistics) still accounts for
/// that column, and reports its statistics as missing.
#[test]
fn test_missing_stats_index_with_virtual_column() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (int_col INT, string_col VARCHAR(255))").unwrap();
    session.run(r#"INSERT INTO t VALUES (-1, "foo"), (1, "bar")"#).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("CREATE INDEX combined_index ON t((int_col + int_col), string_col)").unwrap();
    let plan = brief_plan_text(
        &mut session,
        r#"SELECT * FROM t WHERE int_col + int_col = 2 AND string_col = "bar""#,
    );
    assert!(plan.contains("stats:partial[combined_index:missing, _v$_combined_index_0:missing]"), "{plan}");
}

/// Go `TestIssue71999`: an index without statistics must not prune an index
/// with statistics via the missing-statistics skyline rule unless its access
/// columns cover the other index's access columns.
#[test]
fn test_issue71999() {
    let mut session = Session::new();
    let create = "CREATE TABLE t (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL, c INT NOT NULL, KEY idx_id(id))";
    let values = values_1_to_1000(|a| format!("{a}, 1, 1, 1"));
    let query = "SELECT * FROM t WHERE id = 1 AND a = 1 AND b = 1 AND c = 1";
    session.run(create).unwrap();
    session.run("SET @@tidb_analyze_version = 2").unwrap();
    session.run("SET @@tidb_opt_prefer_range_scan = 1").unwrap();
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("CREATE INDEX idx_abc ON t(a, b, c)").unwrap();
    // idx_abc has no statistics and its access columns (a, b, c) do not cover
    // idx_id's (id), so it must not prune idx_id, which has statistics and is
    // far more selective.
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("idx_id(id)"), "{plan}");
    session.run("SET @@tidb_opt_prefer_range_scan = 0").unwrap();
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("idx_id(id)"), "{plan}");

    // Same, but without column statistics on a, b and c, so idx_abc has
    // nothing to estimate from.
    session.run("DROP TABLE t").unwrap();
    session.run(create).unwrap();
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t COLUMNS id").unwrap();
    session.run("CREATE INDEX idx_abc ON t(a, b, c)").unwrap();
    for prefer_range in ["0", "1"] {
        session.run(&format!("SET @@tidb_opt_prefer_range_scan = {prefer_range}")).unwrap();
        let plan = brief_plan_text(&mut session, query);
        assert!(plan.contains("idx_id(id)"), "prefer_range={prefer_range}:\n{plan}");
    }
}

/// Go `TestIssue72561`: a non-covering index without statistics, whose
/// access column has no statistics either, must not prune the full table
/// scan when its own estimate reads most of the table.
#[test]
fn test_issue72561() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (id BIGINT PRIMARY KEY, a INT, payload VARCHAR(200))").unwrap();
    session.run("SET @@tidb_analyze_version = 2").unwrap();
    let rows = |b: Option<&str>| {
        (1..=900)
            .map(|a| match b {
                Some(b) => format!("({a}, {}, {b}, REPEAT('x', 200))", a % 900),
                None => format!("({a}, {}, REPEAT('x', 200))", a % 900),
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    session.run(&format!("INSERT INTO t VALUES {}", rows(None))).unwrap();
    session.run("INSERT INTO t SELECT id + 900, a, payload FROM t").unwrap();
    session.run("ANALYZE TABLE t COLUMNS id").unwrap();
    session.run("CREATE INDEX idx_a ON t(a)").unwrap();
    let in_list = (0..900).map(|i| i.to_string()).collect::<Vec<_>>();
    let broad = format!("SELECT SUM(LENGTH(payload)) FROM t WHERE a IN ({})", in_list.join(","));
    for prefer_range in ["0", "1"] {
        session.run(&format!("SET @@tidb_opt_prefer_range_scan = {prefer_range}")).unwrap();
        // Every row matches, and the estimate of idx_a is ~90% of the table.
        let plan = brief_plan_text(&mut session, &broad);
        assert!(plan.contains("TableFullScan"), "prefer_range={prefer_range}:\n{plan}");
        // A selective missing-statistics index is still chosen.
        let plan = brief_plan_text(&mut session, "SELECT SUM(LENGTH(payload)) FROM t WHERE a = 5");
        assert!(plan.contains("idx_a(a)"), "prefer_range={prefer_range}:\n{plan}");
    }
    // idx_a is estimated to read 30% of the table for this IN list, below the
    // default selectivity, so it is chosen. With more ranges than
    // tidb_opt_range_max_count it is a broad lookup.
    let narrower = format!("SELECT SUM(LENGTH(payload)) FROM t WHERE a IN ({})", in_list[..300].join(","));
    session.run("SET @@tidb_opt_prefer_range_scan = 1").unwrap();
    let plan = brief_plan_text(&mut session, &narrower);
    assert!(plan.contains("idx_a(a)"), "{plan}");
    session.run("SET @@tidb_opt_range_max_count = 100").unwrap();
    let plan = brief_plan_text(&mut session, &narrower);
    assert!(plan.contains("TableFullScan"), "{plan}");
    session.run("SET @@tidb_opt_range_max_count = DEFAULT").unwrap();

    // Same, but the missing-statistics index idx_ab wins against the analyzed
    // idx_b instead of the table path. That win must not remove the full
    // table scan after pruning.
    session.run("DROP TABLE t").unwrap();
    session
        .run("CREATE TABLE t (id BIGINT PRIMARY KEY, a INT, b INT, payload VARCHAR(200), INDEX idx_b(b))")
        .unwrap();
    session.run(&format!("INSERT INTO t VALUES {}", rows(Some("1")))).unwrap();
    session.run("INSERT INTO t SELECT id + 900, a, b, payload FROM t").unwrap();
    session.run("ANALYZE TABLE t COLUMNS id, b").unwrap();
    session.run("CREATE INDEX idx_ab ON t(a, b)").unwrap();
    let broad = format!("SELECT SUM(LENGTH(payload)) FROM t WHERE b = 1 AND a IN ({})", in_list.join(","));
    for prefer_range in ["0", "1"] {
        session.run(&format!("SET @@tidb_opt_prefer_range_scan = {prefer_range}")).unwrap();
        let plan = brief_plan_text(&mut session, &broad);
        assert!(plan.contains("TableFullScan"), "prefer_range={prefer_range}:\n{plan}");
        let plan = brief_plan_text(&mut session, "SELECT SUM(LENGTH(payload)) FROM t WHERE b = 1 AND a = 5");
        assert!(plan.contains("idx_ab(a, b)"), "prefer_range={prefer_range}:\n{plan}");
    }
}

/// Go `TestFixControl45132` (`casetest/integration_test.go`): skyline
/// pruning's row-count-ratio rule reads its threshold from
/// `tidb_opt_fix_control` 45132 (default 1000; 0 disables it).
#[test]
fn test_fix_control_45132() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT, KEY(a))").unwrap();
    // count(1) : count(2) == 100 : 1
    let values = std::iter::repeat_n("(1, 1)", 100).chain(["(2, 2)"]).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    for _ in 0..7 {
        session.run("INSERT INTO t SELECT * FROM t").unwrap();
    }
    session.run("ANALYZE TABLE t").unwrap();
    let query = "SELECT * FROM t WHERE a=2";
    // The cost model prefers TableScan to IndexLookup's double requests.
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("TableFullScan"), "{plan}");
    session.run(r#"SET @@tidb_opt_fix_control = "45132:99""#).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("IndexLookUp"), "{plan}");
    session.run(r#"SET @@tidb_opt_fix_control = "45132:500""#).unwrap();
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("TableFullScan"), "{plan}");
    session.run(r#"SET @@tidb_opt_fix_control = "45132:0""#).unwrap();
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("TableFullScan"), "{plan}");
}

/// Go `TestSkylinePruningWithMissingIndexStats` (`casetest/index`): only
/// idx_id has statistics, and it is much more selective than idx_abc.
#[test]
fn test_skyline_pruning_with_missing_index_stats() {
    let mut session = Session::new();
    session.run("SET tidb_opt_prefer_range_scan = ON").unwrap();
    session
        .run("CREATE TABLE t (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL, c INT NOT NULL, payload VARCHAR(100), KEY idx_id(id))")
        .unwrap();
    let values = (1..=1000).map(|i| format!("({i}, 1, 1, 1, 'payload')")).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("ALTER TABLE t ADD INDEX idx_abc(a, b, c)").unwrap();
    let histograms = row_text(session.run(
        "SHOW STATS_HISTOGRAMS WHERE db_name = 'test' AND table_name = 't' AND is_index = 1",
    ));
    assert_eq!(histograms.iter().map(|row| row[3].as_str()).collect::<Vec<_>>(), ["idx_id"], "{histograms:?}");
    let query = "SELECT * FROM t WHERE id = 1 AND a = 1 AND b = 1 AND c = 1";
    let plan = brief_plan_text(&mut session, query);
    assert!(plan.contains("index:idx_id(id)"), "{plan}");
    assert_eq!(row_text(session.run(query)), [["1", "1", "1", "1", "payload"]]);
}

/// SQL-plan assertions from Go `TestIndexEstimationCrossValidate`: a composite
/// equality range should estimate one row, and a newly analyzed but empty
/// index histogram should not replace the valid table scan estimate. The
/// high-CMS-count comparison is exercised at the planner estimator boundary.
#[test]
fn composite_index_estimate_and_empty_index_stats_match_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cross_validate (a INT, b INT, KEY idx_ab(a, b))")
        .unwrap();
    session
        .run("INSERT INTO cross_validate VALUES (1,1),(1,2),(1,3),(2,2)")
        .unwrap();
    session.run("ANALYZE TABLE cross_validate").unwrap();

    let plan = row_text(
        session.run("EXPLAIN FORMAT='brief' SELECT * FROM cross_validate WHERE a=1 AND b=2"),
    );
    let plan_text = plan
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("IndexRangeScan") && plan_text.contains("1.00"),
        "composite equality estimate should use the index histogram:\n{plan_text}"
    );

    session
        .run("CREATE TABLE cross_validate_invalid (a INT, b INT, KEY idx_b(b))")
        .unwrap();
    session
        .run("INSERT INTO cross_validate_invalid VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .unwrap();
    // Go marks the column's stats as needed before ANALYZE creates an empty
    // index histogram, reproducing the stale-index-stats fallback.
    session
        .run("SELECT * FROM cross_validate_invalid WHERE b=2")
        .unwrap();
    session
        .run("ANALYZE TABLE cross_validate_invalid INDEX idx_b")
        .unwrap();
    let plan = row_text(
        session.run("EXPLAIN FORMAT='brief' SELECT * FROM cross_validate_invalid WHERE b=2"),
    );
    let plan_text = plan
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("TableFullScan") && !plan_text.contains("IndexRangeScan"),
        "invalid index stats should leave the table scan estimate in place:\n{plan_text}"
    );
}

/// Go `TestCrossValidationSelectivity`: the clustered PK range keeps both
/// matching rows, then the out-of-range residual column predicate estimates
/// one of them away.
#[test]
fn cross_validation_on_clustered_pk_range_matches_go() {
    let mut session = Session::new();
    session.run("SET tidb_analyze_version = 2").unwrap();
    session
        .run("CREATE TABLE cross_validate_pk (a INT, b INT, c INT, PRIMARY KEY (a, b) CLUSTERED)")
        .unwrap();
    session
        .run("INSERT INTO cross_validate_pk VALUES (1,2,3),(1,4,5)")
        .unwrap();
    session.run("ANALYZE TABLE cross_validate_pk").unwrap();

    let rows = row_text(session.run(
        "EXPLAIN FORMAT='brief' SELECT * FROM cross_validate_pk \
         WHERE a = 1 AND b > 0 AND b < 1000 AND c > 1000",
    ));
    let plan_text = rows
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("Selection 1.00")
            && plan_text.contains("TableRangeScan 2.00")
            && plan_text.contains("range:(1 0,1 1000)"),
        "clustered-PK range and residual selectivity should match Go:\n{plan_text}"
    );
}

/// Go `TestIgnoreRealtimeStats`: determinate objective uses pseudo stats
/// before ANALYZE and analyzed counts after later modifications.
#[test]
fn determinate_objective_uses_analyzed_row_count_after_inserts() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ignore_realtime_stats (a INT, b INT)")
        .unwrap();
    // Go's source test: `statstestutil.HandleNextDDLEventWithTxn(h)`.
    session.handle_ddl_events_for_test();
    session
        .run(
            "INSERT INTO ignore_realtime_stats VALUES \
             (1,1),(1,2),(1,3),(1,4),(1,5),(2,1),(2,2),(2,3),(2,4),(2,5),(3,1)",
        )
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session.update_stats_cache().unwrap();

    let explain = |session: &mut Session| {
        row_text(session.run(
            "EXPLAIN FORMAT='brief' SELECT * FROM ignore_realtime_stats \
             WHERE a = 1 AND b > 2",
        ))
    };
    let estimate = |rows: &[Vec<String>], operator: &str| {
        rows.iter()
            .find(|row| row[0].contains(operator))
            .map(|row| row[1].clone())
            .unwrap_or_else(|| panic!("missing {operator} in {rows:?}"))
    };

    // Go's unANALYZEd stats_meta row retains its real count in moderate mode;
    // determinate resets it to zero and uses PseudoRowCount.
    let moderate_unanalyzed = explain(&mut session);
    session
        .run("SET tidb_opt_objective = 'determinate'")
        .unwrap();
    let determinate_unanalyzed = explain(&mut session);
    assert!(
        estimate(&moderate_unanalyzed, "TableFullScan") == "11.00"
            && estimate(&moderate_unanalyzed, "Selection") == "1.00",
        "{moderate_unanalyzed:?}"
    );
    assert!(
        estimate(&determinate_unanalyzed, "TableFullScan") == "10000.00"
            && estimate(&determinate_unanalyzed, "Selection") == "3.33",
        "{determinate_unanalyzed:?}"
    );

    session.run("SET tidb_opt_objective = 'moderate'").unwrap();
    session
        .run("ANALYZE TABLE ignore_realtime_stats ALL COLUMNS WITH 1 SAMPLERATE")
        .unwrap();
    let moderate_analyzed = explain(&mut session);
    session
        .run("SET tidb_opt_objective = 'determinate'")
        .unwrap();
    let determinate_analyzed = explain(&mut session);
    assert!(
        estimate(&moderate_analyzed, "TableFullScan") == "11.00"
            && estimate(&moderate_analyzed, "Selection") == "2.73"
            && estimate(&determinate_analyzed, "TableFullScan") == "11.00"
            && estimate(&determinate_analyzed, "Selection") == "2.73",
        "ANALYZE should make both objectives use 11 rows:\nmoderate={moderate_analyzed:?}\ndeterminate={determinate_analyzed:?}"
    );

    session
        .run("INSERT INTO ignore_realtime_stats VALUES (3,2),(3,3),(3,4),(3,5)")
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session.update_stats_cache().unwrap();
    let shared = session.shared_catalog();
    {
        let catalog = shared.lock().unwrap();
        let table_id = match catalog.table_in("test", "ignore_realtime_stats").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table.table_id(),
            _ => panic!("ignore_realtime_stats is not a KV table"),
        };
        // Go's source test flushes these four committed inserts and reloads
        // stats_meta before comparing the objective modes.
        let statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap();
        assert_eq!(statistics.hist_coll.realtime_count, 15);
        assert_eq!(statistics.hist_coll.modify_count, 4);
    }

    session.run("SET tidb_opt_objective = 'moderate'").unwrap();
    let moderate = explain(&mut session);
    session
        .run("SET tidb_opt_objective = 'determinate'")
        .unwrap();
    let determinate = explain(&mut session);
    assert!(
        estimate(&moderate, "TableFullScan") == "15.00"
            && estimate(&moderate, "Selection") == "3.72",
        "{moderate:?}"
    );
    assert!(
        estimate(&determinate, "TableFullScan") == "11.00"
            && estimate(&determinate, "Selection") == "2.73",
        "{determinate:?}"
    );
}

/// `(partition, modify_count, row_count)` per `mysql.stats_meta` row of
/// `table` and its partitions: the counts FLUSH STATS_DELTA persists, read
/// from the store as Go's tests do once the handle has dumped them.
fn stats_meta_counts(session: &mut Session, table: &str) -> Vec<(String, i64, i64)> {
    // The durable `mysql.stats_meta` rows a flush wrote.
    let mut rows = row_text(session.run(&format!(
        "SELECT '', m.modify_count, m.count FROM mysql.stats_meta m \
         JOIN information_schema.tables t ON m.table_id = t.tidb_table_id \
         WHERE t.table_schema = 'test' AND t.table_name = '{table}'"
    )));
    rows.extend(row_text(session.run(&format!(
        "SELECT p.partition_name, m.modify_count, m.count FROM mysql.stats_meta m \
         JOIN information_schema.partitions p ON m.table_id = p.tidb_partition_id \
         WHERE p.table_schema = 'test' AND p.table_name = '{table}' ORDER BY p.partition_name"
    ))));
    rows.into_iter()
        .map(|row| {
            (
                row[0].clone(),
                row[1].parse().unwrap(),
                row[2].parse().unwrap(),
            )
        })
        .collect()
}

#[test]
fn flush_stats_delta_honors_table_and_database_scope() {
    let mut session = Session::new();
    session.run("CREATE TABLE flush_scope_a (a INT)").unwrap();
    session.run("CREATE TABLE flush_scope_b (a INT)").unwrap();
    session.run("INSERT INTO flush_scope_a VALUES (1)").unwrap();
    session
        .run("INSERT INTO flush_scope_b VALUES (1),(2)")
        .unwrap();

    session.run("FLUSH STATS_DELTA test.flush_scope_a").unwrap();
    assert_eq!(stats_meta_counts(&mut session, "flush_scope_a")[0].2, 1);
    // The unflushed table publishes nothing yet: no row, or Go's CREATE
    // TABLE row at zero.
    assert!(stats_meta_counts(&mut session, "flush_scope_b")
        .iter()
        .all(|(_, _, count)| *count == 0));

    session.run("FLUSH STATS_DELTA test.*").unwrap();
    assert_eq!(stats_meta_counts(&mut session, "flush_scope_b")[0].2, 2);
}

#[test]
fn flush_stats_delta_counts_changed_updates_and_deletes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE flush_dml_delta (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO flush_dml_delta VALUES (1,1),(2,2)")
        .unwrap();
    session.run("ANALYZE TABLE flush_dml_delta").unwrap();

    session
        .run("UPDATE flush_dml_delta SET b = 3 WHERE a = 1")
        .unwrap();
    session
        .run("FLUSH STATS_DELTA test.flush_dml_delta")
        .unwrap();
    let (_, modify, count) = stats_meta_counts(&mut session, "flush_dml_delta")[0].clone();
    assert_eq!((count, modify), (2, 1));

    session
        .run("DELETE FROM flush_dml_delta WHERE a = 2")
        .unwrap();
    session
        .run("FLUSH STATS_DELTA test.flush_dml_delta")
        .unwrap();
    let (_, modify, count) = stats_meta_counts(&mut session, "flush_dml_delta")[0].clone();
    assert_eq!((count, modify), (1, 2));
}

#[test]
fn flush_stats_delta_tracks_partition_physical_ids() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE flush_partition_delta (a INT) \
             PARTITION BY HASH(a) PARTITIONS 2",
        )
        .unwrap();
    session
        .run("INSERT INTO flush_partition_delta VALUES (1),(2)")
        .unwrap();
    session
        .run("INSERT INTO flush_partition_delta VALUES (3),(4)")
        .unwrap();
    session
        .run("FLUSH STATS_DELTA test.flush_partition_delta")
        .unwrap();

    // The deltas land on the physical partitions, not the logical table.
    let partitions: Vec<_> = stats_meta_counts(&mut session, "flush_partition_delta")
        .into_iter()
        .filter(|(partition, _, _)| partition.starts_with('p'))
        .collect();
    assert_eq!(partitions.len(), 2, "{partitions:?}");
    assert_eq!(partitions.iter().map(|(_, _, count)| count).sum::<i64>(), 4);
    assert_eq!(
        partitions.iter().map(|(_, modify, _)| modify).sum::<i64>(),
        4
    );
}

#[test]
fn flush_stats_delta_restores_savepoint_deltas_only() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE flush_rollback_delta (a INT PRIMARY KEY)")
        .unwrap();
    session
        .run("INSERT INTO flush_rollback_delta VALUES (1)")
        .unwrap();
    session.run("ANALYZE TABLE flush_rollback_delta").unwrap();

    session.run("BEGIN").unwrap();
    session
        .run("INSERT INTO flush_rollback_delta VALUES (2)")
        .unwrap();
    session.run("SAVEPOINT delta_point").unwrap();
    session
        .run("INSERT INTO flush_rollback_delta VALUES (3)")
        .unwrap();
    session.run("ROLLBACK TO delta_point").unwrap();
    assert!(
        session
            .run("INSERT INTO flush_rollback_delta VALUES (4),(1)")
            .is_err()
    );
    session.run("COMMIT").unwrap();
    session
        .run("FLUSH STATS_DELTA test.flush_rollback_delta")
        .unwrap();

    // Go answers 4 and 3: the savepoint takes its rows back, while a
    // statement that fails inside a transaction leaves the two rows it added
    // in `TxnCtx.TableDeltaMap`.
    let (_, modify, count) = stats_meta_counts(&mut session, "flush_rollback_delta")[0].clone();
    assert_eq!((count, modify), (4, 3));
}

/// Go `TestIssue64137`: a high-count TopN is removed from the index histogram;
/// the small remaining NDV bounds an out-of-range estimate after inserts.
#[test]
fn small_ndv_out_of_range_index_reader_rows_match_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE issue_64137 (a INT, KEY idx_a(a))")
        .unwrap();
    session.run("SET cte_max_recursion_depth = 10000").unwrap();
    session
        .run("INSERT INTO issue_64137 SELECT a FROM (WITH RECURSIVE cte AS (SELECT 1 AS a, 1 AS num UNION ALL SELECT 1 AS a, num + 1 AS num FROM cte WHERE num < 10000) SELECT a FROM cte) AS source_rows")
        .unwrap();
    session.run("ANALYZE TABLE issue_64137").unwrap();
    session
        .run("INSERT INTO issue_64137 SELECT * FROM issue_64137 LIMIT 2000")
        .unwrap();
    // Go's source test flushes the session delta and calls
    // `StatsHandle.Update`, so its cached stats_meta count/modify_count
    // reflect the 2,000 committed inserts while the analyzed histogram
    // remains unchanged.
    session.run("FLUSH STATS_DELTA test.issue_64137").unwrap();
    session.update_stats_cache().unwrap();

    for (predicate, expected_rows) in [("a=99999999", "24.00"), ("a=1", "12000.00")] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN FORMAT='brief' SELECT * FROM issue_64137 WHERE {predicate}"
        )));
        let plan_text = rows
            .iter()
            .map(|row| row.join(" "))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan_text.contains("IndexRangeScan") && plan_text.contains(expected_rows),
            "{predicate} should estimate {expected_rows} through the index range:\n{plan_text}"
        );
    }
}

#[test]
fn null_column_and_index_ranges_match_cardinality_goldens() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE null_estimation (a INT, b INT, c INT, KEY idx_b(b), KEY idx_c_a(c,a))")
        .unwrap();
    session
        .run("INSERT INTO null_estimation VALUES (1,NULL,1),(2,NULL,2),(3,3,3),(4,NULL,4),(NULL,NULL,NULL)")
        .unwrap();
    session.run("ANALYZE TABLE null_estimation").unwrap();

    let cases = [
        (
            "EXPLAIN SELECT b FROM null_estimation WHERE b IS NULL",
            "4.00",
            "IndexRangeScan",
            Some("range:[NULL,NULL]"),
        ),
        (
            "EXPLAIN SELECT b FROM null_estimation WHERE b IS NOT NULL",
            "1.00",
            "IndexFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT b FROM null_estimation WHERE b IS NULL OR b > 3",
            "4.00",
            "IndexRangeScan",
            Some("range:[NULL,NULL], (3,+inf]"),
        ),
        (
            "EXPLAIN SELECT b FROM null_estimation USE INDEX (idx_b)",
            "5.00",
            "IndexFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT b FROM null_estimation WHERE b < 4",
            "1.00",
            "IndexRangeScan",
            Some("range:[-inf,4)"),
        ),
        (
            "EXPLAIN SELECT * FROM null_estimation WHERE a IS NULL",
            "1.00",
            "TableFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT * FROM null_estimation WHERE a IS NOT NULL",
            "4.00",
            "TableFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT * FROM null_estimation WHERE a IS NULL OR a > 3",
            "2.00",
            "TableFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT * FROM null_estimation",
            "5.00",
            "TableFullScan",
            None,
        ),
        (
            "EXPLAIN SELECT * FROM null_estimation WHERE a < 4",
            "3.00",
            "TableFullScan",
            None,
        ),
    ];
    for (sql, expected_rows, expected_scan, expected_range) in cases {
        let plan = row_text(session.run(sql));
        assert_eq!(plan[0][1], expected_rows, "{sql}: {plan:?}");
        let scan = plan
            .iter()
            .find(|row| row[0].contains(expected_scan))
            .unwrap_or_else(|| panic!("{sql}: no {expected_scan} in {plan:?}"));
        assert_eq!(
            scan[1],
            if expected_scan == "TableFullScan" {
                "5.00"
            } else {
                expected_rows
            }
        );
        if let Some(expected_range) = expected_range {
            assert!(scan[4].contains(expected_range), "{sql}: {scan:?}");
        }
    }
}

/// Go `TestUniqCompEqualEst`: complete equalities on a clustered composite
/// primary key resolve to one point-get row after ANALYZE.
#[test]
fn clustered_composite_primary_key_equality_matches_go_point_get() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE uniq_composite (a INT, b INT, PRIMARY KEY (a,b))")
        .unwrap();
    let values = (1..=10)
        .map(|value| format!("(1,{value})"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO uniq_composite VALUES {values}"))
        .unwrap();
    session.run("ANALYZE TABLE uniq_composite").unwrap();

    let plan = row_text(
        session.run("EXPLAIN SELECT * FROM uniq_composite WHERE a = 1 AND b = 5 AND 1 = 1"),
    );
    let point = plan
        .iter()
        .find(|row| row[0].contains("Point_Get"))
        .unwrap_or_else(|| panic!("expected clustered composite point get: {plan:?}"));
    assert_eq!(point[1], "1.00", "{plan:?}");
    assert!(
        point[3].contains("clustered index:PRIMARY(a, b)"),
        "{plan:?}"
    );
}

/// Go `TestRiskRangeSkewRatioWithinBucket`: session ratios widen an index
/// interval's estimate monotonically. Go resolves `SET SESSION ... = DEFAULT`
/// to the system variable's compiled-in default, independently of a later
/// `SET GLOBAL` value.
#[test]
fn within_bucket_range_skew_setting_changes_analyzed_index_estimate() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE skew_range (a INT, KEY idx_a(a))")
        .unwrap();
    session
        .run("INSERT INTO skew_range VALUES (1),(1),(1),(1),(2),(2),(3),(4),(5),(5)")
        .unwrap();
    session
        .run("ANALYZE TABLE skew_range WITH 0 TOPN, 1 BUCKETS")
        .unwrap();
    let estimate = |session: &mut Session| {
        let rows = row_text(
            session
                .run("EXPLAIN SELECT * FROM skew_range USE INDEX (idx_a) WHERE a >= 2 AND a <= 3"),
        );
        let scan = rows
            .iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .unwrap_or_else(|| panic!("missing index range scan: {rows:?}"));
        scan[1].parse::<f64>().unwrap()
    };

    session
        .run("SET SESSION tidb_opt_risk_range_skew_ratio = 0")
        .unwrap();
    let zero = estimate(&mut session);
    session
        .run("SET SESSION tidb_opt_risk_range_skew_ratio = 0.5")
        .unwrap();
    let half = estimate(&mut session);
    session
        .run("SET SESSION tidb_opt_risk_range_skew_ratio = 1")
        .unwrap();
    let one = estimate(&mut session);
    assert!(zero < half && half < one, "0={zero}, 0.5={half}, 1={one}");
    assert_eq!([zero, half, one], [4.0, 6.0, 8.0], "Go session risk estimates");

    session
        .run("SET GLOBAL tidb_opt_risk_range_skew_ratio = 0.5")
        .unwrap();
    let retained_session_value = estimate(&mut session);
    assert!(half < retained_session_value);
    // Go `getVarValue`: a SESSION variable set to DEFAULT takes the GLOBAL
    // value, here 0.5.
    session
        .run("SET SESSION tidb_opt_risk_range_skew_ratio = DEFAULT")
        .unwrap();
    let default_value = estimate(&mut session);
    assert_eq!(default_value, half);
    session
        .run("SET GLOBAL tidb_opt_risk_range_skew_ratio = DEFAULT")
        .unwrap();
}

/// Go `cardinality.recordUsedItemStatsStatus` and scan `FormatForExplain`:
/// fully loaded items are omitted, while missing, uninitialized, and evicted
/// items are attached to the statement's scans without leaking to later SQL.
#[test]
fn explain_marks_missing_stats_for_selected_index() {
    let mut session = Session::new();
    // Sync loading would bring the published evicted items back before
    // planning; with it off, EXPLAIN shows the cache's own load status, as
    // Go's does.
    session.run("SET tidb_stats_load_sync_wait = 0").unwrap();
    session
        .run("CREATE TABLE explain_partial_index (a INT, b INT, payload INT, KEY idx_ab(a,b))")
        .unwrap();
    session
        .run("INSERT INTO explain_partial_index VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4)")
        .unwrap();
    session.run("ANALYZE TABLE explain_partial_index").unwrap();

    let shared = session.shared_catalog();
    let (table_id, index_id, column_b_id, original_statistics) = {
        let catalog = shared.lock().unwrap();
        let table = match catalog.table_in("test", "explain_partial_index").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table,
            _ => panic!("explain_partial_index is not a KV table"),
        };
        let statistics = catalog.table_statistics_in(&shared.stats_handle(), table.table_id()).unwrap().clone();
        let column_b_id = table
            .columns()
            .iter()
            .find(|column| column.read().name.original().eq_ignore_ascii_case("b"))
            .expect("column b")
            .read()
            .id;
        let index_id = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("idx_ab"))
            .expect("idx_ab")
            .read()
            .id;
        (
            table.table_id(),
            index_id,
            column_b_id,
            statistics,
        )
    };
    let fully_loaded = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index USE INDEX (idx_ab) WHERE a = 2 AND b = 2",
    ));
    let fully_loaded_scan = fully_loaded
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing index range scan: {fully_loaded:?}"));
    assert!(
        !fully_loaded_scan[4].contains("stats:partial"),
        "fully loaded index statistics must not be marked partial: {fully_loaded:?}"
    );
    {
        let catalog = shared.lock().unwrap();
        let statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap().copy_as(tidb_stats::CopyIntent::AllDataWritable);
        statistics.delete_index(index_id);
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
    }

    let rows = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index USE INDEX (idx_ab) WHERE a = 2 AND b = 2",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing index range scan: {rows:?}"));
    assert!(
        scan[4].contains("stats:partial[idx_ab:missing]"),
        "missing used-index status in EXPLAIN: {rows:?}"
    );

    let statistics = original_statistics.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    set_index_status(&statistics, index_id, tidb_stats::StatsLoadedStatus::all_evicted());
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), table_id, &statistics);
    let rows = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index USE INDEX (idx_ab) WHERE a = 2 AND b = 2",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("IndexRangeScan"))
        .unwrap_or_else(|| panic!("missing index range scan: {rows:?}"));
    assert!(
        scan[4].contains("stats:partial[idx_ab:allEvicted]"),
        "evicted used-index status in EXPLAIN: {rows:?}"
    );

    let statistics = original_statistics.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    statistics.delete_column(column_b_id);
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), table_id, &statistics);
    let rows = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index IGNORE INDEX (idx_ab) WHERE b = 2",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("TableFullScan"))
        .unwrap_or_else(|| panic!("missing table scan: {rows:?}"));
    assert!(
        scan[4].contains("stats:partial[b:missing]"),
        "missing used-column status in EXPLAIN: {rows:?}"
    );

    let mut statistics = original_statistics.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    statistics.delete_column(column_b_id);
    statistics
        .col_and_idx_existence_map()
        .write()
        .unwrap()
        .insert_column(column_b_id, true);
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), table_id, &statistics);
    let rows = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index IGNORE INDEX (idx_ab) WHERE b = 2",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("TableFullScan"))
        .unwrap_or_else(|| panic!("missing table scan: {rows:?}"));
    assert!(
        scan[4].contains("stats:partial[b:unInitialized]"),
        "analyzed but uninitialized column status missing from EXPLAIN: {rows:?}"
    );

    // A later statement must not inherit the preceding statement's statuses.
    session.publish_table_statistics_for_test(
        &shared.lock().unwrap(),
        table_id,
        &original_statistics,
    );
    let rows = row_text(session.run(
        "EXPLAIN SELECT payload FROM explain_partial_index IGNORE INDEX (idx_ab) WHERE b = 2",
    ));
    let scan = rows
        .iter()
        .find(|row| row[0].contains("TableFullScan"))
        .unwrap_or_else(|| panic!("missing table scan: {rows:?}"));
    assert!(
        !scan[4].contains("stats:partial"),
        "fully loaded statistics in a later statement inherited old statuses: {rows:?}"
    );
}

/// A scan's used-statistics suffix reports the table `GetStatsTable` planned
/// from. In determinate mode a table without a fully loaded histogram has an
/// ANALYZE-time count of zero, so rule 2 answers with a fresh `PseudoTable`
/// and `initStats` records `statistics.PseudoVersion`: Go prints
/// `stats:pseudo`, not the cached table's evicted statuses.
///
/// Captured live from a Go tidb-server over a hash-partitioned table analyzed
/// while empty and then written to (`stats_meta` count 4), with
/// `tidb_opt_objective = 'determinate'`:
/// `IndexFullScan ... keep order:false, stats:pseudo`, where moderate mode
/// prints the index's `stats:partial[...]` status.
#[test]
fn determinate_explain_reports_the_pseudo_table_get_stats_table_returns() {
    let mut session = Session::new();
    // Sync loading would bring the published evicted items back before
    // planning; with it off, EXPLAIN shows the cache's own load status, as
    // Go's does.
    session.run("SET tidb_stats_load_sync_wait = 0").unwrap();
    session
        .run("CREATE TABLE explain_determinate_pseudo (a INT, b INT, payload INT, KEY idx_ab(a,b))")
        .unwrap();
    session
        .run("INSERT INTO explain_determinate_pseudo VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4)")
        .unwrap();
    session
        .run("ANALYZE TABLE explain_determinate_pseudo")
        .unwrap();
    let shared = session.shared_catalog();
    {
        let catalog = shared.lock().unwrap();
        let table_id = match catalog
            .table_in("test", "explain_determinate_pseudo")
            .unwrap()
        {
            tidb_infoschema::TableEntry::Kv(table) => table.table_id(),
            _ => panic!("explain_determinate_pseudo is not a KV table"),
        };
        let statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap().copy_as(tidb_stats::CopyIntent::AllDataWritable);
        evict_all(&statistics);
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
    }
    let scan_info = |session: &mut Session| {
        let rows = row_text(session.run(
            "EXPLAIN SELECT payload FROM explain_determinate_pseudo USE INDEX (idx_ab) \
             WHERE a = 2 AND b = 2",
        ));
        rows.iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .unwrap_or_else(|| panic!("missing index range scan: {rows:?}"))[4]
            .clone()
    };
    let moderate = scan_info(&mut session);
    assert!(
        moderate.contains("stats:partial[idx_ab:allEvicted"),
        "moderate mode reports the cached table's evicted index: {moderate}"
    );
    session
        .run("SET tidb_opt_objective = 'determinate'")
        .unwrap();
    let determinate = scan_info(&mut session);
    assert!(
        determinate.ends_with("stats:pseudo"),
        "determinate mode plans from a PseudoTable: {determinate}"
    );
}

/// A test's published table is the one later lookups return, even when the
/// cache's admission of an earlier object for the key is still queued (as
/// ANALYZE's may be): a second admission of a key is rejected by the LFU,
/// which keeps the first object, so Go tests wait with
/// `h.Cache().WaitForAsyncUpdates()` before replacing it.
#[test]
fn a_published_table_replaces_one_still_being_admitted() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1,1),(2,2)").unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    let shared = session.shared_catalog();
    let id = match shared.lock().unwrap().table_in("test", "t").unwrap() {
        tidb_infoschema::TableEntry::Kv(table) => table.table_id(),
        _ => panic!("t is not a KV table"),
    };
    let analyzed = session.stats_table_for_test(id).expect("analyzed");
    for round in 0..20 {
        // A key the cache has never held: each publish of it starts as an
        // admission.
        let key = id + 1_000 + round;
        let copy = || {
            let mut table = analyzed.copy_as(tidb_stats::CopyIntent::AllDataWritable);
            table.hist_coll.physical_id = key;
            Arc::new(table)
        };
        let (first, second) = (copy(), copy());
        session.update_stats_cache_with(vec![first]);
        session.update_stats_cache_with(vec![Arc::clone(&second)]);
        session.node().domain().stats_handle().cache().wait_for_async_updates();
        assert!(
            Arc::ptr_eq(&session.stats_table_for_test(key).expect("published"), &second),
            "round {round}: the cache kept the first table"
        );
    }
}

/// Port of Go `TestPartialStatsInExplain`'s SQL matrix. The compact in-memory
/// session has no asynchronous histogram loader, so model its before/after
/// states by changing the cached item load statuses around the same queries.
#[test]
fn explain_partial_stats_match_go_plan_matrix() {
    let mut session = Session::new();
    // Sync loading would bring the published evicted items back before
    // planning; with it off, EXPLAIN shows the cache's own load status, as
    // Go's does.
    session.run("SET tidb_stats_load_sync_wait = 0").unwrap();
    session
        .run("CREATE TABLE t(a INT, b INT, c INT, PRIMARY KEY(a), KEY idx(b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1,1),(2,2,2),(3,3,3)")
        .unwrap();
    session
        .run("CREATE TABLE t2(a INT, PRIMARY KEY(a))")
        .unwrap();
    session.run("INSERT INTO t2 VALUES (1),(2),(3)").unwrap();
    session
        .run(
            "CREATE TABLE tp(a INT, b INT, c INT, INDEX ic(c)) \
             PARTITION BY RANGE(a) (PARTITION p0 VALUES LESS THAN (10), \
             PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
    session
        .run("INSERT INTO tp VALUES (1,1,1),(2,2,2),(13,13,13),(14,14,14),(25,25,25),(36,36,36)")
        .unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("ANALYZE TABLE t2").unwrap();
    session.run("ANALYZE TABLE tp").unwrap();

    let shared = session.shared_catalog();
    let (tp_id, tp_b_id, tp_original, t_id, t_original, t2_id, t2_original) = {
        let catalog = shared.lock().unwrap();
        let table = match catalog.table_in("test", "tp").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table,
            _ => panic!("tp is not a KV table"),
        };
        let column_b_id = table
            .columns()
            .iter()
            .find(|column| column.read().name.original().eq_ignore_ascii_case("b"))
            .unwrap()
            .read().id;
        let t = match catalog.table_in("test", "t").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table,
            _ => panic!("t is not a KV table"),
        };
        let t2 = match catalog.table_in("test", "t2").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table,
            _ => panic!("t2 is not a KV table"),
        };
        (
            table.table_id(),
            column_b_id,
            catalog.table_statistics_in(&shared.stats_handle(), table.table_id()).unwrap().clone(),
            t.table_id(),
            catalog.table_statistics_in(&shared.stats_handle(), t.table_id()).unwrap().clone(),
            t2.table_id(),
            catalog.table_statistics_in(&shared.stats_handle(), t2.table_id()).unwrap().clone(),
        )
    };

    let query_tp = "EXPLAIN FORMAT = BRIEF SELECT * FROM tp WHERE b = 10";
    let partial_tp = tp_original.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    partial_tp.delete_column(tp_b_id);
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), tp_id, &partial_tp);
    let plan = row_text(session.run(query_tp));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("stats:partial["),
        "missing partial marker: {plan_text}"
    );
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), tp_id, &tp_original);
    let plan = row_text(session.run(query_tp));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plan_text.contains("stats:partial["),
        "unexpected partial marker: {plan_text}"
    );

    let query_join = "EXPLAIN FORMAT = BRIEF SELECT * FROM t JOIN tp \
                      WHERE tp.a = 10 AND t.b = tp.c";
    let plan = row_text(session.run(query_join));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plan_text.contains("stats:partial["),
        "unexpected partial marker: {plan_text}"
    );

    let evicted_t = t_original.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    evict_all(&evicted_t);
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), t_id, &evicted_t);
    let plan = row_text(session.run(query_join));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("stats:partial["),
        "missing partial marker: {plan_text}"
    );
    assert!(
        plan_text.contains("allEvicted"),
        "missing evicted status: {plan_text}"
    );
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), t_id, &t_original);
    let plan = row_text(session.run(query_join));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plan_text.contains("stats:partial["),
        "unexpected partial marker: {plan_text}"
    );

    let query_partition_join = "EXPLAIN FORMAT = BRIEF SELECT * FROM t \
        JOIN tp PARTITION (p0) JOIN t2 WHERE t.a < 10 AND t.b = tp.c \
        AND t2.a > 10 AND t2.a = tp.c";
    let plan = row_text(session.run(query_partition_join));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    // With full statistics Go master builds two hash joins (gorun-master;
    // t2's integer handle counts as unique since 7778eaf1a6b).
    assert!(
        plan_text.starts_with("HashJoin") && !plan_text.contains("IndexHashJoin"),
        "Go plan shape missing: {plan_text}"
    );
    // Go's last case sees t and t2 both `allEvicted` (`stats:partial[a:
    // allEvicted]` on each in plan_stats_suite_out.json).
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), t_id, &evicted_t);
    let evicted_t2 = t2_original.copy_as(tidb_stats::CopyIntent::AllDataWritable);
    evict_all(&evicted_t2);
    session.publish_table_statistics_for_test(&shared.lock().unwrap(), t2_id, &evicted_t2);
    let plan = row_text(session.run(query_partition_join));
    let plan_text = plan
        .iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("IndexHashJoin"),
        "Go plan shape missing: {plan_text}"
    );
    assert!(
        plan_text.contains("stats:partial["),
        "missing partial marker: {plan_text}"
    );
    assert!(
        plan_text.contains("allEvicted"),
        "missing evicted status: {plan_text}"
    );
}

/// Go master `HandleColsToAppend` (f994e8da277) appends the clustered
/// common handle (b, c) to `ia(a)`, so its predicates become the range
/// `[1 1 11,1 1 19]`, estimated from the pruned `a = 1` prefix with the
/// handle credited (12d24af9894): 16.87 rows, no index-side filter, 9.00 for
/// the plan (Go master testkit).
#[test]
fn common_handle_predicates_range_the_appended_handle() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE appended_common_handle_estimate (
                a BIGINT NOT NULL,
                b BIGINT NOT NULL,
                c BIGINT NOT NULL,
                payload BIGINT,
                PRIMARY KEY (b, c),
                KEY ia(a)
            )",
        )
        .unwrap();
    let values = (1..=100)
        .map(|id| format!("(1, {}, {id}, {id})", id % 10))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO appended_common_handle_estimate VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE appended_common_handle_estimate")
        .unwrap();

    let explain = |session: &mut Session, predicate: &str| {
        row_text(session.run(&format!(
            "EXPLAIN SELECT payload FROM appended_common_handle_estimate USE INDEX (ia) WHERE {predicate}"
        )))
    };
    let scan = |rows: &[Vec<String>]| {
        rows.iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .unwrap_or_else(|| panic!("missing index scan: {rows:?}"))
            .clone()
    };

    let prefix = explain(&mut session, "a = 1");
    assert_eq!(scan(&prefix)[1], "100.00", "{prefix:?}");
    let with_handle = explain(&mut session, "a = 1 AND b = 1 AND c BETWEEN 11 AND 19");
    let with_handle_scan = scan(&with_handle);
    assert_eq!(with_handle_scan[1], "16.87", "{with_handle:?}");
    assert!(with_handle_scan[4].starts_with("range:[1 1 11,1 1 19],"), "{with_handle:?}");
    assert!(!with_handle.iter().any(|row| row[0].contains("Selection")), "{with_handle:?}");
    assert_eq!(with_handle[0][1], "9.00", "{with_handle:?}");
}

/// Go `TestDefaultStringMatchSelectivityZeroImprovesLikeEstimation`:
/// setting the default string-match selectivity to zero lets the analyzed
/// TopN estimate a selective infix LIKE more accurately.
#[test]
fn default_string_match_selectivity_zero_improves_like_estimates() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE default_string_match_estimate (a VARCHAR(64))")
        .unwrap();
    let values = (0..100)
        .map(|row| {
            if row < 5 {
                "('needle target')"
            } else {
                "('other value')"
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO default_string_match_estimate VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE default_string_match_estimate WITH 2 TOPN")
        .unwrap();

    let actual = row_text(
        session.run("SELECT COUNT(*) FROM default_string_match_estimate WHERE a LIKE '%needle%'"),
    );
    assert_eq!(actual, [["5"]]);

    let table_reader_estimate = |session: &mut Session| {
        let rows = row_text(
            session
                .run("EXPLAIN SELECT * FROM default_string_match_estimate WHERE a LIKE '%needle%'"),
        );
        rows.iter()
            .find(|row| row[0].contains("TableReader"))
            .unwrap_or_else(|| panic!("missing table reader for LIKE query: {rows:?}"))[1]
            .parse::<f64>()
            .unwrap()
    };

    session
        .run("SET @@tidb_default_string_match_selectivity = 0.8")
        .unwrap();
    let default_estimate = table_reader_estimate(&mut session);
    assert_eq!(default_estimate, 80.0);
    session
        .run("SET @@tidb_default_string_match_selectivity = 0")
        .unwrap();
    let topn_assisted_estimate = table_reader_estimate(&mut session);

    assert!(
        (topn_assisted_estimate - 5.0).abs() < (default_estimate - 5.0).abs(),
        "TopN-assisted LIKE estimate should be closer to 5 actual rows: \
         default={default_estimate}, topn={topn_assisted_estimate}"
    );
}

/// Go `TestDNFCondSelectivity` keeps these planner safety cases alongside the
/// numeric selectivity goldens: hidden-rowid predicates must plan, adding an
/// unanalyzed timestamp column must terminate DNF estimation, and mixed
/// BLOB/DECIMAL/TIMESTAMP NOT-BETWEEN ranges must survive EXPLAIN.
#[test]
fn dnf_selectivity_safety_cases_match_go_smoke_coverage() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE dnf_safety (a INT, b INT, c INT, d INT, INDEX idx(a,b,c,d))")
        .unwrap();

    // Go issue 19981: the hidden row id can appear in both OR arms.
    session
        .run("SELECT * FROM dnf_safety WHERE _tidb_rowid IS NULL OR _tidb_rowid > 7")
        .unwrap();

    // Go issue 22134: stats are not available for this new column yet. The
    // disjunction must use the missing-statistics guard instead of recursing.
    session
        .run("ALTER TABLE dnf_safety ADD COLUMN n TIMESTAMP")
        .unwrap();
    session
        .run("SELECT * FROM dnf_safety WHERE n = '2000-01-01' OR n = '2000-01-02'")
        .unwrap();

    // Go issue 27294: range construction over these mixed types used to fail
    // while planning this NOT-BETWEEN DNF expression.
    session
        .run("CREATE TABLE dnf_range_safety (COL1 BLOB DEFAULT NULL, COL2 DECIMAL(37,4) DEFAULT NULL, COL3 TIMESTAMP NULL DEFAULT NULL, COL4 INT(11) DEFAULT NULL, UNIQUE KEY U_M_COL4(COL1(10),COL2), UNIQUE KEY U_M_COL5(COL3,COL2))")
        .unwrap();
    let explain = row_text(session.run(
        "EXPLAIN FORMAT = 'brief' SELECT * FROM dnf_range_safety \
         WHERE col1 IS NOT NULL OR \
         col2 NOT BETWEEN 454623814170074.2771 AND -975540642273402.9269 AND \
         col3 NOT BETWEEN '2039-1-19 10:14:57' AND '2002-3-27 14:40:23'",
    ));
    assert!(!explain.is_empty(), "the source Go smoke query must plan");
}

/// Go `TestBuiltinInEstWithoutStats`: the pseudo distribution for eight
/// equality points over a ten-row table must keep the one-row selection
/// floor, for either column, without inventing analyzed column statistics.
#[test]
fn builtin_in_estimate_without_stats_keeps_selection_floor() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE builtin_in_pseudo (a INT, b INT)")
        .unwrap();
    // Go's source test: `statstestutil.HandleNextDDLEventWithTxn(h)`.
    session.handle_ddl_events_for_test();
    session
        .run("INSERT INTO builtin_in_pseudo VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(8,8),(9,9),(10,10)")
        .unwrap();
    // Go's source test: `h.DumpStatsDeltaToKV(true)`, then `h.Update(is)`.
    session
        .run("FLUSH STATS_DELTA test.builtin_in_pseudo")
        .unwrap();
    session.update_stats_cache().unwrap();
    let shared = session.shared_catalog();
    let catalog = shared.lock().unwrap();
    let table_id = match catalog.table_in("test", "builtin_in_pseudo").unwrap() {
        tidb_infoschema::TableEntry::Kv(table) => table.table_id(),
        _ => panic!("builtin_in_pseudo is not a KV table"),
    };
    let statistics = catalog
        .table_statistics_in(&shared.stats_handle(), table_id)
        .expect("flushed stats_meta produces a cached statistics table");
    // Uninitialized: `GetStatsTable` plans from a pseudo copy, while the
    // cache object itself is not pseudo.
    assert!(!statistics.is_initialized());
    assert!(!statistics.hist_coll.pseudo);
    let existence = statistics.existence_map.as_ref().unwrap().read().unwrap();
    for id in [1, 2] {
        assert!(existence.has(id, false) && !existence.has_analyzed(id, false));
    }
    assert_eq!(existence.column_count(), 2);
    drop(existence);
    drop(catalog);

    for column in ["a", "b"] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN FORMAT = 'brief' SELECT * FROM builtin_in_pseudo WHERE {column} IN (1,2,3,4,5,6,7,8)"
        )));
        assert_eq!(rows.len(), 3, "{column}: {rows:?}");
        assert_eq!(rows[0][0], "TableReader", "{column}: {rows:?}");
        assert_eq!(rows[0][1], "1.00", "{column}: {rows:?}");
        assert_eq!(rows[1][0], "└─Selection", "{column}: {rows:?}");
        assert_eq!(rows[1][1], "1.00", "{column}: {rows:?}");
        assert_eq!(rows[2][0], "  └─TableFullScan", "{column}: {rows:?}");
        assert_eq!(rows[2][1], "10.00", "{column}: {rows:?}");
        assert_eq!(
            rows[2][4], "keep order:false, stats:pseudo",
            "{column}: {rows:?}"
        );
    }
}

/// Go `TestRangeStepOverflow`: after ANALYZE loads a DATETIME histogram whose
/// values are far below the query bounds, detaching the wide year range must
/// remain valid on both the stats-loading and steady-state execution paths.
#[test]
fn datetime_range_step_overflow_survives_stats_loading() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE datetime_range_overflow (col DATETIME)")
        .unwrap();
    session
        .run("INSERT INTO datetime_range_overflow VALUES ('3580-05-26 07:16:48'),('4055-03-06 22:27:16'),('4862-01-26 07:16:54')")
        .unwrap();
    session
        .run("ANALYZE TABLE datetime_range_overflow")
        .unwrap();

    let sql = "SELECT * FROM datetime_range_overflow \
               WHERE col BETWEEN '8499-1-23 2:14:38' AND '9961-7-23 18:35:26'";
    assert!(row_text(session.run(sql)).is_empty());
    assert!(row_text(session.run(sql)).is_empty());
}

/// An analyzed-table reference checked against Go master. The threshold
/// gates LIMIT adjustment; it does not force the selective index to win.
#[test]
fn analyzed_ordering_threshold_preserves_go_cost_choice() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ordering_threshold (a INT PRIMARY KEY, b INT, c INT, INDEX ib(b), INDEX ic(c))")
        .unwrap();
    let values = (1..=1000)
        .map(|row| format!("({row}, {row}, {})", (row * 337) % 1000))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO ordering_threshold VALUES {values}"))
        .unwrap();
    session
        .run("ANALYZE TABLE ordering_threshold WITH 8 BUCKETS, 0 TOPN")
        .unwrap();
    session
        .run("SET tidb_opt_ordering_index_selectivity_ratio = -1")
        .unwrap();

    let cases = [
        (
            "",
            vec![
                [
                    "TopN",
                    "1.00",
                    "root",
                    "",
                    "test.ordering_threshold.c, offset:0, count:1",
                ],
                ["└─TableReader", "1.00", "root", "", "data:TopN"],
                [
                    "  └─TopN",
                    "1.00",
                    "cop[tikv]",
                    "",
                    "test.ordering_threshold.c, offset:0, count:1",
                ],
                [
                    "    └─Selection",
                    "52.00",
                    "cop[tikv]",
                    "",
                    "ge(test.ordering_threshold.b, 950)",
                ],
                [
                    "      └─TableFullScan",
                    "1000.00",
                    "cop[tikv]",
                    "table:ordering_threshold",
                    "keep order:false",
                ],
            ],
        ),
        (
            "FORCE INDEX(ic)",
            vec![
                ["Limit", "1.00", "root", "", "offset:0, count:1"],
                ["└─IndexLookUp", "1.00", "root", "", ""],
                [
                    "  ├─IndexFullScan(Build)",
                    "19.23",
                    "cop[tikv]",
                    "table:ordering_threshold, index:ic(c)",
                    "keep order:true",
                ],
                [
                    "  └─Selection(Probe)",
                    "1.00",
                    "cop[tikv]",
                    "",
                    "ge(test.ordering_threshold.b, 950)",
                ],
                [
                    "    └─TableRowIDScan",
                    "19.23",
                    "cop[tikv]",
                    "table:ordering_threshold",
                    "keep order:false",
                ],
            ],
        ),
        (
            "FORCE INDEX(ib)",
            vec![
                [
                    "TopN",
                    "1.00",
                    "root",
                    "",
                    "test.ordering_threshold.c, offset:0, count:1",
                ],
                ["└─IndexLookUp", "1.00", "root", "", ""],
                [
                    "  ├─IndexRangeScan(Build)",
                    "52.00",
                    "cop[tikv]",
                    "table:ordering_threshold, index:ib(b)",
                    "range:[950,+inf], keep order:false",
                ],
                [
                    "  └─TopN(Probe)",
                    "1.00",
                    "cop[tikv]",
                    "",
                    "test.ordering_threshold.c, offset:0, count:1",
                ],
                [
                    "    └─TableRowIDScan",
                    "52.00",
                    "cop[tikv]",
                    "table:ordering_threshold",
                    "keep order:false",
                ],
            ],
        ),
    ];
    for threshold in ["0", "0.1"] {
        session
            .run(&format!(
                "SET tidb_opt_ordering_index_selectivity_threshold = {threshold}"
            ))
            .unwrap();
        for (hint, expected) in &cases {
            let actual = row_text(session.run(&format!(
                "EXPLAIN FORMAT='brief' SELECT * FROM ordering_threshold {hint} WHERE b >= 950 ORDER BY c LIMIT 1"
            )));
            assert_eq!(&actual, expected, "threshold={threshold}, hint={hint}");
        }
    }
}

/// Go master `cardinality.TestVirtualColumnIndexEstimation`'s `t3`: a
/// virtual column leading a composite index is estimated through another
/// index over it; a candidate whose recursive estimate fails
/// (`afterRecursiveIndexEstimation`) gives way to the next one.
#[test]
fn virtual_column_leading_an_index_is_estimated_through_the_next_candidate() {
    let mut session = Session::new();
    session.run("set @@session.tidb_analyze_version = 2").unwrap();
    session
        .run(
            "create table t3(txn_seq varchar(30) primary key, status varchar(2), flag varchar(1), batch_num varchar(20), \
             txn_suffix varchar(1) as (substr(txn_seq, 30, 1)) virtual, \
             index idx_suffix_first(txn_suffix, status, flag, batch_num), \
             index idx_suffix_second(txn_suffix, status, batch_num, flag))",
        )
        .unwrap();
    session
        .run(
            "insert into t3(txn_seq, status, flag, batch_num) \
             select concat(lpad(x.a, 29, '0'), mod(x.a, 10)), if(mod(x.a, 10) = 9, '00', '01'), '1', 'batch' \
             from (with recursive x as (select 1 as a union all select a + 1 from x where a < 500) select a from x) as x",
        )
        .unwrap();
    session.run("analyze table t3 all columns with 10 topn").unwrap();
    assert_eq!(
        row_text(session.run("select count(*) from t3 where txn_suffix = '9' and status = '00'")),
        [["50"]]
    );
    let index_scan_rows = |session: &mut Session, sql: &str| -> f64 {
        let rows = row_text(session.run(&format!("explain format='brief' {sql}")));
        let row = rows.iter().find(|row| row[0].contains("IndexRangeScan")).unwrap_or_else(|| panic!("{rows:?}"));
        row[1].parse().unwrap()
    };
    let ids: Vec<i64> = row_text(session.run(
        "select index_id from information_schema.tidb_indexes where table_name = 't3' and seq_in_index = 1 \
         and key_name in ('idx_suffix_first', 'idx_suffix_second') order by key_name",
    ))
    .into_iter()
    .map(|row| row[0].parse().unwrap())
    .collect();
    let (first, fallback) = (ids[0], ids[1]);
    let seen = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new((false, false)));
    {
        let recorded = std::sync::Arc::clone(&seen);
        let _guard = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/planner/cardinality/afterRecursiveIndexEstimation",
            move |args| {
                type Estimated =
                    (i64, Result<tidb_stats::RowEstimate, tidb_planner_cardinality::row_count_estimator::EstimationError>);
                let (index_id, result) = args.downcast_mut::<Estimated>().expect("the site's index id and estimate");
                let mut seen = recorded.lock().unwrap();
                if *index_id == first {
                    seen.0 = true;
                    *result = Err(tidb_planner_cardinality::row_count_estimator::EstimationError::Codec(
                        tidb_codec::CodecError::InvalidEncoding("injected recursive estimation error"),
                    ));
                } else if *index_id == fallback {
                    seen.1 = seen.0 && result.is_ok();
                }
            },
        );
        let rows = index_scan_rows(&mut session, "select * from t3 use index(idx_suffix_second) where txn_suffix = '9' and status = '00'");
        assert_eq!(*seen.lock().unwrap(), (true, true));
        assert!((rows - 50.0).abs() < 0.01, "{rows}");
    }
    let rows = index_scan_rows(&mut session, "select * from t3 use index(idx_suffix_first) where txn_suffix = '9' and status = '00'");
    assert!((rows - 50.0).abs() < 0.01, "{rows}");
}

/// Go cardinality.TestVirtualColumnIndexEstimation: a missing virtual-column
/// histogram must not remove the most selective dimension from the estimate.
#[test]
fn virtual_column_index_estimation_preserves_the_selective_suffix() {
    let mut session = Session::new();
    session.run("SET tidb_analyze_version = 2").unwrap();
    session.run("CREATE TABLE virtual_estimate(a INT, b INT, c INT, d INT AS (c + 1) VIRTUAL, INDEX iabd(a,b,d))").unwrap();
    let values = (1..=500)
        .map(|n| format!("({},{},{n})", n % 5, n % 5))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO virtual_estimate(a,b,c) VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE virtual_estimate WITH 8 BUCKETS, 0 TOPN")
        .unwrap();
    // Go keeps no histogram for the virtual column, and the composite index
    // over it has its own (testkit probe: a, b, c and iabd).
    let histograms =
        row_text(session.run("SHOW STATS_HISTOGRAMS WHERE table_name = 'virtual_estimate'"));
    assert!(
        histograms
            .iter()
            .all(|row| !(row[3] == "d" && row[4] == "0")),
        "Go never publishes a virtual-column histogram: {histograms:?}"
    );
    assert!(
        histograms
            .iter()
            .any(|row| row[3] == "iabd" && row[4] == "1"),
        "the composite index must retain statistics: {histograms:?}"
    );
    session
        .run("CREATE TABLE ordinary_estimate(a INT, b INT, c INT, d INT, INDEX iabd(a,b,d))")
        .unwrap();
    session
        .run("INSERT INTO ordinary_estimate SELECT a,b,c,d FROM virtual_estimate")
        .unwrap();
    session
        .run("ANALYZE TABLE ordinary_estimate COLUMNS a,b WITH 8 BUCKETS, 0 TOPN")
        .unwrap();
    for (table, virtual_column) in [("virtual_estimate", true), ("ordinary_estimate", false)] {
        let predicate = "a = 1 AND b = 1 AND d > 447";
        let count = row_text(session.run(&format!(
            "SELECT COUNT(*) FROM {table} USE INDEX(iabd) WHERE {predicate}"
        )));
        assert_eq!(count, vec![vec!["10".to_owned()]]);
        let rows = row_text(session.run(&format!(
            "EXPLAIN SELECT * FROM {table} USE INDEX(iabd) WHERE {predicate}"
        )));
        let estimate = rows[0][1].parse::<f64>().unwrap();
        if virtual_column {
            assert!(estimate < 25.0, "{table}: {rows:?}");
        } else {
            assert!(estimate > 10.0, "{table}: {rows:?}");
        }
    }
}

/// Small Web3Bench aggregates, pinned to Go master's live plans
/// (fdfadb96b2, unistore): COUNT(DISTINCT) stays a SINGLE-phase root
/// HashAgg over a plain IndexFullScan -- with
/// `tidb_opt_distinct_agg_push_down` OFF, `applyLogicalAggregationHint`
/// only prefers a root-task plan and `NewPartialAggregate` never splits a
/// DISTINCT aggregation. The UNION-derived COUNT is a root HashAgg over
/// the Union of two cop Projections. The tiny covering-index COUNT keeps
/// the two-phase shape: root StreamAgg over TableReader over cop
/// StreamAgg over IndexRangeScan.
#[test]
fn web3bench_small_aggregates_follow_go_cost_boundary() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE web3_agg (id BIGINT PRIMARY KEY, from_address VARCHAR(32), value BIGINT,
             KEY idx_from (from_address))",
        )
        .unwrap();
    session
        .run(
            "INSERT INTO web3_agg VALUES
             (1, 'a1', 10), (2, 'a2', 20), (3, 'a1', 30), (4, 'a3', 40)",
        )
        .unwrap();

    // Shape 1 -- COUNT(DISTINCT): the whole aggregation stays at root. Go's
    // own plan (captured live): `HashAgg_7 | 1.00 | root |
    // funcs:count(distinct ...)` over `IndexReader_17 | index:IndexFullScan_16`
    // over the plain index full scan.
    // Brief format compares this cost-boundary choice without coupling it to
    // IDs allocated for other candidates that the optimizer also considered.
    let distinct = row_text(
        session.run("EXPLAIN FORMAT = 'brief' SELECT COUNT(DISTINCT from_address) FROM web3_agg"),
    );
    assert_eq!(
        distinct.iter().map(|row| row.join("|")).collect::<Vec<_>>(),
        vec![
            "HashAgg|1.00|root||funcs:count(distinct test.web3_agg.from_address)->Column#5",
            "└─IndexReader|10000.00|root||index:IndexFullScan",
            "  └─IndexFullScan|10000.00|cop[tikv]|table:web3_agg, index:idx_from(from_address)|keep order:false, stats:pseudo",
        ]
    );

    // Shape 2 -- COUNT over a UNION ALL source: a root HashAgg over the
    // Union of two cop Projections (Go's live capture; the pin that
    // expected a StreamAgg predated the projection-retaining Union shape).
    let union = row_text(session.run(
        "EXPLAIN SELECT COUNT(*) FROM
         (SELECT from_address FROM web3_agg WHERE id <= 2
          UNION ALL
          SELECT from_address FROM web3_agg WHERE id >= 3) AS temp",
    ));
    assert!(
        union
            .iter()
            .any(|row| row[0].contains("HashAgg") && row[2] == "root"),
        "the UNION-derived COUNT keeps its root aggregation: {union:?}"
    );
    assert!(
        union
            .iter()
            .any(|row| row[0].contains("Union") && row[2] == "root"),
        "the derived source stays a Union: {union:?}"
    );

    // Shape 3 -- ANALYZE then a tiny covering-index COUNT: the two-phase
    // shape with a cop partial `count(1)`.
    session.run("ANALYZE TABLE web3_agg").unwrap();
    let indexed_count =
        row_text(session.run("EXPLAIN SELECT COUNT(*) FROM web3_agg WHERE from_address = 'a1'"));
    assert!(
        indexed_count.iter().any(|row| {
            row[2] == "root"
                && row[0]
                    .trim_start_matches('└')
                    .trim_start_matches(' ')
                    .starts_with("StreamAgg")
        }),
        "tiny covering-index COUNT should use Go's StreamAgg root: {indexed_count:?}"
    );
}

/// A pushed `WHERE` keeps its `Selection` BETWEEN the partial aggregate and
/// the scan, all three in the same coprocessor task.
///
/// Captured from Go master (`fdfadb96b2`, unistore): the two-phase HASH
/// aggregate wins the cost comparison for this ungrouped count over an
/// unordered pseudo scan --
///
/// ```text
/// HashAgg_13 1.00 root funcs:count(Column#6)->Column#5
/// └─TableReader_14 1.00 root data:HashAgg_6
///   └─HashAgg_6 1.00 cop[tikv] funcs:count(1)->Column#6
///     └─Selection_12 3333.33 cop[tikv] gt(test.t.a, 10)
///       └─TableFullScan_11 10000.00 cop[tikv] table:t keep order:false, stats:pseudo
/// ```
///
/// (Older recordings show a StreamAgg in these slots; the current cost
/// model's division of the cop hash work by the final concurrency made
/// hash cheaper.) The partial aggregate goes to the top of the COP TASK,
/// not directly onto the scan. The constant is the refined one for the
/// reason [`crate::tests_compare_refinement`] states: Go runs `refineArgs`
/// before it builds the comparison at all, so `int_col > '10ab'` is
/// `gt(..., 10)` everywhere -- in the plan text, and in what the scan is
/// asked to evaluate.
#[test]
fn a_pushed_where_keeps_its_cop_selection_under_the_partial_aggregate() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,1),(3,2),(10,4)")
        .unwrap();
    let plan = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(sql))
            .into_iter()
            .map(|row| row.join("|"))
            .collect()
    };
    assert_eq!(
        plan(
            &mut session,
            "EXPLAIN SELECT count(*) FROM t WHERE a > '10ab'"
        ),
        [
            "HashAgg_13|1.00|root||funcs:count(Column#6)->Column#5",
            "└─TableReader_14|1.00|root||data:HashAgg_6",
            "  └─HashAgg_6|1.00|cop[tikv]||funcs:count(1)->Column#6",
            "    └─Selection_12|3333.33|cop[tikv]||gt(test.t.a, 10)",
            "      └─TableFullScan_11|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo",
        ]
    );
    // The answer the refined plan gives is the answer the string gave.
    assert_eq!(
        row_text(session.run("SELECT count(*) FROM t WHERE a > '10ab'")),
        [["0"]]
    );
    assert_eq!(
        row_text(session.run("SELECT count(*) FROM t WHERE a > 1")),
        [["3"]]
    );
}

/// `EXPLAIN ANALYZE <select>` really executes the query, and reports the
/// REAL number of rows each operator produced -- not an estimate.
///
/// Captured against `testkit.CreateMockStore`: real TiDB's
/// `actRows` column for `explain analyze select * from t where v > 2`
/// (table rows `(1,1),(2,2),(3,3),(4,10)`) is `4` for the
/// `TableFullScan` (it reads every row), `2` for the `Selection` (only
/// `v=3` and `v=10` pass `v > 2`), and `2` again for the `TableReader`
/// root (a pass-through). All three rows are printed here, with the same
/// three counts: the reader boundary is recorded now, so the pass-through
/// row exists and carries its child's real count.
#[test]
fn explain_analyze_select() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,10)")
        .unwrap();

    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t WHERE v > 2"));
    // Columns: id, estRows, actRows, task, access object, execution
    // info, operator info, memory, disk.
    assert_eq!(rows.len(), 3);
    assert!(rows[0][0].starts_with("TableReader_"), "{rows:?}");
    assert_eq!(rows[0][2], "2", "{rows:?}"); // the pass-through reader's own count.
    assert!(rows[1][0].starts_with("└─Selection_"), "{rows:?}");
    assert_eq!(rows[1][2], "2"); // actRows: real, not the 3333.33 estimate.
    assert!(rows[2][0].starts_with("  └─TableFullScan_"), "{rows:?}");
    assert_eq!(rows[2][2], "4");
    assert_eq!(rows[0][3], "root");
    assert_eq!(rows[1][3], "cop[tikv]");
    assert_eq!(rows[2][3], "cop[tikv]");
    // Go exec.Next counts the final empty call as well as the result batch.
    assert!(rows[0][5].starts_with("time:"), "{rows:?}");
    assert!(rows[0][5].contains("loops:2"), "{rows:?}");
    // The coprocessor rows never spill: Go prints no disk usage for them.
    assert_eq!(rows[1][8], "N/A");
    assert_eq!(rows[2][8], "N/A");

    session.run("SET tidb_init_chunk_size = 32").unwrap();
    session.run("SET tidb_max_chunk_size = 32").unwrap();
    let values = (5..=65)
        .map(|id| format!("({id},{id})"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    for _ in 0..2 {
        let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t"));
        assert_eq!(rows[0][2], "65");
        assert!(rows[0][5].contains("loops:4"), "{rows:?}");
    }
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t WHERE v > 100"));
    assert_eq!(rows[0][2], "0");
    assert!(rows[0][5].contains("loops:1"), "{rows:?}");
}

/// The executors' own runtime stats Go registers from `Close`, rendered after
/// their basic stats: a projection's `Concurrency:OFF`
/// (`RuntimeStatsWithConcurrencyInfo`), a hash join v2's
/// `build_hash_table:{concurrency:5, time:.., fetch:.., max_partition:..,
/// total_partition:.., max_build:.., total_build:..}, probe:{concurrency:5,
/// time:.., fetch_and_wait:.., max_worker_time:.., total_worker_time:..,
/// max_probe:.., total_probe:..}`, an index join's `inner:{total:..,
/// concurrency:5, task:1, construct:.., fetch:.., build:..}, probe:..` and a
/// parallel hash aggregation's `partial_worker:{wall_time:.., concurrency:5,
/// task_num:.., ...}, final_worker:{...}` (the Go oracle's `EXPLAIN ANALYZE`
/// of the same statements).
#[test]
fn explain_analyze_registers_executor_runtime_stats() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT PRIMARY KEY, b INT, c INT, KEY ib(b))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (a INT PRIMARY KEY, b INT, c INT, KEY ib(b))")
        .unwrap();
    for table in ["t1", "t2"] {
        session
            .run(&format!(
                "INSERT INTO {table} VALUES (1,1,1),(2,2,2),(3,3,1),(4,4,2),(5,5,1)"
            ))
            .unwrap();
    }
    let find = |rows: &[Vec<String>], prefix: &str| -> String {
        rows.iter()
            .find(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).starts_with(prefix))
            .unwrap_or_else(|| panic!("no {prefix} row in {rows:?}"))[5]
            .clone()
    };

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE SELECT /*+ hash_join(t1, t2) */ t1.a, t2.b + 1 FROM t1, t2 WHERE t1.a = t2.a",
    ));
    let join = find(&rows, "HashJoin_");
    assert!(join.contains(", build_hash_table:{concurrency:5, time:"), "{join}");
    assert!(join.contains(", total_build:"), "{join}");
    assert!(join.contains("}, probe:{concurrency:5, time:"), "{join}");
    assert!(join.contains(", max_worker_time:"), "{join}");
    // Without statistics the estimate is a full chunk, so Go runs the
    // projection workers (`Concurrency:5`; `Concurrency:OFF` below a chunk).
    let projection = find(&rows, "Projection_");
    assert!(projection.ends_with(", Concurrency:5"), "{projection}");

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE SELECT /*+ inl_join(t1) */ * FROM t1, t2 WHERE t1.b = t2.b",
    ));
    let join = find(&rows, "IndexJoin_");
    assert!(join.contains(", inner:{total:"), "{join}");
    assert!(join.contains(", concurrency:5, task:1, construct:"), "{join}");
    assert!(join.contains("}, probe:"), "{join}");

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE SELECT /*+ hash_agg() */ c, COUNT(*) FROM t1 GROUP BY c",
    ));
    let agg = find(&rows, "HashAgg_");
    assert!(agg.contains(", partial_worker:{wall_time:"), "{agg}");
    assert!(agg.contains(", concurrency:5, task_num:"), "{agg}");
    assert!(agg.contains("}, final_worker:{wall_time:"), "{agg}");
}

/// Go `getRuntimeInfoStr`'s memory and disk cells: the operator's own tracker
/// (`StmtCtx.MemTracker.SearchTrackerWithoutLock(p.ID())`) formatted by
/// `FormatBytes`, `N/A` without one. Go's `EXPLAIN ANALYZE` of a sorted read
/// prints `Sort_4 ... 3.67 KB 0 Bytes`, its projection a byte count and no
/// disk, and the pushed scan `N/A N/A`.
#[test]
fn explain_analyze_reports_operator_memory_and_disk() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, v INT, d VARCHAR(10))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1,'b'),(2,2,'a'),(3,3,'c')")
        .unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT v + 1 FROM t ORDER BY d"));
    let row = |prefix: &str| {
        rows.iter()
            .find(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).starts_with(prefix))
            .unwrap_or_else(|| panic!("no {prefix} row in {rows:?}"))
            .clone()
    };
    let bytes = |cell: &str| cell.ends_with(" Bytes") || cell.ends_with(" KB");
    let sort = row("Sort_");
    assert!(bytes(&sort[7]), "{sort:?}");
    assert_eq!(sort[8], "0 Bytes", "{sort:?}");
    let projection = row("Projection_");
    assert!(bytes(&projection[7]), "{projection:?}");
    assert_eq!(projection[8], "N/A", "{projection:?}");
    let scan = row("TableFullScan_");
    assert_eq!((scan[7].as_str(), scan[8].as_str()), ("N/A", "N/A"), "{scan:?}");
}

/// Go `Explain.RenderResult` under the memory debug mode, captured from TiDB:
/// `Sort` prints `1.22 KB(Total: 1.22 KB)`, the other rows as ever, and the
/// JSON root has `totalMemoryConsumed`.
#[test]
fn explain_analyze_in_memory_debug_mode_prints_the_session_total() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (id INT PRIMARY KEY, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1,3),(2,2),(3,1)").unwrap();
    let analyze = "EXPLAIN ANALYZE SELECT * FROM t ORDER BY b";
    let json = "EXPLAIN ANALYZE FORMAT = 'tidb_json' SELECT * FROM t ORDER BY b";
    let totals = |session: &mut Session| {
        let rows = row_text(session.run(analyze));
        let json = row_text(session.run(json)).remove(0).remove(0);
        (rows.iter().map(|row| row[7].contains("(Total: ")).collect::<Vec<_>>(), json.matches("\"totalMemoryConsumed\": \"").count())
    };
    let run = |session: &mut Session, sql: &str| drop(session.run(sql).unwrap());
    assert_eq!(totals(&mut session), (vec![false; 3], 0));
    run(&mut session, "SET tidb_memory_debug_mode_min_heap_inuse = -1");
    assert_eq!(totals(&mut session), (vec![false; 3], 0), "both settings are needed");
    run(&mut session, "SET tidb_memory_debug_mode_alarm_ratio = 1");
    assert_eq!(totals(&mut session), (vec![true, false, false], 1));
}

/// Go `copIterator.memTracker`: the TableReader's tracker (the request's
/// `MemTracker`) holds each coprocessor response's `MemSize` while it is
/// queued, beside the select result's chunk. Go's `EXPLAIN ANALYZE` of a
/// 3-row `t(a INT)` read prints `TableReader_5 ... 246 Bytes` or `245 Bytes`
/// (gorun; the response's execution-detail durations are varints), where
/// the select result's chunk alone is under 100. A request that takes a
/// millisecond or more has 4 to 11 bytes more of them than a faster one.
#[test]
fn a_table_reader_charges_its_queued_coprocessor_responses() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3)").unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t"));
    let reader = rows
        .iter()
        .find(|row| row[0].starts_with("TableReader_"))
        .unwrap_or_else(|| panic!("no TableReader in {rows:?}"));
    let bytes: i64 = reader[7]
        .strip_suffix(" Bytes")
        .and_then(|bytes| bytes.parse().ok())
        .unwrap_or_else(|| panic!("{reader:?}"));
    assert!((240..=262).contains(&bytes), "{reader:?}");
}

/// Go `(*PhysicalTopN).ToPB`: the TopN a reader carries is an executor of its
/// DAG, so the coprocessor reports `TopN_16`'s `tikv_task` and returns only
/// the TopN's rows to the reader. Go testkit, 8 rows: `TableReader_17` 2 rows
/// holding 320 Bytes and the root `TopN_7` 1.38 KB for `LIMIT 2` (349 Bytes
/// and 1.39 KB for `DESC LIMIT 3`; 280 Bytes and 776 Bytes reading `a`): Go's
/// `topNChunkHeap` holds its child chunks and `RowPtrSize` per row, comparing
/// their cells in place. The reader's bytes include the response's varint
/// execution-detail durations.
#[test]
fn a_reader_topn_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b VARCHAR(20), c INT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,'aaaa',5),(2,'bbbb',3),(3,'cccc',9),(4,'dddd',1),(5,'eeee',7),(6,'ffff',2),(7,'gggg',8),(8,'hhhh',4)")
        .unwrap();
    for (query, rows, reader_bytes, root_memory) in [
        ("SELECT * FROM t ORDER BY c LIMIT 2", "2", 320, "1.38 KB"),
        ("SELECT * FROM t ORDER BY c DESC LIMIT 3", "3", 349, "1.39 KB"),
        ("SELECT a FROM t ORDER BY c LIMIT 2", "2", 280, "776 Bytes"),
    ] {
        let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
        let row = |prefix: &str| {
            explained
                .iter()
                .find(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix} row in {explained:?}"))
                .clone()
        };
        let root = &explained[0];
        assert_eq!((root[2].as_str(), root[7].as_str()), (rows, root_memory), "{query}: {root:?}");
        let reader = row("TableReader_");
        assert_eq!(reader[2], rows, "{query}: {reader:?}");
        let bytes: i64 = reader[7]
            .strip_suffix(" Bytes")
            .and_then(|bytes| bytes.parse().ok())
            .unwrap_or_else(|| panic!("{query}: {reader:?}"));
        assert!((reader_bytes - 6..=reader_bytes + 6).contains(&bytes), "{query}: {reader:?}");
        let cop_topn = explained
            .iter()
            .find(|row| row[3] == "cop[tikv]" && row[0].contains("TopN_"))
            .unwrap_or_else(|| panic!("{query}: no cop TopN in {explained:?}"));
        assert_eq!(cop_topn[2], "8", "{query}: {cop_topn:?}");
        assert!(cop_topn[5].starts_with("tikv_task:{"), "{query}: {cop_topn:?}");
    }
}

/// Go `buildIndexLookUpReader`: an index-side TopN (`TopN_18(Build)`) is an
/// executor of the index request's DAG, so the lookup reads only the TopN's
/// handles. Go testkit, 8 rows over `k(b, c)`: `IndexLookUp_19` and the
/// `TableRowIDScan_17(Probe)` read 2 rows for `LIMIT 2` (3 for `DESC LIMIT
/// 3`), where reading every matching handle would make them 8.
#[test]
fn an_index_lookup_topn_runs_on_the_index_side_as_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT, b INT, c INT, d INT, KEY k (b, c))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1,5,0),(2,2,3,0),(3,1,9,0),(4,2,1,0),(5,1,7,0),(6,2,2,0),(7,1,8,0),(8,2,4,0)")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t USE INDEX (k) WHERE b > 0 ORDER BY c LIMIT 2")),
        vec![
            vec!["4".to_owned(), "2".to_owned(), "1".to_owned(), "0".to_owned()],
            vec!["6".to_owned(), "2".to_owned(), "2".to_owned(), "0".to_owned()],
        ]
    );
    for (query, rows) in [
        ("SELECT * FROM t USE INDEX (k) WHERE b > 0 ORDER BY c LIMIT 2", "2"),
        ("SELECT * FROM t USE INDEX (k) WHERE b > 0 ORDER BY c DESC LIMIT 3", "3"),
    ] {
        let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
        let row = |prefix: &str| {
            explained
                .iter()
                .find(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).starts_with(prefix))
                .unwrap_or_else(|| panic!("no {prefix} row in {explained:?}"))
                .clone()
        };
        assert_eq!(row("IndexLookUp_")[2], rows, "{query}: {explained:?}");
        assert_eq!(row("TableRowIDScan_")[2], rows, "{query}: {explained:?}");
        let topn = row("TopN_18(Build)");
        assert_eq!(topn[3], "cop[tikv]", "{query}: {topn:?}");
        assert!(topn[5].contains("cop_task"), "{query}: {topn:?}");
    }
}

/// Go `selExec` filters through `expression.VectorizedFilter`: each pushed
/// condition runs over the chunk's rows the earlier ones kept, so the first
/// error is the earliest condition's over the whole chunk, not the first
/// failing condition of the first row. Go testkit, rows `(0, 2), (1, 1)`:
/// the plus condition overflows on the second row before the multiply
/// condition overflows on the first, and the plus error is the answer.
#[test]
fn a_pushed_selection_evaluates_condition_by_condition_as_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (0, 2), (1, 1)").unwrap();
    let error = session
        .run("SELECT * FROM t WHERE a + 9223372036854775807 > 0 AND b * 9223372036854775807 > 0")
        .expect_err("both conditions overflow");
    let error = error.to_mysql_error();
    assert_eq!(error.code, 1690, "{error:?}");
    assert!(error.message.contains("+ 9223372036854775807"), "{error:?}");
}

/// Go `buildApply` / `buildCTE`: an Apply whose inner side holds a CTE that
/// `SafeClone` accepts runs on its workers, which share the statement's CTE
/// producer (`CTEStorageMap`); a recursive CTE's `PhysicalCTETable` refuses
/// cloning with a nil `%T`. A CTE correlated to the outer row runs on the
/// workers too: they read the shared producer built from the original plan,
/// whose correlated cells no worker binds, and answer every row NULL. Rows
/// and warning from gorun.
#[test]
fn a_parallel_apply_shares_its_inner_cte_producer() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12)")
        .unwrap();
    session.run("SET tidb_enable_parallel_apply = 1").unwrap();
    let shared = "SELECT a, (WITH c AS (SELECT t2.a FROM t t2 WHERE t2.a <= 3) SELECT SUM(x.a) FROM c x JOIN c y ON x.a = y.a WHERE x.a < t.a) s FROM t ORDER BY a";
    let expected: Vec<Vec<String>> = [
        ("1", "NULL"), ("2", "1"), ("3", "3"), ("4", "6"), ("5", "6"), ("6", "6"),
        ("7", "6"), ("8", "6"), ("9", "6"), ("10", "6"), ("11", "6"), ("12", "6"),
    ]
    .iter()
    .map(|(a, s)| vec![(*a).to_owned(), (*s).to_owned()])
    .collect();
    assert_eq!(row_text(session.run(shared)), expected);
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {shared}")));
    let apply = rows
        .iter()
        .find(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).starts_with("Apply_"))
        .unwrap_or_else(|| panic!("no Apply in {rows:?}"));
    assert!(apply[5].contains("Concurrency:5"), "{apply:?}");

    // A CTE correlated to the outer row runs on the workers too, over the
    // shared producer no worker binds: gorun answers NULL on every row.
    let correlated = "SELECT a, (WITH c AS (SELECT t2.a FROM t t2 WHERE t2.a <= t.a) SELECT SUM(x.a) FROM c x JOIN c y ON x.a = y.a) s FROM t ORDER BY a";
    let sums: Vec<String> = row_text(session.run(correlated)).into_iter().map(|row| row[1].clone()).collect();
    assert_eq!(sums, vec!["NULL"; 12]);

    let recursive = "SELECT a, (WITH RECURSIVE c(n) AS (SELECT t2.a FROM t t2 WHERE t2.a = t.a UNION ALL SELECT n + 1 FROM c WHERE n < t.a + 2) SELECT SUM(n) FROM c) s FROM t ORDER BY a";
    session.run(recursive).unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1105".to_owned(),
            "Some apply operators can not be executed in parallel: <nil> doesn't support cloning".to_owned(),
        ]]
    );
}

/// `EXPLAIN ANALYZE <insert>` really inserts -- captured: real TiDB's
/// `EXPLAIN ANALYZE INSERT` leaves the row in the table afterward, the
/// inverse of `EXPLAIN INSERT`, which inserts nothing (see the
/// `explain_insert_never_executes` test below). The `Insert_1` row's
/// `actRows` is `0` (captured), since the insert executor's own
/// row-producing interface yields no rows -- the write is a side
/// effect, not this operator's output.
#[test]
fn explain_analyze_insert_executes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();

    let rows = row_text(session.run("EXPLAIN ANALYZE INSERT INTO t VALUES (1, 5)"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "Insert_1");
    assert_eq!(rows[0][2], "0");

    // The inverse of the EXPLAIN test: the row is really there now.
    assert_eq!(
        row_text(session.run("SELECT * FROM t")),
        vec![vec!["1".to_owned(), "5".to_owned()]]
    );
}

/// `EXPLAIN ANALYZE <update>` really updates -- captured against
/// `testkit.CreateMockStore`: `explain analyze update t set b = 111
/// where c = 200` on a 4-row table leaves `Update_4`'s own `actRows` at
/// `0` (a write is a side effect, same as `Insert_1`), with a
/// root `TableReader` over a coprocessor `Selection` (`actRows` `1`, the real
/// number of `WHERE`-matching rows) and `TableFullScan` (`actRows` `4`, the
/// real pre-write row count). The scan is the right read for THIS `WHERE`:
/// `c` is an ordinary column that neither pins a key nor bounds the handle,
/// so both engines read the table. The key and handle shapes are
/// `explain_update_and_delete_plan_without_writing` and
/// `tidb_session::tests_sysbench_access`.
#[test]
fn explain_analyze_update_executes() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,10,100),(2,20,200),(3,30,300),(4,40,400)")
        .unwrap();

    let rows = row_text(session.run("EXPLAIN ANALYZE UPDATE t SET b = 111 WHERE c = 200"));
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][0], "Update_4");
    assert_eq!(rows[0][2], "0");
    assert_eq!(rows[1][0], "└─TableReader_8");
    assert_eq!(rows[1][2], "1");
    assert_eq!(rows[2][0], "  └─Selection_7");
    assert_eq!(rows[2][2], "1");
    assert_eq!(rows[3][0], "    └─TableFullScan_6");
    assert_eq!(rows[3][2], "4");

    // The inverse of the plain-EXPLAIN test: the table really changed.
    assert_eq!(
        row_text(session.run("SELECT b FROM t WHERE a = 2")),
        vec![vec!["111".to_owned()]]
    );
}

/// `EXPLAIN ANALYZE <delete>` really deletes -- same real read-then-write
/// shape as [`explain_analyze_update_executes`], over `Delete_N`.
///
/// Its `WHERE` pins the PRIMARY KEY, so unlike the `UPDATE` above (whose
/// `WHERE c = 200` names no handle and still reads all four rows) the read is
/// a `Point_Get` that reads the ONE record under handle 2. The corpus for
/// that narrowing is `tidb_session::tests_sysbench_access`; what this test
/// adds is that the row it read is still the row it deleted.
#[test]
fn explain_analyze_delete_executes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,10),(2,20),(3,30)")
        .unwrap();

    let rows = row_text(session.run("EXPLAIN ANALYZE DELETE FROM t WHERE a = 2"));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "Delete_2");
    assert_eq!(rows[0][2], "0");
    assert_eq!(rows[1][0], "└─Point_Get_1");
    assert_eq!(rows[1][2], "1");

    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        vec![vec!["1".to_owned()], vec!["3".to_owned()]]
    );
}

/// Go `UpdateExec` / `DeleteExec` (`pkg/executor/update.go`, `delete.go`):
/// the `Update_N` / `Delete_N` row carries the write executor's own basic
/// stats (its one `Next` drains the child and writes every row) and the peak
/// of its `memTracker`, labelled by its plan ID. That tracker holds one child
/// chunk at a time (`newDMLChildChunk`, renewed per chunk) and, for UPDATE,
/// `updatedRowKeys`' growth; the point readers below it hold no tracker.
///
/// Every memory figure is `./gorun` on this branch over the same rows
/// (`tidb_max_chunk_size=32` for the 40-key statements, so the batch point
/// read is two chunks):
///
/// ```text
/// update t set b=b+1 where a=1          Update_3 ... loops:1 ... 258 Bytes  Point_Get_1 N/A
/// delete from t where a in (2,3)        Delete_2 ... loops:1 ... 274 Bytes
/// delete from t where b > 100           Delete_3 ... loops:1 ... 0 Bytes
/// update t set b=b+1 where a in (1..40) Update_3 ... loops:1 ... 1.43 KB
/// delete from t where a in (1..40)      Delete_2 ... loops:1 ... 760 Bytes
/// -- c (a VARCHAR(10) PRIMARY KEY CLUSTERED, b INT): a common handle also
/// -- charges its own ExtraMemSize when it first enters updatedRowKeys
/// update c set b=b+1 where a='x'        Update_3 ... loops:1 ... 284 Bytes
/// update c set b=b+1 where a in ('x','y') Update_3 ... loops:1 ... 326 Bytes
/// ```
///
/// A multi-table write reports the same basic stats; its memory is not yet
/// Go's (see the register's E03).
#[test]
fn explain_analyze_dml_roots_report_their_executor_stats_and_memory_like_go() {
    // NextGen commits an autocommit write pessimistically by default, and its
    // lock time is one more loop.
    let _optimistic = crate::testkit::update_global_config(|config| config.pessimistic_txn.pessimistic_auto_commit.0 = false);
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,1),(2,2),(3,3)").unwrap();
    let root = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(sql));
        let info = &rows[0][5];
        assert!(
            info.starts_with("time:") && info.contains(", open:") && info.contains(", loops:1,"),
            "{sql}: {info}"
        );
        (rows[0][0].clone(), rows[0][7].clone(), rows[1][7].clone())
    };
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE UPDATE t SET b=b+1 WHERE a=1"),
        ("Update_3".to_owned(), "258 Bytes".to_owned(), "N/A".to_owned())
    );
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE DELETE FROM t WHERE a IN (2,3)"),
        ("Delete_2".to_owned(), "274 Bytes".to_owned(), "N/A".to_owned())
    );
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE DELETE FROM t WHERE b > 100").1,
        "0 Bytes"
    );

    session.run("DELETE FROM t").unwrap();
    let values: Vec<String> = (1..=40).map(|i| format!("({i},{i})")).collect();
    session
        .run(&format!("INSERT INTO t VALUES {}", values.join(",")))
        .unwrap();
    session.run("SET tidb_max_chunk_size = 32").unwrap();
    let keys: Vec<String> = (1..=40).map(|i| i.to_string()).collect();
    let keys = keys.join(",");
    assert_eq!(
        root(&mut session, &format!("EXPLAIN ANALYZE UPDATE t SET b=b+1 WHERE a IN ({keys})")).1,
        "1.43 KB"
    );
    assert_eq!(
        root(&mut session, &format!("EXPLAIN ANALYZE DELETE FROM t WHERE a IN ({keys})")).1,
        "760 Bytes"
    );
    assert!(row_text(session.run("SELECT * FROM t")).is_empty());

    session.run("SET tidb_max_chunk_size = DEFAULT").unwrap();
    session
        .run("CREATE TABLE c (a VARCHAR(10) PRIMARY KEY CLUSTERED, b INT)")
        .unwrap();
    session.run("INSERT INTO c VALUES ('x',1),('y',2)").unwrap();
    // Go's one-row child chunk takes an integer column the session's chunk
    // allocator kept from the 32-row statements above (`poolColumnAllocator.
    // NewSizeColumn`): a Go testkit run of this whole sequence reports 535
    // Bytes (284 Bytes only in a session without those statements), and 569
    // Bytes for the next.
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE UPDATE c SET b=b+1 WHERE a='x'").1,
        "535 Bytes"
    );
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE UPDATE c SET b=b+1 WHERE a IN ('x','y')").1,
        "569 Bytes"
    );
    // The same Go run: `Update_6` 1.03 KB, `Delete_6` 1.84 KB.
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE UPDATE c x JOIN c y ON x.a = y.a SET x.b = x.b + 1").1,
        "1.03 KB"
    );
    assert_eq!(
        root(&mut session, "EXPLAIN ANALYZE DELETE x FROM c x JOIN c y ON x.a = y.a WHERE x.a = 'x'").1,
        "1.84 KB"
    );
}

/// Go `insertRowsFromSelect` (`pkg/executor/insert_common.go`): an
/// `INSERT ... SELECT` reads its source chunk by chunk and writes each
/// chunk's rows before it reads the next, charging the chunk, its rows and
/// the extra ON DUPLICATE columns while it holds them. `./gorun` on this
/// branch over the same statements (`tidb_max_chunk_size=32` for the
/// 40-row source, so it is two chunks):
///
/// ```text
/// insert into t select a+10,b from t                       Insert_1 | 1.16 KB
/// insert into dst select a, b from src                     Insert_1 | 5.25 KB
/// insert into dst select a, b from src on duplicate key update b=dst.b+src.b  | 5.25 KB
/// insert into ai(v) select b from src                      Insert_1 | 4.88 KB
/// insert into dst select a, a from src on duplicate key update b = src.b + 1  | 7.88 KB
/// ```
///
/// The last one's ON DUPLICATE reads `src.b`, which rides past the selected
/// values as an extra column (`extraColsInSel`).
#[test]
fn an_insert_select_streams_its_source_like_go() {
    let mut session = Session::new();
    let values: Vec<String> = (1..=40).map(|i| format!("({i},{i})")).collect();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))".to_owned(),
        "INSERT INTO t VALUES (1,1),(2,2),(3,3)".to_owned(),
        "CREATE TABLE src (a INT PRIMARY KEY, b INT)".to_owned(),
        format!("INSERT INTO src VALUES {}", values.join(",")),
        "CREATE TABLE dst (a INT PRIMARY KEY, b INT)".to_owned(),
        "CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, v INT)".to_owned(),
    ] {
        session.run(&sql).unwrap();
    }
    let memory = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        assert_eq!(rows[0][0], "Insert_1", "{sql}");
        rows[0][7].clone()
    };
    assert_eq!(memory(&mut session, "INSERT INTO t SELECT a+10, b FROM t"), "1.16 KB");
    session.run("SET tidb_max_chunk_size = 32").unwrap();
    assert_eq!(memory(&mut session, "INSERT INTO dst SELECT a, b FROM src"), "5.25 KB");
    assert_eq!(
        memory(
            &mut session,
            "INSERT INTO dst SELECT a, b FROM src ON DUPLICATE KEY UPDATE b=dst.b+src.b"
        ),
        "5.25 KB"
    );
    assert_eq!(memory(&mut session, "INSERT INTO ai(v) SELECT b FROM src"), "4.88 KB");
    assert_eq!(
        memory(
            &mut session,
            "INSERT INTO dst SELECT a, a FROM src ON DUPLICATE KEY UPDATE b = src.b + 1"
        ),
        "7.88 KB"
    );
    assert_eq!(
        row_text(session.run("SELECT count(*), sum(b) FROM dst")),
        vec![vec!["40".to_owned(), "860".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT count(*), min(id), max(id) FROM ai")),
        vec![vec!["40".to_owned(), "1".to_owned(), "40".to_owned()]]
    );
}

/// Go `UpdateExec.updateRows` over a join (`pkg/executor/update.go`): a
/// multi-table UPDATE streams its child like a single-table one and charges
/// `updatedRowKeys` per target position, plus -- for a table updated through
/// two aliases (`multiUpdateOnSameTable`) -- `mergedRowData` on every merge,
/// and the generated-column merges (`mergeGenerated`, before and after the
/// write) when the statement appended generated assignments. `./gorun` on
/// this branch over the same statements:
///
/// ```text
/// update g x join g y on x.a=y.a set x.b=x.b+1, y.b=y.b+10      Update_6 | 8.03 KB
/// update g x join g y on x.a=y.a set x.b=x.b+1                  Update_6 | 1.48 KB
/// update t join s on t.a=s.a set t.b=t.b+1 where t.a=1          Update_7 | 760 Bytes
/// update t join s on t.a=s.a set t.b=t.b+1, s.c='q'             Update_6 | 1.73 KB
/// update t x join t y on x.a=y.a set x.b=x.b+1, y.b=y.b+10 where x.a<4  Update_7 | 2.33 KB
/// update t left join s on t.a=s.a set t.b=0                     Update_5 | 760 Bytes
/// -- 40 joined rows, tidb_max_chunk_size=32 (two chunks):
/// update t join s on t.a=s.a set t.b=t.b+1                      Update_6 | 1.43 KB
/// update t join s on t.a=s.a set t.b=t.b+1, s.c=s.c+1           Update_6 | 2.86 KB
/// ```
#[test]
fn a_multi_table_update_charges_its_row_keys_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE g (a INT PRIMARY KEY, b INT, c INT AS (b*2) VIRTUAL, d INT AS (b+1) STORED)",
        "INSERT INTO g(a,b) VALUES (1,1),(2,2),(3,3)",
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))",
        "CREATE TABLE s (a INT PRIMARY KEY, c VARCHAR(20))",
        "INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4),(5,5)",
        "INSERT INTO s VALUES (1,'x'),(2,'y'),(3,'z')",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, root, memory) in [
        ("UPDATE g x JOIN g y ON x.a=y.a SET x.b=x.b+1, y.b=y.b+10", "Update_6", "8.03 KB"),
        ("UPDATE g x JOIN g y ON x.a=y.a SET x.b=x.b+1", "Update_6", "1.48 KB"),
        ("UPDATE t JOIN s ON t.a=s.a SET t.b=t.b+1 WHERE t.a=1", "Update_7", "760 Bytes"),
        ("UPDATE t JOIN s ON t.a=s.a SET t.b=t.b+1, s.c='q'", "Update_6", "1.73 KB"),
        ("UPDATE t x JOIN t y ON x.a=y.a SET x.b=x.b+1, y.b=y.b+10 WHERE x.a<4", "Update_7", "2.33 KB"),
        ("UPDATE t LEFT JOIN s ON t.a=s.a SET t.b=0", "Update_5", "760 Bytes"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        assert_eq!((rows[0][0].as_str(), rows[0][7].as_str()), (root, memory), "{sql}");
    }
    assert_eq!(
        row_text(session.run("SELECT * FROM g WHERE a = 1")),
        vec![vec!["1".to_owned(), "12".to_owned(), "24".to_owned(), "13".to_owned()]]
    );

    let values: Vec<String> = (1..=40).map(|i| format!("({i},{i})")).collect();
    for sql in [
        "DROP TABLE t, s".to_owned(),
        "CREATE TABLE t (a INT PRIMARY KEY, b INT)".to_owned(),
        "CREATE TABLE s (a INT PRIMARY KEY, c INT)".to_owned(),
        format!("INSERT INTO t VALUES {}", values.join(",")),
        format!("INSERT INTO s VALUES {}", values.join(",")),
        "SET tidb_max_chunk_size = 32".to_owned(),
    ] {
        session.run(&sql).unwrap();
    }
    for (sql, memory) in [
        ("UPDATE t JOIN s ON t.a=s.a SET t.b=t.b+1", "1.43 KB"),
        ("UPDATE t JOIN s ON t.a=s.a SET t.b=t.b+1, s.c=s.c+1", "2.86 KB"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        assert_eq!((rows[0][0].as_str(), rows[0][7].as_str()), ("Update_6", memory), "{sql}");
    }
}

/// Go `DeleteExec.deleteMultiTablesByChunk` / `composeTblRowMap`
/// (`pkg/executor/delete.go`): a multi-table DELETE charges each child chunk
/// while it reads it, and for a handle newly entered in a target table's
/// `tblRowMap` the map's growth, the joined row's estimate and the handle's
/// own size; two aliases of one table share its map. `./gorun` on this
/// branch over the same statements:
///
/// ```text
/// delete t from t join s on t.a=s.a where t.a=1     Delete_6 | 2.02 KB
/// delete t from t join s on t.a=s.a where t.a<10    Delete_6 | 2.30 KB
/// delete t, s from t join s on t.b=s.a  (no row)    Delete_5 | 0 Bytes
/// delete t from t left join s on t.a=s.a            Delete_4 | 2.30 KB
/// -- over fresh tables:
/// delete t, s from t join s on t.a=s.a where t.a<3  Delete_6 | 1.96 KB
/// delete x, y from t x join t y on x.a=y.a where x.a>=4  Delete_6 | 2.05 KB
/// -- 40 joined rows, tidb_max_chunk_size=32 (two chunks):
/// delete t from t join s on t.a=s.a                  Delete_5 | 11.3 KB
/// ```
#[test]
fn a_multi_table_delete_charges_its_row_map_like_go() {
    let setup = |session: &mut Session| {
        for sql in [
            "DROP TABLE IF EXISTS t, s",
            "CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))",
            "CREATE TABLE s (a INT PRIMARY KEY, c VARCHAR(20))",
            "INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4),(5,5)",
            "INSERT INTO s VALUES (1,'x'),(2,'y'),(3,'z')",
        ] {
            session.run(sql).unwrap();
        }
    };
    let mut session = Session::new();
    setup(&mut session);
    let check = |session: &mut Session, sql: &str, root: &str, memory: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        assert_eq!((rows[0][0].as_str(), rows[0][7].as_str()), (root, memory), "{sql}");
    };
    check(&mut session, "DELETE t FROM t JOIN s ON t.a=s.a WHERE t.a=1", "Delete_6", "2.02 KB");
    check(&mut session, "DELETE t FROM t JOIN s ON t.a=s.a WHERE t.a<10", "Delete_6", "2.30 KB");
    check(&mut session, "DELETE t, s FROM t JOIN s ON t.b=s.a", "Delete_5", "0 Bytes");
    check(&mut session, "DELETE t FROM t LEFT JOIN s ON t.a=s.a", "Delete_4", "2.30 KB");
    assert!(row_text(session.run("SELECT * FROM t")).is_empty());

    setup(&mut session);
    check(&mut session, "DELETE t, s FROM t JOIN s ON t.a=s.a WHERE t.a<3", "Delete_6", "1.96 KB");
    check(&mut session, "DELETE x, y FROM t x JOIN t y ON x.a=y.a WHERE x.a>=4", "Delete_6", "2.05 KB");
    assert_eq!(row_text(session.run("SELECT a FROM t")), vec![vec!["3".to_owned()]]);
    assert_eq!(row_text(session.run("SELECT a FROM s")), vec![vec!["3".to_owned()]]);

    let values: Vec<String> = (1..=40).map(|i| format!("({i},{i})")).collect();
    for sql in [
        "DROP TABLE t, s".to_owned(),
        "CREATE TABLE t (a INT PRIMARY KEY, b INT)".to_owned(),
        "CREATE TABLE s (a INT PRIMARY KEY, c INT)".to_owned(),
        format!("INSERT INTO t VALUES {}", values.join(",")),
        format!("INSERT INTO s VALUES {}", values.join(",")),
        "SET tidb_max_chunk_size = 32".to_owned(),
    ] {
        session.run(&sql).unwrap();
    }
    check(&mut session, "DELETE t FROM t JOIN s ON t.a=s.a", "Delete_5", "11.3 KB");
    assert!(row_text(session.run("SELECT * FROM t")).is_empty());
}

/// Go `ProjectionExec` (`pkg/executor/projection.go`): its own tracker
/// holds the serial path's child result, or -- with workers -- each worker's
/// input and output chunk from `prepare` on, plus what fetching, evaluating
/// and handing a chunk to the parent grow them by. `./gorun` on this branch
/// over the same statements:
///
/// ```text
/// select b, count(*) from t group by b              Projection_4  | 7.42 KB
/// select a, row_number() over (order by b) from t   Projection_7  | 9.28 KB
/// select * from t union all select a, d, 'q' from s Projection_13 | 10.5 KB
/// select (select max(d) from s where s.a = t.a) from t  Projection_11 | 3.71 KB
/// recursive cte: seed `select 1` / recursive part   Projection_11 | 0 Bytes, Projection_13 | 380 Bytes
/// ```
///
/// Over 100 rows the chunks grow, so the fetch and evaluation charges show:
/// `select b*2, b*3 from p` holds 7.11 KB in parallel (five 1140-byte chunk
/// pairs, the input's 652-byte growth, the fetcher's release of its empty
/// second input, the outputs' 1304), and after `analyze table p` -- 100 rows
/// estimated, so Go runs it serially -- 1.01 KB, `select a+1, b*2` 2.02 KB.
/// The fetcher's release and the worker's charge race in Go as here; the
/// worker charging first holds 7.48 KB.
#[test]
fn a_projection_charges_its_chunks_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))",
        "CREATE TABLE s (a INT PRIMARY KEY, d INT, KEY(d))",
        "INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "INSERT INTO s VALUES (1,10),(2,20),(3,30),(7,70)",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, expected) in [
        ("SELECT b, count(*) FROM t GROUP BY b", vec![("Projection_4", "7.42 KB")]),
        ("SELECT a, row_number() OVER (ORDER BY b) FROM t", vec![("Projection_7", "9.28 KB")]),
        ("SELECT * FROM t UNION ALL SELECT a, d, 'q' FROM s", vec![("Projection_13", "10.5 KB")]),
        (
            "SELECT (SELECT max(d) FROM s WHERE s.a = t.a) FROM t",
            vec![("Projection_11", "3.71 KB")],
        ),
        (
            "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cte WHERE n < 5) SELECT * FROM cte",
            vec![("Projection_11(Seed Part)", "0 Bytes"), ("Projection_13(Recursive Part)", "380 Bytes")],
        ),
    ] {
        // `./gorun`'s session draws no chunk from the connection allocator,
        // so its charges are those of an empty pool; the recursive part's
        // reused columns would otherwise depend on what the statements
        // before it left in this session's pool.
        if sql.starts_with("WITH RECURSIVE") {
            session = Session::new();
        }
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        for (operator, memory) in expected {
            let row = rows
                .iter()
                .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
                .unwrap_or_else(|| panic!("{sql}: no {operator} in {rows:?}"));
            assert_eq!(row[7], memory, "{sql}: {operator}");
        }
    }

    session.run("CREATE TABLE p (a INT PRIMARY KEY, b INT)").unwrap();
    let values: Vec<String> = (1..=100).map(|i| format!("({i},{i})")).collect();
    session.run(&format!("INSERT INTO p VALUES {}", values.join(","))).unwrap();
    let projection_memory = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].starts_with("Projection_3"))
            .unwrap_or_else(|| panic!("{sql}: no projection in {rows:?}"));
        (row[5].clone(), row[7].clone())
    };
    let (info, memory) = projection_memory(&mut session, "SELECT b*2, b*3 FROM p");
    assert!(info.contains("Concurrency:5"), "{info}");
    assert!(["7.11 KB", "7.48 KB"].contains(&memory.as_str()), "{memory}");
    session.run("ANALYZE TABLE p").unwrap();
    for (sql, expected) in [("SELECT b*2, b*3 FROM p", "1.01 KB"), ("SELECT a+1, b*2 FROM p", "2.02 KB")] {
        let (info, memory) = projection_memory(&mut session, sql);
        assert!(info.contains("Concurrency:OFF"), "{sql}: {info}");
        assert_eq!(memory, expected, "{sql}");
    }
}

/// Go `defaultEvaluator.run` / `evalOneVec`: a vectorized expression writes
/// its result column the way its builtin's `vecEval*` sizes it -- a constant
/// or most builtins `Resize*` it exactly, a column reference copy-constructs
/// the input column into it, arithmetic evaluates one argument into it, a
/// string builtin `ReserveString`s it and appends -- so a parallel
/// projection's evaluation charge follows each expression's shape. A Go
/// testkit probe over the same 100 rows (estimated 10000, so Concurrency:5),
/// the projection tracker's `MaxConsumed`:
///
/// ```text
/// select a+1, b*2 from p                             9349
/// select b*2, b*3 from p                             7276
/// select a-1, b+a from p                             9349
/// select a*b, 2*b from p                             9349
/// select a/2, b/3 from p                            24162
/// select a div 2, a mod 3 from p                     7078
/// select a=b, a<5 from p                             9250
/// select concat(c, 'x'), upper(c) from p            12254
/// select cast(a as char), cast(c as signed) from p  12602
/// select d+1, d*2 from p                            29356
/// select e+1, e*2 from p                             7276
/// select a+1.5, e-a from p                          16805
/// select if(a>5, a, b), ifnull(b, 0) from p          9448
/// select length(c), lower(c) from p                 10430
/// select -a, not a, a is null from p                 9729
/// select a in (1,2,3), coalesce(b, a) from p         9250
/// select abs(a-50), round(e) from p                  9349
/// select a+b+1, (a+1)*(b-1) from p                   9250
/// select case when a>50 then 1 else 0 end, a from p  6525
/// select g+1, g*2 from p                             7177
/// select c, concat_ws(',', c, c) from p             11157
/// select d-a, d/a from p                            31528
/// select f, a+0 from p                               8904
/// select substring(c, 2), replace(c, 's', 't') from p 12254
/// select a and b, a or b from p                      9448
/// select e/2, e=a from p                             9349
/// select cast(a as decimal(10,2)), cast(e as signed) from p 16706
/// select c='s1', c<'s5' from p                       8606
/// select greatest(a, b), least(a, 3) from p          9448
/// select a+1, b*2 from p where a > 0                 9349
/// select 1, 'abc' from p                             8902
/// select year(f), month(f) from p                    7078
/// select floor(e), sqrt(a) from p                    9349
/// select hour(f), date_format(f, '%Y') from p        8902
/// select repeat(c, 2), reverse(c) from p            12057
/// select floor(d), ceil(e) from p                   17128
/// select pow(e, 2), sign(a) from p                   9250
/// select date(f), datediff(f, '2024-01-01') from p   7177
/// select date_add(f, interval 1 day), lpad(c, 5, 'x') from p 12602
/// select ascii(c), strcmp(c, 's5') from p            8606
/// select locate('s', c), a+1 from p               10778
/// select truncate(d, 1), ln(e) from p               24072
/// select a div b, if(a>5, a, 1) from p               9448
/// select if(a>5, 1, a), a div 3 from p               7078
/// ```
///
/// and over `q (a INT PRIMARY KEY, h FLOAT, i ENUM, j BIT(8), k JSON,
/// l VARBINARY(20), m TIME)`, where a FLOAT column read as a real widens
/// into `ResizeFloat64`, a FLOAT result is a new `ResizeFloat32` column, a
/// hybrid (enum, bit) is re-appended, and a binary string's `upper`/`lower`
/// evaluate the column into the result:
///
/// ```text
/// select h*2, h+a from q                             8466
/// select cast(a as float), h from q                  6668
/// select i, i+0 from q                              10312
/// select j+0, cast(j as signed) from q               8449
/// select upper(l), lower(l) from q                  11860
/// select k is null, l is null from q                16056
/// select m, m+1 from q                               6525
/// select coalesce(l, 'z'), case when a>1 then l else 'q' end from q 14426
/// select concat(a, h), if(a>1, l, 'w') from q       15814
/// select ifnull(l, 'v'), a+1 from q                 12602
/// select a+1, i from q                              12864
/// ```
///
/// With `tidb_enable_vectorized_expression = 0` Go's `evalOneColumn` appends
/// row by row: `select a+1, b*2 from p` 9448, `select a+1, upper(c) from p`
/// 12760.
#[test]
fn a_projection_sizes_its_result_columns_as_go_vec_eval_does() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DECIMAL(10,2), e DOUBLE, f DATETIME, g BIGINT UNSIGNED)")
        .unwrap();
    let values: Vec<String> = (1..=100)
        .map(|i| {
            let b = if i % 10 == 0 { "NULL".to_owned() } else { i.to_string() };
            format!("({i},{b},'s{i}',{i}.25,{i}.5,'2024-01-{:02} 10:00:00',{})", i % 28 + 1, i * 3)
        })
        .collect();
    session.run(&format!("INSERT INTO p VALUES {}", values.join(","))).unwrap();
    session
        .run("CREATE TABLE q (a INT PRIMARY KEY, h FLOAT, i ENUM('x','y','z'), j BIT(8), k JSON, l VARBINARY(20), m TIME)")
        .unwrap();
    let values: Vec<String> = (1..=100)
        .map(|i| {
            let e = ["x", "y", "z"][i % 3];
            format!(r#"({i},{i}.5,'{e}',{i},'{{"n":{i}}}','b{i}','10:{:02}:00')"#, i % 60)
        })
        .collect();
    session.run(&format!("INSERT INTO q VALUES {}", values.join(","))).unwrap();
    let mut mismatches = Vec::new();
    for (sql, expected) in [
        ("SELECT a+1, b*2 FROM p", "9.13 KB"),
        ("SELECT b*2, b*3 FROM p", "7.11 KB"),
        ("SELECT a-1, b+a FROM p", "9.13 KB"),
        ("SELECT a*b, 2*b FROM p", "9.13 KB"),
        ("SELECT a/2, b/3 FROM p", "23.6 KB"),
        ("SELECT a DIV 2, a MOD 3 FROM p", "6.91 KB"),
        ("SELECT a=b, a<5 FROM p", "9.03 KB"),
        ("SELECT concat(c, 'x'), upper(c) FROM p", "12.0 KB"),
        ("SELECT cast(a AS CHAR), cast(c AS SIGNED) FROM p", "12.3 KB"),
        ("SELECT d+1, d*2 FROM p", "28.7 KB"),
        ("SELECT e+1, e*2 FROM p", "7.11 KB"),
        ("SELECT a+1.5, e-a FROM p", "16.4 KB"),
        ("SELECT if(a>5, a, b), ifnull(b, 0) FROM p", "9.23 KB"),
        ("SELECT length(c), lower(c) FROM p", "10.2 KB"),
        ("SELECT -a, NOT a, a IS NULL FROM p", "9.50 KB"),
        ("SELECT a IN (1,2,3), coalesce(b, a) FROM p", "9.03 KB"),
        ("SELECT abs(a-50), round(e) FROM p", "9.13 KB"),
        ("SELECT a+b+1, (a+1)*(b-1) FROM p", "9.03 KB"),
        ("SELECT CASE WHEN a>50 THEN 1 ELSE 0 END, a FROM p", "6.37 KB"),
        ("SELECT g+1, g*2 FROM p", "7.01 KB"),
        ("SELECT c, concat_ws(',', c, c) FROM p", "10.9 KB"),
        ("SELECT locate('s', c), a+1 FROM p", "10.5 KB"),
        ("SELECT d-a, d/a FROM p", "30.8 KB"),
        ("SELECT f, a+0 FROM p", "8.70 KB"),
        ("SELECT substring(c, 2), replace(c, 's', 't') FROM p", "12.0 KB"),
        ("SELECT a AND b, a OR b FROM p", "9.23 KB"),
        ("SELECT e/2, e=a FROM p", "9.13 KB"),
        ("SELECT cast(a AS DECIMAL(10,2)), cast(e AS SIGNED) FROM p", "16.3 KB"),
        ("SELECT c='s1', c<'s5' FROM p", "8.40 KB"),
        ("SELECT greatest(a, b), least(a, 3) FROM p", "9.23 KB"),
        ("SELECT greatest(c, 'x'), a+1 FROM p", "12.4 KB"),
        ("SELECT least(c, 's5'), a+1 FROM p", "12.4 KB"),
        ("SELECT greatest(c, 's1', 's9'), a+1 FROM p", "12.4 KB"),
        ("SELECT least(c, concat(c, 'longer-suffix')), a+1 FROM p", "12.4 KB"),
        ("SELECT greatest(c, 'x', 'y', 'z'), a+1 FROM p", "12.4 KB"),
        ("SELECT a+1, b*2 FROM p WHERE a > 0", "9.13 KB"),
        ("SELECT 1, 'abc' FROM p", "8.69 KB"),
        ("SELECT year(f), month(f) FROM p", "6.91 KB"),
        ("SELECT floor(e), sqrt(a) FROM p", "9.13 KB"),
        ("SELECT hour(f), date_format(f, '%Y') FROM p", "8.69 KB"),
        ("SELECT repeat(c, 2), reverse(c) FROM p", "11.8 KB"),
        ("SELECT floor(d), ceil(e) FROM p", "16.7 KB"),
        ("SELECT pow(e, 2), sign(a) FROM p", "9.03 KB"),
        ("SELECT date(f), datediff(f, '2024-01-01') FROM p", "7.01 KB"),
        ("SELECT date_add(f, INTERVAL 1 DAY), lpad(c, 5, 'x') FROM p", "12.3 KB"),
        ("SELECT ascii(c), strcmp(c, 's5') FROM p", "8.40 KB"),
        ("SELECT truncate(d, 1), ln(e) FROM p", "23.5 KB"),
        ("SELECT a DIV b, if(a>5, a, 1) FROM p", "9.23 KB"),
        ("SELECT if(a>5, 1, a), a DIV 3 FROM p", "6.91 KB"),
        ("SELECT h*2, h+a FROM q", "8.27 KB"),
        ("SELECT cast(a AS FLOAT), h FROM q", "6.51 KB"),
        ("SELECT i, i+0 FROM q", "10.1 KB"),
        ("SELECT j+0, cast(j AS SIGNED) FROM q", "8.25 KB"),
        ("SELECT upper(l), lower(l) FROM q", "11.6 KB"),
        ("SELECT k IS NULL, l IS NULL FROM q", "15.7 KB"),
        ("SELECT m, m+1 FROM q", "6.37 KB"),
        ("SELECT coalesce(l, 'z'), CASE WHEN a>1 THEN l ELSE 'q' END FROM q", "14.1 KB"),
        ("SELECT concat(a, h), if(a>1, l, 'w') FROM q", "15.4 KB"),
        ("SELECT ifnull(l, 'v'), a+1 FROM q", "12.3 KB"),
        ("SELECT a+1, i FROM q", "12.6 KB"),
        ("SELECT convert_tz(f, '+00:00', '+08:00'), a+1 FROM p", "9.13 KB"),
        ("SELECT addtime(f, '01:00:00'), a+1 FROM p", "9.13 KB"),
        ("SELECT addtime(m, '01:00:00'), a+1 FROM q", "9.13 KB"),
        ("SELECT json_unquote(json_extract(k, '$.n')), a+1 FROM q", "15.8 KB"),
        ("SELECT last_insert_id(a), a+1 FROM p", "7.01 KB"),
        ("SELECT connection_id(), a+1 FROM p", "6.91 KB"),
        ("SET @v = 5", ""),
        ("SET @s = 'abc'", ""),
        ("SELECT a & b, a | 3 FROM p", "9.23 KB"),
        ("SELECT a ^ b, ~a FROM p", "9.23 KB"),
        ("SELECT a << 2, b >> 1 FROM p", "9.23 KB"),
        ("SELECT c LIKE 's1%', c ILIKE 'S2%' FROM p", "8.40 KB"),
        ("SELECT interval(a, 10, 50), interval(e, 10, 50) FROM p", "9.13 KB"),
        ("SELECT aes_encrypt(c, 'k'), compress(c) FROM p", "14.8 KB"),
        ("SELECT password(c), encode(c, 'k') FROM p", "16.4 KB"),
        ("SELECT pi(), rand(a) FROM p", "6.91 KB"),
        ("SELECT now(), curdate() FROM p", "6.91 KB"),
        ("SELECT curtime(), utc_timestamp() FROM p", "6.91 KB"),
        ("SELECT time(f), timediff(f, '2024-01-01 00:00:00') FROM p", "6.91 KB"),
        ("SELECT period_add(202401 + a % 10, 2), period_diff(202401 + a % 10, 202301) FROM p", "6.91 KB"),
        ("SELECT inet_ntoa(a), is_ipv4(c) FROM p", "12.3 KB"),
        ("SELECT uuid(), a+1 FROM p", "11.4 KB"),
        ("SELECT is_uuid(c), uuid_to_bin(uuid()) FROM p", "11.2 KB"),
        ("SELECT name_const('x', 5), vitess_hash(a) FROM p", "6.91 KB"),
        ("SELECT @v + a, concat(@s, c) FROM p", "12.4 KB"),
        ("SELECT convert(c USING utf8mb4), char(a+64) FROM p", "14.1 KB"),
        ("SELECT insert(c, 1, 1, 'x'), get_format(DATE, 'USA') FROM p", "12.0 KB"),
        ("SELECT sysdate(), utc_date() FROM p", "6.91 KB"),
        ("SELECT tidb_parse_tso(g), utc_time() FROM p", "6.91 KB"),
        ("SELECT sleep(0), uncompressed_length(compress(c)) FROM p", "8.40 KB"),
        ("SELECT if(a>5, cast(c AS SIGNED), a), a FROM p", "10.4 KB"),
        ("SELECT if(a>5, a, cast(c AS SIGNED)), a FROM p", "10.4 KB"),
        ("SELECT if(a>5, a, b), a FROM p", "8.70 KB"),
        ("SELECT ifnull(cast(c AS SIGNED), a), a FROM p", "10.4 KB"),
        ("SELECT ifnull(b, cast(c AS SIGNED)), a FROM p", "12.9 KB"),
        ("SELECT a AND cast(c AS SIGNED), a FROM p", "10.4 KB"),
        ("SELECT if(a>5, concat(c, cast(c AS SIGNED)), c), a FROM p", "11.8 KB"),
        ("SELECT if(a>5, c, concat(c, cast(c AS SIGNED))), a FROM p", "11.8 KB"),
        ("SELECT if(a>5, c, concat(c,'1')), a FROM p", "11.8 KB"),
        ("SELECT CASE WHEN a>50 THEN cast(c AS SIGNED) ELSE 0 END, a FROM p", "10.4 KB"),
        ("SELECT coalesce(b, cast(c AS SIGNED)), a FROM p", "12.9 KB"),
        ("SELECT if(a>5, d/(a-a), d), a FROM p", "22.9 KB"),
        ("SET @@tidb_enable_vectorized_expression = 0", ""),
        ("SELECT a+1, b*2 FROM p", "9.23 KB"),
        ("SELECT a+1, upper(c) FROM p", "12.5 KB"),
        ("SET @@tidb_enable_vectorized_expression = 1", ""),
    ] {
        if sql.starts_with("SET ") {
            session.run(sql).unwrap();
            continue;
        }
        // The fetcher's release of its empty second input races the
        // worker's charge, in Go as here (see
        // `a_projection_charges_its_chunks_like_go`); the probe's peak is
        // the fetcher releasing first, which a few runs reach.
        let mut seen = Vec::new();
        for _ in 0..12 {
            let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
            let row = rows
                .iter()
                .find(|row| row[0].starts_with("Projection_"))
                .unwrap_or_else(|| panic!("{sql}: no projection in {rows:?}"));
            assert!(row[5].contains("Concurrency:5"), "{sql}: {}", row[5]);
            seen.push(row[7].clone());
            if row[7] == expected {
                break;
            }
        }
        if !seen.iter().any(|memory| memory == expected) {
            mismatches.push(format!("{sql}: {seen:?} (Go {expected})"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// Go `builtinIf*Sig.vecEval*` / `fallbackEval*` (and `IfNull`, `CaseWhen`,
/// `Coalesce`, `LogicAnd`): a branch whose vectorized evaluation warns has
/// its warnings truncated and the rows evaluated one by one, so only the
/// branch a row takes warns. `./gorun` on this branch.
#[test]
fn a_control_function_warns_only_for_the_branch_a_row_takes_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b VARCHAR(10))").unwrap();
    session.run("INSERT INTO t VALUES (0,'x'),(1,'2'),(2,'y')").unwrap();
    for (sql, rows, warnings) in [
        ("SELECT if(a=0, 0, 1/a) FROM t", "0.0000;0.5000;1.0000", ""),
        ("SELECT if(a=0, 1/a, 7) FROM t", "7.0000;7.0000;NULL", "Warning|1365|Division by 0"),
        ("SELECT if(a=1, cast(b AS SIGNED), a) FROM t", "0;2;2", ""),
        (
            "SELECT ifnull(cast(b AS SIGNED), a) FROM t",
            "0;0;2",
            "Warning|1292|Truncated incorrect INTEGER value: 'x';Warning|1292|Truncated incorrect INTEGER value: 'y'",
        ),
        ("SELECT a=1 AND cast(b AS SIGNED) FROM t", "0;0;1", ""),
        (
            "SELECT CASE WHEN a=1 THEN cast(b AS SIGNED) ELSE 5 END, coalesce(NULL, cast(b AS SIGNED)) FROM t",
            "2|2;5|0;5|0",
            "Warning|1292|Truncated incorrect INTEGER value: 'x';Warning|1292|Truncated incorrect INTEGER value: 'y'",
        ),
    ] {
        let mut got: Vec<String> = row_text(session.run(sql)).iter().map(|row| row.join("|")).collect();
        got.sort();
        assert_eq!(got.join(";"), rows, "{sql}");
        let got: Vec<String> = row_text(session.run("SHOW WARNINGS")).iter().map(|row| row.join("|")).collect();
        assert_eq!(got.join(";"), warnings, "{sql}");
    }
}

/// Go `explainPlanInRowFormatCTE` / `cteProducer`: a CTE's definition row is
/// the first reader the plan renders (`CTEDefinition(*p)`) and reports that
/// reader's runtime, and the producer's trackers carry the plan that built
/// it. `./gorun` on this branch:
///
/// ```text
/// with recursive cte(n) ... n < 5            CTEFullScan_17 / CTE_0 | 5 rows | 2.60 KB | 0 Bytes
/// with c as (select 1 union all select 2) select * from c a join c b on a.x=b.x
///   CTEFullScan_48 (build) | 2 | memory N/A    CTE_0 | 2 | memory N/A
///   CTEFullScan_42 (probe, built the producer) | 2 | 1.48 KB | 0 Bytes
/// ```
///
/// The memory is the producer's tables, which hold the very chunks its seed
/// and recursive parts return: one chunk in both the result and the
/// iteration table is charged by each.
#[test]
fn a_cte_definition_reports_its_first_readers_runtime_like_go() {
    let mut session = Session::new();
    let row = |rows: &[Vec<String>], operator: &str| {
        rows.iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("no {operator} in {rows:?}"))
            .clone()
    };
    let rows = row_text(session.run(
        "EXPLAIN ANALYZE WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cte WHERE n < 5) SELECT * FROM cte",
    ));
    let (scan, definition) = (row(&rows, "CTEFullScan_17"), row(&rows, "CTE_0"));
    assert_eq!(
        (definition[2].as_str(), definition[7].as_str(), definition[8].as_str()),
        ("5", "2.60 KB", "0 Bytes")
    );
    assert_eq!(definition[5], scan[5]);

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE WITH c AS (SELECT 1 AS x UNION ALL SELECT 2) SELECT * FROM c a JOIN c b ON a.x=b.x",
    ));
    let (build, probe, definition) =
        (row(&rows, "CTEFullScan_48"), row(&rows, "CTEFullScan_42"), row(&rows, "CTE_0"));
    assert_eq!(definition[2], "2");
    assert_eq!(definition[5], build[5]);
    assert_eq!((definition[7].as_str(), build[7].as_str()), ("N/A", "N/A"));
    assert_eq!((probe[7].as_str(), probe[8].as_str()), ("1.48 KB", "0 Bytes"));
}

/// Go `IndexLookUpJoin`'s inner worker builds the inner reader per task
/// (`buildExecutorForIndexJoin`), opening it directly and closing and
/// reading it through `exec`, so the reader's row reports its rows, loops
/// and cop tasks with `open:0s`. `./gorun` on this branch, durations masked:
///
/// ```text
/// IndexReader_36(Probe) | 0 | time:D, open:0s, close:D, loops:1, cop_task: {num: 1, max: D, proc_keys: 0, ...}
/// TableReader_31(Probe) | 3 | time:D, open:0s, close:D, loops:2, cop_task: {num: 1, max: D, proc_keys: 3, ...}
/// ```
#[test]
fn an_index_join_inner_reader_reports_its_tasks_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))",
        "CREATE TABLE s (a INT PRIMARY KEY, d INT, KEY(d))",
        "INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "INSERT INTO s VALUES (1,10),(2,20),(3,30),(7,70)",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, operator, rows, expected) in [
        (
            "SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.d",
            "IndexReader_36(Probe)",
            "0",
            "time:D, open:0s, close:D, loops:1, cop_task: {num: 1, max: D, proc_keys: 0, \
             copr_cache_hit_ratio: 0.00, build_task_duration: D, max_distsql_concurrency: 1}, \
             fetch_resp_duration: D, rpc_info:{Cop:{num_rpc:1, total_time:D}}",
        ),
        (
            "SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.a",
            "TableReader_31(Probe)",
            "3",
            "time:D, open:0s, close:D, loops:2, cop_task: {num: 1, max: D, proc_keys: 3, \
             copr_cache_hit_ratio: 0.00, build_task_duration: D, max_distsql_concurrency: 1, \
             max_extra_concurrency: 1}, fetch_resp_duration: D, rpc_info:{Cop:{num_rpc:1, total_time:D}}",
        ),
    ] {
        let found = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = found
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: no {operator} in {found:?}"));
        assert_eq!(row[2], rows, "{sql}");
        assert_eq!(
            mask_durations(&row[5]).replace("open:D", "open:0s"),
            expected,
            "{sql}: {}",
            row[5]
        );
        assert!(row[5].contains("open:0s"), "{sql}: {}", row[5]);
    }
}

/// Go `MergeJoinExec` (`pkg/executor/join/merge_join.go`): the join charges
/// each side's child chunk and the inner group's row container; reading a
/// stored row back (`NewIterator4RowContainer`) charges nothing. `./gorun`
/// on this branch: `MergeJoin_11 | 2.73 KB`.
#[test]
fn a_merge_join_charges_its_tables_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT)",
        "CREATE TABLE s (a INT PRIMARY KEY, c VARCHAR(20))",
        "INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4),(5,5)",
        "INSERT INTO s VALUES (1,'x'),(2,'y'),(3,'z')",
    ] {
        session.run(sql).unwrap();
    }
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t JOIN s ON t.a=s.a"));
    assert_eq!((rows[0][0].as_str(), rows[0][7].as_str()), ("MergeJoin_11", "2.73 KB"));
}

/// Go `selectResult.Next(ctx, chk)` / `readFromChunk`
/// (`pkg/distsql/select_result.go`): a reader decodes its rows INTO the
/// chunk its consumer passed, so that chunk keeps its own capacity -- and the
/// consumer's tracker charges it -- unless a response chunk holds over 0.8 x
/// its `RequiredRows` and is swapped in. `./gorun` on this branch:
///
/// ```text
/// update t set b=b+1 where a<10              Update_4 | 760 Bytes  (a 32-row DML child chunk)
/// select * from t where a < 10 order by b    Sort_5   | 808 Bytes
/// ```
#[test]
fn a_reader_decodes_into_its_consumers_chunk_like_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,1),(2,2),(3,3)").unwrap();
    for (sql, root, memory) in [
        ("EXPLAIN ANALYZE UPDATE t SET b=b+1 WHERE a<10", "Update_4", "760 Bytes"),
        ("EXPLAIN ANALYZE SELECT * FROM t WHERE a < 10 ORDER BY b", "Sort_5", "808 Bytes"),
    ] {
        let rows = row_text(session.run(sql));
        assert_eq!((rows[0][0].as_str(), rows[0][7].as_str()), (root, memory), "{sql}");
    }
}

/// Execution info has one shape whether its tasks took a millisecond or not.
#[test]
fn masked_execution_info_keeps_its_shape_on_a_slow_machine() {
    let fast = mask_durations("cop_task: {num: 1, max: 270µs, proc_keys: 0, copr_cache_hit_ratio: 0.00}");
    let slow = "cop_task: {num: 1, max: 1.27ms, proc_keys: 0, tot_proc: 1ms, tot_wait: 2ms, copr_cache_hit_ratio: 0.00}";
    assert_eq!(mask_durations(slow), fast);
}

/// Go `InsertExec` / `ReplaceExec`: the `Insert_1` row carries the
/// executor's basic stats, then Go's `InsertRuntimeStat` -- registered by
/// its `Close`, which the no-delay run of an EXPLAIN ANALYZE'd write reaches
/// before the RU stats are registered -- and the peak of its `memTracker`
/// (`insertRows` charges the batch's rows while it writes them).
///
/// Each text is `./gorun` on this branch over the same statements, its
/// durations masked:
///
/// ```text
/// insert into t values (5,5)            prepare: 6.42µs, insert:15.6µs | 144 Bytes
/// insert into t values (6,6),(7,7),(8,8)                                | 432 Bytes
/// insert ignore into t values (1,1),(9,9)
///   prepare: 8.17µs, check_insert: {total_time: 49.9µs, mem_insert_time: 22µs,
///   prefetch: 27.9µs, fk_check: 3.79µs, rpc:{BatchGet:{num_rpc:1, total_time:8µs}}} | 288 Bytes
/// insert into t values (1,1) on duplicate key update b=b+1
///   prepare: 8.83µs, check_insert: {total_time: 48.5µs, mem_insert_time: 30.8µs,
///   prefetch: 17.7µs, rpc:{BatchGet:{num_rpc:1, total_time:4.83µs}}}  | 144 Bytes
/// replace into t values (1,2)
///   prefetch: 12.5µs, rpc: {BatchGet:{num_rpc:1, total_time:3µs}}      | 144 Bytes
/// ```
#[test]
fn explain_analyze_insert_root_reports_insert_runtime_stats_like_go() {
    // NextGen commits an autocommit write pessimistically by default, and its
    // lock time is one more loop.
    let _optimistic = crate::testkit::update_global_config(|config| config.pessimistic_txn.pessimistic_auto_commit.0 = false);
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,1)").unwrap();
    let basic = "time:D, open:D, close:D, loops:1, ";
    let rpc = "{BatchGet:{num_rpc:1, total_time:D}}";
    for (sql, stats, memory) in [
        ("INSERT INTO t VALUES (5,5)", "prepare: D, insert:D".to_owned(), "144 Bytes"),
        ("INSERT INTO t VALUES (6,6),(7,7),(8,8)", "prepare: D, insert:D".to_owned(), "432 Bytes"),
        (
            "INSERT IGNORE INTO t VALUES (1,1),(9,9)",
            format!(
                "prepare: D, check_insert: {{total_time: D, mem_insert_time: D, prefetch: D, \
                 fk_check: D, rpc:{rpc}}}"
            ),
            "288 Bytes",
        ),
        (
            "INSERT INTO t VALUES (1,1) ON DUPLICATE KEY UPDATE b=b+1",
            format!("prepare: D, check_insert: {{total_time: D, mem_insert_time: D, prefetch: D, rpc:{rpc}}}"),
            "144 Bytes",
        ),
        ("REPLACE INTO t VALUES (1,2)", format!("prefetch: D, rpc: {rpc}"), "144 Bytes"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        assert_eq!(rows[0][0], "Insert_1", "{sql}");
        // `Open` creates the executor's tracker, so it is timed; a `Close`
        // can finish inside one clock tick (`close:0s`) in an optimized build.
        assert!(!rows[0][5].contains("open:0s"), "{}", rows[0][5]);
        let info = mask_durations(&rows[0][5]);
        let (stats_text, ru) = info.split_once(", RU:").unwrap_or((&info, ""));
        assert_eq!(stats_text, format!("{basic}{stats}"), "{sql}");
        assert!(!ru.is_empty(), "{sql}: the RU stats follow: {info}");
        assert_eq!(rows[0][7], memory, "{sql}");
    }
}

/// Go `tryLockKeys` records the time a pessimistic write waits for its locks on
/// the write's own executor (`e.RuntimeStats().Record(..., 0)`), which counts
/// one more loop: a Go server shows `loops:2` for these writes, and `loops:1`
/// for an autocommit one.
#[test]
fn a_pessimistic_write_counts_its_lock_wait_as_a_loop() {
    let _optimistic = crate::testkit::update_global_config(|config| config.pessimistic_txn.pessimistic_auto_commit.0 = false);
    let mut session = Session::new();
    session.run("CREATE TABLE lp (a INT PRIMARY KEY, b INT, KEY(b))").unwrap();
    session.run("INSERT INTO lp VALUES (1,1),(2,2),(3,3)").unwrap();
    let assert_loops = |session: &mut Session, sql: &str, loops: usize| {
        let info = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")))[0][5].clone();
        assert!(info.contains(&format!(", loops:{loops},")), "{sql}: {info}");
    };
    session.run("BEGIN PESSIMISTIC").unwrap();
    assert_loops(&mut session, "INSERT INTO lp VALUES (5,5)", 2);
    assert_loops(&mut session, "UPDATE lp SET b=b+1 WHERE a=1", 2);
    assert_loops(&mut session, "DELETE FROM lp WHERE a=2", 2);
    session.run("COMMIT").unwrap();
    assert_loops(&mut session, "INSERT INTO lp VALUES (6,6)", 1);
}

/// `EXPLAIN ANALYZE` of a `Point_Get`/`Batch_Point_Get`/`IndexRangeScan`
/// access path: real `actRows`, not `N/A`. Exact point and batch predicates
/// take Go's replacement fast-plan path; an index range may retain a reader
/// wrapper. A point hit is `1` and a miss `0`; BatchPointGet reports the
/// handles found; the index range reports the rows it covers.
#[test]
fn explain_analyze_fast_paths_real_act_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE pg (a INT PRIMARY KEY, b INT, KEY idx_b(b))")
        .unwrap();
    session
        .run("INSERT INTO pg VALUES (1,10),(2,20),(3,30),(4,40)")
        .unwrap();

    let act_rows = |rows: Vec<Vec<String>>, operator: &str| {
        rows.into_iter()
            .find(|row| row[0].contains(operator))
            .unwrap_or_else(|| panic!("missing {operator}"))[2]
            .clone()
    };
    assert_eq!(
        act_rows(
            row_text(session.run("EXPLAIN ANALYZE SELECT * FROM pg WHERE a = 2")),
            "Point_Get",
        ),
        "1"
    );
    assert_eq!(
        act_rows(
            row_text(session.run("EXPLAIN ANALYZE SELECT * FROM pg WHERE a = 999")),
            "Point_Get",
        ),
        "0"
    );
    assert_eq!(
        act_rows(
            row_text(session.run("EXPLAIN ANALYZE SELECT * FROM pg WHERE a IN (1,2,3)")),
            "Batch_Point_Get",
        ),
        "3"
    );
    assert_eq!(
        act_rows(
            row_text(session.run("EXPLAIN ANALYZE SELECT * FROM pg WHERE b > 15 AND b < 35")),
            "IndexRangeScan",
        ),
        "2"
    );
}

/// `EXPLAIN ANALYZE` of a grouped aggregate/`DISTINCT`: real `actRows`
/// -- captured: a `GROUP BY` on `(1,1),(1,2),(2,3),(2,4),(3,5)` groups
/// into 3 real groups, and `SELECT DISTINCT a` over the same rows
/// dedups to the same 3 real distinct values.
#[test]
fn explain_analyze_grouped_agg_and_distinct_real_act_rows() {
    let mut session = Session::new();
    session.run("CREATE TABLE g (a INT, b INT)").unwrap();
    session
        .run("INSERT INTO g VALUES (1,1),(1,2),(2,3),(2,4),(3,5)")
        .unwrap();

    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT a, COUNT(*) FROM g GROUP BY a"));
    let grouped = rows
        .iter()
        .find(|row| row[0].contains("HashAgg"))
        .expect("grouped aggregate");
    assert_eq!(grouped[2], "3");

    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT DISTINCT a FROM g"));
    assert_eq!(rows[0][2], "3");
}

/// `EXPLAIN ANALYZE INSERT ... SELECT`'s source gets the SAME real
/// `actRows` a plain `EXPLAIN ANALYZE SELECT` of that query would --
/// captured: `insert into dst select * from src where a > 1` on
/// `src = (1),(2),(3)` reports `2` for the `Selection` (the
/// `WHERE`-matching rows) over the real `3`-row `TableFullScan`, computed
/// before the insert writes anything. The pass-through reader Go prints
/// between the `Insert` and the cop `Selection` is recorded here too, with
/// its child's count.
#[test]
fn explain_analyze_insert_select_source_real_act_rows() {
    let mut session = Session::new();
    session.run("CREATE TABLE src (a INT)").unwrap();
    session.run("CREATE TABLE dst (a INT)").unwrap();
    session.run("INSERT INTO src VALUES (1),(2),(3)").unwrap();

    let rows =
        row_text(session.run("EXPLAIN ANALYZE INSERT INTO dst SELECT * FROM src WHERE a > 1"));
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][0], "Insert_1");
    assert_eq!(rows[0][2], "0");
    assert_eq!(rows[1][0], "└─TableReader_9");
    assert_eq!(rows[1][2], "2");
    assert_eq!(rows[2][0], "  └─Selection_8");
    assert_eq!(rows[2][2], "2");
    assert_eq!(rows[3][0], "    └─TableFullScan_7");
    assert_eq!(rows[3][2], "3");

    assert_eq!(
        row_text(session.run("SELECT a FROM dst ORDER BY a")),
        vec![vec!["2".to_owned()], vec!["3".to_owned()]]
    );
}

/// `EXPLAIN` of a write: it must never run the statement. Captured
/// against real TiDB: `EXPLAIN INSERT INTO t VALUES (1)` answers
/// `Insert_1 | N/A | root | | N/A` and inserts nothing.
#[test]
fn explain_insert_plans_without_writing() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();

    assert_eq!(
        row_text(session.run("EXPLAIN INSERT INTO t VALUES (1)")),
        vec![vec![
            "Insert_1".to_owned(),
            "N/A".to_owned(),
            "root".to_owned(),
            String::new(),
            "N/A".to_owned(),
        ]]
    );
    // The plan really did not write the row.
    assert_eq!(
        row_text(session.run("SELECT COUNT(*) FROM t")),
        vec![vec!["0".to_owned()]]
    );
}

/// `EXPLAIN UPDATE`/`EXPLAIN DELETE`: the write's plan is `Update_N`/
/// `Delete_N` over the same read the write drivers actually build to
/// find the target rows. A primary-key equality pins a whole key, so
/// that read is a `Point_Get` -- from `try_point_get_plan`, the same function
/// the read side reaches through `TryFastPlan`, as Go's
/// `tryUpdatePointPlan` does.
///
/// The point plan replaces the ordinary Selection pipeline, matching Go's
/// `tryUpdatePointPlan` and `tryDeletePointPlan` shapes.
#[test]
fn explain_update_and_delete_plan_without_writing() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1, 1)").unwrap();

    for (sql, root_name) in [
        ("EXPLAIN UPDATE t SET b = 100 WHERE a = 1", "Update_"),
        ("EXPLAIN DELETE FROM t WHERE a = 1", "Delete_"),
    ] {
        let rows = row_text(session.run(sql));
        assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
        assert!(rows[0][0].starts_with(root_name), "{sql}: {rows:?}");
        assert_eq!(rows[0][1..], ["N/A", "root", "", "N/A"], "{sql}");
        assert!(rows[1][0].starts_with("└─Point_Get"), "{sql}: {rows:?}");
        assert_eq!(rows[1][1..4], ["1.00", "root", "table:t"], "{sql}");
        assert_eq!(rows[1][4], "handle:1", "{sql}: {rows:?}");
    }
    // Neither plan wrote or removed the row.
    assert_eq!(
        row_text(session.run("SELECT * FROM t")),
        vec![vec!["1".to_owned(), "1".to_owned()]]
    );
}

/// `EXPLAIN FORMAT = 'brief'` prints the identical tree with every
/// operator's `_N` build-order suffix stripped. The exact handle predicate
/// takes the replacement fast plan, so both formats contain one point-get.
#[test]
fn explain_brief_format_strips_operator_ids() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();

    assert_eq!(
        row_text(session.run("EXPLAIN FORMAT = 'brief' SELECT * FROM t WHERE a = 1")),
        vec![vec![
            "Point_Get".to_owned(),
            "1.00".to_owned(),
            "root".to_owned(),
            "table:t".to_owned(),
            "handle:1".to_owned(),
        ]]
    );
    assert_eq!(
        row_text(session.run("EXPLAIN FORMAT = 'row' SELECT * FROM t WHERE a = 1"))[0],
        vec![
            "Point_Get_1".to_owned(),
            "1.00".to_owned(),
            "root".to_owned(),
            "table:t".to_owned(),
            "handle:1".to_owned(),
        ]
    );
}

/// Go's `plan_tree` format is the four-column tree used by the planner's
/// TPC-DS source suite.  It accepts the format name, omits `estRows`, and
/// keeps the same operator tree as the ordinary row format.
#[test]
fn explain_plan_tree_format_uses_go_columns() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();

    assert_eq!(
        row_text(session.run("EXPLAIN FORMAT = 'plan_tree' SELECT * FROM t WHERE a = 1")),
        vec![vec![
            "Point_Get".to_owned(),
            "root".to_owned(),
            "table:t".to_owned(),
            "handle:1".to_owned(),
        ]]
    );
}

/// A materialized, multi-use CTE is the shape that previously failed before
/// the driver could build its actual read path.  The plan-only path must now
/// describe that consumer instead of returning the old blanket refusal.
#[test]
fn explain_plan_tree_materialized_cte_is_not_refused() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();

    let rows = row_text(session.run(
        "EXPLAIN FORMAT = 'plan_tree' WITH x AS (SELECT a FROM t) \
         SELECT x1.a FROM x AS x1 JOIN x AS x2 ON x1.a = x2.a",
    ));
    assert!(rows.iter().any(|row| row[0] == "HashJoin"), "{rows:?}");
}

/// `EXPLAIN ANALYZE` builds and executes the physical `Union` tree for a
/// `UNION ALL`: each branch retains its own source counters and the union
/// reports the rows it emits. Go's generic `buildExplain` builds the target
/// plan regardless of whether the query is a SELECT or a set operation.
#[test]
fn explain_analyze_union_all_executes_and_meters_each_term() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3),(4)").unwrap();

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE (SELECT a FROM t WHERE a <= 2) UNION ALL (SELECT a FROM t WHERE a >= 3)",
    ));
    assert_eq!(rows.len(), 5);
    assert!(rows[0][0].starts_with("Union_"));
    assert_eq!(rows[0][2], "4");
    assert_eq!(
        rows.iter()
            .skip(1)
            .map(|row| row[2].as_str())
            .collect::<Vec<_>>(),
        vec!["2", "2", "2", "2"]
    );
}

/// Plain `EXPLAIN` describes the same physical `Union` tree but must not run
/// either operand. The plan-only trace records the branches before their
/// executors are drained, which is Go's `ExplainExec` build-only path.
#[test]
fn explain_union_all_records_each_term_without_execution() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3),(4)").unwrap();

    let rows = row_text(
        session
            .run("EXPLAIN (SELECT a FROM t WHERE a <= 2) UNION ALL (SELECT a FROM t WHERE a >= 3)"),
    );
    assert_eq!(rows.len(), 5);
    assert!(rows[0][0].starts_with("Union_"));
    // Go Selectivity uses the sentinel-bound column estimate for a <= 2.
    assert_eq!(rows[0][1], "3335.33");
    assert_eq!(rows[0][2], "root");
    assert_eq!(
        rows.iter()
            .skip(1)
            .map(|row| row[2].as_str())
            .collect::<Vec<_>>(),
        vec!["root", "cop[tikv]", "root", "cop[tikv]"]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        vec![
            vec!["1".to_owned()],
            vec!["2".to_owned()],
            vec!["3".to_owned()],
            vec!["4".to_owned()],
        ]
    );
}

/// Go's `buildUnion` (`pkg/planner/core/logical_plan_builder.go`) builds a
/// `Union` of the distinct operands and places `HashAgg` above it to remove
/// duplicates.  Plain EXPLAIN must record that physical shape without
/// draining either operand.
#[test]
fn explain_union_distinct_records_its_hash_aggregation() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3),(4)").unwrap();

    let rows = row_text(
        session.run("EXPLAIN (SELECT a FROM t WHERE a <= 2) UNION (SELECT a FROM t WHERE a >= 2)"),
    );
    // Re-captured through gorun: HashAgg <- Union <- two
    // [TableReader <- TableRangeScan] sides = 6 operator rows.
    assert_eq!(rows.len(), 6);
    assert!(rows[0][0].starts_with("HashAgg_"));
    assert_eq!(rows[0][2], "root");
    assert!(rows[1][0].contains("Union_"));
    assert_eq!(rows[1][2], "root");
    // The two sides, in tree order: root reader over cop range scan, with
    // the pushed ranges [-inf,2] and [2,+inf].
    assert!(rows[2][0].contains("TableReader"));
    assert!(rows[3][0].contains("TableRangeScan"));
    assert!(rows[4][0].contains("TableReader"));
    assert!(rows[5][0].contains("TableRangeScan"));
    assert_eq!(
        rows.iter()
            .skip(2)
            .map(|row| row[2].as_str())
            .collect::<Vec<_>>(),
        vec!["root", "cop[tikv]", "root", "cop[tikv]"]
    );
    assert!(rows[3][4].starts_with("range:[-inf,2]"));
    assert!(rows[5][4].starts_with("range:[2,+inf]"));
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        vec![
            vec!["1".to_owned()],
            vec!["2".to_owned()],
            vec!["3".to_owned()],
            vec!["4".to_owned()],
        ]
    );
}

/// `EXPLAIN ANALYZE` meters the two physical stages separately: the `Union`
/// receives every branch row, while the `HashAgg` emits only unique rows.
#[test]
fn explain_analyze_union_distinct_separates_input_and_output_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3),(4)").unwrap();

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE (SELECT a FROM t WHERE a <= 2) UNION (SELECT a FROM t WHERE a >= 2)",
    ));
    assert_eq!(rows.len(), 6);
    assert!(rows[0][0].starts_with("HashAgg_"));
    assert_eq!(rows[0][2], "4");
    assert!(rows[1][0].contains("Union_"));
    assert_eq!(rows[1][2], "5");
    assert_eq!(
        rows.iter()
            .skip(2)
            .map(|row| row[2].as_str())
            .collect::<Vec<_>>(),
        vec!["2", "2", "3", "3"]
    );
}

/// Go treats a DISTINCT union as a boundary: in `a UNION b UNION ALL c`, the
/// first two terms feed `HashAgg(Union(...))`, then a second `Union` appends
/// `c`. `buildUnion` deliberately preserves this order when it divides the
/// terms into a distinct prefix and an ALL suffix.
#[test]
fn explain_analyze_mixed_union_keeps_the_distinct_prefix_separate() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3),(4)").unwrap();

    // Live Go master (fdfadb96b2, unistore) answers with EIGHT rows: the
    // distinct prefix (HashAgg over the two-sided Union) and the ALL
    // suffix (Point_Get) hang directly under the outer Union. The nine-row
    // shape in older recordings carried an extra operator that current Go
    // no longer builds.
    let rows = row_text(session.run(
        "EXPLAIN ANALYZE \
         (SELECT a FROM t WHERE a <= 2) UNION \
         (SELECT a FROM t WHERE a >= 2 AND a <= 3) UNION ALL \
         (SELECT a FROM t WHERE a = 4)",
    ));
    assert_eq!(rows.len(), 8);
    assert!(rows[0][0].starts_with("Union_"));
    assert_eq!(rows[0][2], "4");
    assert!(rows[1][0].contains("HashAgg_"));
    assert_eq!(rows[1][2], "3");
    assert!(rows[2][0].contains("Union_"));
    assert_eq!(rows[2][2], "4");
    assert_eq!(
        rows.iter()
            .skip(3)
            .map(|row| row[2].as_str())
            .collect::<Vec<_>>(),
        vec!["2", "2", "2", "2", "1"]
    );
}

/// EXPLAIN still refuses forms this tier cannot plan honestly and format names
/// Go itself does not recognize.
#[test]
fn explain_refuses_what_it_cannot_plan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY)")
        .unwrap();

    // INTERSECT/EXCEPT use join-like physical plans in Go: live master
    // (fdfadb96b2, unistore) plans the INTERSECT ANALYZE as a semi-join
    // HashJoin over two TableReaders (the dedup IS the semi join), so the
    // statement plans and executes instead of refusing.
    assert!(
        row_text(session.run("EXPLAIN ANALYZE (SELECT a FROM t) INTERSECT (SELECT a FROM t)"))
            .iter()
            .any(|row| row[0].contains("HashJoin")
                && row.iter().any(|cell| cell.contains("semi join"))),
        "the INTERSECT analyze must plan through the common physical path"
    );
    // Go preprocess: `[planner:1791]Unknown EXPLAIN format name: 'bogus'`.
    crate::tests_support::assert_err(
        session.run("EXPLAIN FORMAT = 'bogus' SELECT * FROM t"),
        1791,
        "Unknown EXPLAIN format name: 'bogus'",
    );
}

#[test]
fn explain_analyze_intersect_uses_the_common_physical_plan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE explain_intersect (a BIGINT PRIMARY KEY)")
        .unwrap();
    session
        .run("INSERT INTO explain_intersect VALUES (1),(2),(3)")
        .unwrap();

    let rows = row_text(session.run(
        "EXPLAIN ANALYZE (SELECT a FROM explain_intersect WHERE a <= 2) \
         INTERSECT (SELECT a FROM explain_intersect WHERE a >= 2)",
    ));
    assert!(
        rows.iter().any(|row| row[0].contains("Join")),
        "Go lowers INTERSECT to a physical semi join: {rows:?}"
    );
}

/// Predicate push-down does not change the plan EXPLAIN prints.
///
/// Captured from Go (`pkg/executor/zz_dump_pushdown_test.go`, mock store,
/// `explain format='brief'`): for `select a, b from t where a > 5`, for the
/// split `where a > 5 and b + 1 < 10`, and for the wholly unpushable
/// `where a > 5 or b < 10`, Go prints the SAME three-row shape --
/// `TableReader` over ONE `Selection` over `TableFullScan(10000.00)`. Go's
/// coprocessor accepts every one of those predicates, so its own split never
/// surfaces as a second, root-side `Selection`; only the estimate moves
/// (`3333.33` for the single `>`, `2666.67` for the split).
///
/// Strict projection elimination removes the identity projection here, as in
/// Go. The read is a cop task under its `TableReader`, so the shape matches
/// the capture.
#[test]
fn pushing_a_predicate_into_the_scan_keeps_the_captured_plan_shape() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();

    for (sql, printed) in [
        ("SELECT a, b FROM t WHERE a > 5", "gt(test.t.a, 5)"),
        (
            "SELECT a, b FROM t WHERE a > 5 OR b < 10",
            "or(gt(test.t.a, 5), lt(test.t.b, 10))",
        ),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN {sql}")));
        assert_eq!(rows.len(), 3, "{sql}");
        // Operator ids shift with the session's statement history; the
        // operator names are the pinned contract.
        assert!(rows[0][0].starts_with("TableReader"), "{sql}");
        assert_eq!(rows[0][2], "root", "{sql}");
        assert!(
            rows[0][4].starts_with("data:Selection"),
            "{sql}: {:?}",
            rows[0][4]
        );
        assert!(
            rows[1][0].ends_with("Selection_2") || rows[1][0].contains("Selection"),
            "{sql}"
        );
        assert_eq!(rows[1][2], "cop[tikv]", "{sql}");
        assert_eq!(rows[1][4], printed, "{sql}");
        assert!(rows[2][0].contains("TableFullScan"), "{sql}");
        assert_eq!(rows[2][1], "10000.00", "{sql}");
        assert_eq!(rows[2][2], "cop[tikv]", "{sql}");
    }

    // Re-captured through gorun against the current pinned tree: BOTH
    // conditions push into the cop Selection (ast.Plus is in the pushdown
    // sets, infer_pushdown.go:198/304), giving the 3-row shape.
    let rows = row_text(session.run("EXPLAIN SELECT a, b FROM t WHERE a > 5 AND b + 1 < 10"));
    assert_eq!(rows.len(), 3);
    assert!(rows[0][0].starts_with("TableReader"));
    assert_eq!(rows[0][2], "root");
    assert!(rows[0][4].starts_with("data:Selection"));
    assert!(rows[1][0].contains("Selection"));
    assert_eq!(rows[1][2], "cop[tikv]");
    assert!(rows[1][4].starts_with("gt(test.t.a, 5), lt(plus(test.t.b, 1), 10)"));
    assert!(rows[2][0].contains("TableFullScan"));
    assert_eq!(rows[2][1], "10000.00");
    assert_eq!(rows[2][2], "cop[tikv]");
    // Go's captured estimates (gorun re-verified): the reader/copy selection
    // carries 2666.67; the full scan's 10000.00 is unchanged.
    assert_eq!(rows[0][1], "2666.67");
    assert_eq!(rows[2][1], "10000.00");

    // The single `>` keeps Go's captured 3333.33 estimate, which the split
    // must not disturb.
    let rows = row_text(session.run("EXPLAIN SELECT a, b FROM t WHERE a > 5"));
    assert_eq!(rows[0][1], "3333.33");
}

/// `EXPLAIN ANALYZE` over a scan that took the whole `WHERE`: the
/// `TableFullScan` still reports the rows it READ, not the rows the pushed
/// predicate let through.
///
/// This is the counter that would silently break if a filtering scan reported
/// its output as its scanned count: Go's capture for
/// `explain analyze select * from t where v > 2` over `(1,1),(2,2),(3,3),
/// (4,10)` is `4` for `TableFullScan` and `2` for `Selection`.
#[test]
fn a_filtering_scan_still_reports_the_rows_it_read() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,10)")
        .unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t WHERE v > 2"));
    // The allocator-suffixed IDs depend on the session's statement history,
    // so the operator names are matched by prefix, not by exact ID.
    assert!(
        rows[0][0].starts_with("TableReader"),
        "root reader: {:?}",
        rows[0][0]
    );
    assert!(
        rows[1][0].contains("Selection"),
        "the pushed predicate stays a cop Selection: {:?}",
        rows[1][0]
    );
    assert_eq!(rows[1][2], "2", "rows that passed the predicate");
    assert!(
        rows[2][0].contains("TableFullScan"),
        "the leaf is the full scan: {:?}",
        rows[2][0]
    );
    assert_eq!(rows[2][2], "4", "rows the scan read, before filtering");
}

/// `EXPLAIN` of a hash join, against a `pkg/executor` mock-store capture on
/// the same statistics-free schema (`TestZZDumpHashJoin`).
///
/// Every assertion below pins the join row's own `operator info` cell plus the
/// `(Build)`/`(Probe)` labels. Like Go, the labels now sit on reader rows,
/// whose access-object cells are empty; the table names live on their scan
/// children.
#[test]
fn explain_hash_join_operator_info_matches_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE hj1 (a INT, b INT, s VARCHAR(20))")
        .unwrap();
    session
        .run("CREATE TABLE hj2 (a INT, b INT, s VARCHAR(20))")
        .unwrap();

    // The join row, and which child carries which label.
    let join_shape = |session: &mut Session, sql: &str| -> Vec<String> {
        let rows = row_text(session.run(sql));
        let join = rows
            .iter()
            .find(|row| row[0].ends_with("HashJoin"))
            .expect("the plan has a HashJoin row");
        let mut out = vec![join[4].clone()];
        out.extend(
            rows.iter()
                .filter(|row| row[0].contains("(Build)") || row[0].contains("(Probe)"))
                .map(|row| format!("{} {}", label_of(&row[0]), row[3])),
        );
        out
    };

    // Captured: `inner join, equal:[eq(test.hj1.a, test.hj2.a)]`, with hj2
    // as `(Build)`. Go's stats-less enumeration reaches the RIGHT child as
    // the build side first for an inner join, and this tier has no
    // statistics to re-pick with.
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 JOIN hj2 ON hj1.a = hj2.a"
        ),
        vec![
            "inner join, equal:[eq(test.hj1.a, test.hj2.a)]",
            "(Build) ",
            "(Probe) ",
        ]
    );

    // An outer join names its LEFT child (`explainJoinLeftSide`, omitted for
    // an inner join) and builds on the NON-preserved side, so the preserved
    // side is the one being streamed.
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 LEFT JOIN hj2 ON hj1.a = hj2.a"
        ),
        vec![
            "left outer join, left side:TableReader, equal:[eq(test.hj1.a, test.hj2.a)]",
            "(Build) ",
            "(Probe) ",
        ]
    );
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 RIGHT JOIN hj2 ON hj1.a = hj2.a"
        ),
        vec![
            "right outer join, left side:TableReader, equal:[eq(test.hj1.a, test.hj2.a)]",
            "(Build) ",
            "(Probe) ",
        ]
    );

    // Multiple keys stay in `ON` order and are SPACE separated inside
    // `equal:[...]` -- Go writes no comma between them.
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 JOIN hj2 \
             ON hj1.a = hj2.a AND hj1.b = hj2.b"
        )[0],
        "inner join, equal:[eq(test.hj1.a, test.hj2.a) eq(test.hj1.b, test.hj2.b)]"
    );

    // A non-equi conjunct alongside an equal one is the residue the hash
    // table cannot index; it prints as `other cond:` and is still evaluated
    // per candidate pair.
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 JOIN hj2 \
             ON hj1.a = hj2.a AND hj1.b > hj2.b"
        )[0],
        "inner join, equal:[eq(test.hj1.a, test.hj2.a)], other cond:gt(test.hj1.b, test.hj2.b)"
    );

    // No equal condition at all: `CARTESIAN`, and the executor falls back to
    // the nested loop.
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 JOIN hj2 ON hj1.a > hj2.a"
        )[0],
        "CARTESIAN inner join, other cond:gt(test.hj1.a, test.hj2.a)"
    );
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 JOIN hj2"
        )[0],
        "CARTESIAN inner join"
    );

    // A string key hashes too (under the comparison collation's sort key).
    assert_eq!(
        join_shape(
            &mut session,
            "EXPLAIN FORMAT='brief' SELECT * FROM hj1 LEFT JOIN hj2 ON hj1.s = hj2.s"
        )[0],
        "left outer join, left side:TableReader, equal:[eq(test.hj1.s, test.hj2.s)]"
    );
}

fn label_of(drawn_name: &str) -> &'static str {
    if drawn_name.contains("(Build)") {
        "(Build)"
    } else {
        "(Probe)"
    }
}

/// The `estRows` a `Selection` over an UNANALYZED table prints, against the
/// numbers real TiDB prints for the same statements.
///
/// `tidb_planner`'s `selectivity_pseudo_source` pins the same 16 shapes at the
/// arithmetic's own entry points, from a repo-root `gorun` capture on
/// `create table t(a int, b int, c varchar(32), d int unique, e int, f int)`
/// with no `ANALYZE`. This is the LIVE half: the same numbers reached by
/// running `EXPLAIN` through the session, so the wiring cannot rot while the
/// leaves keep passing.
///
/// This is the ONLY guard on these numbers. `difftests`' integration replay
/// compares a plan through `access_property`, which keeps the operator, the
/// access object, the range and `stats:pseudo` and drops `estRows` on the
/// floor -- so its divergence ratchet cannot see an estimate move in either
/// direction, and did not move when these fifteen numbers were corrected.
///
/// The one number that does not match is named at the bottom.
#[test]
fn explain_est_rows_on_an_unanalyzed_table() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a int, b int, c varchar(32), d int unique, e int, f int)")
        .unwrap();

    /// The `estRows` of the `Selection` the driver builds over the scan.
    fn est_rows(session: &mut Session, where_clause: &str) -> String {
        let rows = row_text(session.run(&format!("EXPLAIN SELECT * FROM t WHERE {where_clause}")));
        let selection = rows
            .iter()
            .find(|row| row[0].contains("Selection"))
            .unwrap_or_else(|| panic!("no Selection row for {where_clause}"));
        selection[1].clone()
    }

    // Every right-hand string below is TiDB's own printed estRows.
    let pinned = [
        // One equality is the control: a single node, no combination at all.
        ("a = 1", "10.00"),
        // The product, then the one-row floor: 0.001^2 and 0.001^3 both land
        // under 1/10000, which is why TiDB prints 1.00 for both. A MINIMUM
        // over the per-operator rates -- what this path used before the
        // wiring -- prints 10.00 here for every one of the three.
        ("a = 1 and b = 2", "1.00"),
        ("a = 1 and b = 2 and e = 3", "1.00"),
        ("a in (1,2,3)", "30.00"),
        ("a in (1,2,3) and b in (4,5)", "1.00"),
        ("a > 1", "3333.33"),
        // The product loop is the only thing separating 3333.33 from 1111.11.
        ("a > 1 and b > 2", "1111.11"),
        ("a between 1 and 5", "250.00"),
        ("a between 1 and 5 and b between 2 and 9", "6.25"),
        // A PREFIX `LIKE` builds a bounded range, so it is an ordinary
        // between-rate node rather than a leftover default.
        ("c like 'a%'", "250.00"),
        ("a = 1 and c like 'a%'", "1.00"),
        // A non-prefix `LIKE` builds no range. With TopN-assisted estimation
        // on (the variable is 0), Go master (d7b9722adca) guesses it from
        // the pattern: one literal is 0.8, NOT LIKE 1 - 0.8 (gorun-master).
        ("c like '%a%'", "8000.00"),
        ("c not like '%a%'", "2000.00"),
        // The leftover block charges its minimum ONCE for the whole remaining
        // mask, not once per condition: two of them still print 8000.00.
        ("c like '%a%' and c like '%b%'", "8000.00"),
        // No range for either column: one leftover `Other` at 0.8.
        ("a + b > 1", "8000.00"),
    ];
    for (where_clause, expected) in pinned {
        assert_eq!(
            est_rows(&mut session, where_clause),
            expected,
            "{where_clause}"
        );
    }

    // Past 63 conditions `Selectivity` abandons the nodes and calls
    // `pseudoSelectivity` (`selectivity.go:69-73`), whose answer is a MINIMUM
    // over the per-operator rates.
    let not_equal: Vec<String> = (0..64).map(|value| format!("a != {value}")).collect();
    let not_equal = not_equal.join(" and ");
    // `ne` matches neither switch arm, so `minFactor` never leaves 0.8.
    assert_eq!(est_rows(&mut session, &not_equal), "8000.00", "64 x a != k");
    // One ordering predicate drops it to 1/pseudoLessRate. This is the
    // assertion that PROVES the >63 arm is the one running: the node path
    // would charge 1/3 for `b > 3` and 0.8 for the leftover 64 and print
    // 2666.67.
    assert_eq!(
        est_rows(&mut session, &format!("{not_equal} and b > 3")),
        "3333.33",
        "64 x a != k and b > 3"
    );
    // An equality on the UNIQUE column `d`. TiDB prints 1.00 via
    // `pseudoSelectivity`'s `1/RealtimeCount` shortcut; this tier reaches the
    // same 1.00 by COSTING the unique index and letting the range scan
    // consume the condition, so the printed number agrees while the row above
    // it does not.
    assert_eq!(
        est_rows(&mut session, &format!("{not_equal} and d = 7")),
        "1.00",
        "64 x a != k and d = 7"
    );

    // `sel(A or B) = sel(A) + sel(B) - sel(A)*sel(B)` (`selectivity.go:331`),
    // the recursive DNF estimate, now reached on the pseudo path too: the
    // `Disjunction` carries its own estimate into the leftover block and
    // covers itself instead of taking the 0.8 factor (which printed 8000.00).
    assert_eq!(est_rows(&mut session, "a = 1 or b = 2"), "19.99");

    // Every predicate on ONE column merges into ONE range set before it is
    // estimated -- Go's node loop walks the DEDUPLICATED columns and runs
    // `getMaskAndRanges` over the whole condition list per column
    // (`selectivity.go:98-113`). A per-conjunct product instead multiplies
    // two independent half-lines and says 1107.78 here.
    let per_column = [
        ("a >= 3 and a <= 7", "250.00"),
        // The intersection keeps only the tighter bound, so this is `a > 5`
        // alone; a product would print 1111.11.
        ("a > 3 and a > 5", "3333.33"),
        // `IN` and an ordering predicate on one column intersect too:
        // `[2,2], [3,3]`, not three points. A product prints 30.00.
        ("a in (1,2,3) and a > 1", "20.00"),
        // Two columns still multiply -- the independence assumption is
        // between COLUMNS, not between conjuncts.
        ("a > 3 and b < 5", "1107.78"),
        ("a >= 3 and a <= 7 and b >= 3 and b <= 7", "6.25"),
        // A prefix LIKE is a range on its own column, so it merges with the
        // other column's node exactly like any other predicate.
        ("a >= 3 and a <= 7 and c like 'q%'", "6.25"),
        ("a < 5 and (b > 8 or b < 2)", "2212.23"),
        ("a <> 3 and a <> 5", "6906.67"),
    ];
    for (where_clause, expected) in per_column {
        assert_eq!(
            est_rows(&mut session, where_clause),
            expected,
            "{where_clause}"
        );
    }
}

/// Go `findBestTask`'s empty-range short-circuit: a chosen path whose range
/// list is EMPTY is a `PhysicalTableDual` with `rows:0`, not a scan printed
/// with an empty `range:` cell.
///
/// The schema is `tests/integrationtest/t/util/ranger.test`'s own, and it is
/// the UNSIGNED key part that makes the case reachable: `a < -1` over a
/// SIGNED column is the ordinary range `[-inf,-1)`, so a fixture that dropped
/// `UNSIGNED` would pass this test for the wrong reason. Recorded by TiDB in
/// `tests/integrationtest/r/util/ranger.result`:
///
/// ```text
/// explain format = 'plan_tree' select * from t1 use index(a) where a < -1;
/// TableDual  root    rows:0
/// ```
///
/// Go discards the operators above the read too, since the whole
/// `DataSource` task becomes the dual. The local fast path does the same.
#[test]
fn an_empty_index_range_is_a_table_dual_not_a_scan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a DECIMAL UNSIGNED, KEY(a))")
        .unwrap();
    session.run("INSERT INTO t1 VALUES (0), (NULL)").unwrap();

    for where_clause in ["a < -1", "a <= -1", "a = -1"] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN FORMAT = 'brief' SELECT * FROM t1 USE INDEX(a) WHERE {where_clause}"
        )));
        let leaf = rows.last().expect("a plan has at least one row");
        assert_eq!(leaf[0], "TableDual", "{where_clause}: {rows:?}");
        assert_eq!(leaf[4], "rows:0", "{where_clause}");
        // The rows were already right and must stay right.
        assert!(
            row_text(session.run(&format!(
                "SELECT * FROM t1 USE INDEX(a) WHERE {where_clause}"
            )))
            .is_empty()
        );
    }

    // The CONTROL: a bound the unsigned domain can satisfy still reads the
    // index over a real range. A change that promoted every `USE INDEX` path
    // to a dual would pass the loop above and fail here.
    let rows = row_text(
        session.run("EXPLAIN FORMAT = 'brief' SELECT * FROM t1 USE INDEX(a) WHERE a > -1"),
    );
    let leaf = rows.last().expect("a plan has at least one row");
    assert_eq!(leaf[0], "└─IndexRangeScan");
    assert_eq!(leaf[4], "range:[0,+inf], keep order:false, stats:pseudo");
    assert_eq!(
        row_text(session.run("SELECT * FROM t1 USE INDEX(a) WHERE a > -1")),
        [["0"]]
    );
}

/// Open-interval ranges survive a NON-COVERING read, identically to a covering
/// one.
///
/// This is a MEASURED NEGATIVE, kept as a test because the claim it refutes --
/// "no open-interval range is built for a non-covering read" -- has been chased
/// twice. It is not true anywhere that could be found. Coveringness is not an
/// input to range building at all: the pairs below differ only in whether the
/// projection can be served from the index, and they produce byte-identical
/// `range:` cells.
///
/// The measurement, over `d (a, b, c)` with `KEY ia(a)` and `KEY iab(a,b)`:
///
/// ```text
/// SELECT * FROM d USE INDEX(ia)  WHERE a > 5          range:(5,+inf]      non-covering
/// SELECT a FROM d USE INDEX(ia)  WHERE a > 5          range:(5,+inf]      covering
/// SELECT * FROM d USE INDEX(ia)  WHERE a >= 5         range:[5,+inf]
/// SELECT * FROM d USE INDEX(ia)  WHERE a < 5          range:[-inf,5)
/// SELECT * FROM d USE INDEX(ia)  WHERE a > 5 AND a < 9  range:(5,9)
/// SELECT * FROM d USE INDEX(iab) WHERE a = 1 AND b > 5  range:(1 5,1 +inf]  non-covering
/// SELECT c FROM d USE INDEX(iab) WHERE a = 1 AND b > 5  range:(1 5,1 +inf]  non-covering
/// SELECT * FROM d USE INDEX(ia)  WHERE a != 5         range:[-inf,5), (5,+inf]
/// ```
///
/// What DOES still fall back to a full scan is a different mechanism, and
/// naming it here is the point of writing this down: `SELECT * FROM d WHERE
/// a > 5` with no hint picks a `TableFullScan`, because under pseudo stats the
/// double read costs more than the scan. That is access-path SELECTION, not
/// range building -- the range exists and is correct the moment the path is
/// chosen, as the `USE INDEX` line directly above it shows. The one remaining
/// `!=` divergence in `util/ranger` is the same kind: a `!=` inside a join
/// `ON` clause, where the path is never considered, not where the range comes
/// out empty. The last line above proves `!=` itself lowers to its two open
/// intervals.
#[test]
fn open_interval_ranges_do_not_depend_on_a_read_being_covering() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE d (a INT, b INT, c INT, KEY ia(a), KEY iab(a,b))")
        .unwrap();
    let scan_of = |session: &mut Session, query: &str, operator: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN FORMAT = 'brief' {query}")));
        rows.into_iter()
            .find(|row| row[0].contains(operator))
            .unwrap_or_else(|| panic!("{query} has no {operator}"))
    };
    for (query, expected) in [
        (
            "SELECT * FROM d USE INDEX(ia) WHERE a > 5",
            "range:(5,+inf]",
        ),
        (
            "SELECT a FROM d USE INDEX(ia) WHERE a > 5",
            "range:(5,+inf]",
        ),
        (
            "SELECT * FROM d USE INDEX(ia) WHERE a >= 5",
            "range:[5,+inf]",
        ),
        (
            "SELECT * FROM d USE INDEX(ia) WHERE a < 5",
            "range:[-inf,5)",
        ),
        (
            "SELECT * FROM d USE INDEX(ia) WHERE a > 5 AND a < 9",
            "range:(5,9)",
        ),
        (
            "SELECT * FROM d USE INDEX(iab) WHERE a = 1 AND b > 5",
            "range:(1 5,1 +inf]",
        ),
        (
            "SELECT c FROM d USE INDEX(iab) WHERE a = 1 AND b > 5",
            "range:(1 5,1 +inf]",
        ),
        (
            "SELECT * FROM d USE INDEX(ia) WHERE a != 5",
            "range:[-inf,5), (5,+inf]",
        ),
    ] {
        let range = scan_of(&mut session, query, "IndexRangeScan");
        assert!(
            range[4].starts_with(expected),
            "{query} gave {}, expected it to start with {expected}",
            range[4],
        );
    }

    // The control, and the thing that is genuinely different: WITHOUT the
    // hint, the same predicate takes a full scan on cost grounds. If range
    // building ever did depend on coveringness, this line would be the only
    // one above that still passed.
    scan_of(&mut session, "SELECT * FROM d WHERE a > 5", "TableFullScan");
}

/// Go `cardinality.EstimateFullJoinRowCount`, which
/// `tidb_executor::plan_trace` now calls for the `HashJoin` row that used to
/// print `N/A`.
///
/// Each right-hand string is TiDB's own printed `estRows` for the same
/// statement on the same schema, captured with `gorun`. Two of the three
/// shapes agree exactly; the equi-join shapes are 0.1% high for ONE reason,
/// named on its assertion.
#[test]
fn explain_est_rows_for_a_join() {
    let mut session = Session::new();
    session.run("CREATE TABLE j1(a int, b int)").unwrap();
    session.run("CREATE TABLE j2(a int, b int)").unwrap();

    fn join_est(session: &mut Session, sql: &str) -> String {
        let rows = row_text(session.run(&format!("EXPLAIN {sql}")));
        let join = rows
            .iter()
            .find(|row| row[0].contains("HashJoin"))
            .unwrap_or_else(|| panic!("no HashJoin row for {sql}"));
        join[1].clone()
    }

    // EXACT. A Cartesian product is `leftRows * rightRows` and needs no
    // statistics at all -- and TiDB derives no null-rejecting filter under a
    // join with no join key, so both sides are the same 10000 here as there.
    assert_eq!(
        join_est(&mut session, "SELECT * FROM j1, j2"),
        "100000000.00"
    );

    // TiDB rewrites an equi-join's nullable keys with `not(isnull(k))`
    // before estimating: one key leaves 9990 rows on each side.
    for equi in [
        "SELECT * FROM j1 JOIN j2 ON j1.a = j2.a",
        "SELECT * FROM j1 LEFT JOIN j2 ON j1.a = j2.a",
    ] {
        assert_eq!(join_est(&mut session, equi), "12487.50", "{equi}");
    }
    // TWO nullable keys leave 9980.01 rows per side; the join NDV remains the
    // maximum over the keys rather than their product.
    assert_eq!(
        join_est(
            &mut session,
            "SELECT * FROM j1 JOIN j2 ON j1.a = j2.a AND j1.b = j2.b"
        ),
        "12475.01"
    );

    // A non-equality `ON` is a CARTESIAN join with an `other cond:`, so it
    // takes the product arm. TiDB prints 99800100.00 = 9990 * 9990: `gt`
    // rejects nulls, so its rewrite fires here too.
    assert_eq!(
        join_est(&mut session, "SELECT * FROM j1 JOIN j2 ON j1.a > j2.a"),
        "99800100.00"
    );

    // An ANALYZEd side contributes its real row count and histogram NDV.
    session
        .run("INSERT INTO j1 VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    session.run("ANALYZE TABLE j1").unwrap();
    assert_eq!(
        join_est(&mut session, "SELECT * FROM j1 JOIN j2 ON j1.a = j2.a"),
        "3.75"
    );
}

/// `id IS NULL` over an INTEGER PRIMARY KEY selects nothing, and the plan says
/// so instead of reading the whole table.
///
/// Go `points2TableRanges` (`pkg/util/ranger/ranger.go:466`) passes
/// `skipNull = true` into `convertPointsInPlace`, which DROPS any interval
/// whose END point is `KindNull` (`:102-104`) while converting a NULL START
/// point to the domain minimum, inclusive. A row handle is never NULL, so the
/// `[NULL, NULL]` pair `IS NULL` produces leaves zero ranges.
///
/// This tier mapped the NULL high bound to `i64::MAX` instead, so the pair
/// became `[MinInt64, MaxInt64]` -- the RIGHT rows (the `WHERE` above still
/// filters) read the MOST EXPENSIVE possible way. Captured:
///
/// ```text
/// explain select * from t where id is null      TableDual_6 | 0.00 | rows:0
/// explain select * from t where id <=> null     TableDual_5 | 1.00 | rows:0
/// explain select * from t where id is not null  TableReader -> TableFullScan
/// select * from t where id is null              (no rows)
/// ```
///
/// `IS NOT NULL` is the control: it must STAY a full scan, because dropping
/// every NULL-ended interval there would be dropping nothing.
#[test]
fn an_is_null_on_an_integer_handle_is_a_table_dual_not_a_full_scan() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO t VALUES (1,10),(2,20)").unwrap();

    for where_clause in ["id IS NULL", "id <=> NULL"] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN FORMAT = 'brief' SELECT * FROM t WHERE {where_clause}"
        )));
        let leaf = rows.last().expect("a plan has at least one row");
        assert!(leaf[0].ends_with("TableDual"), "{where_clause}: {leaf:?}");
        assert_eq!(leaf[4], "rows:0", "{where_clause}");
        assert!(row_text(session.run(&format!("SELECT * FROM t WHERE {where_clause}"))).is_empty());
    }

    // The control: `IS NOT NULL` keeps its full scan and its rows.
    let rows =
        row_text(session.run("EXPLAIN FORMAT = 'brief' SELECT * FROM t WHERE id IS NOT NULL"));
    assert!(
        rows.iter().any(|r| r[0].ends_with("TableFullScan")),
        "{rows:?}"
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t WHERE id IS NOT NULL")),
        [["1", "10"], ["2", "20"]]
    );
}

/// `LIKE 'abc_%'` excludes its LOW bound on a NON-PAD-SPACE collation, and
/// keeps it on a PAD SPACE one.
///
/// Go `newBuildFromPatternLike` (`pkg/util/ranger/points.go:775-788`) sets
/// `exclude = true` for a `_` wildcard -- the prefix is strictly shorter than
/// anything that matches -- but ONLY when `!collate.IsPadSpaceCollation`.
/// Under a PAD SPACE collation the stored index key has its trailing spaces
/// trimmed, so `'abc'` and `'abc   '` share a key and excluding the bound
/// would MISS a matching row.
///
/// `IsPadSpaceCollation` (`pkg/util/collate/collate.go:363`) is a three-name
/// exception list -- `binary`, `utf8mb4_0900_ai_ci`, `utf8mb4_0900_bin` -- and
/// `binary` being one of them is what makes a `VARBINARY` key take the
/// exclusive bound. A comment here used to claim TiDB's own default
/// collations all pad, which is true of `utf8mb4_bin` and false of `binary`.
///
/// Captured:
///
/// ```text
/// create table b(a varbinary(20), key(a));
/// explain select * from b where a like 'abc_%'   range:("abc","abd")
/// explain select * from b where a like 'abc%'    range:["abc","abd")
/// create table c(a varchar(20), key(a));
/// explain select * from c where a like 'abc_%'   range:["abc","abd")
/// ```
#[test]
fn a_like_underscore_excludes_its_low_bound_only_on_a_non_pad_collation() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE b (a VARBINARY(20), KEY(a))")
        .unwrap();
    session
        .run("CREATE TABLE c (a VARCHAR(20), KEY(a))")
        .unwrap();
    session
        .run("INSERT INTO b VALUES ('abc'), ('abcd'), ('abd')")
        .unwrap();
    session
        .run("INSERT INTO c VALUES ('abc'), ('abcd'), ('abd')")
        .unwrap();

    let range_of = |session: &mut Session, sql: &str| -> String {
        row_text(session.run(sql))
            .into_iter()
            .find_map(|row| {
                row.iter()
                    .find(|cell| cell.starts_with("range:"))
                    .map(|cell| cell.split(',').take(2).collect::<Vec<_>>().join(","))
            })
            .unwrap_or_else(|| panic!("no range in the plan for `{sql}`"))
    };

    // `binary` is NOT a PAD SPACE collation: the low bound is EXCLUSIVE.
    assert_eq!(
        range_of(
            &mut session,
            "EXPLAIN FORMAT = 'brief' SELECT * FROM b USE INDEX(a) WHERE a LIKE 'abc_%'"
        ),
        "range:(\"abc\",\"abd\")"
    );
    // `%` alone never excludes, on either collation.
    assert_eq!(
        range_of(
            &mut session,
            "EXPLAIN FORMAT = 'brief' SELECT * FROM b USE INDEX(a) WHERE a LIKE 'abc%'"
        ),
        "range:[\"abc\",\"abd\")"
    );
    // `utf8mb4_bin` PADS: the bound stays inclusive.
    assert_eq!(
        range_of(
            &mut session,
            "EXPLAIN FORMAT = 'brief' SELECT * FROM c USE INDEX(a) WHERE a LIKE 'abc_%'"
        ),
        "range:[\"abc\",\"abd\")"
    );

    // The narrower range must not lose a row: `LIKE` still runs above the
    // scan, so both tables answer the same set.
    assert_eq!(
        row_text(session.run("SELECT a FROM b USE INDEX(a) WHERE a LIKE 'abc_%'")),
        [["abcd"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM c USE INDEX(a) WHERE a LIKE 'abc_%'")),
        [["abcd"]]
    );
}

/// `a IS NULL` over a `NOT NULL` INDEX column plans a `TableDual`, the index
/// sibling of the integer-handle case above.
///
/// Go `points2Ranges` (`pkg/util/ranger/ranger.go:129`) passes
/// `skipNull = mysql.HasNotNullFlag(newTp.GetFlag())` into
/// `convertPointsInPlace`, which then drops any interval ending at NULL. Only
/// the FIRST index column gets this: `appendPoints2Ranges` (`:295`) passes
/// `false`, because a NULL there is a real key byte inside a wider range.
///
/// This tier's `points_2_ranges` had no nullability input at all, so
/// `a IS NULL` on a `NOT NULL` key scanned `[NULL,NULL]` -- a range no row can
/// live in, read anyway. Captured:
///
/// ```text
/// create table nn(id int primary key, a int not null, key(a));
/// explain select * from nn use index(a) where a is null
///   TableDual_6 | 0.00 | root | | rows:0
/// ```
#[test]
fn an_is_null_on_a_not_null_index_column_is_a_table_dual() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE nn (id INT PRIMARY KEY, a INT NOT NULL, KEY(a))")
        .unwrap();
    session
        .run("CREATE TABLE nu (id INT PRIMARY KEY, a INT, KEY(a))")
        .unwrap();
    session.run("INSERT INTO nn VALUES (1,10)").unwrap();
    session
        .run("INSERT INTO nu VALUES (1,10),(2,NULL)")
        .unwrap();

    let rows = row_text(
        session.run("EXPLAIN FORMAT = 'brief' SELECT * FROM nn USE INDEX(a) WHERE a IS NULL"),
    );
    let leaf = rows.last().expect("a plan has at least one row");
    assert!(leaf[0].ends_with("TableDual"), "{leaf:?}");
    assert_eq!(leaf[4], "rows:0");
    assert!(row_text(session.run("SELECT * FROM nn USE INDEX(a) WHERE a IS NULL")).is_empty());

    // The control: a NULLABLE key keeps its `[NULL,NULL]` range and its row,
    // because there the interval really can hold one.
    let rows = row_text(
        session.run("EXPLAIN FORMAT = 'brief' SELECT * FROM nu USE INDEX(a) WHERE a IS NULL"),
    );
    let leaf = rows.last().expect("a plan has at least one row");
    assert!(leaf[0].ends_with("IndexRangeScan"), "{leaf:?}");
    assert!(leaf[4].starts_with("range:[NULL,NULL]"), "{leaf:?}");
    assert_eq!(
        row_text(session.run("SELECT id FROM nu USE INDEX(a) WHERE a IS NULL")),
        [["2"]]
    );
}

/// Go's table-scan penalty (`getTableScanPenalty`,
/// `pkg/planner/core/plan_cost_ver2.go`, ported in
/// `tidb_executor::access_cost::table_scan_penalty_rows`) charges a
/// full-range table scan a SECOND scan's worth of rows whenever the
/// statistics behind it cannot be trusted -- pseudo, stale, or outrun by
/// `modify_count`. Under pseudo statistics a covering index and the table it
/// covers cost within a few percent of each other, so this penalty is the
/// whole reason real TiDB reads the index.
///
/// Every row below was captured from a real TiDB session through
/// `rust/difftests/gorun`:
///
/// ```text
/// create table t(a bigint, b bigint, key idx(a, b));
/// explain format = 'plan_tree' select * from t;
///   IndexReader        root       index:IndexFullScan
///   └─IndexFullScan    cop[tikv]  table:t, index:idx(a, b)  keep order:false, stats:pseudo
///
/// create table t2(a bigint, b bigint, c bigint, key kb(b));
/// explain format = 'plan_tree' select * from t2;
///   TableReader        root       data:TableFullScan
///   └─TableFullScan    cop[tikv]  table:t2  keep order:false, stats:pseudo
/// explain format = 'plan_tree' select b from t2;
///   IndexReader        root       index:IndexFullScan
///   └─IndexFullScan    cop[tikv]  table:t2, index:kb(b)  keep order:false, stats:pseudo
///
/// create table t3(a bigint primary key, b bigint, c varchar(40));
/// explain format = 'plan_tree' select * from t3 where a > 5;
///   TableReader        root       data:TableRangeScan
///   └─TableRangeScan   cop[tikv]  table:t3  range:(5,+inf], keep order:false, stats:pseudo
/// ```
///
/// The three NEGATIVE rows are the acceptance criterion, not a footnote. The
/// recorded TiDB plans this workspace replays contain roughly nine full scans
/// for every index read, so a penalty that merely made indexes attractive
/// would trade a large body of correct agreements for divergences. `t2` reads
/// its table for `SELECT *` because `kb(b)` covers nothing of `c` and a full
/// index scan plus a row lookup can never beat the scan it would do anyway;
/// the same index wins the moment the statement reads only `b`. And a table
/// path the ranger NARROWED is exempt outright (Go's `hasFullRangeScan`),
/// because the range is the evidence the penalty exists to demand.
#[test]
fn a_full_table_scan_under_pseudo_stats_pays_gos_risk_penalty() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT, b BIGINT, KEY idx(a, b))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (a BIGINT, b BIGINT, c BIGINT, KEY kb(b))")
        .unwrap();
    session
        .run("CREATE TABLE t3 (a BIGINT PRIMARY KEY, b BIGINT, c VARCHAR(40))")
        .unwrap();

    let leaf = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(sql));
        let last = rows.last().expect("a plan has at least one row").clone();
        (last[0].clone(), last[3].clone(), last[4].clone())
    };

    // The whole row is covered by `idx(a, b)`, so the penalty decides it.
    let (name, object, info) = leaf(&mut session, "EXPLAIN SELECT * FROM t");
    assert!(name.contains("IndexFullScan"), "{name}");
    assert_eq!(object, "table:t, index:idx(a, b)");
    assert_eq!(info, "keep order:false, stats:pseudo");

    // NEGATIVE: `kb(b)` does not cover `c`, so the double read loses and the
    // penalized scan is still the cheapest path there is.
    let (name, object, _) = leaf(&mut session, "EXPLAIN SELECT * FROM t2");
    assert!(name.contains("TableFullScan"), "{name}");
    assert_eq!(object, "table:t2");

    // The same index, the same penalty, a narrower read: now it covers.
    let (name, object, _) = leaf(&mut session, "EXPLAIN SELECT b FROM t2");
    assert!(name.contains("IndexFullScan"), "{name}");
    assert_eq!(object, "table:t2, index:kb(b)");

    // NEGATIVE: a NARROWED table path is exempt from the penalty, and a table
    // with no index has nothing to lose to anyway.
    let (name, _, info) = leaf(&mut session, "EXPLAIN SELECT * FROM t3 WHERE a > 5");
    assert!(name.contains("TableRangeScan"), "{name}");
    assert!(info.starts_with("range:(5,+inf]"), "{info}");
    let (name, object, _) = leaf(&mut session, "EXPLAIN SELECT * FROM t3");
    assert!(name.contains("TableFullScan"), "{name}");
    assert_eq!(object, "table:t3");

    // The exemption where it can actually be OBSERVED: a wide table whose
    // narrowed handle range still loses to a covering index the moment the
    // penalty is charged to it. Captured TiDB:
    //
    // ```text
    // create table t4(a bigint primary key, b bigint,
    //                 c varchar(255), d varchar(255), key kb(b));
    // explain format = 'plan_tree' select b from t4 where a > 5;
    //   TableReader        root       data:Projection
    //   └─Projection       cop[tikv]  test.t4.b
    //     └─TableRangeScan cop[tikv]  table:t4  range:(5,+inf], keep order:false, stats:pseudo
    // ```
    //
    // `kb(b)` covers `{b, a}` and would be read whole; the range reads a
    // third of a wide row. Go charges the range NOTHING, so the range wins.
    session
        .run(
            "CREATE TABLE t4 (a BIGINT PRIMARY KEY, b BIGINT, \
             c VARCHAR(255), d VARCHAR(255), KEY kb(b))",
        )
        .unwrap();
    let (name, object, info) = leaf(&mut session, "EXPLAIN SELECT b FROM t4 WHERE a > 5");
    assert!(name.contains("TableRangeScan"), "{name}");
    assert_eq!(object, "table:t4");
    assert!(info.starts_with("range:(5,+inf]"), "{info}");
}

/// Go `pkg/statistics/integration_test.go::TestOutdatedStatsCheck`: stale
/// analyzed statistics become pseudo only for a session that enables
/// `tidb_enable_pseudo_for_outdated_stats`. The denominator is the histogram's
/// analyzed row count (20), not the current `stats_meta.count` (35), so 15
/// modifications cross Go's strict `> 0.7` threshold.
#[test]
fn outdated_statistics_follow_the_session_pseudo_switch() {
    struct RestoreOutdatedRatio(f64);
    impl Drop for RestoreOutdatedRatio {
        fn drop(&mut self) {
            tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.store(self.0);
        }
    }

    let _restore = RestoreOutdatedRatio(tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.load());
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    session
        .run(
            "INSERT INTO t VALUES (1),(1),(1),(1),(1),(1),(1),(1),(1),(1),\
             (1),(1),(1),(1),(1),(1),(1),(1),(1),(1)",
        )
        .unwrap();
    session.run("ANALYZE TABLE t").unwrap();

    let shared = session.shared_catalog();
    {
        let mut catalog = shared.lock().unwrap();
        let table_id = match catalog.table_mut_in("test", "t").unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => table.table_id(),
            _ => panic!("t is not a KV table"),
        };
        let mut statistics = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap().copy_as(tidb_stats::CopyIntent::AllDataWritable);
        statistics.hist_coll.realtime_count = 35;
        statistics.hist_coll.modify_count = 15;
        session.publish_table_statistics_for_test(&catalog, table_id, &statistics);
    }

    let scan_info = |session: &mut Session| {
        row_text(session.run("EXPLAIN SELECT * FROM t WHERE a = 1"))
            .into_iter()
            .find(|row| row[0].contains("Scan"))
            .expect("scan row")[4]
            .clone()
    };
    tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.store(10.0);
    assert!(!scan_info(&mut session).contains("stats:pseudo"));
    session
        .run("SET SESSION tidb_enable_pseudo_for_outdated_stats = ON")
        .unwrap();
    assert!(!scan_info(&mut session).contains("stats:pseudo"));

    tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.store(0.7);
    assert!(scan_info(&mut session).contains("stats:pseudo"));

    session
        .run("SET SESSION tidb_enable_pseudo_for_outdated_stats = OFF")
        .unwrap();
    assert!(!scan_info(&mut session).contains("stats:pseudo"));
}

/// The columns a covering test reads are the ones the statement STILL needs
/// after Go's `rule_column_pruning` -- and Go's pruner walks a correlated
/// subquery like any other expression, so a column named only inside one is
/// the DataSource's whole demand.
///
/// This tier's exact column pruner
/// (`tidb_executor::column_prune::prunable_columns`) cannot answer that: it
/// NARROWS the scan's output, so it must be exact in both directions and
/// refuses every shape it cannot prove, a subquery above all -- and a refusal
/// reads as "every column", which makes no index cover and hands the full
/// scan the win by construction. The cost model therefore reads the
/// over-approximating leaf walk instead
/// (`tidb_executor::driver::leaf_demand`), the same one a leaf of a
/// multi-table `FROM` already used.
///
/// Captured from a real TiDB session through `rust/difftests/gorun`:
///
/// ```text
/// create table t1 (c1 int primary key, c2 int, c3 int, index kc2 (c2));
/// create table t2 (c1 int, c2 int);
///
/// explain format = 'plan_tree' select c2 = (select c2 from t2 where t2.c1 = t1.c1) from t1;
///   Projection            root       eq(test.t1.c2, test.t2.c2)->Column
///   └─Apply               root       CARTESIAN left outer join, left side:IndexReader
///     ├─IndexReader(Build)  root     index:IndexFullScan
///     │ └─IndexFullScan   cop[tikv]  table:t1, index:kc2(c2)  keep order:false, stats:pseudo
///     ...
///
/// explain format = 'plan_tree' select c3 = (select c2 from t2 where t2.c1 = t1.c1) from t1;
///   ...
///     ├─TableReader(Build)  root     data:TableFullScan
///     │ └─TableFullScan   cop[tikv]  table:t1  keep order:false, stats:pseudo
///     ...
/// ```
///
/// The negative row is the acceptance criterion: reading `c3` instead of `c2`
/// leaves `kc2(c2)` short of the row by exactly one column, and the same
/// statement shape then reads the table. So the index is chosen because it
/// covers what is read, not because a subquery is present.
#[test]
fn a_correlated_subquerys_columns_decide_whether_an_index_covers() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (c1 INT PRIMARY KEY, c2 INT, c3 INT, INDEX kc2 (c2))")
        .unwrap();
    session.run("CREATE TABLE t2 (c1 INT, c2 INT)").unwrap();

    // The outer `t1` reads `c1` (through the correlated `t2.c1 = t1.c1`) and
    // `c2`; `kc2(c2)` stores both, because `c1` is the row handle.
    let (name, object) = scan_of(
        &mut session,
        "EXPLAIN SELECT c2 = (SELECT c2 FROM t2 WHERE t2.c1 = t1.c1) FROM t1",
        "table:t1",
    );
    assert!(name.contains("IndexFullScan"), "{name}");
    assert_eq!(object, "table:t1, index:kc2(c2)");

    // NEGATIVE: `c3` is not in the index and is not the handle.
    let (name, object) = scan_of(
        &mut session,
        "EXPLAIN SELECT c3 = (SELECT c2 FROM t2 WHERE t2.c1 = t1.c1) FROM t1",
        "table:t1",
    );
    assert!(name.contains("TableFullScan"), "{name}");
    assert_eq!(object, "table:t1");
}

/// Go's index-force penalty is STATEMENT-wide, not per table.
/// `getGeneralAttributesFromPaths` (`pkg/planner/core/stats.go`) raises
/// `StmtCtx.SetIndexForce()` the moment ANY `AccessPath` of the statement is
/// `path.Forced`, and `getTableScanPenalty` then charges a second scan's
/// worth of rows to EVERY full table scan of that statement -- including one
/// over a table no hint ever named. `StatementContext`'s own field comment
/// says it: "indexForce is set if any table in the query has a force or use
/// index applied".
///
/// The statement below is `tests/integrationtest/t/subquery.test`'s own, and
/// the positive row is TiDB's recording of it
/// (`tests/integrationtest/r/subquery.result`):
///
/// ```text
/// create table t(a int primary key, b int, c int, d int, index idx(b,c,d));
/// insert into t values(1,1,1,1),(2,2,2,2),(3,2,2,2),(4,2,2,2),(5,2,2,2);
/// analyze table t;
///
/// explain format = 'plan_tree' select t.c in (select count(*) from t s use index(idx),
///     t t1 where s.b = 1 and s.c = 1 and s.d = t.a and s.a = t1.a) from t;
///   ...
///   ├─IndexReader(Build)  root       index:IndexFullScan
///   │ └─IndexFullScan     cop[tikv]  table:t, index:idx(b, c, d)  keep order:false
///   ...
/// ```
///
/// The negative row is the same statement with `use index(idx)` DELETED, and
/// nothing else changed; captured through `rust/difftests/gorun`:
///
/// ```text
///   │ └─TableFullScan     cop[tikv]  table:t   keep order:false
/// ```
///
/// The table is ANALYZED, so nothing else in `getTableScanPenalty` fires: the
/// statistics are neither pseudo, nor stale, nor outrun by `modify_count`.
/// With five analyzed rows the two paths over the OUTER `t` cost the same to
/// the cent (`explain format='verbose'` prints `123.64` for both readers), so
/// the tie-break keeps the table path -- and the hint on `s`, a different
/// occurrence of the same table, is the entire reason the recorded plan reads
/// the index over `t` instead.
#[test]
fn a_use_index_on_one_table_penalizes_every_other_full_scan_of_the_statement() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, d INT, INDEX idx(b, c, d))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES(1,1,1,1),(2,2,2,2),(3,2,2,2),(4,2,2,2),(5,2,2,2)")
        .unwrap();
    session.run("ANALYZE TABLE t").unwrap();

    // The hint names the inner `s`; the outer `t` has none of its own.
    let (name, object) = scan_of(
        &mut session,
        "EXPLAIN SELECT t.c IN (SELECT COUNT(*) FROM t s USE INDEX(idx), t t1 \
         WHERE s.b = 1 AND s.c = 1 AND s.d = t.a AND s.a = t1.a) FROM t",
        "table:t",
    );
    assert!(name.contains("IndexFullScan"), "{name}");
    assert_eq!(object, "table:t, index:idx(b, c, d)");

    // Three NEGATIVES, each the same statement with one thing changed, and
    // each reading `TableFullScan  cop[tikv]  table:t  keep order:false` in
    // TiDB (captured through `rust/difftests/gorun`).
    for inner in [
        // No hint at all. No path of the statement is forced, the analyzed
        // statistics earn no penalty, and the tie holds the table.
        "t s",
        // `IGNORE INDEX` is the one scan hint Go does NOT turn into
        // `path.Forced`: `planbuilder.go` collects it into `ignored` and
        // leaves `hasUseOrForce` alone.
        "t s IGNORE INDEX(idx)",
        // A hint outside `ast.HintForScan` is skipped before its index names
        // are even looked up, so `FOR JOIN` forces nothing.
        "t s USE INDEX FOR JOIN(idx)",
    ] {
        let sql = format!(
            "EXPLAIN SELECT t.c IN (SELECT COUNT(*) FROM {inner}, t t1 \
             WHERE s.b = 1 AND s.c = 1 AND s.d = t.a AND s.a = t1.a) FROM t"
        );
        let (name, object) = scan_of(&mut session, &sql, "table:t");
        assert!(name.contains("TableFullScan"), "{inner}: {name}");
        assert_eq!(object, "table:t", "{inner}");
    }
}

/// The `(operator, access object)` of the one scan node reading `object`.
///
/// Named rather than positional because both tests above plan a JOIN, where
/// the leaf under test is not the last row and its neighbour reads the same
/// TABLE under a different alias.
fn scan_of(session: &mut Session, sql: &str, object: &str) -> (String, String) {
    let rows = row_text(session.run(sql));
    let names_it =
        |written: &str| written == object || written.starts_with(&format!("{object}, index:"));
    let mut found = rows
        .iter()
        .filter(|row| names_it(&row[3]))
        .map(|row| (row[0].clone(), row[3].clone()));
    let first = found
        .next()
        .unwrap_or_else(|| panic!("no scan over {object} in the plan of {sql}:\n{rows:#?}"));
    assert!(
        found.next().is_none(),
        "more than one scan over {object} in the plan of {sql}:\n{rows:#?}"
    );
    first
}

#[test]
fn binary_prepared_execution_keeps_plan_detail_out_of_the_process_list() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(
        42,
        "root".to_owned(),
        "127.0.0.1:4000".to_owned(),
        "test".to_owned(),
        None,
    );
    session.attach_process(42, guard);
    session
        .run("CREATE TABLE src (a BIGINT, INDEX ia(a))")
        .unwrap();
    session.run("INSERT INTO src VALUES (1)").unwrap();

    // Go `executeStmtImpl`: a binary-protocol EXECUTE (`execStmt.Name == ""`)
    // clears `currentPlan`, so its own plan detail stays out of the process
    // list -- `SetProcessInfo` keeps the last valid plan's brief binary plan,
    // the INSERT's -- while `StmtCtx.TableIDs`/`IndexNames` are still
    // collected.
    session.set_binary_prepared_execution(true);
    session
        .run("SELECT a FROM src USE INDEX (ia) WHERE a > 0")
        .unwrap();
    let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 42)
        .expect("registered process");
    let kept = tidb_plancodec::decode_binary_plan_for_connection(info.brief_binary_plan.get().to_string(), "row", false)
        .unwrap();
    assert_eq!(kept[0][0], "Insert_1", "{kept:?}");
    assert_eq!(info.index_names, ["src:ia"]);

    // The span ends with the EXECUTE; an ordinary statement publishes again.
    session.set_binary_prepared_execution(false);
    session.run("SELECT * FROM src USE INDEX ()").unwrap();
    let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 42)
        .expect("registered process");
    assert!(!info.brief_binary_plan.is_empty());
}

/// Go `GetBriefBinaryPlan` encodes each operator's cost, and a CTE's number
/// is part of its brief name too. The rows are Go master's.
#[test]
fn the_plan_of_a_connection_keeps_costs_and_cte_numbers() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(45, "root".to_owned(), "localhost".to_owned(), "test".to_owned(), None);
    session.attach_process(45, guard);
    session
        .run("with recursive c as (select 1 n union all select n+1 from c where n<5) select * from c")
        .unwrap();
    let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 45).unwrap();
    let rows = |format| {
        tidb_plancodec::decode_binary_plan_for_connection(info.brief_binary_plan.get().to_string(), format, false)
            .unwrap()
    };
    let costs: Vec<_> = rows("verbose").into_iter().map(|row| [row[0].clone(), row[1].clone(), row[2].clone()]).collect();
    assert_eq!(
        costs,
        [
            ["CTEFullScan_17", "1.80", "0.90"],
            ["CTE_0", "1.80", "0.90"],
            ["├─Projection_11(Seed Part)", "1.00", "0.10"],
            ["│ └─TableDual_12", "1.00", "0.00"],
            ["└─Projection_13(Recursive Part)", "0.80", "57.88"],
            ["  └─Selection_14", "0.80", "49.90"],
            ["    └─CTETable_15", "1.00", "0.00"],
        ]
    );
    let brief: Vec<_> = rows("brief").into_iter().map(|row| row[0].clone()).collect();
    assert_eq!(brief[..2], ["CTEFullScan", "CTE_0"]);
}

/// Go's connection goes to sleep after `FinishExecuteStmt` registered the
/// commit statistics on the write's root, so the brief binary plan the sleep
/// re-encodes carries `commit_txn` (see `unistore_cop.rs`
/// `a_write_root_carries_its_commit_stats_like_go` for the Go capture).
#[test]
fn the_brief_plan_carries_the_commit_stats_of_an_autocommit_write() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(44, "root".to_owned(), "localhost".to_owned(), "test".to_owned(), None);
    session.attach_process(44, guard);
    session.run("CREATE TABLE brief_commit (a INT PRIMARY KEY, b INT)").unwrap();
    session.run("INSERT INTO brief_commit VALUES (1, 0)").unwrap();
    session.run("UPDATE brief_commit SET b = 1 WHERE a = 1").unwrap();
    let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 44).unwrap();
    let rows =
        tidb_plancodec::decode_binary_plan_for_connection(info.brief_binary_plan.get().to_string(), "row", false)
            .unwrap();
    let root = rows.iter().find(|row| row[0].starts_with("Update")).unwrap();
    assert!(root[5].contains(", commit_txn: {prewrite:"), "{root:?}");
}

#[test]
fn prepared_explain_constants_follow_current_parameters() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(
        43,
        "root".to_owned(),
        "localhost".to_owned(),
        "test".to_owned(),
        None,
    );
    session.attach_process(43, guard);
    session
        .run("CREATE TABLE explain_param(a INT, b VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO explain_param VALUES (1,'one'),(2,'two')")
        .unwrap();
    for (query, kind) in [
        ("SELECT a+?,b FROM explain_param WHERE b=?", 0),
        ("SELECT ?,a FROM explain_param WHERE a>?", 1),
        ("SELECT a,b FROM explain_param WHERE b IN (?,?)", 2),
    ] {
        session.run(&format!("PREPARE s FROM '{query}'")).unwrap();
        for (number, word, value, cache) in [(1, "one", "2", "0"), (2, "two", "4", "1")] {
            session
                .run(&format!("SET @x={number},@y='{word}'"))
                .unwrap();
            let actual = row_text(session.run("EXECUTE s USING @x,@y"));
            let number_text = number.to_string();
            let expected = match kind {
                0 => vec![vec![value, word]],
                1 => vec![
                    vec![number_text.as_str(), "1"],
                    vec![number_text.as_str(), "2"],
                ],
                _ => vec![vec![number_text.as_str(), word]],
            };
            assert_eq!(actual, expected, "{query}");
            let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 43)
                .unwrap();
            let rows = tidb_plancodec::decode_binary_plan_for_connection(
                info.brief_binary_plan.get().to_string(),
                "row",
                false,
            )
            .unwrap();
            if kind < 2 {
                let projection = rows
                    .iter()
                    .find(|row| row[0].contains("Projection"))
                    .unwrap();
                let expected = if kind == 0 {
                    format!("plus(test.explain_param.a, {number})")
                } else {
                    number_text
                };
                // The brief plan is re-encoded once the statement ran (Go
                // `SetProcessInfo(..., ComSleep, ...)`): it carries runtime
                // stats, so a row is `id, estRows, actRows, task, access
                // object, execution info, operator info, memory, disk`.
                assert_eq!(projection.len(), 9, "{projection:?}");
                assert_eq!(
                    projection[6].split("->").next().unwrap(),
                    expected,
                    "{query}"
                );
            }
            let selection = rows
                .iter()
                .find(|row| row[0].contains("Selection"))
                .unwrap();
            let expected = match kind {
                0 => format!("eq(test.explain_param.b, \"{word}\")"),
                1 => "gt(test.explain_param.a, 0)".to_owned(),
                _ => format!(
                    "or(eq(cast(test.explain_param.b, double BINARY), {number}), eq(test.explain_param.b, \"{word}\"))"
                ),
            };
            assert_eq!(selection[6], expected, "{query}");
            assert_eq!(
                row_text(session.run("SELECT @@last_plan_from_cache")),
                vec![vec![if kind == 1 { "0" } else { cache }]],
                "{query}"
            );
        }
        session.run("DEALLOCATE PREPARE s").unwrap();
    }
}

#[test]
fn prepared_explain_index_probe_strings_match_go() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    session.attach_process(
        44,
        registry.register(
            44,
            "root".to_owned(),
            "localhost".to_owned(),
            "test".to_owned(),
            None,
        ),
    );
    session
        .run("CREATE TABLE exp_outer(a INT NOT NULL)")
        .unwrap();
    session.run("CREATE TABLE exp_inner(a INT NOT NULL,b VARCHAR(20) NOT NULL,PRIMARY KEY(a,b) CLUSTERED)").unwrap();
    session.run("INSERT INTO exp_outer VALUES (1),(2)").unwrap();
    session
        .run("INSERT INTO exp_inner VALUES (1,'one'),(2,'two')")
        .unwrap();
    for hint in ["INL_JOIN", "INL_HASH_JOIN"] {
        session.run(&format!("PREPARE s FROM 'SELECT /*+ {hint}(p) */ p.b FROM exp_outer o JOIN exp_inner p ON p.a=o.a AND p.b=?'")).unwrap();
        for (word, cache) in [("one", "0"), ("two", "1")] {
            session.run(&format!("SET @x='{word}'")).unwrap();
            assert_eq!(
                row_text(session.run("EXECUTE s USING @x")),
                vec![vec![word]]
            );
            let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 44)
                .unwrap();
            let rows = tidb_plancodec::decode_binary_plan_for_connection(
                info.brief_binary_plan.get().to_string(),
                "row",
                false,
            )
            .unwrap();
            let scan = rows
                .iter()
                .find(|row| row[0].contains("TableRangeScan"))
                .unwrap();
            assert_eq!(
                scan[6],
                format!(
                    "range: decided by [eq(test.exp_inner.a, test.exp_outer.a) eq(test.exp_inner.b, {word})], keep order:false, stats:pseudo"
                ),
                "{hint}"
            );
            let selection = rows
                .iter()
                .find(|row| row[0].contains("Selection"))
                .unwrap();
            assert_eq!(
                selection[6],
                format!("eq(test.exp_inner.b, \"{word}\")"),
                "{hint}"
            );
            assert_eq!(
                row_text(session.run("SELECT @@last_plan_from_cache")),
                vec![vec![cache]],
                "{hint}"
            );
        }
        session.run("DEALLOCATE PREPARE s").unwrap();
    }
}

/// Go `TestEstimationForUnknownValues`: exercise unknown-value estimation
/// around repeated ANALYZE, stats-delta publication, TRUNCATE, and table
/// recreation through the production local session path.
#[test]
fn unknown_value_estimates_follow_analyze_and_truncate_lifecycle() {
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_analyze_column_options = 'PREDICATE'")
        .unwrap();
    session.run("SET tidb_analyze_version = 2").unwrap();
    session
        .run("CREATE TABLE unknown_value_lifecycle (a INT, b INT, KEY idx_ab(a, b))")
        .unwrap();
    session
        .run("ANALYZE TABLE unknown_value_lifecycle")
        .unwrap();
    session
        .run(
            "INSERT INTO unknown_value_lifecycle VALUES \
             (0,0),(1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(8,8),(9,9)",
        )
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session.update_stats_cache().unwrap();
    session
        .run("ANALYZE TABLE unknown_value_lifecycle")
        .unwrap();
    session
        .run(
            "INSERT INTO unknown_value_lifecycle VALUES \
             (10,10),(11,11),(12,12),(13,13),(14,14),\
             (15,15),(16,16),(17,17),(18,18),(19,19)",
        )
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session.update_stats_cache().unwrap();

    let estimate_column_range = |session: &Session, table: &str, low: i64, high: i64| {
        let shared = session.shared_catalog();
        let catalog = shared.lock().unwrap();
        let (table_id, column_id) = match catalog.table_in("test", table).unwrap() {
            tidb_infoschema::TableEntry::Kv(table) => (table.table_id(), table.columns()[0].read().id),
            _ => panic!("{table} is not a KV table"),
        };
        let stats = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap();
        let column = stats.hist_coll.get_column(column_id);
        let column = column.as_deref();
        tidb_planner_cardinality::row_count_estimator::get_row_count_by_column_ranges(
            column.as_deref(),
            &[
                tidb_planner_cardinality::row_count_estimator::ColumnRange::new(
                    tidb_datatype::Datum::Int(low),
                    tidb_datatype::Datum::Int(high),
                    false,
                    false,
                ),
            ],
            tidb_charset::Collation::Binary,
            stats.hist_coll.realtime_count,
            stats.hist_coll.modify_count,
            false,
            &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        )
        .unwrap()
        .est
    };
    assert_eq!(
        estimate_column_range(&session, "unknown_value_lifecycle", 30, 30),
        2.0
    );
    assert_eq!(
        estimate_column_range(&session, "unknown_value_lifecycle", 9, 30),
        4.0
    );
    assert_eq!(
        estimate_column_range(&session, "unknown_value_lifecycle", 9, i64::MAX),
        4.0
    );

    session
        .run("TRUNCATE TABLE unknown_value_lifecycle")
        .unwrap();
    session
        .run("INSERT INTO unknown_value_lifecycle VALUES (NULL, NULL)")
        .unwrap();
    session
        .run("ANALYZE TABLE unknown_value_lifecycle")
        .unwrap();
    assert_eq!(
        estimate_column_range(&session, "unknown_value_lifecycle", 1, 30),
        1.0
    );

    session.run("DROP TABLE unknown_value_lifecycle").unwrap();
    session
        .run("CREATE TABLE unknown_value_lifecycle (a INT, b INT, KEY idx_b(b))")
        .unwrap();
    session
        .run("INSERT INTO unknown_value_lifecycle VALUES (1, 1)")
        .unwrap();
    session
        .run("ANALYZE TABLE unknown_value_lifecycle")
        .unwrap();
    let estimate = estimate_column_range(&session, "unknown_value_lifecycle", 2, 2);
    assert!((estimate - 0.001).abs() < 1e-12, "estimate was {estimate}");
    session
        .run("SET GLOBAL tidb_analyze_column_options = 'ALL'")
        .unwrap();
}

/// Go `TestEstimationForUnknownValuesAfterModify`: after ANALYZE, committed
/// writes update only the realtime/modify counts and change an unseen value's
/// estimate without replacing the analyzed histogram.
#[test]
fn unknown_value_estimates_follow_modify_delta_lifecycle() {
    let mut session = Session::new();
    let prior_auto_analyze =
        row_text(session.run("SELECT @@global.tidb_enable_auto_analyze"))[0][0].clone();
    session
        .run("SET GLOBAL tidb_enable_auto_analyze = 'OFF'")
        .unwrap();
    session.run("SET tidb_analyze_version = 2").unwrap();
    session
        .run("CREATE TABLE unknown_modify_lifecycle (a INT, KEY idx_a(a))")
        .unwrap();
    let values = (1..=10)
        .flat_map(|value| std::iter::repeat_n(format!("({value})"), 10))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!(
            "INSERT INTO unknown_modify_lifecycle VALUES {values}"
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE unknown_modify_lifecycle")
        .unwrap();

    let estimate_column_point = |session: &Session, value: i64| {
        let shared = session.shared_catalog();
        let catalog = shared.lock().unwrap();
        let (table_id, column_id) = match catalog
            .table_in("test", "unknown_modify_lifecycle")
            .unwrap()
        {
            tidb_infoschema::TableEntry::Kv(table) => (table.table_id(), table.columns()[0].read().id),
            _ => panic!("unknown_modify_lifecycle is not a KV table"),
        };
        let stats = catalog.table_statistics_in(&shared.stats_handle(), table_id).unwrap();
        let column = stats.hist_coll.get_column(column_id);
        let column = column.as_deref();
        tidb_planner_cardinality::row_count_estimator::get_row_count_by_column_ranges(
            column.as_deref(),
            &[
                tidb_planner_cardinality::row_count_estimator::ColumnRange::point(
                    tidb_datatype::Datum::Int(value),
                ),
            ],
            tidb_charset::Collation::Binary,
            stats.hist_coll.realtime_count,
            stats.hist_coll.modify_count,
            false,
            &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        )
        .unwrap()
        .est
    };
    assert_eq!(estimate_column_point(&session, 5), 10.0);
    assert_eq!(estimate_column_point(&session, 11), 1.0);

    session
        .run("INSERT INTO unknown_modify_lifecycle SELECT a + 10 FROM unknown_modify_lifecycle")
        .unwrap();
    session
        .run("INSERT INTO unknown_modify_lifecycle SELECT a + 10 FROM unknown_modify_lifecycle WHERE a <= 10")
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session.update_stats_cache().unwrap();
    let estimate = estimate_column_point(&session, 15);
    assert!(estimate > 1.0 && estimate < 10.0, "estimate was {estimate}");

    session
        .run(&format!(
            "SET GLOBAL tidb_enable_auto_analyze = '{}'",
            prior_auto_analyze.to_ascii_uppercase()
        ))
        .unwrap();
}

/// Go `TestGlobalStatsOutOfRangeEstimationAfterDelete`: dynamic partition
/// statistics must account for committed deletes and stay stable when one
/// partition's statistics are analyzed again.
#[test]
fn global_partition_out_of_range_estimates_survive_delete_and_partition_analyze() {
    let mut session = Session::new();
    session
        .run("SET tidb_partition_prune_mode = 'dynamic'")
        .unwrap();
    session
        .run(
            "CREATE TABLE global_out_of_range (a INT UNSIGNED) PARTITION BY RANGE (a) (\
             PARTITION p0 VALUES LESS THAN (400), PARTITION p1 VALUES LESS THAN (600),\
             PARTITION p2 VALUES LESS THAN (800), PARTITION p3 VALUES LESS THAN (1000),\
             PARTITION p4 VALUES LESS THAN (1200))",
        )
        .unwrap();
    let values = (0..3000)
        .map(|row| format!("({})", row / 5 + 300))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO global_out_of_range VALUES {values}"))
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    session
        .run("ANALYZE TABLE global_out_of_range ALL COLUMNS WITH 1 SAMPLERATE, 0 TOPN")
        .unwrap();
    session
        .run("DELETE FROM global_out_of_range WHERE a < 500")
        .unwrap();
    session.run("FLUSH STATS_DELTA *.*").unwrap();
    // Go's test: `h.Update(ctx, dom.InfoSchema())` after the flush.
    session.update_stats_cache().unwrap();
    let expected_input: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../pkg/planner/cardinality/testdata/cardinality_suite_in.json"
    ))
    .unwrap();
    let expected_output: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../pkg/planner/cardinality/testdata/cardinality_suite_out.json"
    ))
    .unwrap();
    let queries = expected_input
        .as_array()
        .unwrap()
        .iter()
        .find(|test| test["name"] == "TestGlobalStatsOutOfRangeEstimationAfterDelete")
        .unwrap()["cases"]
        .as_array()
        .unwrap();
    let goldens = expected_output
        .as_array()
        .unwrap()
        .iter()
        .find(|test| test["Name"] == "TestGlobalStatsOutOfRangeEstimationAfterDelete")
        .unwrap()["Cases"]
        .as_array()
        .unwrap();
    assert_eq!(queries.len(), 13);
    assert_eq!(goldens.len(), queries.len());

    let check_plans = |session: &mut Session| {
        for (query, golden) in queries.iter().zip(goldens) {
            let sql = query
                .as_str()
                .unwrap()
                .replace("from t ", "from global_out_of_range ");
            let rows = row_text(session.run(&sql));
            let expected = golden["Result"][0].as_str().unwrap();
            let expected_rows = expected
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<f64>()
                .unwrap();
            let reader = rows
                .first()
                .unwrap_or_else(|| panic!("no plan for {sql}: {rows:?}"));
            let actual_rows = reader[1].parse::<f64>().unwrap();
            assert!(
                (actual_rows - expected_rows).abs() < 0.01,
                "{sql}: expected {expected_rows}, got {actual_rows}: {rows:?}"
            );
            let expected_partition = expected
                .split_once("partition:")
                .map(|(_, suffix)| suffix.split_whitespace().next().unwrap())
                .unwrap();
            assert!(
                reader
                    .join(" ")
                    .contains(&format!("partition:{expected_partition}")),
                "{sql}: expected partition {expected_partition}: {rows:?}"
            );
            let scan = rows
                .iter()
                .find(|row| row[0].contains("TableFullScan"))
                .unwrap_or_else(|| panic!("missing full scan for {sql}: {rows:?}"));
            assert_eq!(scan[1], "2000.00", "{sql}: {rows:?}");
        }
    };
    check_plans(&mut session);

    session
        .run(
            "ANALYZE TABLE global_out_of_range PARTITION p4 ALL COLUMNS \
             WITH 1 SAMPLERATE, 0 TOPN",
        )
        .unwrap();
    check_plans(&mut session);
}


/// Go cardinality.TestOptScaleNDVSkewRatioSetVar.
#[test]
fn ndv_skew_hint_changes_distinct_estimates_after_analyze() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT, b INT, KEY(a), KEY(b))")
        .unwrap();
    let values = (0..100)
        .map(|i| format!("({}, {i})", i % 20))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("SET tidb_stats_load_sync_wait=100").unwrap();
    for (ratio, expected) in [("0", "19.44"), ("\"0.5\"", "14.82"), ("1", "10.20")] {
        let rows = row_text(session.run(&format!(
            "EXPLAIN SELECT /*+ SET_VAR(tidb_opt_scale_ndv_skew_ratio={ratio}) */ DISTINCT(a) FROM t WHERE b<50"
        )));
        assert_eq!(rows[0][1], expected, "ratio={ratio}: {rows:?}");
    }
}

/// Go cardinality.TestIssue54812.
#[test]
fn ndv_skew_distinct_aggregation_preserves_selection_rows() {
    let mut session = Session::new();
    session.run("SET tidb_opt_scale_ndv_skew_ratio=0").unwrap();
    session
        .run("CREATE TABLE t(a INT, b INT, KEY(a), KEY(b))")
        .unwrap();
    let values = (0..100)
        .map(|i| format!("({i}, 1)"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    let repeated = vec!["(100, 2)"; 100].join(",");
    for _ in 0..10 {
        session
            .run(&format!("INSERT INTO t VALUES {repeated}"))
            .unwrap();
    }
    session.run("ANALYZE TABLE t").unwrap();
    session.run("SET tidb_stats_load_sync_wait=100").unwrap();
    let rows = row_text(session.run("EXPLAIN FORMAT='brief' SELECT DISTINCT(a) FROM t WHERE b=1"));
    let actual = rows.iter().map(|row| row.join(" ")).collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            "HashAgg 65.23 root  group by:test.t.a, funcs:firstrow(test.t.a)->test.t.a",
            "└─TableReader 65.23 root  data:HashAgg",
            "  └─HashAgg 65.23 cop[tikv]  group by:test.t.a, ",
            "    └─Selection 100.00 cop[tikv]  eq(test.t.b, 1)",
            "      └─TableFullScan 1100.00 cop[tikv] table:t keep order:false",
        ]
    );
}

#[test]
fn physical_null_filters_reuse_derived_datasource_statistics() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, KEY ia(a))").unwrap();
    let values = (1..=100)
        .map(|i| format!("({i},{},{})", i % 10, if i % 2 == 0 { "NULL" } else { "1" }))
        .collect::<Vec<_>>()
        .join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("ANALYZE TABLE t ALL COLUMNS").unwrap();
    session.run("SET tidb_stats_load_sync_wait = 100").unwrap();
    for (query, access, expected, actual_rows) in [
        ("SELECT * FROM t USE INDEX(ia) WHERE a<5 AND b IS NULL", "IndexLookUp", "25.00", 30),
        ("SELECT * FROM t USE INDEX(ia) WHERE a<5 AND b IS NOT NULL", "IndexLookUp", "25.00", 20),
        ("SELECT * FROM t WHERE id IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20) AND b IS NULL", "Batch_Point_Get", "10.00", 10),
        ("SELECT * FROM t WHERE id IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20) AND b IS NOT NULL", "Batch_Point_Get", "10.00", 10),
    ] {
        let plan = row_text(session.run(&format!("EXPLAIN FORMAT='brief' {query}")));
        assert!(plan.iter().any(|row| row[0].contains(access)), "{query}: {plan:?}");
        let selection = plan.iter().find(|row| row[0].contains("Selection")).unwrap();
        assert_eq!(selection[1], expected, "{query}: {plan:?}");
        assert_eq!(row_text(session.run(query)).len(), actual_rows, "{query}");
    }
}

#[test]
fn verbose_explain_reports_statement_costs_and_runtime_columns() {
    let mut session = Session::new();
    session.run("CREATE TABLE verbose_cost(a INT)").unwrap();
    session.run("INSERT INTO verbose_cost VALUES (1),(2),(3)").unwrap();
    let query = "SELECT * FROM verbose_cost WHERE a > 1";
    let rows = row_text(session.run(&format!("EXPLAIN FORMAT=verbose {query}")));
    assert!(rows.iter().all(|row| row.len() == 6), "{rows:?}");
    let costs = rows.iter().map(|row| row[2].parse::<f64>().unwrap()).collect::<Vec<_>>();
    assert_eq!(costs, [318680.0, 4569000.0, 4070000.0], "Go verbose costs: {rows:?}");
    session.run("SET tidb_opt_table_full_scan_cost_factor = 1000").unwrap();
    let expensive = row_text(session.run(&format!("EXPLAIN FORMAT=verbose {query}")));
    assert_eq!(
        expensive.iter().map(|row| row[2].as_str()).collect::<Vec<_>>(),
        ["271380680.00", "4070499000.00", "4070000000.00"],
        "Go verbose costs with the statement scan factor: {expensive:?}",
    );
    let analyzed = row_text(session.run(&format!("EXPLAIN ANALYZE FORMAT=verbose {query}")));
    assert!(analyzed.iter().all(|row| row.len() == 10), "{analyzed:?}");
    assert_eq!(analyzed[0][3], "2", "{analyzed:?}");
    for (plain, runtime) in expensive.iter().zip(&analyzed) {
        assert_eq!(plain[2], runtime[2], "estimated cost must not use actual rows");
    }
    let update = row_text(session.run(
        "EXPLAIN FORMAT=verbose UPDATE verbose_cost SET a=a+1 WHERE a>1",
    ));
    assert_eq!(update[0][2], "N/A", "the Go DML root is not a physical cost node");
    assert!(update.iter().skip(1).all(|row| row[2].parse::<f64>().is_ok()), "{update:?}");
}

/// Go `getTableScanPenalty` reads `tidb_opt_prefer_range_scan` from the
/// session at cost time: OFF, a pseudo-stats full scan pays no penalty
/// (Go's costs, from gorun).
#[test]
fn table_scan_penalty_follows_prefer_range_scan() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT, b INT, KEY(b))").unwrap();
    let query = "EXPLAIN FORMAT=verbose SELECT * FROM t";
    let costs = |session: &mut Session| {
        row_text(session.run(query))
            .iter()
            .map(|row| row[2].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(costs(&mut session), ["387557.30", "4546159.48"]);
    session.run("SET tidb_opt_prefer_range_scan = 0").unwrap();
    assert_eq!(costs(&mut session), ["236018.65", "2273079.74"]);
}

/// Go TestOrderingIdxSelectivityRatioForJoin: the ordering penalty must
/// reach the chosen index join through the ordinary child-cost lifecycle.
#[test]
fn ordering_ratio_increases_index_join_cost() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT, b INT, c INT, INDEX ibc(b,c))").unwrap();
    session.run("INSERT INTO t VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8),(9,9,9),(10,10,10)").unwrap();
    session.run("INSERT INTO t SELECT a,b,c FROM t").unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    for name in ["tidb_opt_merge_join_cost_factor", "tidb_opt_hash_join_cost_factor", "tidb_opt_topn_cost_factor"] {
        session.run(&format!("SET {name} = 1000")).unwrap();
    }
    let query = "EXPLAIN FORMAT=verbose SELECT t1.* FROM t t1 USE INDEX(ibc) JOIN t t2 ON t1.b=t2.b WHERE t2.c=5 ORDER BY t1.b LIMIT 2";
    let mut costs = Vec::new();
    for ratio in [-1.0, 0.0, 0.5, 1.0] {
        session.run(&format!("SET tidb_opt_ordering_index_selectivity_ratio = {ratio}")).unwrap();
        let rows = row_text(session.run(query));
        costs.push(rows[0][2].parse::<f64>().unwrap());
    }
    assert_eq!(costs[0], costs[1], "{costs:?}");
    assert!(costs[1] < costs[2] && costs[2] < costs[3], "{costs:?}");
}

/// Go TestOrderingIdxSelectivityRatioForMergeJoin, including its 320-row
/// inputs and stable forced MergeJoin shape at every ratio.
#[test]
fn ordering_ratio_increases_merge_join_cost() {
    let mut session = Session::new();
    for table in ["t1", "t2"] {
        session.run(&format!("CREATE TABLE {table}(a INT, b INT, c INT, INDEX ib(b))")).unwrap();
        session.run(&format!("INSERT INTO {table} VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8),(9,9,9),(10,10,10)")).unwrap();
        for _ in 0..5 {
            session.run(&format!("INSERT INTO {table} SELECT a,b,c FROM {table}")).unwrap();
        }
        session.run(&format!("ANALYZE TABLE {table}")).unwrap();
    }
    let query = "EXPLAIN FORMAT=verbose SELECT /*+ MERGE_JOIN(t1,t2) */ t1.* FROM t1 USE INDEX(ib) JOIN t2 USE INDEX(ib) ON t1.b=t2.b WHERE t1.c<t2.c ORDER BY t1.b LIMIT 2";
    let mut costs = Vec::new();
    for ratio in [-1.0, 0.0, 0.5, 1.0] {
        session.run(&format!("SET tidb_opt_ordering_index_selectivity_ratio = {ratio}")).unwrap();
        let rows = row_text(session.run(query));
        assert!(rows.iter().any(|row| row[0].contains("MergeJoin")), "{rows:?}");
        costs.push(rows[0][2].parse::<f64>().unwrap());
    }
    assert_eq!(costs[0], costs[1], "{costs:?}");
    assert!(costs[1] < costs[2] && costs[2] < costs[3], "{costs:?}");
}

/// Go TestOrderingIdxSelectivityRatioForApply, including its prefix-only
/// mock index histogram and required correlated Apply shape.
#[test]
fn ordering_ratio_increases_apply_cost() {
    let mut session = Session::new();
    session.run("CREATE TABLE t1(a INT, b INT, c INT, INDEX ibc(b,c))").unwrap();
    session.run("CREATE TABLE t2(a INT, b INT, c INT)").unwrap();
    for table in ["t1", "t2"] {
        install_cardinality_mock_statistics_for_table(
            &session, table, 1000, &[(1000, 1), (1000, 1), (1000, 1)],
        );
    }
    for name in ["tidb_opt_merge_join_cost_factor", "tidb_opt_hash_join_cost_factor", "tidb_opt_topn_cost_factor"] {
        session.run(&format!("SET {name} = 1000")).unwrap();
    }
    let query = "EXPLAIN FORMAT=verbose SELECT * FROM t1 WHERE EXISTS (SELECT /*+ NO_DECORRELATE() */ 1 FROM t2 WHERE t2.b=t1.b AND t2.c>1) ORDER BY t1.b LIMIT 2";
    let mut costs = Vec::new();
    for ratio in [-1.0, 0.0, 0.5, 1.0] {
        session.run(&format!("SET tidb_opt_ordering_index_selectivity_ratio = {ratio}")).unwrap();
        let rows = row_text(session.run(query));
        assert!(rows.iter().any(|row| row[0].contains("Apply")), "{rows:?}");
        costs.push(rows[0][2].parse::<f64>().unwrap());
    }
    assert_eq!(costs[0], costs[1], "{costs:?}");
    assert!(costs[1] < costs[2] && costs[2] < costs[3], "{costs:?}");
}

/// Go TestApplyCacheEnabledByOuterRowCount, including an upstream join that
/// duplicates otherwise unique outer keys before a correlated LATERAL Apply.
#[test]
fn apply_cache_runtime_uses_repeated_outer_keys() {
    let mut session = Session::new();
    session.run("CREATE TABLE tac_inner(k1 INT NOT NULL, k2 INT NOT NULL, PRIMARY KEY(k1,k2) CLUSTERED)").unwrap();
    session.run("CREATE TABLE tac_uniq(id INT PRIMARY KEY, k1 INT NOT NULL)").unwrap();
    session.run("CREATE TABLE tac_rep(id INT PRIMARY KEY, k1 INT NOT NULL)").unwrap();
    session.run("CREATE TABLE tac_fan(id INT PRIMARY KEY, k1 INT NOT NULL, KEY ik(k1))").unwrap();
    let inner = (0..50).flat_map(|key| (0..40).map(move |i| format!("({key},{})", key * 1000 + i))).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO tac_inner VALUES {inner}")).unwrap();
    for (table, count) in [("tac_uniq", 50), ("tac_rep", 500), ("tac_fan", 500)] {
        let values = (0..count).map(|i| format!("({i},{})", i % 50)).collect::<Vec<_>>().join(",");
        session.run(&format!("INSERT INTO {table} VALUES {values}")).unwrap();
    }
    for table in ["tac_inner", "tac_uniq", "tac_rep", "tac_fan"] {
        session.run(&format!("ANALYZE TABLE {table} ALL COLUMNS")).unwrap();
    }
    session.run("INSERT INTO mysql.opt_rule_blacklist VALUES ('decorrelate')").unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
    let lateral = "INNER JOIN LATERAL (SELECT t2.k2 FROM tac_inner t2 WHERE t2.k1=o.k1) f";
    for (outer, cache, actual) in [
        ("tac_uniq o", "cache:OFF", "2000"),
        ("tac_rep o", "cache:ON, cacheHitRatio:90.000%", "20000"),
        ("tac_uniq o JOIN tac_fan ON tac_fan.k1=o.k1", "cache:ON, cacheHitRatio:90.000%", "20000"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE SELECT o.k1,f.k2 FROM {outer} {lateral}")));
        let apply = rows.iter().find(|row| row[0].contains("Apply")).unwrap_or_else(|| panic!("correlated Apply: {rows:?}"));
        assert_eq!(apply[2], actual, "{rows:?}");
        assert!(apply[5].contains(cache), "expected {cache}: {rows:?}");
    }
    session.run("DELETE FROM mysql.opt_rule_blacklist WHERE name='decorrelate'").unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
}

/// Original Go TestUninitializedStats: an all-NULL expression index must retain
/// initialized statistics through ANALYZE and repeated EXPLAIN ANALYZE.
#[test]
fn expression_index_statistics_remain_initialized() {
    let mut session = Session::new();
    session.run("SET NAMES utf8mb4").unwrap();
    session.run("CREATE TABLE t1(id INT,c1 INT,c2 VARCHAR(100),PRIMARY KEY(id),KEY idx_expr ((CAST(JSON_UNQUOTE(JSON_EXTRACT(c2,_utf8mb4'$.location_id')) AS CHAR(255)) COLLATE utf8mb4_bin)))").unwrap();
    session
        .run(r#"INSERT INTO t1 VALUES(1,1,'{"foo": "bar"}'),(2,1,'{"foo": "bar"}')"#)
        .unwrap();
    session.run("ANALYZE TABLE t1").unwrap();
    let sql = "EXPLAIN ANALYZE FORMAT='brief' SELECT /*+ use_index(t1,idx_expr) */ * FROM t1 WHERE (CAST(JSON_UNQUOTE(JSON_EXTRACT(c2,_utf8mb4'$.location_id')) AS CHAR(255)) COLLATE utf8mb4_bin) > '100' AND c2 > 'abc'";
    let first = row_text(session.run(sql));
    assert!(!first.is_empty());
    let histograms = row_text(session.run("SHOW STATS_HISTOGRAMS"));
    assert!(!histograms.is_empty());
    // Go testkit (no stats lease) holds every analyzed item loaded; a server
    // would leave the unused `id`, `c1` evicted.
    let status: Vec<(&str, &str)> = histograms
        .iter()
        .map(|row| (row[3].as_str(), row[10].as_str()))
        .collect();
    assert_eq!(
        status,
        [
            ("id", "allLoaded"),
            ("c1", "allLoaded"),
            ("c2", "allLoaded"),
            ("idx_expr", "allLoaded")
        ],
        "{histograms:?}"
    );
    let second = row_text(session.run(sql));
    assert!(!second.is_empty());
    assert!(
        !second
            .iter()
            .flatten()
            .any(|cell| cell.contains("unInitialized")),
        "{second:?}"
    );
}

#[test]
fn timestamp_cardinality_uses_the_statement_timezone() {
    let mut session = Session::new();
    session.run("SET time_zone = '+08:00'").unwrap();
    session
        .run("CREATE TABLE timestamp_stats(a TIMESTAMP, KEY ia(a))")
        .unwrap();
    for (second, count) in [1, 2, 7, 13, 77].into_iter().enumerate() {
        let values = std::iter::repeat_n(format!("('2020-01-01 00:00:{second:02}')"), count)
            .collect::<Vec<_>>()
            .join(",");
        session
            .run(&format!("INSERT INTO timestamp_stats VALUES {values}"))
            .unwrap();
    }
    session.run("ANALYZE TABLE timestamp_stats").unwrap();
    for (zone, literal) in [
        ("+08:00", "2020-01-01 00:00:02"),
        ("+00:00", "2019-12-31 16:00:02"),
    ] {
        session.run(&format!("SET time_zone = '{zone}'")).unwrap();
        for hint in ["USE INDEX(ia)", "IGNORE INDEX(ia)"] {
            let sql = format!("SELECT * FROM timestamp_stats {hint} WHERE a='{literal}'");
            let plan = row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")));
            assert_eq!(plan[0][1], "7.00", "{sql}: {plan:?}");
            assert_eq!(row_text(session.run(&sql)).len(), 7);
        }
    }
}

/// `explain_easy_stats.test`: Go's `derivePathStatsAndTryHeuristics` prunes
/// `PossibleAccessPaths` in `DataSource.DeriveStats`, before any physical
/// property, so the unique point path also answers a pushed-down LIMIT and
/// the order a GROUP BY asks for.
#[test]
fn the_heuristic_unique_point_path_serves_every_property() {
    let mut session = Session::new();
    session
        .run("set tidb_enable_clustered_index = 'INT_ONLY'")
        .unwrap();
    session
        .run(
            "create table index_prune(a bigint(20) NOT NULL, b bigint(20) NOT NULL, \
             c tinyint(4) NOT NULL, primary key(a, b), index idx_b_c_a(b, c, a))",
        )
        .unwrap();
    for suffix in ["LIMIT 1, 1", "GROUP BY b", ""] {
        let plan = row_text(session.run(&format!(
            "explain format='brief' select * from index_prune \
             WHERE a = 1010010404050976781 AND b = 26467085526790 {suffix}"
        )));
        assert!(
            plan.iter()
                .any(|row| row[0].trim_start_matches(['└', '─', ' ']) == "Point_Get"),
            "{suffix}: {plan:?}"
        );
    }
}

/// Go `RangerContext.RegardNULLAsPoint` (`TestRegardNULLAsPoint`): with
/// `tidb_regard_null_as_point` off, `a <=> NULL` is not a point, so the
/// range stops at `[NULL,NULL]` and `b = 1` stays a filter; on, the NULL
/// point extends to the next column.
#[test]
fn regard_null_as_point_decides_whether_a_null_equality_extends_the_range() {
    let mut session = Session::new();
    session
        .run("create table tuk (a int, b int, c int, unique key (a, b, c))")
        .unwrap();
    let range_of = |session: &mut Session| {
        row_text(session.run("explain format='brief' select * from tuk where a <=> null and b = 1"))
            .into_iter()
            .find(|row| row[0].contains("IndexRangeScan"))
            .map(|row| row[4].clone())
            .unwrap()
    };
    session
        .run("set @@session.tidb_regard_null_as_point = false")
        .unwrap();
    assert!(range_of(&mut session).starts_with("range:[NULL,NULL]"));
    session
        .run("set @@session.tidb_regard_null_as_point = true")
        .unwrap();
    assert!(range_of(&mut session).starts_with("range:[NULL 1,NULL 1]"));
}

/// Go `deriveStats4DataSource`'s `EliminateNoPrecisionLossCast`
/// (`TestDowncastPointGetOrRangeScan`): a UNION widens the INT branch with
/// `cast(a AS bigint)`, and the pushed `cast(t2.a) = 1` still reads t2 by
/// its handle.
#[test]
fn a_lossless_cast_over_a_key_still_reads_it_by_point() {
    let mut session = Session::new();
    session.run("create table t1 (a bigint key)").unwrap();
    session.run("create table t2 (a int key)").unwrap();
    let plan = row_text(session.run(
        "explain format='brief' select * from (select a from t1 union all select a from t2) x where a = 1",
    ));
    let point_gets = plan
        .iter()
        .filter(|row| row[0].contains("Point_Get"))
        .count();
    assert_eq!(point_gets, 2, "{plan:?}");
}

/// Go `NewFunction` folds the comparison it builds: `refineArgs` turns an
/// INT NOT NULL column compared with a fractional constant into the
/// always-false `0 = 1`, which folds to 0, so an IN of only such members is
/// a TableDual and mixed members keep just the real one.
#[test]
fn an_always_false_refined_comparison_folds_away() {
    let mut session = Session::new();
    session
        .run("create table t (a int not null, b int)")
        .unwrap();
    let plan =
        row_text(session.run("explain format='brief' select * from t where a in (0.12, 3.47)"));
    assert!(plan[0][0].starts_with("TableDual"), "{plan:?}");
    let plan =
        row_text(session.run("explain format='brief' select * from t where a in (15, 0.12, 3.47)"));
    assert!(
        plan.iter().any(|row| row[4] == "eq(test.t.a, 15)"),
        "{plan:?}"
    );
}

/// Go master `TestPreprocessor`'s `_tidb_commit_ts` cases
/// (`preprocess_test.go`, 4c3c87c5b44): reads do not depend on
/// `tidb_mview_enable`; INSERT and UPDATE may not write the column (1815).
#[test]
fn the_commit_ts_pseudo_column_is_refused_by_name() {
    let mut session = Session::new();
    session.run("create table t (a int primary key, b int)").unwrap();
    let refused = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1815, "Usage of column name '_tidb_commit_ts' is not supported for now"),
            "{sql}"
        );
    };
    for mview_enable in ["off", "on"] {
        session.run(&format!("set tidb_mview_enable = {mview_enable}")).unwrap();
        for sql in [
            "SELECT _tidb_commit_ts FROM t WHERE a = 1",
            "SELECT a FROM t WHERE _tidb_commit_ts > 0",
            "SELECT _tidb_commit_ts FROM t UNION ALL SELECT _tidb_commit_ts FROM t",
            "UPDATE t SET a = a + 1 WHERE _tidb_commit_ts > 0",
            "DELETE FROM t WHERE _tidb_commit_ts > 0",
            "DELETE FROM t WHERE _tidb_commit_ts > 0 AND _tidb_commit_ts <= 1 LIMIT 1",
        ] {
            session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        refused(&mut session, "UPDATE t SET _tidb_commit_ts = 1");
    }
    session.run("set tidb_mview_enable = off").unwrap();
    for sql in ["UPDATE t SET a = (_tidb_commit_ts > 0)", "INSERT INTO t (a) SELECT _tidb_commit_ts FROM t"] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    for sql in [
        "UPDATE t SET t._tidb_commit_ts = 1",
        "INSERT INTO t (_TIDB_COMMIT_TS) VALUES (1)",
        "INSERT INTO t (_tidb_commit_ts) SELECT a FROM t",
        "INSERT INTO t SET _tidb_commit_ts = 1",
        "INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE _tidb_commit_ts = 1",
    ] {
        refused(&mut session, sql);
    }
}

/// Go `tidb_opt_force_inline_cte` and `MERGE()`: a forced CTE inlines at
/// every reference under its own alias, and `MERGE()` on a derived table in
/// a CTE body is inapplicable -- `buildResultSetNode(..., false)` clears
/// `isCTE` for every FROM node.
#[test]
fn force_inlined_ctes_keep_their_aliases_and_merge_warns_off_the_cte_body() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("set tidb_opt_force_inline_cte = 1").unwrap();
    let plan = row_text(session.run(
        "explain format='brief' with cte as (select * from t) select * from cte cte1, cte cte2",
    ));
    assert!(plan.iter().all(|row| !row[0].contains("CTE")), "{plan:?}");
    session.run("set tidb_opt_force_inline_cte = 0").unwrap();
    session.run("create table t2 (b int)").unwrap();
    session
        .run(
            "explain format='brief' with cte1 as (select * from t, \
             (select /*+ MERGE() */ * from t2) ttt) select * from cte1",
        )
        .unwrap();
    let warnings = row_text(session.run("show warnings"));
    assert!(
        warnings
            .iter()
            .any(|row| row[1] == "1815" && row[2].starts_with("Hint merge() is inapplicable")),
        "{warnings:?}"
    );
}

/// Go `StatementContext.SetHintWarning` from the expression rewriter: subquery hint
/// warnings reach the statement (`NO_DECORRELATE()` with
/// `SEMI_JOIN_REWRITE()`, or with no correlated columns).
#[test]
fn subquery_hint_warnings_reach_the_statement() {
    let mut session = Session::new();
    session.run("create table t1 (a int, b int)").unwrap();
    session.run("create table t3 (a int, b int)").unwrap();
    session
        .run(
            "select exists (select /*+ semi_join_rewrite(), no_decorrelate() */ * \
             from t1 where t1.a = t3.a) from t3",
        )
        .unwrap();
    let warnings = row_text(session.run("show warnings"));
    assert_eq!(
        warnings,
        vec![vec![
            "Warning",
            "1815",
            "NO_DECORRELATE() and SEMI_JOIN_REWRITE() are in conflict. Both will be ineffective."
        ]]
    );
    session
        .run("select t1.a, t1.b not in (select /*+ no_decorrelate() */ t3.b from t3) from t1")
        .unwrap();
    let warnings = row_text(session.run("show warnings"));
    assert_eq!(
        warnings,
        vec![vec![
            "Warning",
            "1815",
            "NO_DECORRELATE() is inapplicable because there are no correlated columns."
        ]]
    );
}

/// Go `pruneRedundantApply`: a Selection that simplifies to TRUE over a LEFT
/// OUTER (SEMI) Apply drops both, before NO_DECORRELATE is consulted, so
/// `WHERE 1 = 1 OR EXISTS(...)` never reads the subquery's table. `1 = 0 OR`
/// keeps it.
#[test]
fn a_true_selection_over_a_left_outer_semi_apply_is_pruned() {
    let mut s = Session::new();
    s.run("create table t1(a1 int, b1 int)").unwrap();
    s.run("create table t2(a2 int, b2 int)").unwrap();
    let reads_t2 = |s: &mut Session, sql: &str| {
        row_text(s.run(sql))
            .iter()
            .any(|row| row.iter().any(|cell| cell.contains("table:t2")))
    };
    for sql in [
        "explain SELECT 1 FROM t1 AS tab WHERE 1 = 1 OR (EXISTS(SELECT 1 FROM t2 WHERE a2 = a1))",
        "explain SELECT 1 FROM t1 AS tab WHERE 1 = 1 OR a1 in (select a2 from t2)",
        "explain SELECT 1 FROM t1 AS tab WHERE 1 = 1 OR (EXISTS(SELECT /*+ NO_DECORRELATE() */ 1 FROM t2 WHERE a2 = a1))",
    ] {
        assert!(!reads_t2(&mut s, sql), "{sql}");
    }
    assert!(reads_t2(
        &mut s,
        "explain SELECT 1 FROM t1 AS tab WHERE 1 = 0 OR (EXISTS(SELECT 1 FROM t2 WHERE a2 = a1))"
    ));
}

/// Go `buildSelection` pushes a DOUBLE cast into an IF/CASE/ELT with an
/// ENUM/SET branch (`TryPushCastIntoControlFunctionForHybridType`), so
/// `WHERE elt(1, e)` tests the ENUM's ordinal; and Go's vectorized filter
/// takes an ENUM/SET column's truth from its name (`toBool`), counting an
/// empty name as true when '' is one of the members.
#[test]
fn enum_and_set_conditions_follow_go_truthiness() {
    let mut s = Session::new();
    s.run("create table e(e enum('c', 'b', 'a'))").unwrap();
    s.run("insert into e values (3)").unwrap();
    assert_eq!(
        row_text(s.run("select e from e where elt(1, e)")),
        vec![vec!["a"]]
    );
    assert!(row_text(s.run("explain select e from e where elt(1, e)"))
        .iter()
        .any(|row| row
            .iter()
            .any(|cell| cell
                .contains("elt(1, cast(cast(test.e.e, double BINARY), var_string(370)))"))));
    s.run("create table t(c set('a','','c'), d set('0','1','2'))")
        .unwrap();
    s.run("insert into t values (1, 1)").unwrap();
    s.run("set @@sql_mode = ''").unwrap();
    s.run("insert into t values ('', '')").unwrap();
    assert_eq!(
        row_text(s.run("select count(*) from t where c")),
        vec![vec!["2"]]
    );
    assert_eq!(
        row_text(s.run("select count(*) from t where d")),
        vec![vec!["1"]]
    );
}

/// Go `buildHashMapForConstArgs` keeps the first of each IN constant keyed by
/// its signature: `InInt` by int64 (18446744073709551615 collides with -1 and
/// leaves the list), `InString` by the collation key.
#[test]
fn in_lists_drop_constants_their_signature_hashes_alike() {
    let mut s = Session::new();
    s.run("create table t (a bigint unsigned)").unwrap();
    s.run("insert into t values (0), (18446744073709551615)")
        .unwrap();
    assert_eq!(
        row_text(s.run("select a from t where a not in (-1, -2, 18446744073709551615) order by a")),
        vec![vec!["0"], vec!["18446744073709551615"]]
    );
    s.run("create table s (c varchar(10) collate utf8mb4_general_ci)")
        .unwrap();
    assert!(
        row_text(s.run("explain select * from s where c in ('a', 'A', 'b')"))
            .iter()
            .any(|row| row
                .iter()
                .any(|cell| cell.contains(r#"in(test.s.c, "a", "b")"#)))
    );
}

/// Go's `DataSource.PredicatePushDown` asks `PushDownExprs` with the
/// session's `PushDownContext`, which warns about a scalar function that
/// cannot reach storage only under EXPLAIN (the extra warnings otherwise).
/// Captured from `planner/core/casetest/physicalplantest/physical_plan`.
#[test]
fn explain_warns_once_for_a_predicate_storage_cannot_evaluate() {
    let mut session = Session::new();
    session
        .run("create table t(a int, j json, index kj((cast(j as signed array))))")
        .unwrap();
    let sql = "select /*+ use_index(t, kj) */ * from t where json_overlaps(j, '[1, 2, 3]') limit 1";
    session
        .run(&format!("explain format = 'plan_tree' {sql}"))
        .unwrap();
    assert_eq!(
        row_text(session.run("show warnings")),
        [[
            "Warning",
            "1105",
            "Scalar function 'json_overlaps'(signature: Unspecified, return type: bigint) \
             is not supported to push down to storage layer now."
        ]]
    );
    session.run(sql).unwrap();
    assert!(row_text(session.run("show warnings")).is_empty());
}

/// `NO_DECORRELATE()` inside an `= ANY` subquery keeps the Apply: Go's
/// `buildSubquery` hands the comparison handler the inner block's own hint
/// flags. The inner scan then reads its integer handle by the correlated
/// equality (`range: decided by`). Captured from
/// `planner/core/casetest/physicalplantest/physical_plan`.
#[test]
fn no_decorrelate_in_an_any_subquery_keeps_the_apply() {
    let mut session = Session::new();
    session.run("create table t1(a int, b int)").unwrap();
    session
        .run("create table t2(a int primary key, b int)")
        .unwrap();
    session.run("insert into t1 values (1, 1), (2, 2)").unwrap();
    session.run("insert into t2 values (1, 1), (2, 1)").unwrap();
    let sql = "select t1.a from t1 where t1.a = any \
               (select /*+ no_decorrelate() */ t2.b from t2 where t2.a = t1.b)";
    let plan = row_text(session.run(&format!("explain format = 'plan_tree' {sql}")));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("Apply")
                && row[3].starts_with("CARTESIAN left outer semi join")),
        "{plan:?}"
    );
    assert!(
        plan.iter().any(|row| row[0].contains("TableRangeScan")
            && row[3].starts_with("range: decided by [eq(test.t2.a, test.t1.b)]")),
        "{plan:?}"
    );
    assert_eq!(row_text(session.run(sql)), [["1"]]);
}

/// Go `skylinePruning` compares every path before `convertToIndexScan`
/// refuses a lookup for a single-read COP property; under pseudo statistics
/// the preferRange filter then drops the full table scan for every property,
/// so a pushed aggregate lands on the lookup's table side instead of over a
/// full-scan TableReader. Captured from Go on this branch.
#[test]
fn prefer_range_pruning_sees_paths_a_cop_property_refuses() {
    let mut session = Session::new();
    session
        .run(
            "create table tc(id int, code int, name varchar(20), \
             index idx_tc_id(id), index idx_tc_name(name))",
        )
        .unwrap();
    let plan = row_text(
        session.run("explain select max(id) from tc where tc.name like 'chad99%' group by name"),
    );
    assert!(plan[0][0].starts_with("StreamAgg"), "{plan:?}");
    assert!(
        plan.iter().any(|row| row[0].contains("IndexLookUp")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row[0].contains("TableFullScan")),
        "{plan:?}"
    );
    let plan = row_text(session.run(
        "explain select max(id) from tc use index (idx_tc_name) \
         where tc.name like 'chad99%' group by name, code",
    ));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashAgg") && row[0].contains("(Probe)")),
        "{plan:?}"
    );
}

/// `SEMI_JOIN_REWRITE()` in an EXISTS subquery: Go's `buildSemiJoin` both
/// marks the join and raises `FlagSemiJoinRewrite`, so the rule turns the
/// semi join into an inner join over the de-duplicated inner side, which an
/// index join can probe. Captured from
/// `planner/core/casetest/physicalplantest/physical_plan`.
#[test]
fn semi_join_rewrite_hint_runs_the_rewrite_rule() {
    let mut session = Session::new();
    session
        .run("create table ta(id int, code int, name varchar(20), index idx_ta_code(code))")
        .unwrap();
    session
        .run("create table tb(id int, code int, name varchar(20))")
        .unwrap();
    let plan = row_text(session.run(
        "explain format = 'plan_tree' select ta.name from ta where exists \
         (select /*+ semi_join_rewrite() */ 1 from tb where ta.code = tb.code \
         and tb.name like 'chad9%')",
    ));
    assert!(plan[0][0].starts_with("IndexHashJoin"), "{plan:?}");
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashAgg") && row[3].starts_with("group by:test.tb.code")),
        "{plan:?}"
    );
}

/// Go `matchProperty` over a clustered common-handle table path matches an
/// order on its key columns, so a union index merge's ordered partial paths
/// keep the table path, which wins `cmpAlternatives`' tie by coming first.
/// Captured from `planner/core/casetest/physicalplantest/physical_plan`.
#[test]
fn ordered_union_index_merge_keeps_a_common_handle_table_partial() {
    let mut session = Session::new();
    session
        .run(
            "create table t(c binary(20) not null, primary key (c) clustered, \
             key k (c), unique key u (c))",
        )
        .unwrap();
    let plan = row_text(session.run(
        "explain format = 'plan_tree' select min(c) from (select /*+ use_index_merge(t) */ * \
         from t where c < 'b' or c > 'x' order by c) x",
    ));
    let partials: Vec<_> = plan
        .iter()
        .filter(|row| row[0].contains("RangeScan"))
        .collect();
    assert_eq!(partials.len(), 2, "{plan:?}");
    assert!(
        partials.iter().all(|row| row[0].contains("TableRangeScan")),
        "{plan:?}"
    );
}

/// Go's aggregation pushdown across UNION ALL gives each term a Projection
/// that reads the union's columns through the term's own identity
/// projection (`buildProjection4Union`). Go resolves indices before
/// `eliminatePhysicalProjection` drops that identity projection, so the
/// parent keeps reading the same offsets of the reader; the reader must
/// answer under the union's column identities.
#[test]
fn agg_pushdown_across_union_all_reads_through_an_eliminated_projection() {
    let mut session = Session::new();
    for sql in [
        "create table t(a int, b int, primary key(a))",
        "insert into t values (1, 1)",
        "set session tidb_opt_agg_push_down = 1",
    ] {
        session.run(sql).unwrap();
    }
    let union = "(select * from t ta union all select * from t tb) t";
    for column in ["a", "b"] {
        assert_eq!(
            row_text(session.run(&format!("select count(distinct {column}) from {union}"))),
            vec![vec!["1"]],
            "{column}"
        );
    }
    let plan = row_text(session.run(&format!(
        "explain format = 'brief' select count(distinct a) from {union}"
    )));
    let projections: Vec<_> = plan
        .iter()
        .filter(|row| row[0].contains("Projection"))
        .collect();
    assert_eq!(projections.len(), 2, "{plan:?}");
    assert!(
        projections.iter().all(|row| row[4] == "Column#7, Column#7"),
        "{plan:?}"
    );
}

/// Go `buildIndexJoinInner2TableScan` maps every join key on the handle to it
/// but looks the inner rows up by the first one only; the join still checks
/// every key pair (oracle-captured, `executor/jointest/hash_join`).
#[test]
fn an_index_join_with_two_keys_on_the_handle_looks_up_by_the_first() {
    let mut session = Session::new();
    for sql in [
        "create table t1(id int primary key)",
        "create table t2(a int, b int)",
        "insert into t1 values(1)",
        "insert into t2 values(1,1),(2,1)",
    ] {
        session.run(sql).unwrap();
    }
    for hint in ["inl_join", "inl_hash_join", "inl_merge_join"] {
        assert_eq!(
            row_text(session.run(&format!(
                "select /*+ {hint}(t1)*/ * from t1 join t2 on t2.b=t1.id and t2.a=t1.id"
            ))),
            [["1", "1", "1"]],
            "{hint}"
        );
    }
}

/// A WHERE subquery leaves the enclosing SELECT's handles for its FOR UPDATE
/// (Go `buildSubquery` pops the subquery's handle map), so the lock widens
/// its child by the partition ID and the select list's Projection stays above
/// it; the subquery's own partition ID, which the semi join drops, is not
/// bound (`PhysicalLock.ResolveIndices`). Captured from `executor/issues`.
#[test]
fn a_locking_select_over_a_subquery_keeps_its_projection() {
    let mut session = Session::new();
    for sql in [
        "create table t1 (c_int int, c_str varchar(40), c_decimal decimal(12, 6), \
         primary key (c_int), key(c_str(2)), key(c_decimal)) \
         partition by list (c_int) (partition p0 values IN (1, 5, 9), \
         partition p1 values IN (2, 6, 10), partition p2 values IN (3, 7), \
         partition p3 values IN (4, 8))",
        "create table t2 (c_int int, c_str varchar(40), c_decimal decimal(12, 6), \
         primary key (c_int), key(c_str), key(c_decimal)) partition by hash (c_int) partitions 4",
        "insert into t1 values (6, 'musing mayer', 1.280), (7, 'wizardly heisenberg', 6.589), \
         (8, 'optimistic swirles', 9.633), (9, 'hungry haslett', 2.659), (10, 'stupefied wiles', 2.336)",
        "insert into t2 select * from t1",
        "begin",
    ] {
        session.run(sql).unwrap();
    }
    let query =
        "select * from t1 where c_str <> any (select c_str from t2 where c_decimal < 5) for update";
    let mut rows = row_text(session.run(query));
    rows.sort();
    assert_eq!(rows.len(), 5, "{rows:?}");
    let plan = row_text(session.run(&format!("explain format = 'plan_tree' {query}")));
    assert!(plan[0][0].starts_with("Projection"), "{plan:?}");
    assert!(plan[1][0].contains("SelectLock"), "{plan:?}");
    session.run("commit").unwrap();
}

/// Go builds an index join with no join key on the index when the lookup is
/// a constant prefix plus a compare filter on the next column; each outer
/// row contributes its own filter bound (`planner/core/tests/prepare/issue`).
/// Differential: the index join answers what a hash join answers.
#[test]
fn an_index_join_without_a_join_key_probes_by_its_compare_filter() {
    let mut session = Session::new();
    for sql in [
        "create table t1 (c_int int, c_str varchar(40), primary key (c_int, c_str))",
        "create table t2 (c_str varchar(40), primary key (c_str))",
        "insert into t1 values (1, '1'), (1, '3'), (2, '2'), (3, '0')",
        "insert into t2 values ('1'), ('2')",
    ] {
        session.run(sql).unwrap();
    }
    let answer = |session: &mut Session, hint: &str| {
        let mut rows = row_text(session.run(&format!(
            "select /*+ {hint} */ * from t1 join t2 on t1.c_str <= t2.c_str where t1.c_int in (1, 2)"
        )));
        rows.sort();
        rows
    };
    let expected = answer(&mut session, "HASH_JOIN(t1, t2)");
    assert_eq!(
        expected,
        [["1", "1", "1"], ["1", "1", "2"], ["2", "2", "2"]]
    );
    assert_eq!(answer(&mut session, "INL_JOIN(t1, t2)"), expected);
}

/// PREPARE plans the tree EXECUTE plans: MATCH ... AGAINST's LIKE fallback
/// (`tidb_opt_enable_alternative_logical_plans`) is applied before the
/// PREPARE-time plan, with or without markers (`planner/core/fulltext_search`).
#[test]
fn a_prepared_match_against_plans_its_like_fallback() {
    let mut session = Session::new();
    for sql in [
        "set @@tidb_opt_enable_alternative_logical_plans=ON",
        "create table articles (id int primary key, title varchar(200))",
        "insert into articles values (1, 'MySQL Tutorial'), (2, 'Optimizing MySQL'), (3, 'PostgreSQL')",
        "prepare st_lit from 'select id from articles where match(title) against(''MySQL'')'",
        "prepare st_param from 'select id from articles where match(title) against(?)'",
        "set @q = 'MySQL'",
    ] {
        session.run(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    for sql in ["execute st_lit", "execute st_param using @q"] {
        let mut rows = row_text(session.run(sql));
        rows.sort();
        assert_eq!(rows, [["1"], ["2"]], "{sql}");
    }
}

/// Four Go behaviors around DML and lookups (oracle-captured,
/// `planner/core/cbo`, `planner/core/issuetest/planner_issue`,
/// `globalindex/mem_index_lookup`):
/// - an UPDATE's read plan keeps the projection naming a column its
///   assignment reads (`buildUpdate` optimizes without projection elimination;
///   `ColRefFromUpdatePlan` in `doPhysicalProjectionElimination`);
/// - `FOR UPDATE OF` may name a CTE in FROM, which locks nothing;
/// - an index join probes a non-unique index's appended handle
///   (`fillIndexPath`);
/// - a dirty global-index read whose partitions are all pruned reads nothing.
#[test]
fn update_lock_and_lookup_shapes_follow_go() {
    let mut session = Session::new();
    for sql in [
        "create table tb1 (a int, b int)",
        "create table tb2 (a int, b int, c int)",
        "insert into tb1 values (1, 0), (2, 0)",
        "insert into tb2 values (1, 10, 1), (1, 20, 2), (2, 30, 1)",
        "update tb1 set tb1.b=(select tb2.b from tb2 where tb2.a=tb1.a order by c desc limit 1)",
    ] {
        session
            .run(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    assert_eq!(
        row_text(session.run("select a, b from tb1 order by a")),
        [["1", "20"], ["2", "30"]]
    );

    session.run("create table t (id int, v int)").unwrap();
    session.run("insert into t values (1, 200)").unwrap();
    assert_eq!(
        row_text(
            session.run("with cte_t as (select * from t) select * from cte_t for update of cte_t")
        ),
        [["1", "200"]]
    );

    for sql in [
        "create table jt(a int)",
        "create table jt1(a int primary key, b int, index idx(b))",
        "insert into jt values(1), (2), (123)",
        "insert into jt1 values(2, 123), (123, 2)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        row_text(session.run(
            "select /*+ inl_join(jt1), use_index(jt1, idx) */ * from jt join jt1 on jt.a = jt1.a and jt1.b = 123"
        )),
        [["2", "2", "123"]]
    );

    for sql in [
        "create table g (a int, b int, unique key idx1 (b) global) partition by hash (a) partitions 5",
        "insert into g values (1, 2), (2, 3)",
        "begin",
        "insert into g values (5, 1)",
    ] {
        session.run(sql).unwrap();
    }
    assert!(row_text(
        session.run("select * from g partition(p1) use index(idx1) where b <= 2 and a = 10")
    )
    .is_empty());
    session.run("rollback").unwrap();
}

/// Go's preprocessor checks the statement inside an EXPLAIN: a shared lock
/// is refused with 1235 unless noop functions are on. (`SQL_CALC_FOUND_ROWS`
/// has a native count plan since Go master 2bb0d68d5da.)
#[test]
fn explain_refuses_noop_select_clauses_like_the_bare_select() {
    let mut session = Session::new();
    session
        .run("create table te (id int primary key, x int)")
        .unwrap();
    session.run("explain select sql_calc_found_rows * from te").unwrap();
    for sql in [
        "explain select * from te where id = 1 lock in share mode",
        "explain select * from te where x = 1 for share",
    ] {
        let error = session.run(sql).unwrap_err();
        assert!(
            error.equal(&tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL),
            "{sql}: {error:?}"
        );
    }
    session.run("set tidb_enable_noop_functions = on").unwrap();
    session
        .run("explain select * from te where x = 1 for share")
        .unwrap();
}

/// A CLUSTER_* table is planned as a table whose scan runs on the TiDB store
/// (Go `getPossibleAccessPaths` picks `kv.TiDB` for it), so it gets the
/// ordinary cop pipeline: pushed Selection, Limit, partial aggregation with
/// the extra `firstrow`, and for `CLUSTER_SLOW_QUERY` the TopN-to-Limit push
/// over its `time` handle. Expected text is Go's (the cluster_tables corpus
/// and oracle probes).
#[test]
fn cluster_tables_plan_as_tidb_store_scans() {
    let _config = crate::testkit::no_status_server();
    let mut session = Session::new();
    let explain = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")))
            .into_iter()
            .map(|row| row.join("|"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        explain(
            &mut session,
            "SELECT * FROM information_schema.cluster_processlist"
        ),
        [
            "TableReader|10000.00|root||data:MemTableScan",
            "└─MemTableScan|10000.00|cop[tidb]|table:CLUSTER_PROCESSLIST|"
        ]
    );
    assert_eq!(
        explain(
            &mut session,
            "SELECT user, count(*) FROM information_schema.cluster_slow_query GROUP BY user"
        ),
        [
            "Projection|8000.00|root||information_schema.cluster_slow_query.user, Column#100",
            "└─HashAgg|8000.00|root||group by:information_schema.cluster_slow_query.user, funcs:count(Column#101)->Column#100, funcs:firstrow(information_schema.cluster_slow_query.user)->information_schema.cluster_slow_query.user",
            "  └─TableReader|8000.00|root||data:HashAgg",
            "    └─HashAgg|8000.00|cop[tidb]||group by:information_schema.cluster_slow_query.user, funcs:count(1)->Column#101, funcs:firstrow(information_schema.cluster_slow_query.user)->information_schema.cluster_slow_query.user",
            "      └─MemTableScan|10000.00|cop[tidb]|table:CLUSTER_SLOW_QUERY|"
        ]
    );
    assert_eq!(
        explain(
            &mut session,
            "SELECT * FROM information_schema.cluster_slow_query ORDER BY time LIMIT 1"
        ),
        [
            "TopN|1.00|root||information_schema.cluster_slow_query.time, offset:0, count:1",
            "└─TableReader|1.00|root||data:Limit",
            "  └─Limit|1.00|cop[tidb]||offset:0, count:1",
            "    └─MemTableScan|1.00|cop[tidb]|table:CLUSTER_SLOW_QUERY|"
        ]
    );
    // The cluster scan runs: a pruned reader returns the table's rows.
    assert_eq!(
        row_text(session.run("SELECT count(*) FROM information_schema.cluster_slow_query")),
        [["0"]]
    );
}

/// Go master `LogicalApply.DeriveStats` (c0e41374901) for a keyless
/// correlated LATERAL join: the inner profile already describes one
/// execution, so the Apply's estimate is the product of the two sides
/// (20000 for a LIMIT 2 over 10000 pseudo outer rows, `./gorun-master`), no
/// longer divided by the NDV of the correlated columns.
#[test]
fn keyless_correlated_lateral_apply_is_the_product_of_its_sides() {
    let mut session = Session::new();
    session.run("CREATE TABLE lt1 (a INT, b INT)").unwrap();
    session
        .run("CREATE TABLE lt2 (a INT, c INT, d INT, INDEX idx(a, c, d))")
        .unwrap();
    let rows = row_text(session.run(
        "EXPLAIN FORMAT='brief' SELECT * FROM lt1, \
         LATERAL (SELECT d FROM lt2 WHERE lt2.a = lt1.a ORDER BY c LIMIT 2) x",
    ));
    assert_eq!(rows[0][0], "Apply");
    assert_eq!(rows[0][1], "20000.00");
    let rows = row_text(session.run(
        "EXPLAIN FORMAT='brief' SELECT * FROM lt1, \
         LATERAL (SELECT d FROM lt2 WHERE lt2.a = lt1.a ORDER BY c LIMIT 5) x",
    ));
    assert_eq!(rows[0][1], "50000.00");
}

/// Go `getOperatorInfo` prints `costFormula` `N/A` for a cost without a
/// trace: a fast-path Point_Get costs `ZeroCostVer2`, which has none.
/// Captured with `./gorun`.
#[test]
fn explain_cost_trace_point_get_formula_is_na_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT)").unwrap();
    assert_eq!(
        row_text(session.run("EXPLAIN FORMAT = 'cost_trace' SELECT * FROM t WHERE a = 1")),
        vec![vec!["Point_Get_1", "1.00", "0.00", "N/A", "root", "table:t", "handle:1"]]
    );
}

/// Go's preprocessor admits every name in `types.ExplainFormats`; captured
/// from the oracle: `traditional` is `row`, `ru` needs ANALYZE (Go master),
/// `tidb_json` is one indented JSON array cell, `binary` one encoded cell.
#[test]
fn explain_formats_follow_go_format_list() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
        .expect("create table");
    let rows = |session: &mut Session, sql: &str| row_text(session.run(sql));
    assert_eq!(
        rows(
            &mut session,
            "EXPLAIN FORMAT = TRADITIONAL SELECT * FROM t WHERE a = 1"
        ),
        rows(
            &mut session,
            "EXPLAIN FORMAT = 'row' SELECT * FROM t WHERE a = 1"
        ),
    );
    let error = |session: &mut Session, sql: &str| {
        session
            .run(sql)
            .expect_err("format refused")
            .to_mysql_error()
            .message
    };
    // Go master `buildExplainPlan`: RU output needs ANALYZE, which renders
    // it. Without a RU formula the RU cells are blank; `tests_statement_ru`
    // covers the ones a formula fills.
    assert_eq!(
        error(&mut session, "EXPLAIN FORMAT = 'ru' SELECT * FROM t"),
        "'explain format=ru' cannot work without 'analyze', please use 'explain analyze format=ru'"
    );
    assert_eq!(
        rows(&mut session, "EXPLAIN ANALYZE FORMAT = 'ru' SELECT * FROM t"),
        vec![
            vec!["TableReader_5", "root", "0", "", "", "", ""],
            vec!["\u{2514}\u{2500}TableFullScan_4", "cop[tikv]", "0", "", "", "", ""],
        ],
    );
    assert_eq!(
        rows(
            &mut session,
            "EXPLAIN FORMAT = 'tidb_json' SELECT * FROM t WHERE a = 1"
        ),
        [[r#"[
    {
        "id": "TableReader_7",
        "estRows": "10.00",
        "taskType": "root",
        "operatorInfo": "data:Selection_6",
        "subOperators": [
            {
                "id": "Selection_6",
                "estRows": "10.00",
                "taskType": "cop[tikv]",
                "operatorInfo": "eq(test.t.a, 1)",
                "subOperators": [
                    {
                        "id": "TableFullScan_5",
                        "estRows": "10000.00",
                        "taskType": "cop[tikv]",
                        "accessObject": "table:t",
                        "operatorInfo": "keep order:false, stats:pseudo"
                    }
                ]
            }
        ]
    }
]
"#]]
    );
    let binary = rows(
        &mut session,
        "EXPLAIN FORMAT = 'binary' SELECT * FROM t WHERE a = 1",
    );
    let decoded = rows(
        &mut session,
        &format!("SELECT tidb_decode_binary_plan('{}')", binary[0][0]),
    );
    assert!(
        decoded[0][0].contains("TableFullScan_5") && decoded[0][0].contains("loops:0"),
        "{decoded:?}"
    );
}

/// Go `PhysicalTableScan.AccessObject` and `PhysicalIndexScan.AccessObject`
/// name the scan's own `DBName`, the database as the statement writes it,
/// and its own table, alias and static-prune partition.
#[test]
fn a_binary_plan_names_a_scan_as_the_statement_writes_it() {
    fn scans(operator: &tidb_proto::tipb::ExplainOperator, found: &mut Vec<tidb_proto::tipb::ScanAccessObject>) {
        for object in &operator.access_objects {
            if let Some(tidb_proto::tipb::access_object::AccessObject::ScanObject(scan)) = &object.access_object {
                found.push(scan.clone());
            }
        }
        for child in &operator.children {
            scans(child, found);
        }
    }
    let mut session = Session::new();
    for sql in [
        "create table T1 (a int primary key, b int, key Ib(b)) partition by range(a) \
         (partition P0 values less than (10), partition p1 values less than maxvalue)",
        "create table T2 (a int, b int, key Ib(b), key ie((b + 1)))",
        "set tidb_partition_prune_mode = 'static'",
    ] {
        session.run(sql).expect(sql);
    }
    for (sql, table, partitions, index) in [
        ("select * from TEST.t2 where a > 1", "T2", vec![], None),
        ("select * from Test.t2 as X where a > 1", "X", vec![], None),
        ("select b from TEST.t2 where b > 1", "T2", vec![], Some(("Ib", "b"))),
        ("select /*+ use_index(t2, ie) */ b + 1 from TEST.t2 where b + 1 > 1", "T2", vec![], Some(("ie", "`b` + 1"))),
        ("select * from TEST.t1 where a < 5", "T1", vec!["P0"], None),
    ] {
        let binary = row_text(session.run(&format!("explain format = 'binary' {sql}")));
        let data = tidb_plancodec::decode_explain_data(binary[0][0].as_bytes()).expect(sql);
        let mut found = Vec::new();
        scans(data.main.as_ref().expect(sql), &mut found);
        let [scan] = found.as_slice() else { panic!("{sql}: {found:?}") };
        assert_eq!(scan.database, if sql.contains("TEST.") { "TEST" } else { "Test" }, "{sql}");
        assert_eq!(scan.table, table, "{sql}");
        assert_eq!(scan.partitions, partitions, "{sql}");
        let indexes = scan.indexes.iter().map(|index| (index.name.as_str(), index.cols.join(","))).collect::<Vec<_>>();
        assert_eq!(indexes, index.map(|(name, cols)| (name, cols.to_owned())).into_iter().collect::<Vec<_>>(), "{sql}");
    }
}

/// `planner/core/fulltext_search`: a `MATCH` in a join's ON resolves its
/// columns against the FROM schema like one in WHERE. The resolver used to
/// plan the FROM with that ON still holding the unrewritten MATCH, which
/// failed and left no columns to resolve, so the ON form was refused.
#[test]
fn match_against_in_a_join_on_resolves_like_where() {
    let mut session = Session::new();
    for sql in [
        "create table articles (id int primary key, title varchar(200), body text)",
        "insert into articles values (5, 'MySQL Security', 'x'), (4, 'MySQL vs. PostgreSQL', 'y')",
        "set tidb_opt_enable_alternative_logical_plans = on",
    ] {
        session.run(sql).expect(sql);
    }
    assert_eq!(
        row_text(session.run(
            "select a.id, a.title from articles a inner join articles a2 \
             on a.id = a2.id and match(a.title) against('Security')"
        )),
        [["5", "MySQL Security"]]
    );
}

/// Go `StatsLoadedStatus` of one cached index, set in place.
fn set_index_status(
    statistics: &tidb_stats::Table,
    index_id: i64,
    status: tidb_stats::StatsLoadedStatus,
) {
    assert!(
        statistics
            .hist_coll
            .update_index(index_id, |index| index.stats_loaded_status = status),
        "index statistics"
    );
}

/// Evicts every column and index payload status, as Go's eviction marks them.
fn evict_all(statistics: &tidb_stats::Table) {
    statistics.hist_coll.update_columns(|column| column.stats_loaded_status = tidb_stats::StatsLoadedStatus::all_evicted());
    statistics.hist_coll.update_indices(|index| index.stats_loaded_status = tidb_stats::StatsLoadedStatus::all_evicted());
}

/// Go `cteProducer.deduplicate`: a `UNION DISTINCT` recursion keeps each
/// chunk and selects its admitted rows (`SetSel`), and the result and
/// iteration tables hold that one chunk, each charging its full capacity;
/// an iteration's chunks are `CopyConstruct`ed first. `./gorun` on this
/// branch, with `t` holding 1, 1, 2, 3, 3, 3:
///
/// ```text
/// select 1 union select n+1 from cte where n < 5        CTE_0 | 5 rows | 1.41 KB
/// select a from t union select n+1 from cte where n < 5  CTE_0 | 5 rows | 1.26 KB  (1..5)
/// select a from t union select (n+1) % 3 from cte ...    CTE_0 | 4 rows | 1.26 KB  (0..3)
/// select 1 union select n from cte                       CTE_0 | 1 row  | 1.11 KB
/// ```
#[test]
fn a_distinct_recursion_selects_its_admitted_rows_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    session.run("INSERT INTO t VALUES (1),(1),(2),(3),(3),(3)").unwrap();
    for (cte, rows, memory) in [
        ("SELECT 1 UNION SELECT n+1 FROM cte WHERE n < 5", "1,2,3,4,5", "1.41 KB"),
        ("SELECT a FROM t UNION SELECT n+1 FROM cte WHERE n < 5", "1,2,3,4,5", "1.26 KB"),
        ("SELECT a FROM t UNION SELECT (n+1) % 3 FROM cte WHERE n < 5", "0,1,2,3", "1.26 KB"),
        ("SELECT 1 UNION SELECT n FROM cte", "1", "1.11 KB"),
    ] {
        let sql = format!("WITH RECURSIVE cte(n) AS ({cte}) SELECT * FROM cte");
        let result: Vec<String> = row_text(session.run(&format!("{sql} ORDER BY n")))
            .into_iter()
            .map(|row| row[0].clone())
            .collect();
        assert_eq!(result.join(","), rows, "{cte}");
        let explain = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = explain
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == "CTE_0")
            .unwrap_or_else(|| panic!("{cte}: no CTE_0 in {explain:?}"));
        assert_eq!(row[7], memory, "{cte}");
    }
}

/// Go `LogicalCTE.DeriveStats` adds the NDVs of `RecursivePartLogicalPlan`:
/// the logical root, which keeps the recursive part's projection
/// (`ProjectionEliminator` never removes a root) even where the physical
/// plan eliminates it and scans the CTE table bare. `./gorun` on this branch,
/// `t (a int, b int)` empty:
///
/// ```text
/// select 1 union select n from cte                     CTE_0 | 2.00
/// select a from t union select n from cte              CTE_0 | 8001.00
/// select 1, 2 union select n, m from cte               CTE_0 | 2.00
/// select 1 union all select n from cte where n < 3     CTE_0 | 1.80
/// ```
#[test]
fn a_recursive_ctes_estimate_reads_its_logical_recursive_part_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    for (sql, estimate) in [
        ("WITH RECURSIVE cte(n) AS (SELECT 1 UNION SELECT n FROM cte) SELECT * FROM cte", "2.00"),
        ("WITH RECURSIVE cte(n) AS (SELECT a FROM t UNION SELECT n FROM cte) SELECT * FROM cte", "8001.00"),
        (
            "WITH RECURSIVE cte(n, m) AS (SELECT 1, 2 UNION SELECT n, m FROM cte) SELECT * FROM cte",
            "2.00",
        ),
        (
            "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n FROM cte WHERE n < 3) SELECT * FROM cte",
            "1.80",
        ),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0] == "CTE_0")
            .unwrap_or_else(|| panic!("{sql}: no CTE_0 in {rows:?}"));
        assert_eq!(row[1], estimate, "{sql}");
    }
}

/// Go `AllocatorRuntimeStats` (`pkg/meta/autoid`): the auto-ID allocator's
/// own `RunInNewTxn` -- a two-phase commit of the counter key -- reports its
/// reservations, rebases, snapshot read and commit into the writing
/// executor's stats: `InsertRuntimeStat` prints them inside `prepare`, and
/// `updateRuntimeStats` after the update's own snapshot RPCs. A batch the
/// allocator already holds touches no counter. `./gorun` on this branch,
/// durations masked:
///
/// ```text
/// insert into ai (b) values (1),(2)  prepare: {total: D, auto_id_allocator: {alloc_cnt: 1, Get:{...}, commit_txn: {...}}}
/// insert into ai (b) values (3)      prepare: D, insert:D
/// update ai set a = 50000 where b=1  Get:{...}, auto_id_allocator: {rebase_cnt: 1, ...}
/// insert into ai values (90000, 1)   prepare: {total: D, auto_id_allocator: {rebase_cnt: 1, ...}}
/// ```
#[test]
fn a_write_reports_its_auto_id_allocations_like_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session.run("CREATE TABLE ai (a INT PRIMARY KEY AUTO_INCREMENT, b INT)").unwrap();
    let commit = |bytes: u32| {
        format!(
            "commit_txn: {{prewrite:D, get_commit_ts:D, commit:D, slowest_prewrite_rpc: {{total: D, \
             region_id: 2, store: store1, }}, commit_primary_rpc: {{total: D, region_id: 2, store: store1, }}, \
             region_num:1, write_keys:1, write_byte:{bytes}}}"
        )
    };
    for (sql, expected) in [
        (
            "INSERT INTO ai (b) VALUES (1),(2)",
            format!(
                "time:D, open:D, close:D, loops:1, prepare: {{total: D, auto_id_allocator: {{alloc_cnt: 1, \
                 Get:{{num_rpc:1, total_time:D}}, {}}}}}, insert:D, RU:",
                commit(32)
            ),
        ),
        (
            "INSERT INTO ai (b) VALUES (3)",
            "time:D, open:D, close:D, loops:1, prepare: D, insert:D, RU:".to_owned(),
        ),
        (
            "UPDATE ai SET a = 50000 WHERE b = 1",
            format!(
                "time:D, open:D, close:D, loops:1, Get:{{num_rpc:1, total_time:D}}, auto_id_allocator: \
                 {{rebase_cnt: 1, Get:{{num_rpc:1, total_time:D}}, {}}}, RU:",
                commit(32)
            ),
        ),
        (
            "INSERT INTO ai VALUES (90000, 1)",
            format!(
                "time:D, open:D, close:D, loops:1, prepare: {{total: D, auto_id_allocator: {{rebase_cnt: 1, \
                 Get:{{num_rpc:1, total_time:D}}, {}}}}}, insert:D, RU:",
                commit(33)
            ),
        ),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let info = mask_durations(&rows[0][5]);
        // A write's RU is not Go's (the register's E16).
        let info = &info[..info.rfind("RU:").map_or(info.len(), |at| at + 3)];
        assert_eq!(info, expected, "{sql}");
    }
}

/// Go `outerWorker.buildTask`: each task fills chunks of the outer child's
/// initial capacity (doubling as they fill) until the batch's rows are read
/// or a chunk comes back empty, and the outer worker stops only on a task
/// that reads nothing -- so six outer rows take three `Next` calls. `./gorun`
/// on this branch:
///
/// ```text
/// t JOIN s ON t.a=s.a       TableReader_29(Build) | 6 | loops:3
/// t JOIN s ON t.a=s.d       TableReader_38(Build) | 6 | loops:3
/// t LEFT JOIN s ON t.a=s.a  TableReader_22(Build) | 6 | loops:3
/// ```
#[test]
fn an_index_join_reads_its_outer_side_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))",
        "CREATE TABLE s (a INT PRIMARY KEY, d INT, KEY(d))",
        "INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "INSERT INTO s VALUES (1,10),(2,20),(3,30),(7,70)",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, outer) in [
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.a", "TableReader_29(Build)"),
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.d", "TableReader_38(Build)"),
        ("SELECT /*+ inl_join(s) */ * FROM t LEFT JOIN s ON t.a=s.a", "TableReader_22(Build)"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == outer)
            .unwrap_or_else(|| panic!("{sql}: no {outer} in {rows:?}"));
        assert_eq!(row[2], "6", "{sql}");
        assert!(row[5].contains(", loops:3, "), "{sql}: {}", row[5]);
    }
}

/// Go's `IndexLookUpJoin` charges each task's outer chunks, its encoded
/// lookup keys (`encodedLookUpKeys`, one blob row per outer row) and its
/// inner rows to the task, and its lookup datums and inner ranges
/// (`buildKvRangesForIndexJoin`) to the inner worker until the task's map is
/// built. Captured from a Go testkit run (whose figures also vary with worker
/// timing; these are runs the deterministic port reproduces):
///
/// ```text
/// t JOIN s ON t.a=s.d                 IndexJoin_21     3161 = 1396 outer + 265 keys + 432 datums + 732 + 336 ranges
/// t JOIN s ON t.a=s.a                 IndexJoin_12     2853 = 1396 + 265 + 432 + 760 inner rows (handles: no ranges)
/// t LEFT JOIN s ON t.a=s.a            IndexJoin_11     2853
/// t JOIN s ON t.a=s.d AND t.b=s.a     IndexJoin_11     2949 (two hash keys)
/// t JOIN s ON t.b=s.d WHERE t.a > 2   IndexJoin_14     2613 (four outer rows)
/// t JOIN s ON t.a=s.d AND s.a > t.b   IndexJoin_13     4.56 KB (CompareFilters: datum ranges, then their union)
/// inl_hash_join t JOIN s ON t.a=s.d   IndexHashJoin_25 3161
/// t LEFT JOIN s ON t.a=s.a AND t.b>2  IndexJoin_11     2379 = 1396 + 6 outerMatch + 217 + 760
/// ```
#[test]
fn an_index_join_charges_its_tasks_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))",
        "CREATE TABLE s (a INT PRIMARY KEY, d INT, KEY(d))",
        "INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "INSERT INTO s VALUES (1,10),(2,20),(3,30),(7,70)",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, operator, memory) in [
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.d", "IndexJoin_21", "3.09 KB"),
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.a", "IndexJoin_12", "2.79 KB"),
        ("SELECT /*+ inl_join(s) */ * FROM t LEFT JOIN s ON t.a=s.a", "IndexJoin_11", "2.79 KB"),
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.d AND t.b=s.a", "IndexJoin_11", "2.88 KB"),
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.b=s.d WHERE t.a > 2", "IndexJoin_14", "2.55 KB"),
        ("SELECT /*+ inl_join(s) */ * FROM t JOIN s ON t.a=s.d AND s.a > t.b", "IndexJoin_13", "4.56 KB"),
        ("SELECT /*+ inl_hash_join(s) */ * FROM t JOIN s ON t.a=s.d", "IndexHashJoin_25", "3.09 KB"),
        // The outer filter's `outerMatch` (6 bytes); the filtered first row
        // charges no lookup datums.
        ("SELECT /*+ inl_join(s) */ * FROM t LEFT JOIN s ON t.a=s.a AND t.b > 2", "IndexJoin_11", "2.32 KB"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: no {operator} in {rows:?}"));
        assert_eq!(row[7], memory, "{sql}: {rows:?}");
    }
    // Go `OuterCtx.Filter`: an outer row failing the join's outer condition
    // looks nothing up and is padded.
    for hint in ["inl_join", "inl_hash_join"] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT /*+ {hint}(s) */ t.a, s.d FROM t LEFT JOIN s ON t.a=s.a AND t.b > 2 ORDER BY t.a"
            ))),
            [("1", "NULL"), ("2", "NULL"), ("3", "30"), ("4", "NULL"), ("5", "NULL"), ("6", "NULL")]
                .iter()
                .map(|(a, d)| vec![a.to_string(), d.to_string()])
                .collect::<Vec<_>>(),
            "{hint}"
        );
    }
    // A filtered outer row sharing a key with a looked-up one still misses,
    // in the hash variant too (`buildHashTableForOuterResult` skips it).
    session.run("CREATE TABLE o (a INT, b INT)").unwrap();
    session.run("INSERT INTO o VALUES (1,1),(1,5)").unwrap();
    for hint in ["inl_join", "inl_hash_join"] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT /*+ {hint}(s) */ o.b, s.d FROM o LEFT JOIN s ON o.a=s.a AND o.b > 2 ORDER BY o.b"
            ))),
            vec![vec!["1".to_owned(), "NULL".to_owned()], vec!["5".to_owned(), "10".to_owned()]],
            "{hint}"
        );
    }
    // The lookup map is keyed by the inner type's encoding: an outer value
    // converted into the inner column matches across integer signedness.
    for sql in [
        "CREATE TABLE ou (a BIGINT UNSIGNED, KEY(a))",
        "INSERT INTO ou VALUES (1),(3),(18446744073709551615)",
        "CREATE TABLE oi (a BIGINT, KEY(a))",
        "INSERT INTO oi VALUES (1),(-1),(3)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        row_text(session.run("SELECT /*+ inl_join(ou) */ oi.a, ou.a FROM oi JOIN ou ON oi.a=ou.a ORDER BY oi.a")),
        vec![vec!["1".to_owned(), "1".to_owned()], vec!["3".to_owned(), "3".to_owned()]]
    );
}

/// Go's `IndexLookUpExecutor` owns a tracker labelled with its plan, which
/// every run attaches to the statement's: its table worker charges each
/// task's handles, `TableReaderExecutor` (`unsafe.Sizeof` 768, its KV ranges
/// and `dagPB.Size()`), the chunks the reader fills, `task.rows` and, for a
/// keep-order read, `indexOrder` and `task.rowIdx`; the next task releases
/// the last. A Go testkit run (`tidb_enable_reuse_chunk` off, a delve trace
/// of `tableWorker.executeTask` for the breakdown):
///
/// ```text
/// t WHERE b = 3                       IndexLookUp_7  2.38 KB = 1028 + 1396 + 16
/// t USE INDEX(b) WHERE b > 1          IndexLookUp_7  2.54 KB = 1124 + 1396 + 80
/// ... ORDER BY b (and DESC)           IndexLookUp_14 2.73 KB = 1276 + 1396 + 80 + 40
/// ... AND c != 'z'                    IndexLookUp_8  2.70 KB (a 314-byte DAG)
/// ... AND b != 4                      IndexLookUp_7  2.58 KB (two handle ranges)
/// ... ORDER BY b LIMIT 2              IndexLookUp_30 2.52 KB
/// ... LIMIT 2                         IndexLookUp_14 2.42 KB
/// u (no primary key) ... ORDER BY b   IndexLookUp_14 3.14 KB
/// ch (clustered VARCHAR key) ...      IndexLookUp_7  3.19 KB, ORDER BY b 3.54 KB
/// ci (clustered (a, b) key) ...       IndexLookUp_7  3.46 KB, ORDER BY c 3.85 KB
/// p (HASH(a) PARTITIONS 2) ... b = 3  IndexLookUp_7  2.38 KB
/// ```
///
/// Each table is the first user table, id 129 under Go master's bootstrap;
/// at the July branch's 117 every DAG is one varint byte shorter, which only
/// `ch`'s rounding shows (3.18 KB).
///
/// An ordinary statement charges the same bytes, so `tidb_mem_quota_query`
/// cancels it where Go's does (the same Go run at id 129: 2440 cancels both
/// lookups, 2500 and 2601 only the 2,601-byte one, 2602 neither).
#[test]
fn an_index_lookup_charges_its_tasks_like_go() {
    // Byte counts pinned from Go's classic kernel: NextGen keys carry the
    // keyspace prefix, so every buffered key is four bytes longer.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    // Each statement runs on a fresh session, as each Go value was captured
    // on a fresh connection: a lookup's task chunks come from the session's
    // allocator, so an earlier statement changes them
    // (`an_index_lookup_takes_its_chunks_from_the_session_allocator_like_go`).
    let setup = [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))",
        "INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "CREATE TABLE u (a INT, b INT, c VARCHAR(20), KEY(b))",
        "INSERT INTO u VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
        "CREATE TABLE ch (a VARCHAR(10) PRIMARY KEY CLUSTERED, b INT, c INT, KEY(b))",
        "INSERT INTO ch VALUES ('x',1,1),('y',2,2),('z',3,3),('w',4,4),('v',5,5),('u',6,6)",
        "CREATE TABLE ci (a INT, b INT, c INT, d INT, PRIMARY KEY(a, b) CLUSTERED, KEY(c))",
        "INSERT INTO ci VALUES (1,1,1,1),(2,2,2,2),(3,3,3,3),(4,4,4,4),(5,5,5,5),(6,6,6,6)",
        "CREATE TABLE p (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b)) PARTITION BY HASH(a) PARTITIONS 2",
        "INSERT INTO p VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')",
    ];
    let fresh = |query: &str| {
        let mut session = Session::new();
        for sql in setup {
            let table = sql.split_whitespace().nth(2).unwrap_or_default();
            if query.contains(&format!("FROM {table} ")) {
                session.run(sql).unwrap();
            }
        }
        session
    };
    for (sql, operator, memory) in [
        ("SELECT * FROM t WHERE b = 3", "IndexLookUp_7", "2.38 KB"),
        ("SELECT * FROM p USE INDEX(b) WHERE b = 3", "IndexLookUp_7", "2.38 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1", "IndexLookUp_7", "2.54 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 ORDER BY b", "IndexLookUp_14", "2.73 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 ORDER BY b DESC", "IndexLookUp_14", "2.73 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 AND c != 'z'", "IndexLookUp_8", "2.70 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 AND b != 4", "IndexLookUp_7", "2.58 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 ORDER BY b LIMIT 2", "IndexLookUp_30", "2.52 KB"),
        ("SELECT * FROM t USE INDEX(b) WHERE b > 1 LIMIT 2", "IndexLookUp_14", "2.42 KB"),
        ("SELECT * FROM u USE INDEX(b) WHERE b > 1 ORDER BY b", "IndexLookUp_14", "3.14 KB"),
        ("SELECT * FROM ch USE INDEX(b) WHERE b > 1", "IndexLookUp_7", "3.19 KB"),
        ("SELECT * FROM ch USE INDEX(b) WHERE b > 1 ORDER BY b", "IndexLookUp_14", "3.54 KB"),
        ("SELECT * FROM ci USE INDEX(c) WHERE c > 1", "IndexLookUp_7", "3.46 KB"),
        ("SELECT * FROM ci USE INDEX(c) WHERE c > 1 ORDER BY c", "IndexLookUp_14", "3.85 KB"),
    ] {
        let rows = row_text(fresh(sql).run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: no {operator} in {rows:?}"));
        assert_eq!(row[7], memory, "{sql}: {rows:?}");
    }
    let mut session = fresh("FROM t ");
    // As in the Go run: the statements share this session, whose allocator
    // would hand a lookup a larger chunk of an earlier statement.
    session.run("SET tidb_enable_reuse_chunk = OFF").unwrap();
    session.run("SET GLOBAL tidb_mem_oom_action = 'CANCEL'").unwrap();
    for (quota, point_cancelled, range_cancelled) in
        [("2440", true, true), ("2500", false, true), ("2601", false, true), ("2602", false, false)]
    {
        session.run(&format!("SET tidb_mem_quota_query = {quota}")).unwrap();
        for (sql, cancelled) in [
            ("SELECT * FROM t WHERE b = 3", point_cancelled),
            ("SELECT * FROM t USE INDEX(b) WHERE b > 1", range_cancelled),
        ] {
            let result = session.run(sql);
            assert_eq!(
                result.as_ref().err().map(|error| error.clone().to_mysql_error().code),
                cancelled.then_some(8175),
                "quota {quota}: {sql}: {:?}",
                result.err()
            );
        }
    }
}

/// Go's `StreamAggExec` charges its child result and its functions'
/// partial results (`AllocPartialResult` plus each update's delta) to its
/// own tracker, so a root StreamAgg's EXPLAIN ANALYZE memory is Go's
/// (captured from a Go testkit run):
///
/// ```text
/// select /*+ stream_agg() */ count(b), sum(a) from t           StreamAgg_14 | 1.83 KB
/// select /*+ stream_agg() */ a, count(b) ... group by a        StreamAgg_9  | 1.02 KB
/// select /*+ stream_agg() */ group_concat(b) from t            StreamAgg_8  | 692 Bytes
/// select /*+ stream_agg() */ count(*) from t where a > 10      StreamAgg_15 | 388 Bytes
/// t2's group_concat by a (one short, three 600-byte values)     StreamAgg_9  | 6.29 KB
/// u's a, count(b) by a over 100 rows                           StreamAgg_9  | 2.04 KB
/// u2's group_concat(b), one group of 100 100-byte values       StreamAgg_9  | 30.5 KB
/// ```
#[test]
fn a_stream_aggregate_charges_its_partial_results_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT, b VARCHAR(20), KEY(a))",
        "INSERT INTO t VALUES (1,'x'),(2,'yy'),(2,'zzz'),(3,'w')",
        "CREATE TABLE t2 (a INT, b VARCHAR(1000), KEY(a))",
        "CREATE TABLE u (a INT, b INT, KEY(a))",
        "CREATE TABLE u2 (a INT, b VARCHAR(200), KEY(a))",
    ] {
        session.run(sql).unwrap();
    }
    let long = |c: char| c.to_string().repeat(600);
    session.run(&format!("INSERT INTO t2 VALUES (1,'x'),(2,'{}'),(2,'{}'),(2,'{}')", long('y'), long('z'), long('w'))).unwrap();
    let values: Vec<String> = (0..100).map(|i| format!("({i},{i})")).collect();
    session.run(&format!("INSERT INTO u VALUES {}", values.join(","))).unwrap();
    let values: Vec<String> = (0..100).map(|_| format!("(1,'{}')", "q".repeat(100))).collect();
    session.run(&format!("INSERT INTO u2 VALUES {}", values.join(","))).unwrap();
    for (sql, operator, memory) in [
        ("SELECT /*+ stream_agg() */ count(b), sum(a) FROM t", "StreamAgg_14", "1.83 KB"),
        ("SELECT /*+ stream_agg() */ a, count(b) FROM t USE INDEX(a) GROUP BY a", "StreamAgg_9", "1.02 KB"),
        ("SELECT /*+ stream_agg() */ group_concat(b) FROM t", "StreamAgg_8", "692 Bytes"),
        ("SELECT /*+ stream_agg() */ count(*) FROM t WHERE a > 10", "StreamAgg_15", "388 Bytes"),
        // A later group's growth peaks above the reset baseline.
        ("SELECT /*+ stream_agg() */ a, group_concat(b) FROM t2 USE INDEX(a) GROUP BY a", "StreamAgg_9", "6.29 KB"),
        // A 100-row child chunk grows past its first fetch.
        ("SELECT /*+ stream_agg() */ a, count(b) FROM u USE INDEX(a) GROUP BY a", "StreamAgg_9", "2.04 KB"),
        // One group over a 100-row child chunk: the chunk's growth is held
        // while the group's flushed deltas peak.
        ("SELECT /*+ stream_agg() */ a, group_concat(b) FROM u2 USE INDEX(a) GROUP BY a", "StreamAgg_9", "30.5 KB"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: no {operator} in {rows:?}"));
        assert_eq!(row[7], memory, "{sql}: {rows:?}");
    }
}

/// Go's `HashAggExec` charges its maps, its workers' chunks and the
/// functions' partial results to its own tracker (captured from a Go
/// testkit run). In parallel each of the five partial workers holds a
/// mapper per final worker and two empty chunks, so even a global
/// aggregate over no rows holds 12.5 KB; serially (both concurrencies 1)
/// only the map, the child chunk and the results; an aggregate-local ORDER
/// BY always runs serially.
///
/// With input, the fetcher's empty chunks grow as the reader decodes into
/// them: 12.6 KB for `sum(a)`, 13.5 KB for `b, count(a) ... group by b`.
#[test]
fn a_hash_aggregate_charges_its_workers_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT, b VARCHAR(20), KEY(a))",
        "INSERT INTO t VALUES (1,'x'),(2,'yy'),(2,'zzz'),(3,'w')",
    ] {
        session.run(sql).unwrap();
    }
    // The GROUP BY's peak has two interleavings, in Go as here: the partial
    // worker releases its input chunk after handing its groups over, and a
    // final worker that charges a group first peaks one group higher (1 run
    // in 384 at 48 concurrent copies).
    let parallel = [
        ("SELECT /*+ hash_agg() */ sum(a) FROM t", "12.6 KB"),
        ("SELECT /*+ hash_agg() */ b, count(a) FROM t GROUP BY b", "13.5 KB|13.7 KB"),
        ("SELECT /*+ hash_agg() */ group_concat(b ORDER BY a) FROM t", "2.27 KB"),
        ("SELECT /*+ hash_agg() */ sum(a) FROM t WHERE a > 10", "12.5 KB"),
    ];
    let serial = [
        ("SELECT /*+ hash_agg() */ sum(a) FROM t", "2.06 KB"),
        ("SELECT /*+ hash_agg() */ b, count(a) FROM t GROUP BY b", "1.75 KB"),
        ("SELECT /*+ hash_agg() */ count(distinct b) FROM t", "1.52 KB"),
        ("SELECT /*+ hash_agg() */ group_concat(b ORDER BY a) FROM t", "2.27 KB"),
        ("SELECT /*+ hash_agg() */ sum(a) FROM t WHERE a > 10", "2.06 KB"),
    ];
    let memory = |session: &mut Session, sql: &str| -> String {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()).starts_with("HashAgg") && row[3] == "root")
            .unwrap_or_else(|| panic!("{sql}: no root HashAgg in {rows:?}"));
        row[7].clone()
    };
    for (sql, expected) in parallel {
        let actual = memory(&mut session, sql);
        assert!(expected.split('|').any(|peak| peak == actual), "parallel {sql}: {actual} not {expected}");
    }
    session.run("SET tidb_hashagg_partial_concurrency = 1, tidb_hashagg_final_concurrency = 1").unwrap();
    for (sql, expected) in serial {
        assert_eq!(memory(&mut session, sql), expected, "serial {sql}");
    }
}

/// Go's parallel HashAgg spills its partial workers' maps to 256 disk
/// partitions once the statement's quota trips its `ParallelAggSpillDiskAction`,
/// and its final workers restore and merge them partition by partition
/// (`parallelHashAggSpillHelper`). Over 3000 groups under a 400000-byte
/// quota Go (captured from a testkit run) cancels the statement (8175) when
/// `tidb_mem_oom_action` is CANCEL -- the one 3000-row input chunk outgrows
/// the quota before the fetcher can spill -- and with LOG spills (disk
/// 378.0 KB) and answers every group.
#[test]
fn a_parallel_hash_aggregate_spills_and_restores_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE s (a INT, b VARCHAR(100))").unwrap();
    let values: Vec<String> = (0..3000).map(|i| format!("({i},'{}')", "v".repeat(50))).collect();
    session.run(&format!("INSERT INTO s VALUES {}", values.join(","))).unwrap();
    session.run("SET tidb_mem_quota_query = 400000").unwrap();
    // Go's test store bootstraps LOG (`intest`); the CANCEL leg sets it.
    session.run("SET GLOBAL tidb_mem_oom_action = 'CANCEL'").unwrap();
    let query = "SELECT /*+ hash_agg() */ a, count(b), max(b) FROM s GROUP BY a";
    let error = session.run(query).expect_err("CANCEL cancels the statement");
    assert!(format!("{error:?}").contains("8175"), "{error:?}");

    session.run("SET GLOBAL tidb_mem_oom_action = 'LOG'").unwrap();
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
    let agg = rows
        .iter()
        .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()).starts_with("HashAgg") && row[3] == "root")
        .unwrap_or_else(|| panic!("no root HashAgg in {rows:?}"));
    assert_eq!(agg[2], "3000", "{agg:?}");
    assert_ne!(agg[8], "N/A", "the aggregation spills: {agg:?}");
    let result = row_text(session.run(
        "SELECT /*+ hash_agg() */ count(*), sum(c), max(m) FROM (SELECT a, count(b) c, max(b) m FROM s GROUP BY a) x",
    ));
    assert_eq!(result, vec![vec!["3000".to_owned(), "3000".to_owned(), "v".repeat(50)]]);
    session.run("SET GLOBAL tidb_mem_oom_action = 'CANCEL'").unwrap();
}

/// Go `executorBuilder.getSnapshotTS`: building a statement's readers
/// activates its transaction, so `setLastTxnInfoBeforeTxnEnd` reports it --
/// an autocommit point get's at `forcePrepareConstStartTS(math.MaxUint64)`,
/// a plain EXPLAIN's at a fetched timestamp, since `buildExplain` builds the
/// target's executors; `DESC t` builds no reader and leaves the last one.
/// Go testkit, `SELECT @@tidb_last_txn_info` after each statement.
#[test]
fn building_a_reader_activates_the_statement_transaction() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, KEY(b))",
        "INSERT INTO t VALUES (1,1),(3,3)",
    ] {
        session.run(sql).unwrap();
    }
    let start_ts = |session: &mut Session, sql: &str| -> String {
        row_text(session.run(sql));
        row_text(session.run("SELECT json_extract(@@tidb_last_txn_info, '$.start_ts')"))[0][0].clone()
    };
    assert_eq!(start_ts(&mut session, "SELECT * FROM t WHERE a = 3"), "18446744073709551615");
    assert_eq!(start_ts(&mut session, "SELECT * FROM t WHERE a = 7"), "18446744073709551615");
    let mut previous = start_ts(&mut session, "SELECT * FROM t WHERE a IN (1,3)");
    for sql in [
        "EXPLAIN SELECT * FROM t",
        "EXPLAIN SELECT * FROM t WHERE a = 3",
        "EXPLAIN SELECT * FROM t WHERE b = 3",
    ] {
        let ts = start_ts(&mut session, sql);
        assert_ne!(ts, "18446744073709551615", "{sql}");
        assert!(ts.parse::<u64>().unwrap() > previous.parse::<u64>().unwrap(), "{sql}: {ts} after {previous}");
        previous = ts;
    }
    assert_eq!(start_ts(&mut session, "DESC t"), previous);
}

/// Go `aggregation.CheckAggPushDown` admits `BIT_OR` (and `BIT_AND`,
/// `BIT_XOR`, `FIRSTROW`) for TiKV, so the planner's cop `HashAgg` runs in the
/// coprocessor (`tikv_task`), where Go's unistore `aggExec` computes it.
/// gorun: `HashAgg_5 cop[tikv] group by:test.t.b, funcs:bit_or(test.t.a)`,
/// answering `3|1` and `2|2`.
#[test]
fn a_bit_aggregate_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1,1),(2,2),(3,1)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT bit_or(a), b FROM t GROUP BY b ORDER BY b")),
        vec![vec!["3".to_owned(), "1".to_owned()], vec!["2".to_owned(), "2".to_owned()]]
    );
    let explained = row_text(session.run("EXPLAIN ANALYZE SELECT bit_or(a), b FROM t GROUP BY b"));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// ADMIN CHECK's checksum `bit_xor(crc32(md5(concat_ws(...))))` lowers to
/// TiKV (Go's MD5, CRC32 and CONCAT_WS pushdown signatures), and a covering
/// index carries the integer handle (Go `PhysicalIndexScan.initSchema`), so
/// the index side aggregates every index entry in the coprocessor: gorun
/// answers `1621514176|3` and `6|3` through an IndexReader over a cop HashAgg.
#[test]
fn a_checksum_over_the_handle_runs_in_the_index_coprocessor_as_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b VARCHAR(10), INDEX idx_b(b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'aa'),(2,'bb'),(3,'cc')")
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT /*+ AGG_TO_COP() */ bit_xor(crc32(md5(concat_ws(0x2, a, b)))), count(*) \
             FROM t USE INDEX(idx_b)",
            ["1621514176", "3"],
        ),
        ("SELECT sum(a), count(*) FROM t USE INDEX(idx_b)", ["6", "3"]),
    ] {
        assert_eq!(row_text(session.run(sql)), [expected], "{sql}");
        let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let cop_agg = explained
            .iter()
            .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
            .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
        assert!(cop_agg[5].starts_with("tikv_task:{"), "{sql}: {cop_agg:?}");
        assert!(
            explained.iter().any(|row| row[0].contains("IndexFullScan_")),
            "{sql}: {explained:?}"
        );
    }
}

/// Go's `buildHashAggFromChildExec` builds an aggregate of any mode and
/// gives it a default row only when it is final (`IsFinalAgg`): a static
/// partition union's middle (Partial2) aggregate over an empty partition
/// answers no row, so gorun's PartitionUnion reads 2 rows, its p2 HashAgg 0,
/// and the statement answers `3|6`.
#[test]
fn a_partial_aggregate_over_an_empty_partition_answers_no_row_as_go() {
    let mut session = Session::new();
    session.run("set @@tidb_partition_prune_mode = 'static'").unwrap();
    session
        .run(
            "create table tp (a int, b int) partition by range (a) (partition p0 values less \
             than (10), partition p1 values less than (20), partition p2 values less than (30))",
        )
        .unwrap();
    session.run("insert into tp values (1, 1), (2, 2), (11, 3)").unwrap();
    assert_eq!(row_text(session.run("select count(*), sum(b) from tp")), [["3", "6"]]);
    let explained = row_text(session.run("explain analyze select count(*), sum(b) from tp"));
    let union = explained
        .iter()
        .find(|row| row[0].contains("PartitionUnion_"))
        .unwrap_or_else(|| panic!("no PartitionUnion in {explained:?}"));
    assert_eq!(union[2], "2", "{explained:?}");
    let empty_root_aggs = explained
        .iter()
        .filter(|row| row[0].contains("HashAgg_") && row[3] == "root" && row[2] == "0")
        .count();
    assert_eq!(empty_root_aggs, 1, "{explained:?}");
}

/// Go's CONCAT pushes down (`scalarExprSupportedByTiKV`, `Concat`), so a
/// group key over it is computed in the coprocessor: gorun pushes `group
/// by:concat(test.gt.dept, "_s")` to TiKV and answers `a_s|2`, `b_s|1`.
#[test]
fn a_concat_group_key_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table gt (dept varchar(10), v int)").unwrap();
    session.run("insert into gt values ('a',1),('a',2),('b',3)").unwrap();
    let sql = "SELECT concat(dept, '_s') AS x, count(*) FROM gt GROUP BY x";
    assert_eq!(
        row_text(session.run(&format!("{sql} ORDER BY x"))),
        [["a_s", "2"], ["b_s", "1"]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's JSON_EXTRACT pushes down (`scalarExprSupportedByTiKV`,
/// `JsonExtractSig`), so `sum(json_extract(...))` runs in the coprocessor --
/// Go's TiDB-tier `sum4Float` could not read its JSON argument: gorun pushes
/// `funcs:sum(json_extract(test.bs.summary, "$.row_count"))` and answers 7.
#[test]
fn a_sum_over_json_extract_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table bs (summary json)").unwrap();
    session
        .run(r#"insert into bs values ('{"row_count": 3}'), ('{"row_count": 4}')"#)
        .unwrap();
    let sql = "select sum(json_extract(summary, '$.row_count')) from bs";
    assert_eq!(row_text(session.run(sql)), [["7"]]);
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's math builtins push down (`scalarExprSupportedByTiKV`) with the
/// signature their function class picks: `sqrtFunctionClass` &c over an
/// `ETReal` argument, `ast.Ln` as `Log1Arg`, `signFunctionClass`'s `ETInt`
/// result, and CEIL/FLOOR by `getEvalTp4FloorAndCeil` (a narrow DECIMAL
/// answers `*DecToInt`, a wide one `*DecToDec`). gorun pushes every one into
/// the coprocessor's HashAgg and answers these sums.
#[test]
fn math_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session
        .run("create table m (a int, d decimal(10,2), r double, w decimal(30,2))")
        .unwrap();
    session
        .run("insert into m values (4, 2.50, 2.25, 123456789012345678901.50), (9, -1.50, 0.5, -2.50)")
        .unwrap();
    let sql = "select sum(sqrt(a)), sum(ceil(d)), sum(floor(r)), sum(sign(d)), sum(log(a)), \
               sum(ln(r)), sum(log2(a)), sum(log10(a)), sum(exp(r)), sum(degrees(r)), \
               sum(radians(a)), sum(log(2, a)), sum(ceil(w)), sum(floor(w)) from m";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "5",
            "2",
            "2",
            "0",
            "3.58351893845611",
            "0.11778303565638348",
            "5.169925001442312",
            "1.5563025007672873",
            "11.136457107058654",
            "157.5633936609764",
            "0.22689280275926282",
            "5.169925001442312",
            "123456789012345678900",
            "123456789012345678898",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
    // A pushed group key carries its signature's result type.
    for (sql, expected) in [
        ("select ceil(d), count(*) from m group by ceil(d) order by 1", [["-1", "1"], ["3", "1"]]),
        (
            "select floor(w), count(*) from m group by floor(w) order by 1",
            [["-3", "1"], ["123456789012345678901", "1"]],
        ),
    ] {
        assert_eq!(row_text(session.run(sql)), expected, "{sql}");
    }
}

/// Go's operators push down (`scalarExprSupportedByTiKV`): the bit and shift
/// operators' `ETInt` signatures, `bitneg`, `xor` over `IsTrue`-wrapped
/// arguments, `unaryminus` by its result type, and `<=>` in every comparison
/// family. gorun pushes all of them into the coprocessor's HashAgg and answers
/// these sums.
#[test]
fn operators_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session
        .run("create table o (a int, b int, d decimal(10,2), r double, s varchar(10), t datetime)")
        .unwrap();
    session
        .run(
            "insert into o values (6, 3, 2.5, 0.5, 'x', '2020-01-01'), \
             (5, null, -1.5, null, null, null), (0, 0, null, 2, 'y', '2021-01-01')",
        )
        .unwrap();
    let sql = "select sum(a & b), sum(a | b), sum(a ^ b), sum(a << 2), sum(a >> 1), sum(~a), \
               sum(-a), sum(-d), sum(-r), sum(a xor b), sum(a <=> b), sum(s <=> 'x'), \
               sum(d <=> 2.5), sum(r <=> 0.5), sum(t <=> '2020-01-01') from o";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "2",
            "7",
            "5",
            "44",
            "5",
            "55340232221128654834",
            "-11",
            "-1.00",
            "-2.5",
            "0",
            "1",
            "1",
            "1",
            "1",
            "1",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's string builtins push down (`scalarExprSupportedByTiKV`) with their
/// function classes' signatures -- the byte or UTF-8 REVERSE/RIGHT by the
/// argument's binary-ness, FIELD by its arguments' common type, HEX by its
/// argument's type -- and the coprocessor evaluates each with TiDB's own
/// builtin. gorun pushes all of them into the coprocessor's HashAgg and
/// answers these values.
#[test]
fn string_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table st (s varchar(10), p varchar(10), n int)").unwrap();
    session
        .run("insert into st values ('abc', '  x  ', 2), ('b', ' y', 1), (null, 'z ', null)")
        .unwrap();
    let sql = "select sum(ascii(s)), sum(bit_length(s)), sum(strcmp(s, 'b')), \
               sum(length(reverse(s))), max(reverse(s)), max(right(s, 2)), \
               max(replace(s, 'a', 'zz')), max(ltrim(p)), max(rtrim(p)), sum(length(space(n))), \
               max(elt(n, s, 'q', 'r')), sum(field(s, 'abc', 'b')), sum(field(n, 1, 2)), \
               sum(field(n, 1.5, 2)), max(hex(s)), max(hex(n)) from st";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "195", "32", "-1", "4", "cba", "bc", "zzbc", "z ", "z", "3", "q", "3", "3", "2", "62", "2",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's date builtins push down (`scalarExprSupportedByTiKV`) with their
/// function classes' signatures and the coprocessor evaluates each with
/// TiDB's own builtin; gorun pushes all of them into the coprocessor's
/// HashAgg and answers these values (MAKETIME clamps to `838:59:59`).
#[test]
fn date_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table dt (t datetime, n int, d time)").unwrap();
    session
        .run(
            "insert into dt values ('2020-03-15 10:00:00', 738000, '01:02:03'), \
             ('2021-12-31 00:00:00', 2, '-00:00:10'), (null, null, null)",
        )
        .unwrap();
    let sql = "select sum(dayofmonth(t)), sum(dayofweek(t)), sum(dayofyear(t)), \
               sum(weekofyear(t)), sum(year(t)), max(monthname(t)), max(from_days(n)), \
               max(makedate(2020, n)), max(maketime(n, 30, 1.5)), sum(time_to_sec(d)) from dt";
    assert_eq!(
        row_text(session.run(sql)),
        [["46", "7", "440", "63", "4041", "March", "2020-07-29", "4040-07-28", "838:59:59.0", "3713"]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's JSON builtins push down (`scalarExprSupportedByTiKV`) with their
/// function classes' signatures (JSON_VALID's by its argument's type) and the
/// coprocessor evaluates each with TiDB's own builtin; gorun pushes all of
/// them into the coprocessor's HashAgg and answers these values.
#[test]
fn json_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table js (j json, s varchar(20), n int)").unwrap();
    session
        .run(r#"insert into js values ('{"a": 1}', '"x"', 1), ('[1, 2]', 'bad', null)"#)
        .unwrap();
    let sql = "select max(json_type(j)), max(json_unquote(s)), sum(json_length(j)), \
               sum(json_length(j, '$.a')), max(json_object('k', j)), max(json_array(j, 1)), \
               max(json_merge(j, '[9]')), max(json_set(j, '$.b', 2)), max(json_insert(j, '$.c', 3)), \
               max(json_remove(j, '$.a')), sum(json_contains(j, '1', '$.a')), sum(json_valid(s)), \
               sum(json_valid(j)), sum(json_valid(n)) from js";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "OBJECT",
            "x",
            "3",
            "1",
            r#"{"k": [1, 2]}"#,
            "[[1, 2], 1]",
            r#"[{"a": 1}, 9]"#,
            "[1, 2]",
            "[1, 2]",
            "[1, 2]",
            "1",
            "1",
            "2",
            "0",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's SHA1, SHA2, UNCOMPRESSED_LENGTH and LIKE (with its escape) push down
/// (`scalarExprSupportedByTiKV`); gorun pushes them into the coprocessor's
/// HashAgg and answers these values.
#[test]
fn hash_and_like_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table sh (s varchar(20))").unwrap();
    session.run("insert into sh values ('abc'), ('a%x'), (null)").unwrap();
    let sql = "select max(sha1(s)), max(sha2(s, 256)), sum(uncompressed_length(s)), \
               sum(s like 'a%'), sum(s like 'a|%' escape '|') from sh";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "ea9fb0f318d16364ccb02915c6903ea6772c4ae7",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "0",
            "2",
            "0",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go's vector functions, UUID / UUID_VERSION / UUID_TIMESTAMP, SYSDATE and
/// RAND over a non-constant seed (`RandWithSeedFirstGen`, the one RAND
/// signature Go pushes) reach the coprocessor; gorun pushes them all into the
/// coprocessor's HashAgg and answers these values.
#[test]
fn vector_uuid_and_seeded_builtins_run_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table vt (v vector(3), u varchar(40), n int)").unwrap();
    session
        .run(
            "insert into vt values ('[1,2,3]', '6ccd780c-baba-1026-9564-5b8c656024db', 1), \
             ('[0,0,1]', null, 2)",
        )
        .unwrap();
    let sql = "select sum(vec_dims(v)), sum(vec_l2_norm(v)), max(vec_as_text(v)), \
               sum(vec_l1_distance(v, '[1,1,1]')), sum(vec_l2_distance(v, '[1,1,1]')), \
               sum(vec_negative_inner_product(v, '[1,1,1]')), sum(vec_cosine_distance(v, '[1,1,1]')), \
               sum(uuid_version(u)), max(uuid_timestamp(u)), sum(rand(n) < 2), count(sysdate()), \
               sum(length(uuid())) from vt";
    assert_eq!(
        row_text(session.run(sql)),
        [[
            "6",
            "4.741657386773941",
            "[1,2,3]",
            "5",
            "3.6502815398728847",
            "-7",
            "0.49682963103782274",
            "1",
            "-11129156903.290674",
            "2",
            "2",
            "72",
        ]]
    );
    let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go `PhysicalTopN.ToPB` lowers any `ByItem`, so a TopN over an expression
/// runs in the coprocessor: a TableReader's, a covering IndexReader's and an
/// IndexLookUp's index side (`mod(test.t.b, 3), test.t.b`). gorun pushes all
/// three into cop[tikv] and answers `4, 3`, `40, 30` and `4, 5`; the lookup's
/// table side reads only the TopN's 2 handles (`TableRowIDScan` actRows 2).
#[test]
fn an_expression_topn_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("create table t (a int, b int, c int, index ib(b))").unwrap();
    session
        .run("insert into t values (1, 10, 5), (2, 30, 4), (3, 20, 3), (4, 40, 2)")
        .unwrap();
    for (sql, expected) in [
        ("select a from t order by a * -1 limit 2", [["4"], ["3"]]),
        ("select b from t use index(ib) where b > 0 order by b * -1 limit 2", [["40"], ["30"]]),
        ("select c from t use index(ib) where b > 0 order by b % 3, b limit 2", [["4"], ["5"]]),
    ] {
        assert_eq!(row_text(session.run(sql)), expected, "{sql}");
        let explained = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let cop_topn = explained
            .iter()
            .find(|row| row[3] == "cop[tikv]" && row[0].contains("TopN_"))
            .unwrap_or_else(|| panic!("{sql}: no cop TopN in {explained:?}"));
        match explained.iter().find(|row| row[0].contains("TableRowIDScan_")) {
            Some(table_side) => assert_eq!(table_side[2], "2", "{sql}: {explained:?}"),
            None => assert!(cop_topn[5].starts_with("tikv_task:{"), "{sql}: {cop_topn:?}"),
        }
    }
}

/// Go `Aggregation.GroupBy` carries any key the coprocessor evaluates: gorun
/// pushes `group by:plus(test.t.a, 1), funcs:count(1),
/// funcs:firstrow(test.t.a)` to TiKV and answers `2|2`, `3|1`, `4|1`.
#[test]
fn an_expression_group_key_runs_in_the_coprocessor_as_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1,1),(2,2),(3,1),(1,5)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a+1, count(*) FROM t GROUP BY a+1 ORDER BY 1")),
        vec![
            vec!["2".to_owned(), "2".to_owned()],
            vec!["3".to_owned(), "1".to_owned()],
            vec!["4".to_owned(), "1".to_owned()],
        ]
    );
    let explained = row_text(session.run("EXPLAIN ANALYZE SELECT a+1, count(*) FROM t GROUP BY a+1"));
    let cop_agg = explained
        .iter()
        .find(|row| row[3] == "cop[tikv]" && row[0].contains("HashAgg_"))
        .unwrap_or_else(|| panic!("no cop HashAgg in {explained:?}"));
    assert!(cop_agg[5].starts_with("tikv_task:{"), "{cop_agg:?}");
}

/// Go `buildInsert` plans an INSERT's target, source, VALUES lists and ON
/// DUPLICATE assignments in one `PlanBuilder`: EXPLAIN lists the scalar
/// subqueries each registered (source and values first, then the
/// assignments'), their column ids continuing from one counter over the
/// target's schema drawn once (`testdata/insert_explain_scalar_subqueries_go.txt`,
/// a Go testkit capture).
#[test]
fn explain_insert_lists_the_scalar_subqueries_of_its_one_build_like_go() {
    let capture = include_str!("../testdata/insert_explain_scalar_subqueries_go.txt");
    let mut session = Session::new();
    for sql in [
        "use test",
        "create table t (a int primary key, b int)",
        "create table s (x int, y int)",
        "insert into s values (1,10),(2,20)",
    ] {
        session.run(sql).unwrap();
    }
    let mut checked = 0;
    let mut lines = capture.lines().filter(|line| !line.starts_with('#'));
    while let Some(sql_line) = lines.next() {
        // EXPLAIN ANALYZE's rows are compared by id, actRows and operator
        // info: its times are the run's own.
        let (sql, analyze) = match sql_line.strip_prefix("ANALYZE: ") {
            Some(sql) => (sql, true),
            None => (sql_line.strip_prefix("SQL: ").expect("a statement line"), false),
        };
        let expected: Vec<String> = lines
            .by_ref()
            .take_while(|line| *line != "----")
            .map(str::to_owned)
            .collect();
        let actual: Vec<String> = row_text(session.run(sql))
            .into_iter()
            .map(|row| {
                if analyze {
                    format!("{}|{}|{}", row[0], row[2], row[6])
                } else {
                    row.join("|")
                }
            })
            .collect();
        assert_eq!(actual, expected, "{sql}");
        checked += 1;
    }
    assert_eq!(checked, 5);
}

/// Go `buildInsert` plans the VALUES lists and the ON DUPLICATE assignments
/// under a plain EXPLAIN too, so their errors surface without executing.
/// Go (`gorun`, mockstore): 1054 `nosuch` in 'field list', 1054 `nosuch2` in
/// 'field list', 1146 `test.nosuchtable`, and a plan for `b + 1`.
#[test]
fn explain_insert_plans_its_values_and_on_duplicate_like_go() {
    let mut session = Session::new();
    session.run("create table t(a int primary key, b int)").unwrap();
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    assert_eq!(
        error(&mut session, "explain insert into t values (1, nosuch)"),
        (1054, "Unknown column 'nosuch' in 'field list'".to_owned())
    );
    assert_eq!(
        error(&mut session, "explain insert into t values (1, 2) on duplicate key update b = nosuch2"),
        (1054, "Unknown column 'nosuch2' in 'field list'".to_owned())
    );
    assert_eq!(
        error(&mut session, "explain insert into t values (1, (select 1 from nosuchtable))"),
        (1146, "Table 'test.nosuchtable' doesn't exist".to_owned())
    );
    session.run("explain insert into t values (1, b + 1)").unwrap();
}

/// Go `GeneratePlanCacheStmtWithAST`'s `destBuilder.Build` runs `buildInsert`
/// at PREPARE: its VALUES lists and ON DUPLICATE assignments are planned, so
/// their errors refuse the PREPARE. Go (`gorun`): 1054 `nosuch`, 1054
/// `nosuch2`, 1146 `test.nosuchtable`; a valid INSERT prepares and executes
/// once.
#[test]
fn prepare_insert_plans_its_values_and_on_duplicate_like_go() {
    let mut session = Session::new();
    session.run("create table t(a int primary key, b int)").unwrap();
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    assert_eq!(
        error(&mut session, "prepare s1 from 'insert into t values (1, nosuch)'"),
        (1054, "Unknown column 'nosuch' in 'field list'".to_owned())
    );
    assert_eq!(
        error(&mut session, "prepare s2 from 'insert into t values (1, 2) on duplicate key update b = nosuch2'"),
        (1054, "Unknown column 'nosuch2' in 'field list'".to_owned())
    );
    assert_eq!(
        error(&mut session, "prepare s3 from 'insert into t values (?, (select 1 from nosuchtable))'"),
        (1146, "Table 'test.nosuchtable' doesn't exist".to_owned())
    );
    session.run("prepare s4 from 'insert into t values (1, 2)'").unwrap();
    session.run("execute s4").unwrap();
    assert_eq!(row_text(session.run("select * from t")), [["1", "2"]]);
}

/// `EXPLAIN ANALYZE`'s `actRows` come from the statement's
/// `RuntimeStatsColl` (Go `getRuntimeInfoStr`): a pushed operator's from the
/// coprocessor's execution summaries, so a limited scan reports the batch the
/// coprocessor read before its pushed `Limit` stopped it. `./gorun` over 5000
/// rows:
///
/// ```text
/// Limit_8                 4  root
/// └─TableReader_14        4  root
///   └─Limit_13            4  cop[tikv]
///     └─Selection_12     64  cop[tikv]
///       └─TableFullScan_11 64 cop[tikv]
/// ```
#[test]
fn a_limited_scan_reports_the_coprocessor_batch_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table d (v int)",
        "insert into d values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)",
        "create table t (a int, b int, c int)",
        "insert into t select x.v*1000+y.v*100+z.v*10+w.v+1, 0, 0 from d x, d y, d z, d w where x.v < 5",
    ] {
        session.run(sql).unwrap();
    }
    let rows = row_text(session.run("explain analyze select a from t where a > 0 limit 4"));
    let shape: Vec<(String, String)> = rows
        .iter()
        .map(|row| (row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()).to_owned(), row[2].clone()))
        .collect();
    let expected = [
        ("Limit_8", "4"),
        ("TableReader_14", "4"),
        ("Limit_13", "4"),
        ("Selection_12", "64"),
        ("TableFullScan_11", "64"),
    ]
    .map(|(op, rows)| (op.to_owned(), rows.to_owned()));
    assert_eq!(shape, expected);
}

/// A point read's execution info is its plan's `RootRuntimeStats` in Go's
/// registration order: the basic stats, the RU `executeAnalyzeExec`
/// registers once the read drained, then the snapshot stats the reader
/// registers from its `Close`. `./gorun`:
///
/// ```text
/// Point_Get_1        time:9µs, open:625ns, close:1.08µs, loops:2, RU:0.00, Get:{num_rpc:1, total_time:1.83µs}
/// Batch_Point_Get_1  time:20.3µs, open:1.83µs, close:1µs, loops:2, RU:0.00, BatchGet:{num_rpc:1, total_time:3.83µs}
/// ```
#[test]
fn a_point_read_reports_its_ru_then_its_snapshot_like_go() {
    let mut session = Session::new();
    session
        .run("create table t (a int primary key, b int)")
        .unwrap();
    session.run("insert into t values (1,1),(2,2)").unwrap();
    for (sql, operator, rpc) in [
        ("explain analyze select * from t where a = 1", "Point_Get_1", "Get"),
        ("explain analyze select * from t where a in (1,2)", "Batch_Point_Get_1", "BatchGet"),
    ] {
        let rows = row_text(session.run(sql));
        assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
        assert_eq!(rows[0][0], operator);
        let info = mask_durations(&rows[0][5]);
        let (basic, rest) = info.split_once(", RU:").unwrap_or_else(|| panic!("{sql}: {info}"));
        assert_eq!(basic, "time:D, open:D, close:D, loops:2", "{sql}");
        let (_, snapshot) = rest.split_once(", ").unwrap_or_else(|| panic!("{sql}: {info}"));
        assert_eq!(snapshot, format!("{rpc}:{{num_rpc:1, total_time:D}}"), "{sql}");
    }
}

/// Go `getRuntimeInfoStr` under a `RuntimeStatsColl`: an operator the
/// statement never ran (an index join's probe side when the build side is
/// empty) shows "0" rows and no execution info, in the table and in
/// `tidb_json` (where the empty info is omitted). Go tidb-server capture.
#[test]
fn an_operator_that_never_ran_shows_gos_runtime_defaults() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE e1 (a INT, b INT)",
        "CREATE TABLE e2 (a INT PRIMARY KEY, b INT, KEY (b))",
    ] {
        session.run(sql).unwrap();
    }
    let query = "SELECT /*+ INL_JOIN(e2) */ * FROM e1 JOIN e2 ON e1.b = e2.b";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
    let never_ran: Vec<_> = rows
        .iter()
        .filter(|row| {
            row[0].contains("IndexReader_28")
                || row[0].contains("Selection_27")
                || row[0].contains("IndexRangeScan_26")
        })
        .map(|row| (row[2].as_str(), row[3].as_str(), row[5].as_str()))
        .collect();
    assert_eq!(
        never_ran,
        [("0", "root", ""), ("0", "cop[tikv]", ""), ("0", "cop[tikv]", "")],
        "{rows:?}"
    );
    let json = row_text(session.run(&format!("EXPLAIN ANALYZE FORMAT = 'tidb_json' {query}")));
    let plan: serde_json::Value = serde_json::from_str(&json[0][0]).unwrap();
    let probe = &plan[0]["subOperators"][1]["subOperators"][0];
    assert_eq!(probe["id"], "Selection_27", "{plan}");
    for operator in [probe, &probe["subOperators"][0]] {
        assert_eq!(operator["actRows"], "0", "{plan}");
        assert!(operator.get("executeInfo").is_none(), "{plan}");
    }
}

/// Go `selectResult.closeImpl` registers a reader's runtime stats only when
/// the reader closes, after `ExplainExec` registered the statement's RU, so
/// a root reader's execution info carries `RU:` before its `cop_task` (Go
/// tidb-server capture), for a table and a covering index read alike.
#[test]
fn a_root_reader_reports_ru_before_its_cop_task_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE r (a INT PRIMARY KEY, b INT, KEY (b))",
        "INSERT INTO r VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE h (a INT, c INT)",
        "INSERT INTO h VALUES (1, 1), (2, 2)",
    ] {
        session.run(sql).unwrap();
    }
    for query in [
        "SELECT * FROM h",
        "SELECT * FROM r",
        "SELECT b FROM r WHERE b > 1",
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
        let reader = rows
            .iter()
            .find(|row| row[0].contains("Reader"))
            .unwrap_or_else(|| panic!("{query}: {rows:?}"));
        let info = &reader[5];
        let (ru, cop) = (info.find("RU:"), info.find("cop_task"));
        assert!(ru.is_some() && cop.is_some() && ru < cop, "{query}: {info}");
    }
}

/// Go `buildTableReaderForIndexJoin` -> `buildTableReaderBase`: an index
/// join's inner table reader is built per task with no memory tracker and
/// never opened, so EXPLAIN ANALYZE shows its memory as `N/A` (Go tidb-server
/// capture), while the build side's reader charges its own.
#[test]
fn an_index_join_table_probe_has_no_memory_tracker_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE o (a INT, b INT)",
        "CREATE TABLE i (a INT PRIMARY KEY, b INT)",
        "INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)",
        "INSERT INTO i VALUES (1, 1), (2, 2), (3, 3)",
    ] {
        session.run(sql).unwrap();
    }
    let rows = row_text(session.run(
        "EXPLAIN ANALYZE SELECT /*+ INL_JOIN(i) */ COUNT(*) FROM o JOIN i ON o.a = i.a",
    ));
    let memory = |label: &str| {
        rows.iter()
            .find(|row| row[0].contains(label))
            .unwrap_or_else(|| panic!("{label}: {rows:?}"))[7]
            .clone()
    };
    assert_eq!(memory("(Probe)"), "N/A", "{rows:?}");
    assert_ne!(memory("(Build)"), "N/A", "{rows:?}");
}

/// Go `buildNoRangeIndexReader`: a covering IndexReader's DAG `OutputOffsets`
/// are its `OutputColumns`, so a response carries only the columns the
/// reader returns, and the reader's peak memory is that response's size. Go
/// capture (`gorun`, three runs) over 100 rows, one page under the 128-row
/// minimum paging size: the plain reader peaks at 1.05 KB and an index join's
/// probe reader at 1.07 KB. (Over two pages the peak depends on whether the
/// coprocessor worker queues page 2 before the consumer releases page 1, in
/// Go as here, so it is not a fixed number.)
#[test]
fn a_covering_index_reader_returns_only_its_output_columns_like_go() {
    let mut session = Session::new();
    let values = |rows: std::ops::RangeInclusive<i32>| {
        rows.map(|x| format!("({x}, {x})")).collect::<Vec<_>>().join(", ")
    };
    for sql in [
        "CREATE TABLE o (a INT, b INT)".to_owned(),
        "CREATE TABLE i (a INT PRIMARY KEY, b INT, KEY (b))".to_owned(),
        format!("INSERT INTO o VALUES {}", values(1..=100)),
        format!("INSERT INTO i VALUES {}", values(1..=100)),
    ] {
        session.run(&sql).unwrap();
    }
    let mut reader_memory = |sql: &str, label: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        rows.iter()
            .find(|row| row[0].contains(label))
            .unwrap_or_else(|| panic!("{label}: {rows:?}"))[7]
            .clone()
    };
    assert_eq!(reader_memory("SELECT b FROM i WHERE b > 0", "IndexReader"), "1.05 KB");
    assert_eq!(
        reader_memory(
            "SELECT /*+ INL_JOIN(i) */ COUNT(*) FROM o JOIN i ON o.b = i.b",
            "IndexReader",
        ),
        "1.07 KB"
    );
}

/// Go `buildUpdate` / `buildDelete` then `DoOptimize`: a write's read numbers
/// its plans as the same read planned for a SELECT does, with no IDs between
/// the write's root and the read's optimization. Go tidb-server capture over
/// two empty tables, in autocommit and in a pessimistic transaction (whose
/// single-table read takes a `SelectLock`).
#[test]
fn a_write_with_a_joined_read_numbers_its_plans_like_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session.run("CREATE TABLE do2 (a INT, b INT)").unwrap();
    session.run("CREATE TABLE dt (a INT, b INT, KEY (b))").unwrap();
    let ids = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("EXPLAIN {sql}")))
            .into_iter()
            .map(|row| row[0].trim_start_matches(['└', '─', '├', '│', ' ']).to_owned())
            .collect::<Vec<_>>()
            .join(" ")
    };
    let cases = [
        (
            "DELETE dt FROM dt JOIN do2 ON do2.b = dt.b",
            "Delete_5 HashJoin_11 IndexReader_25(Build) IndexFullScan_24 TableReader_31(Probe) Selection_30 TableFullScan_29",
            "Delete_5 HashJoin_11 IndexReader_25(Build) IndexFullScan_24 TableReader_31(Probe) Selection_30 TableFullScan_29",
        ),
        (
            "UPDATE dt JOIN do2 ON do2.b = dt.b SET dt.a = 1",
            "Update_6 HashJoin_10 TableReader_36(Build) Selection_35 TableFullScan_34 TableReader_26(Probe) Selection_25 TableFullScan_24",
            "Update_6 HashJoin_10 TableReader_36(Build) Selection_35 TableFullScan_34 TableReader_26(Probe) Selection_25 TableFullScan_24",
        ),
        (
            "DELETE /*+ INL_JOIN(dt) */ dt FROM dt JOIN do2 ON do2.b = dt.b",
            "Delete_5 IndexJoin_19 TableReader_31(Build) Selection_30 TableFullScan_29 IndexReader_28(Probe) Selection_27 IndexRangeScan_26",
            "Delete_5 IndexJoin_19 TableReader_31(Build) Selection_30 TableFullScan_29 IndexReader_28(Probe) Selection_27 IndexRangeScan_26",
        ),
        (
            "UPDATE dt SET a = 1 WHERE b IN (SELECT b FROM do2)",
            "Update_8 HashJoin_14 HashAgg_49(Build) TableReader_50 HashAgg_44 Selection_48 TableFullScan_47 TableReader_30(Probe) Selection_29 TableFullScan_28",
            "Update_9 SelectLock_14 HashJoin_16 HashAgg_51(Build) TableReader_52 HashAgg_46 Selection_50 TableFullScan_49 TableReader_32(Probe) Selection_31 TableFullScan_30",
        ),
        (
            "DELETE FROM dt WHERE b IN (SELECT b FROM do2)",
            "Delete_7 HashJoin_14 HashAgg_44(Build) TableReader_45 HashAgg_39 Selection_43 TableFullScan_42 IndexReader_29(Probe) IndexFullScan_28",
            "Delete_8 SelectLock_14 HashJoin_16 HashAgg_46(Build) TableReader_47 HashAgg_41 Selection_45 TableFullScan_44 IndexReader_31(Probe) IndexFullScan_30",
        ),
        (
            "UPDATE dt SET a = 1 WHERE EXISTS (SELECT 1 FROM do2 WHERE do2.a = dt.a)",
            "Update_8 HashJoin_10 TableReader_23(Build) Selection_22 TableFullScan_21 TableReader_20(Probe) Selection_19 TableFullScan_18",
            "Update_9 SelectLock_11 HashJoin_12 TableReader_25(Build) Selection_24 TableFullScan_23 TableReader_22(Probe) Selection_21 TableFullScan_20",
        ),
        (
            "DELETE FROM dt WHERE b IN (SELECT b FROM do2) ORDER BY a LIMIT 1",
            "Delete_9 TopN_18 HashJoin_24 HashAgg_59(Build) TableReader_60 HashAgg_54 Selection_58 TableFullScan_57 TableReader_40(Probe) Selection_39 TableFullScan_38",
            "Delete_10 SelectLock_17 TopN_20 HashJoin_26 HashAgg_61(Build) TableReader_62 HashAgg_56 Selection_60 TableFullScan_59 TableReader_42(Probe) Selection_41 TableFullScan_40",
        ),
    ];
    for (sql, autocommit, _) in &cases {
        assert_eq!(ids(&mut session, sql), *autocommit, "{sql}");
    }
    session.run("BEGIN PESSIMISTIC").unwrap();
    for (sql, _, in_txn) in &cases {
        assert_eq!(ids(&mut session, sql), *in_txn, "{sql}");
    }
    session.run("ROLLBACK").unwrap();
}

/// Go `FlattenPhysicalPlan` renders `SessionVars.MapScalarSubQ` after the
/// plan, for a write as for a query: EXPLAIN of an UPDATE or DELETE whose
/// read evaluated an uncorrelated scalar subquery appends its tree. Go
/// tidb-server capture over two empty tables.
#[test]
fn a_write_explains_its_scalar_subqueries_like_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session.run("CREATE TABLE do2 (a INT, b INT)").unwrap();
    session.run("CREATE TABLE dt (a INT, b INT, KEY (b))").unwrap();
    let ids = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("EXPLAIN {sql}")))
            .into_iter()
            .map(|row| row[0].trim_start_matches(['└', '─', '├', '│', ' ']).to_owned())
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert_eq!(
        ids(&mut session, "UPDATE dt SET a = (SELECT max(a) FROM do2)"),
        "Update_44 TableReader_47 TableFullScan_46 ScalarSubQuery_43 MaxOneRow_11 StreamAgg_17 TopN_33 TableReader_42 TopN_41 Selection_27 TableFullScan_26"
    );
    assert_eq!(
        ids(&mut session, "DELETE FROM dt WHERE a > (SELECT min(b) FROM do2)"),
        "Delete_44 TableDual_48 ScalarSubQuery_43 MaxOneRow_11 StreamAgg_17 TopN_33 TableReader_42 TopN_41 Selection_27 TableFullScan_26"
    );
    // Under ANALYZE the subquery's own row shows Go's runtime defaults:
    // "0" rows, no execution info, no trackers.
    for sql in [
        "SELECT * FROM dt WHERE a > (SELECT min(b) FROM do2)",
        "UPDATE dt SET a = (SELECT max(a) FROM do2)",
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let scalar = rows
            .iter()
            .find(|row| row[0].contains("ScalarSubQuery_43"))
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"));
        assert_eq!(
            (scalar[2].as_str(), scalar[5].as_str(), scalar[7].as_str(), scalar[8].as_str()),
            ("0", "", "N/A", "N/A"),
            "{sql}: {rows:?}"
        );
    }
}

/// Go `dagReq.OutputOffsets` are a covering IndexReader's `OutputColumns`
/// whatever its pushed plan: under a coprocessor Limit the request still
/// returns only them. Go tidb-server capture over 199 rows: counting a
/// limited subquery reads only the handle (`OutputColumns` `[a]`), so the
/// reader peaks at 1.06 KB.
#[test]
fn a_covering_index_reader_under_a_pushed_limit_returns_its_output_columns_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE i (a INT PRIMARY KEY, b INT, KEY (b))").unwrap();
    let values = (1..=199).map(|x| format!("({x}, {x})")).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO i VALUES {values}")).unwrap();
    let sql = "SELECT /*+ stream_agg() */ count(*) FROM (SELECT b FROM i LIMIT 100) t";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let reader = rows
        .iter()
        .find(|row| row[0].contains("IndexReader"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!((reader[2].as_str(), reader[7].as_str()), ("100", "1.06 KB"), "{rows:?}");
    assert_eq!(row_text(session.run(sql)), [["100"]]);
    assert_eq!(row_text(session.run("SELECT b FROM i ORDER BY b LIMIT 2")), [["1"], ["2"]]);
}


/// Go `PhysicalProjection.ToPB`: a Projection pushed over a covering index
/// scan runs in the coprocessor, so the response carries only its columns
/// and the operator reports its own `tikv_task`. Go tidb-server capture over
/// 199 rows (49 returned): the reader peaks at 641 Bytes.
#[test]
fn a_pushed_projection_runs_in_the_coprocessor_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE i (a INT PRIMARY KEY, b INT, KEY (b))").unwrap();
    let values = (1..=199).map(|x| format!("({x}, {})", 200 - x)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO i VALUES {values}")).unwrap();
    let sql = "SELECT a FROM i USE INDEX(b) WHERE b > 150";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |label: &str| {
        rows.iter()
            .find(|row| row[0].contains(label))
            .unwrap_or_else(|| panic!("{label}: {rows:?}"))
            .clone()
    };
    let projection = row("Projection_5");
    assert_eq!((projection[2].as_str(), projection[3].as_str()), ("49", "cop[tikv]"), "{rows:?}");
    assert!(projection[5].starts_with("tikv_task:"), "{rows:?}");
    assert_response_memory(&row("IndexReader_9")[7], "641 Bytes", &format!("{rows:?}"));
    let mut answer = row_text(session.run(sql));
    answer.sort();
    assert_eq!(answer.len(), 49);
    assert_eq!(answer[0], ["1"]);
}

/// Go's unordered `IndexLookUpExecutor` table worker forwards the rows its
/// `TableReaderExecutor` returns and never reads their handles back, so the
/// table request carries only the reader's columns. Go tidb-server capture
/// over 100 rows (99 returned): the lookup peaks at 6.83 KB.
#[test]
fn an_unordered_index_lookup_reads_only_its_columns_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY (b))").unwrap();
    let values = (1..=100).map(|x| format!("({x}, {x}, {x})")).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    let sql = "SELECT c FROM t USE INDEX(b) WHERE b > 1";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let lookup = rows
        .iter()
        .find(|row| row[0].contains("IndexLookUp"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!((lookup[2].as_str(), lookup[7].as_str()), ("99", "6.83 KB"), "{rows:?}");
    let mut answer = row_text(session.run(sql));
    answer.sort_by_key(|row| row[0].parse::<i64>().unwrap());
    assert_eq!(answer.len(), 99);
    assert_eq!((answer[0][0].as_str(), answer[98][0].as_str()), ("2", "100"));
}

/// Go `tableWorker.executeTask` over a table plan whose root is the pushed
/// partial aggregate: each task's `TableReaderExecutor` sends the aggregate
/// to the coprocessor over the task's handles and returns its partial rows,
/// so the aggregate and its scan report their own coprocessor work and the
/// task is charged its reader and the chunk it filled. Go tidb-server capture
/// over 100 rows (99 matched): the lookup peaks at 5.29 KB.
#[test]
fn an_index_lookup_pushes_its_table_side_partial_aggregate_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY (b))").unwrap();
    let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    let sql = "SELECT count(c) FROM t USE INDEX(b) WHERE b > 1";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |label: &str| {
        rows.iter()
            .find(|row| row[0].contains(label))
            .unwrap_or_else(|| panic!("{label}: {rows:?}"))
            .clone()
    };
    assert_response_memory(&row("IndexLookUp_14")[7], "5.29 KB", &format!("{rows:?}"));
    let aggregate = row("HashAgg_7");
    assert_eq!(aggregate[2], "1", "{rows:?}");
    assert!(aggregate[5].contains("cop_task: {num: 1"), "{rows:?}");
    let scan = row("TableRowIDScan_12");
    assert_eq!(scan[2], "99", "{rows:?}");
    assert!(scan[5].starts_with("tikv_task:"), "{rows:?}");
    assert_eq!(row_text(session.run(sql)), [["99"]]);
}

/// Go `PhysicalProjection.ToPB` over a pushed Selection: a covering reader
/// evaluates its Selection and then its Projection of columns in the
/// coprocessor, so the response carries only the projected columns. Go
/// tidb-server capture over 199 rows (28 returned): the reader peaks at
/// 469 Bytes and the Projection reports its own `tikv_task`.
#[test]
fn a_pushed_projection_over_a_pushed_selection_runs_in_the_coprocessor_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE i (a INT PRIMARY KEY, b INT, c INT, KEY (b), KEY bc (b, c))").unwrap();
    let values = (1..=199).map(|x| format!("({x}, {}, {})", 200 - x, x % 7)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO i VALUES {values}")).unwrap();
    let sql = "SELECT a FROM i USE INDEX(bc) WHERE b > 150 AND c > 2";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |label: &str| {
        rows.iter()
            .find(|row| row[0].contains(label))
            .unwrap_or_else(|| panic!("{label}: {rows:?}"))
            .clone()
    };
    assert_response_memory(&row("IndexReader_11")[7], "469 Bytes", &format!("{rows:?}"));
    let projection = row("Projection_5");
    assert_eq!(projection[2], "28", "{rows:?}");
    assert!(projection[5].starts_with("tikv_task:"), "{rows:?}");
    assert_eq!(row_text(session.run(sql)).len(), 28);
}

/// Go `dagReq.OutputOffsets` over a pushed Selection: a covering reader that
/// filters on a column its parent does not read returns only its
/// `OutputColumns` of the rows it admitted. Go tidb-server capture over 199
/// rows (113 returned): the reader under `a + 1` peaks at 2.08 KB.
#[test]
fn a_covering_reader_returns_only_its_output_columns_over_its_pushed_selection_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE i (a INT PRIMARY KEY, b INT, c INT, KEY (b), KEY bc (b, c))").unwrap();
    let values = (1..=199).map(|x| format!("({x}, {}, {})", 200 - x, x % 7)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO i VALUES {values}")).unwrap();
    let sql = "SELECT a + 1 FROM i USE INDEX(bc) WHERE c > 2";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let reader = rows
        .iter()
        .find(|row| row[0].contains("IndexReader"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!((reader[2].as_str(), reader[7].as_str()), ("113", "2.08 KB"), "{rows:?}");
    assert_eq!(row_text(session.run(sql)).len(), 113);
}

/// Go `NestedLoopApplyExec` charges its apply cache and its `InnerList`
/// only (`Open` attaches those two trackers): with the cache, each
/// correlated value's key bytes and the cached list's lazily charged chunks;
/// without it, the list's last chunk at each `Reset`. Its outer and inner
/// chunks are not charged. A Go testkit capture under the session
/// allocator (`zzprobe` `TestZZ`).
#[test]
fn an_apply_charges_its_inner_list_and_cache_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t (a int, b int)",
        "create table s (x int, y int)",
        "insert into t values (1,1),(2,2),(3,3)",
        "insert into s values (1,10),(2,20),(3,30)",
    ] {
        session.run(sql).unwrap();
    }
    let apply_memory = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(&format!("explain analyze {sql}")));
        rows.iter()
            .find(|row| row[0].contains("Apply_12"))
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"))[7]
            .clone()
    };
    let scalar = "select a, (select y from s where s.x = t.a) from t";
    assert_eq!(apply_memory(&mut session, scalar), "27 Bytes");
    session.run("set tidb_mem_quota_apply_cache = 0").unwrap();
    assert_eq!(apply_memory(&mut session, scalar), "760 Bytes");
    assert_eq!(
        apply_memory(&mut session, "select a, (select count(*) from s where s.x <= t.a) from t"),
        "380 Bytes"
    );
}

/// Go's index worker decodes into one chunk from the session's allocator
/// (`prepareHandleFetch`: `AllocPool.Alloc(indexTypes, MaxChunkSize,
/// MaxChunkSize)`) and each table task's reader fills chunks from it
/// (`TryNewCacheChunk`), so a statement's lookup tasks receive the columns
/// the previous statement returned to the pool: the index chunk's unused
/// 1,024-row column lands in a charged task chunk on a second run. Go's
/// serial `ProjectionExec` takes its child chunk from the pool in `open`;
/// a parallel one takes none. Values captured from a Go tidb-server, one
/// connection per query (plain run, then EXPLAIN ANALYZE).
#[test]
fn an_index_lookup_takes_its_chunks_from_the_session_allocator_like_go() {
    let fresh = || {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY(b))")
            .unwrap();
        let values = (1..=100).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        session
    };
    let mut session = fresh();
    let memory = |session: &mut Session, sql: &str, operator: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        rows.iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: no {operator} in {rows:?}"))[7]
            .clone()
    };
    let sql = "SELECT b, c FROM t USE INDEX(b) WHERE b > 1";
    assert_eq!(memory(&mut session, sql, "IndexLookUp_7"), "6.83 KB");
    assert_eq!(memory(&mut session, sql, "IndexLookUp_7"), "14.1 KB");
    for (sql, operator, expected) in [
        ("SELECT c FROM t USE INDEX(b) WHERE b > 1", "IndexLookUp_8", "6.83 KB"),
        ("SELECT c FROM t USE INDEX(b) WHERE b > 1 LIMIT 5", "IndexLookUp_14", "9.76 KB"),
        ("SELECT c FROM t USE INDEX(b) WHERE b > 1 AND c > 50", "Projection_4", "6.07 KB"),
    ] {
        let mut session = fresh();
        session.run(sql).unwrap();
        assert_eq!(memory(&mut session, sql, operator), expected, "{sql}");
    }
    // A table-side Selection runs in the coprocessor and draws nothing from
    // the allocator in Go; the source's local filter scratch must not either.
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY(b))").unwrap();
    let values = (1..=10).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    for (sql, operator, expected) in [
        ("SELECT c FROM t USE INDEX(b) WHERE b > 1 AND c > 5", "IndexLookUp_9", "2.20 KB"),
        ("SELECT c FROM t USE INDEX(b) WHERE b > 1 AND c > 5", "IndexLookUp_9", "2.20 KB"),
        ("SELECT b, c FROM t USE INDEX(b) WHERE b > 1 AND c > 5", "IndexLookUp_8", "10.1 KB"),
    ] {
        assert_eq!(memory(&mut session, sql, operator), expected, "{sql}");
    }
}

/// Go `NewPartialAggregate` splits a DISTINCT aggregate over a cop task too
/// (the partial groups by the distinct argument), allocating its plan and
/// column ids, and `applyLogicalAggregationHint` then prefers the candidate
/// over a root child task, so a distinct aggregate's plan carries Go's ids.
/// Go tidb-server captures.
#[test]
fn a_distinct_aggregate_prefers_its_root_child_candidate_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b VARCHAR(20), KEY(a))").unwrap();
    for (sql, expected) in [
        (
            "SELECT count(distinct a) FROM t",
            vec![
                ["HashAgg_7", "root", "funcs:count(distinct test.t.a)->Column#5"],
                ["└─IndexReader_17", "root", "index:IndexFullScan_16"],
                ["  └─IndexFullScan_16", "cop[tikv]", "keep order:false, stats:pseudo"],
            ],
        ),
        (
            "SELECT /*+ hash_agg() */ count(distinct a), sum(a) FROM t",
            vec![
                ["HashAgg_7", "root", "funcs:count(distinct Column#8)->Column#5, funcs:sum(Column#9)->Column#6"],
                ["└─Projection_16", "root", "test.t.a->Column#8, cast(test.t.a, decimal(10,0) BINARY)->Column#9"],
                ["  └─IndexReader_15", "root", "index:IndexFullScan_14"],
                ["    └─IndexFullScan_14", "cop[tikv]", "keep order:false, stats:pseudo"],
            ],
        ),
        (
            "SELECT /*+ stream_agg() */ count(distinct a) FROM t",
            vec![
                ["StreamAgg_9", "root", "funcs:count(distinct test.t.a)->Column#5"],
                ["└─IndexReader_19", "root", "index:IndexFullScan_18"],
                ["  └─IndexFullScan_18", "cop[tikv]", "keep order:false, stats:pseudo"],
            ],
        ),
        (
            "SELECT a, count(distinct b) FROM t GROUP BY a",
            vec![
                ["Projection_4", "root", "test.t.a, Column#5"],
                [
                    "└─HashAgg_7",
                    "root",
                    "group by:test.t.a, funcs:count(distinct test.t.b)->Column#5, funcs:firstrow(test.t.a)->test.t.a",
                ],
                ["  └─TableReader_14", "root", "data:TableFullScan_13"],
                ["    └─TableFullScan_13", "cop[tikv]", "keep order:false, stats:pseudo"],
            ],
        ),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN {sql}")));
        let actual: Vec<[String; 3]> = rows
            .iter()
            .map(|row| [row[0].clone(), row[2].clone(), row[4].clone()])
            .collect();
        let expected: Vec<[String; 3]> = expected
            .iter()
            .map(|row| row.map(str::to_owned))
            .collect();
        assert_eq!(actual, expected, "{sql}");
    }
}

/// Go's index worker seeds its first batch with the first output chunk's
/// `RequiredRows` (`calculateBatchSize`), makes each table task exactly what
/// one `extractTaskHandles` returns -- a whole 32-row response chunk through
/// `ReuseIntermChk` -- and its table workers count every task they execute.
/// A local index's task reads one partition, whose rows need no handle.
/// Go tidb-server captures on fresh connections.
#[test]
fn an_index_lookup_takes_one_response_chunk_per_task_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY(b))").unwrap();
    session.run("CREATE TABLE p (a INT, b INT, c INT, KEY(b)) PARTITION BY HASH(a) PARTITIONS 2").unwrap();
    let values = (1..=100).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run(&format!("INSERT INTO p VALUES {values}")).unwrap();
    let lookup = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        rows.into_iter()
            .find(|row| row[0].contains("IndexLookUp"))
            .unwrap_or_else(|| panic!("{sql}: no IndexLookUp"))
    };
    let sql = "SELECT * FROM t USE INDEX(b) WHERE b > 1 AND c > 97 LIMIT 1";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    // The table plan's Limit rides each task: only the last one keeps a row.
    let act_rows: Vec<(&str, &str)> = rows
        .iter()
        .map(|row| (row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()), row[2].as_str()))
        .collect();
    assert_eq!(
        act_rows,
        [
            ("Limit_9", "1"),
            ("IndexLookUp_15", "1"),
            ("IndexRangeScan_11(Build)", "99"),
            ("Limit_14(Probe)", "1"),
            ("Selection_13", "3"),
            ("TableRowIDScan_12", "99"),
        ],
        "{rows:?}"
    );
    assert!(rows[1][5].contains("table_task: {total_time: ") && rows[1][5].contains("num: 4,"), "{rows:?}");
    for (sql, memory) in [
        ("SELECT b, c FROM p PARTITION(p0) USE INDEX(b) WHERE b > 1", "8.50 KB"),
        ("SELECT b, c FROM p USE INDEX(b) WHERE b > 1", "16.9 KB"),
    ] {
        let mut fresh = Session::new();
        fresh.run("CREATE TABLE p (a INT, b INT, c INT, KEY(b)) PARTITION BY HASH(a) PARTITIONS 2").unwrap();
        fresh.run(&format!("INSERT INTO p VALUES {values}")).unwrap();
        let row = lookup(&mut fresh, sql);
        assert_eq!(row[7], memory, "{sql}: {row:?}");
    }
}

/// Go's covering `IndexReaderExecutor.Next` is `e.result.Next(ctx, req)`:
/// the response decodes into the parent's chunk, whose columns a large
/// enough response chunk replaces (`ReuseIntermChk`), so a Limit's pass-through
/// hands the Projection above it the decoded columns, not the 32-row chunk
/// the Limit took. Go tidb-server capture: the Projection charges 152 Bytes.
#[test]
fn a_covering_reader_decodes_its_response_into_the_parents_chunk_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY bc(b, c))").unwrap();
    let values = (1..=200).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT a+1 FROM t LIMIT 3"));
    let projection = rows.iter().find(|row| row[0] == "Projection_6").unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!(projection[7], "152 Bytes", "{rows:?}");
    assert_eq!(row_text(session.run("SELECT a+1 FROM t LIMIT 3")).len(), 3);
}

/// Go `dagReq.OutputOffsets` over `Limit | Selection | IndexScan`: the
/// covering request returns the reader's `OutputColumns` of the rows its
/// pushed Selection admitted and its pushed Limit kept, not the columns the
/// Selection read. Go tidb-server captures on fresh connections.
#[test]
fn a_covering_reader_under_a_limit_over_a_selection_returns_its_output_columns_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY bc(b, c))").unwrap();
    let values = (1..=200).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    for (sql, reader, memory, expected) in [
        ("SELECT a FROM t WHERE c > 2 LIMIT 3", "IndexReader_16", "295 Bytes", vec![["3"], ["4"], ["5"]]),
        ("SELECT a FROM t WHERE c > 2 LIMIT 2, 3", "IndexReader_16", "328 Bytes", vec![["5"], ["6"], ["7"]]),
        ("SELECT b FROM t WHERE c > 5 AND b < 100 LIMIT 4", "IndexReader_14", "310 Bytes", vec![["6"], ["7"], ["8"], ["9"]]),
    ] {
        let mut fresh = Session::new();
        fresh.run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY bc(b, c))").unwrap();
        fresh.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        let rows = row_text(fresh.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == reader)
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"));
        // The narrowing this pins moves the charge by tens of bytes
        // (`LIMIT 3` un-narrowed: 328 Bytes).
        assert_response_memory(&row[7], memory, &format!("{sql}: {rows:?}"));
        assert_eq!(row_text(session.run(sql)), expected, "{sql}");
    }
}

/// Go's index worker stops at an exhausted pushed Limit: its next
/// `extractTaskHandles` returns no handles, `fetchHandles` returns and the
/// worker closes its index result, releasing the response it held, before
/// the table worker's reader charges the task. A Go testkit probe of each
/// statement on a fresh session (100 rows, the connection's allocator with
/// an unpooled result chunk) shows the IndexLookUp at 4.70 KB and 2.47 KB.
#[test]
fn an_index_lookup_under_a_pushed_limit_releases_its_index_response_like_go() {
    for (limit, go_memory) in [(64, "4.70 KB"), (20, "2.47 KB")] {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY(b))")
            .unwrap();
        let values = (1..=100).map(|i| format!("({i},{i},{i})")).collect::<Vec<_>>().join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        let sql = format!("SELECT b, c FROM t USE INDEX(b) WHERE b > 1 LIMIT {limit}");
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let lookup = rows
            .iter()
            .find(|row| row[0] == "IndexLookUp_14")
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"));
        assert_eq!(lookup[7], go_memory, "{sql}: {rows:?}");
        assert_eq!(row_text(session.run(&sql)).len(), limit, "{sql}");
    }
}

/// Go's `HashAggExec` creates its disk tracker only where it may spill:
/// `initForUnparallelExec` under `TrackAggregateMemoryUsage` with temporary
/// storage on OOM, and `initForParallelExec` with parallel spill enabled --
/// since ea373a0d839 for a distinct aggregate too. Every grouping's EXPLAIN
/// ANALYZE disk is `0 Bytes` (`gorun-master`).
#[test]
fn a_hash_aggregate_tracks_disk_only_where_it_may_spill_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b VARCHAR(20), KEY(a))").unwrap();
    session.run("INSERT INTO t VALUES (1,'x'),(2,'yy'),(2,'zzz'),(3,'w')").unwrap();
    let disk = |session: &mut Session, sql: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        rows.iter()
            .filter(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()).starts_with("HashAgg") && row[3] == "root")
            .map(|row| row[8].clone())
            .collect::<Vec<_>>()
    };
    for (sql, expected) in [
        ("SELECT /*+ hash_agg() */ count(distinct a) FROM t", "0 Bytes"),
        ("SELECT /*+ hash_agg() */ count(distinct b), sum(a) FROM t", "0 Bytes"),
        ("SELECT /*+ hash_agg() */ a, group_concat(b) FROM t GROUP BY a", "0 Bytes"),
    ] {
        assert_eq!(disk(&mut session, sql), vec![expected], "{sql}");
    }
    session
        .run("SET tidb_hashagg_partial_concurrency = 1, tidb_hashagg_final_concurrency = 1")
        .unwrap();
    assert_eq!(
        disk(&mut session, "SELECT /*+ hash_agg() */ a, count(b) FROM t GROUP BY a"),
        vec!["0 Bytes"]
    );
}

/// Go's index worker extracts its next task as soon as it hands one to the
/// table workers (`fetchHandles`), so the index response it drained is
/// released (`selectResult.fetchResp`) before the task's reader charges
/// anything. Six rows at `tidb_index_lookup_size = 2` are one task of the
/// whole response chunk; a Go testkit probe (the connection's allocator with
/// an unpooled result chunk) shows 2.58 KB and one table task.
#[test]
fn an_index_lookup_releases_its_drained_index_response_before_the_task_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), KEY(b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,4,'w'),(5,5,'v'),(6,6,'u')")
        .unwrap();
    session.run("SET tidb_index_lookup_size = 2").unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t USE INDEX(b) WHERE b > 0"));
    let lookup = rows
        .iter()
        .find(|row| row[0] == "IndexLookUp_7")
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_response_memory(&lookup[7], "2.58 KB", &format!("{rows:?}"));
    // One table task: `table_task: {total_num: 1, ...` without a task time,
    // `{total_time: ..., num: 1, ...` with one.
    assert!(lookup[5].contains("num: 1, concurrency: "), "{rows:?}");
}

/// Go's `insertRowsFromSelect` reads its source into
/// `exec.TryNewCacheChunk(selectExec)`, a chunk from the statement's
/// allocator taken once the source is open, so the columns it grew go back to
/// the connection's pool and the next statement's chunks reuse them. A Go
/// testkit probe of each statement after the same `INSERT ... SELECT` (the
/// connection's allocator with an unpooled result chunk) shows these charges.
/// The aggregates run with one worker (`tidb_executor_concurrency = 1`, Go's
/// unparallel HashAgg): a parallel HashAgg's peak depends on whether its
/// partial worker releases its chunk before a final worker charges a group,
/// in Go as here (1 in 256 runs under load).
#[test]
fn an_insert_select_returns_its_source_chunk_to_the_allocator_like_go() {
    for (query, operator, go_memory) in [
        ("SELECT /*+ stream_agg() */ b, count(*) FROM t GROUP BY b", "StreamAgg_14", "1.27 KB"),
        ("SELECT /*+ hash_agg() */ b, count(*) FROM t GROUP BY b", "HashAgg_10", "2.04 KB"),
        ("SELECT /*+ hash_agg() */ max(a), min(c) FROM t", "HashAgg_9", "1.91 KB"),
    ] {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
            .unwrap();
        let values = (1..=200)
            .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
            .collect::<Vec<_>>()
            .join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
        session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
        session.run("SET tidb_executor_concurrency = 1").unwrap();
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{query}: {rows:?}"));
        assert_eq!(row[7], go_memory, "{query}: {rows:?}");
    }
}

/// Go's parallel `ProjectionExec` (`projectionInputFetcher.run`) queues the
/// output it takes for the parent before it reads its child, and completes
/// it empty when the child is drained (`output.done <- err`), so the parent's
/// last `parallelExecute` still swaps that output in and charges the
/// difference; and `avoidColumnEvaluatorForProjBelowUnion` makes a Projection
/// under a UnionAll copy its columns cell by cell (`AvoidColumnEvaluator`).
/// One projection worker (`tidb_executor_concurrency = 1`) gives each
/// fetcher a single input and output, so the fetcher can read the child's end
/// only after the parent swapped the output in. At the end Go's fetcher
/// reports the empty output (`output.done <- err`) before it releases its
/// input, so the parent charges the last swap before or after that release:
/// where the swap makes the peak (`Projection_13`), it is one of two. A Go
/// testkit probe of each statement after
/// the same `INSERT ... SELECT` (the connection's allocator with an unpooled
/// result chunk): the group_concat's `Projection_12` 9.30 KB, the UNION
/// ALL's `Projection_10` 17.4 KB and `Projection_13` 3.92 KB.
#[test]
fn a_parallel_projection_swaps_in_its_last_output_like_go() {
    let fresh = || {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
            .unwrap();
        let values = (1..=200)
            .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
            .collect::<Vec<_>>()
            .join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
        session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
        session.run("SET tidb_executor_concurrency = 1").unwrap();
        session
    };
    let memory = |session: &mut Session, sql: &str, operator: &str| {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        rows.iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"))[7]
            .clone()
    };
    assert_eq!(
        memory(&mut fresh(), "SELECT c, group_concat(a ORDER BY a) FROM t GROUP BY c", "Projection_12"),
        "9.30 KB"
    );
    let union = "SELECT * FROM t UNION ALL SELECT a, b, 'x', 1.0 FROM u";
    assert_eq!(memory(&mut fresh(), union, "Projection_10"), "17.4 KB");
    let last_swap = memory(&mut fresh(), union, "Projection_13");
    assert!(["3.92 KB", "4.25 KB"].contains(&last_swap.as_str()), "{last_swap}");
}

/// Go's `UnionExec` pulls each child in a `resultPuller` worker of its own
/// (`UnionConcurrency()` workers), filling the worker's `NewFirstChunk`
/// result chunk that `Next` swaps into the parent's: the parallel Projection
/// under the union fills that chunk, not the parent's. A Go testkit probe
/// after the same `INSERT ... SELECT` at the default concurrency: the first
/// child's `Projection_10` 29.6 KB in every run (the second child's racy;
/// the first's too, more rarely -- see the assertion).
#[test]
fn a_union_pulls_each_child_into_its_workers_chunk_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
        .unwrap();
    let values = (1..=200)
        .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
        .collect::<Vec<_>>()
        .join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
    session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
    let union = "SELECT * FROM t UNION ALL SELECT a, b, 'x', 1.0 FROM u";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {union}")));
    let projection = rows
        .iter()
        .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == "Projection_10")
        .unwrap_or_else(|| panic!("{rows:?}"));
    // Go's peak is itself interleaving-dependent: `parallelExecute`'s swap
    // charge (`projection.go:250`), the fetcher's input charge and final
    // release (`:412`, `:415`) and the workers' output charges race on one
    // tracker. Go's probe always saw the first interleaving (29.6 KB); the
    // other -- the swap charged before the fetcher's final release, which a
    // delay before that release forces -- peaks at 31.3 KB (seen once in a
    // gate, 1 run in 16 under 16 parallel copies). Either is Go's answer;
    // any other value is a charging bug.
    assert!(
        matches!(projection[7].as_str(), "29.6 KB" | "31.3 KB"),
        "{rows:?}"
    );
    let answer = row_text(session.run(union));
    assert_eq!(answer.len(), 250);
    assert_eq!(answer.iter().filter(|row| row[2] == "x").count(), 50);
}

/// Go's `rowTableBuilder.preAllocForSegments` (the v2 hash join) charges each row's raw data,
/// two `uint64` slots (its hash value and start offset) and an `int` for a
/// valid key, and no more: a join whose rows carry a used flag in the null
/// map (`colOffsetInNullMap`) charges no extra byte per row for it. A Go
/// testkit probe after the same `INSERT ... SELECT` shows the hash joins'
/// charges, the same every run.
#[test]
fn a_hash_join_charges_its_row_table_like_go() {
    for (query, operator, go_memory) in [
        ("SELECT * FROM t LEFT JOIN u ON t.a = u.a WHERE t.b < 3", "HashJoin_10", "8.05 KB"),
        ("SELECT a, (SELECT max(b) FROM u WHERE u.a = t.a) FROM t", "HashJoin_17", "11.4 KB"),
        // A null-aware anti join builds Go's v1 `hashRowContainer`, charged
        // `NewConcurrentMapHashTable`'s fixed bytes and its entry store's
        // growth under `LabelForBuildSideResult`.
        ("SELECT * FROM t WHERE a NOT IN (SELECT a FROM u)", "HashJoin_8", "76.7 KB"),
    ] {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
            .unwrap();
        let values = (1..=200)
            .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
            .collect::<Vec<_>>()
            .join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
        session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {query}")));
        let row = rows
            .iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{query}: {rows:?}"));
        assert_eq!(row[7], go_memory, "{query}: {rows:?}");
    }
}

/// Go's `IndexLookUpExecutor.buildTableReader` builds each table task's
/// request from `tblPlans`, so a TopN pushed to the table side
/// (`TopN(Probe)`) runs in every task's coprocessor request and the lookup
/// hands the root TopN only each task's top rows. A Go testkit probe after
/// the same `INSERT ... SELECT`: the lookup returns 5 rows, charging 6.31 KB
/// (its task's request carries the TopN), and the root TopN 1.77 KB.
#[test]
fn an_index_lookup_pushes_its_table_side_topn_into_each_task_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
        .unwrap();
    let values = (1..=200)
        .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
        .collect::<Vec<_>>()
        .join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
    session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
    let sql = "SELECT * FROM t USE INDEX(b) WHERE b = 3 ORDER BY c LIMIT 5";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |operator: &str| {
        rows.iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{operator}: {rows:?}"))
    };
    assert_eq!(row("TopN_9")[7], "1.77 KB", "{rows:?}");
    assert_eq!(row("IndexLookUp_19")[2], "5", "{rows:?}");
    assert_response_memory(&row("IndexLookUp_19")[7], "6.31 KB", &format!("{rows:?}"));
    assert_eq!(row_text(session.run(sql)).len(), 5);
}

/// Go's index merge partial workers: the index worker's request charges its
/// responses to the reader's tracker and its chunk of the handle columns
/// (capacity `maxChunkSize`, 8440 bytes) to the same tracker, which
/// `extractTaskHandles`' zero-valued deferred release never gives back; the
/// table worker is a `TableReaderExecutor` whose own tracker, labelled with
/// the partial plan, takes its responses. The process worker charges both
/// tasks' handles and detaches before the table workers run, so the
/// reader's peak is both chunks and both handle sets (8440 * 2 + 8192 * 2).
#[test]
fn an_index_merge_charges_its_partial_workers_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
        .unwrap();
    let values = (1..=200)
        .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
        .collect::<Vec<_>>()
        .join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    let sql = "SELECT /*+ use_index_merge(t) */ * FROM t WHERE a < 10 OR b = 3";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |operator: &str| {
        rows.iter()
            .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
            .unwrap_or_else(|| panic!("{operator}: {rows:?}"))
    };
    assert_eq!(row("IndexMerge_8")[2], "37", "{rows:?}");
    assert_response_memory(&row("IndexMerge_8")[7], "32.5 KB", &format!("{rows:?}"));
    assert_response_memory(&row("TableRangeScan_5(Build)")[7], "289 Bytes", &format!("{rows:?}"));
    assert_eq!(row("IndexRangeScan_6(Build)")[7], "N/A", "{rows:?}");
    assert_eq!(row_text(session.run(sql)).len(), 37);

    // An ordered merge's partial workers run ahead of its process worker:
    // the index worker's request (charged to the reader's tracker) closes
    // when its pushed limit is reached, before the process worker charges
    // that task's rows (the reader's peak). A partial's Limit runs in its
    // request only, so the select result decodes into the worker's chunk:
    // under LIMIT 5 it reuses the response's small chunk, under LIMIT 1000
    // it appends into the 1024-row one.
    for (limit, merge, partial_bytes) in [(5, "25.4 KB", "267 Bytes"), (1000, "50.6 KB", "299 Bytes")] {
        let sql = format!(
            "SELECT /*+ use_index_merge(t) */ * FROM t WHERE a < 10 OR b = 3 ORDER BY a LIMIT {limit}"
        );
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = |operator: &str| {
            rows.iter()
                .find(|row| row[0].trim_start_matches(|c: char| !c.is_ascii_alphabetic()) == operator)
                .unwrap_or_else(|| panic!("{operator}: {rows:?}"))
        };
        assert_eq!(row("IndexMerge_35")[7], merge, "{rows:?}");
        assert_response_memory(&row("Limit_33(Build)")[7], partial_bytes, &format!("{rows:?}"));
    }
}

/// Go's v1 hash join (`tidb_hash_join_version = 'legacy'`) over 3000
/// distinct build keys: `concurrentMap` puts each row under its `fnv.New64`
/// hash of the keys' `HashChunkSelected` bytes in shard `hashKey % 320`, whose
/// `MemAwareMap.Set` charges each checkpoint the shard reaches; an outer
/// join building its preserved side charges each chunk's `ConcurrentBitmap`
/// to the join; and `fetchBuildSideRows` allocates each build chunk at
/// `nextChunkCap`, grown to a full chunk's rows after the first.
#[test]
fn a_v1_hash_join_charges_its_shards_bitmaps_and_build_chunks_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    let values = (1..=3000).map(|i| format!("({i},{})", i % 97)).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("CREATE TABLE u (a INT, b INT)").unwrap();
    let values = (1..=3000).map(|i| format!("({},{i})", i * 7)).collect::<Vec<_>>().join(",");
    session.run(&format!("INSERT INTO u VALUES {values}")).unwrap();
    session.run("SET @@tidb_hash_join_version = 'legacy'").unwrap();
    for (sql, join, memory) in [
        ("SELECT /*+ hash_join_build(u) */ * FROM t JOIN u ON t.a = u.a", "HashJoin_9", "191.3 KB"),
        ("SELECT /*+ hash_join_build(u) */ * FROM t RIGHT JOIN u ON t.a = u.a", "HashJoin_8", "191.8 KB"),
        ("SELECT * FROM t WHERE a NOT IN (SELECT a FROM u)", "HashJoin_8", "165.3 KB"),
    ] {
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = rows
            .iter()
            .find(|row| row[0] == join)
            .unwrap_or_else(|| panic!("{sql}: {rows:?}"));
        assert_eq!(row[7], memory, "{sql}: {rows:?}");
    }
}

/// A reader's memory is the bytes of its coprocessor responses, and a
/// response carries the store's execution times as varints
/// (`ExecutorExecutionSummary.time_processed_ns`, the scan and time details).
/// Each is one byte longer once its duration crosses a power of 128, so the
/// figure is Go's recorded one give or take those bytes -- in Go too.
fn assert_response_memory(actual: &str, go: &str, context: &str) {
    fn bytes(text: &str) -> f64 {
        let (number, unit) = text.split_once(' ').unwrap_or_else(|| panic!("memory {text:?}"));
        let number: f64 = number.parse().unwrap_or_else(|_| panic!("memory {text:?}"));
        match unit {
            "Bytes" => number,
            "KB" => number * 1024.0,
            _ => panic!("memory {text:?}"),
        }
    }
    // A handful of timing varints, plus the two-decimal KB rounding.
    assert!((bytes(actual) - bytes(go)).abs() <= 24.0, "{actual} vs Go {go}: {context}");
}

/// Go builds an index join's inner double read as an `IndexLookUpExecutor`
/// per inner task (`buildIndexLookUpReaderForIndexJoin`): its tracker,
/// labelled with the plan, attaches to the statement's; its index worker cuts
/// tasks at response chunks (a large one taken whole), sends its request with
/// the worker's tracker and cuts the next task before the table worker charges
/// this one's handles, reader, chunks and rows; and an unordered task's reader
/// returns only the schema's columns, no `_tidb_rowid` beside them.
///
/// With several tasks the table worker may charge the first before the index
/// worker cuts the next, 0.44 KB more at the peak: 59 of 14,376 runs of Go
/// master on a loaded 16-core machine.
#[test]
fn an_index_join_charges_its_inner_index_lookup_like_go() {
    for (heap, lookup_size, memory) in [
        (false, None, &["4.81 KB"][..]),
        (false, Some(10), &["6.14 KB", "6.58 KB"]),
        (false, Some(40), &["6.90 KB"]),
        (true, None, &["4.15 KB"]),
        (true, Some(10), &["5.34 KB", "5.78 KB"]),
    ] {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DOUBLE, KEY(b))")
            .unwrap();
        let values = (1..=200)
            .map(|i| format!("({i},{},'s{}',{i}.5)", i % 7, i % 13))
            .collect::<Vec<_>>()
            .join(",");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        if heap {
            session.run("CREATE TABLE u (a INT, b INT, KEY(a))").unwrap();
            session.run("INSERT INTO u SELECT a, b FROM t WHERE a <= 50").unwrap();
        } else {
            session.run("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT, KEY(a))").unwrap();
            session.run("INSERT INTO u SELECT a + 1000, a, b FROM t WHERE a <= 50").unwrap();
        }
        // The INSERTs' background secondaries must land first: a lookup
        // meeting one of their locks falls back from its store batch.
        session.commit_wait_group().wait();
        if let Some(size) = lookup_size {
            session.run(&format!("SET @@tidb_index_lookup_size = {size}")).unwrap();
        }
        let sql = "SELECT /*+ inl_join(u) */ * FROM t JOIN u ON t.a = u.a";
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let lookup = rows
            .iter()
            .find(|row| row[0].contains("IndexLookUp_") && row[0].ends_with("(Probe)"))
            .unwrap_or_else(|| panic!("{rows:?}"));
        assert_eq!(lookup[2], "50", "{rows:?}");
        assert!(
            memory.contains(&lookup[7].as_str()),
            "heap={heap} lookup_size={lookup_size:?}: {} not in {memory:?}: {rows:?}",
            lookup[7]
        );
        assert_eq!(row_text(session.run(sql)).len(), 50);
    }
}

/// Go's global index lives under the logical table: its lookup builds the
/// index ranges once, and its handles are `kv.PartitionHandle`s, so a task
/// spans partitions (99 handles over two hash partitions: Go's one task).
#[test]
fn a_global_index_lookups_task_spans_partitions_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a) NONCLUSTERED, UNIQUE KEY ub (b) GLOBAL) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    let sql = "SELECT * FROM t USE INDEX(ub) WHERE b > 1";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let lookup = rows
        .iter()
        .find(|row| row[0].starts_with("IndexLookUp_"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!(lookup[2], "99", "{rows:?}");
    assert!(lookup[5].contains("table_task: {") && lookup[5].contains("num: 1,"), "{rows:?}");
    let mut answer = row_text(session.run(sql));
    answer.sort();
    assert_eq!(answer.len(), 99);
    assert_eq!(answer[0], vec!["10", "10", "0"]);
}

/// Go's global index lookup reads its index remotely under the logical
/// table and cuts a task at each response chunk (`extractTaskHandles` over
/// `ReuseIntermChk`): at `tidb_index_lookup_size = 2`, 99 handles over two
/// hash partitions make Go's 4 tasks, each spanning partitions and read by
/// one table reader (`SetPartitionsAndHandles`).
#[test]
fn a_global_index_lookup_cuts_its_tasks_at_response_chunks_like_go() {
    // The oracle is a Go tidb-server, whose `split-table` gives each
    // partition its own Region (`setGlobalVars` sets
    // `ddl.EnableSplitTableRegion`).
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, std::sync::atomic::Ordering::Relaxed);
    let mut session = Session::new();
    // A scattering CREATE TABLE waits for its splits; the default leaves them
    // to the background.
    session.run("SET tidb_scatter_region = 'table'").unwrap();
    session
        .run("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a) NONCLUSTERED, UNIQUE KEY ub (b) GLOBAL) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
    // The INSERT's secondaries commit in the background: a lookup meeting
    // one of their locks falls back from its store batch and resolves it,
    // RPCs Go's recording does not have. Go's session commit wait group
    // orders the read after them.
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.commit_wait_group().wait();
    session.run("SET tidb_index_lookup_size = 2").unwrap();
    let sql = "SELECT * FROM t USE INDEX(ub) WHERE b > 1";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let lookup = rows
        .iter()
        .find(|row| row[0].starts_with("IndexLookUp_"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert_eq!(lookup[2], "99", "{rows:?}");
    assert!(lookup[5].contains("table_task: {") && lookup[5].contains("num: 4,"), "{rows:?}");
    // Each task's one request over both partitions is two region tasks, which
    // Go's store batching sends as one RPC (the lookup's table reader neither
    // keeps order nor pages).
    let probe = rows
        .iter()
        .find(|row| row[0].contains("TableRowIDScan_"))
        .unwrap_or_else(|| panic!("{rows:?}"));
    assert!(probe[5].contains("cop_task: {num: 8,") && probe[5].contains("store_batch_num: 4}"), "{rows:?}");
    assert!(probe[5].contains("rpc_info:{Cop:{num_rpc:4,"), "{rows:?}");
    let mut answer = row_text(session.run(sql));
    answer.sort_by_key(|row| row[0].parse::<i64>().unwrap());
    assert_eq!(answer, (2..=100).map(|x| vec![x.to_string(), x.to_string(), (x % 5).to_string()]).collect::<Vec<_>>());
}

/// A global index task's one request spans its partitions, and the store
/// batches their region tasks: Go's worker sends the parent's answer, then
/// its batched children's (`result.resp`, then `result.batchRespList`), so
/// the rows come back in partition order (`globalindex/insert`'s recording).
#[test]
fn a_global_index_tasks_batched_rows_follow_their_parent_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT, b INT, INDEX idx(a) GLOBAL) PARTITION BY HASH(b) PARTITIONS 5")
        .unwrap();
    session.run("INSERT INTO t VALUES (1, 1), (1, 2), (2, 2)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t USE INDEX (idx)")),
        [["1", "1"], ["1", "2"], ["2", "2"]]
    );
}

/// A global index read narrowed to some partitions keeps Go's
/// `in(_tidb_tid, ...)` Selection in its index request
/// (`AddSelectionConditionForGlobalIndex`), so the store filters the entries
/// and the lookup cuts its tasks at the filtered response chunks; the index
/// side counts each `idxResult.Next` its `extractTaskHandles` calls made,
/// the empty one ending the stream inside a task included. Oracle: a Go
/// tidb-server, fresh connection per statement.
#[test]
fn a_narrowed_global_index_lookup_filters_its_entries_in_the_store_like_go() {
    // (Go's RU, 0.95 and 1.42, counts the store's processing time, which
    // varies with load, so it is not pinned.)
    for (lookup_size, tasks, memory, scan_loops) in
        [(None, "num: 1,", "10.2 KB", "loops:3,"), (Some(2), "num: 2,", "11.5 KB", "loops:5,")]
    {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a) NONCLUSTERED, UNIQUE KEY ub (b) GLOBAL) PARTITION BY HASH(a) PARTITIONS 2")
            .unwrap();
        let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        // The INSERTs' background secondaries must land first: a lookup
        // meeting one of their locks falls back from its store batch.
        session.commit_wait_group().wait();
        if let Some(size) = lookup_size {
            session.run(&format!("SET tidb_index_lookup_size = {size}")).unwrap();
        }
        let sql = "SELECT * FROM t PARTITION (p1) USE INDEX(ub) WHERE b > 1";
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = |name: &str| {
            rows.iter()
                .find(|row| row[0].contains(name))
                .unwrap_or_else(|| panic!("{name}: {rows:?}"))
                .clone()
        };
        let lookup = row("IndexLookUp_9");
        assert_eq!((lookup[2].as_str(), lookup[7].as_str()), ("49", memory), "{lookup_size:?}: {rows:?}");
        assert!(lookup[5].contains(tasks), "{lookup_size:?}: {rows:?}");
        let selection = row("Selection_8(Build)");
        assert_eq!(selection[2], "49", "{lookup_size:?}: {rows:?}");
        assert!(selection[5].contains("loops:3,") && selection[5].contains("proc_keys: 99,"), "{lookup_size:?}: {rows:?}");
        assert_eq!(row_text(session.run(sql)).len(), 49);
        // The unnarrowed read's index side, from the same table.
        let rows = row_text(session.run("EXPLAIN ANALYZE SELECT * FROM t USE INDEX(ub) WHERE b > 1"));
        let scan = rows
            .iter()
            .find(|row| row[0].contains("IndexRangeScan_5(Build)"))
            .unwrap_or_else(|| panic!("{rows:?}"));
        assert!(scan[5].contains(scan_loops), "{lookup_size:?}: {rows:?}");
    }
}

/// A keep-order global index lookup reads its index in order under the
/// logical table too: its tasks are cut at the response chunks and its
/// index side counts each `idxResult.Next` (Go: 1 task and 3 loops, 4 tasks
/// and 5 loops at `tidb_index_lookup_size = 2`). Each task's one table
/// request spans its partitions and returns `ExtraPhysTblID`, by which the
/// keep-order worker matches its rows (Go: 2 region tasks at concurrency 2;
/// 8 sent in 4 store-batched RPCs), and the rows come back in index order.
#[test]
fn a_keep_order_global_index_lookup_reads_its_index_remotely_like_go() {
    // The oracle is a Go tidb-server, whose `split-table` gives each
    // partition its own Region (`setGlobalVars` sets
    // `ddl.EnableSplitTableRegion`).
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, std::sync::atomic::Ordering::Relaxed);
    for (lookup_size, tasks, loops, table_side) in [
        (None, "num: 1,", "loops:3,", ["cop_task: {num: 2,", "max_distsql_concurrency: 2}", "num_rpc:2,"]),
        (Some(2), "num: 4,", "loops:5,", ["cop_task: {num: 8,", "store_batch_num: 4}", "num_rpc:4,"]),
    ] {
        let mut session = Session::new();
        // A scattering CREATE TABLE waits for its splits; the default leaves them
        // to the background.
        session.run("SET tidb_scatter_region = 'table'").unwrap();
        session
            .run("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a) NONCLUSTERED, UNIQUE KEY ub (b) GLOBAL) PARTITION BY HASH(a) PARTITIONS 2")
            .unwrap();
        let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        // The INSERTs' background secondaries must land first: a lookup
        // meeting one of their locks falls back from its store batch.
        session.commit_wait_group().wait();
        if let Some(size) = lookup_size {
            session.run(&format!("SET tidb_index_lookup_size = {size}")).unwrap();
        }
        let sql = "SELECT * FROM t USE INDEX(ub) WHERE b > 1 ORDER BY b";
        let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
        let row = |name: &str| {
            rows.iter()
                .find(|row| row[0].contains(name))
                .unwrap_or_else(|| panic!("{name}: {rows:?}"))
                .clone()
        };
        assert!(row("IndexLookUp_16")[5].contains(tasks), "{lookup_size:?}: {rows:?}");
        let scan = row("IndexRangeScan_13(Build)");
        assert!(scan[5].contains(loops) && scan[5].contains("proc_keys: 99,"), "{lookup_size:?}: {rows:?}");
        let probe = row("TableRowIDScan_14(Probe)");
        assert!(table_side.iter().all(|part| probe[5].contains(part)), "{lookup_size:?}: {rows:?}");
        assert_eq!(
            row_text(session.run(sql)),
            (2..=100).map(|x| vec![x.to_string(), x.to_string(), (x % 5).to_string()]).collect::<Vec<_>>()
        );
    }
}

/// Go pushes a reader's Projection that computes (`j->'$.x'`) into the
/// coprocessor as the request's last executor (`PhysicalProjection.ToPB`),
/// so only the computed values cross the wire: the reader holds Go's
/// 1.96 KB over 100 documents of 200-odd bytes, and the cop stats belong to
/// `Projection_4`. An uncommitted write keeps the projection above the
/// merged rows.
#[test]
fn a_reader_pushes_its_computing_projection_into_the_request_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE jt (a INT, j JSON)").unwrap();
    let values = (1..=100)
        .map(|i| format!("({i}, '{{\"x\": {i}, \"y\": \"{}\"}}')", "p".repeat(200)))
        .collect::<Vec<_>>()
        .join(", ");
    session.run(&format!("INSERT INTO jt VALUES {values}")).unwrap();
    let rows = row_text(session.run("EXPLAIN ANALYZE SELECT j->'$.x' FROM jt"));
    let row = |name: &str| {
        rows.iter()
            .find(|row| row[0].contains(name))
            .unwrap_or_else(|| panic!("{name}: {rows:?}"))
            .clone()
    };
    assert_response_memory(&row("TableReader_8")[7], "1.96 KB", &format!("{rows:?}"));
    let projection = row("Projection_4");
    assert_eq!(projection[2], "100", "{rows:?}");
    assert!(projection[5].contains("scan_detail: {total_process_keys: 100,"), "{rows:?}");
    assert_eq!(row_text(session.run("SELECT j->'$.x' FROM jt WHERE a <= 3")), [["1"], ["2"], ["3"]]);
    assert_eq!(
        row_text(session.run("SELECT json_extract(j, '$.x'), a FROM jt WHERE a > 98")),
        [["99", "99"], ["100", "100"]]
    );
    session.run("BEGIN").unwrap();
    session.run("INSERT INTO jt VALUES (101, '{\"x\": 101}')").unwrap();
    assert_eq!(
        row_text(session.run("SELECT j->'$.x' FROM jt WHERE a > 99")),
        [["100"], ["101"]]
    );
    session.run("ROLLBACK").unwrap();
}

/// Each index join task's inner `IndexLookUpExecutor` registers its runtime
/// stats when it closes (Go `RegisterStats(e.ID(), e.stats)`), so over 7
/// inner tasks the reader shows Go's `table_task: {.., num: 2, concurrency:
/// 5}`, and each task's table reader adds to `TableRowIDScan`'s loops (Go:
/// 4). The reader's memory is whichever task's tracker closed last, in Go
/// too (226 Bytes or 2.94 KB), so it is not pinned. Oracle: a Go
/// tidb-server.
#[test]
fn an_index_joins_inner_lookups_register_their_stats_per_task_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE jo (a INT, b INT)").unwrap();
    session.run("CREATE TABLE ji (a INT, b INT, KEY ka(a))").unwrap();
    let values = (1..=200).map(|x| format!("({x}, {x})")).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO jo VALUES {values}")).unwrap();
    session.run("INSERT INTO ji SELECT a, b FROM jo WHERE a <= 50").unwrap();
    session.run("SET tidb_index_join_batch_size = 10").unwrap();
    let sql = "SELECT /*+ inl_join(ji) */ * FROM jo JOIN ji ON jo.a = ji.a";
    let rows = row_text(session.run(&format!("EXPLAIN ANALYZE {sql}")));
    let row = |name: &str| {
        rows.iter()
            .find(|row| row[0].contains(name))
            .unwrap_or_else(|| panic!("{name}: {rows:?}"))
            .clone()
    };
    assert!(row("IndexJoin_12")[5].contains("task:7,"), "{rows:?}");
    let lookup = row("IndexLookUp_29(Probe)");
    // A reader per task: Go's basic stats in their merged form.
    assert!(lookup[5].contains("total_open:") && lookup[5].contains("loops:9,"), "{rows:?}");
    assert!(lookup[5].contains("index_task: {") && lookup[5].contains("num: 2, concurrency: 5}"), "{rows:?}");
    assert!(lookup[5].contains(", next: {wait_index: "), "{rows:?}");
    assert!(row("TableRowIDScan_27(Probe)")[5].contains("loops:4,"), "{rows:?}");
    // Each task's index worker reads until its stream's end: Go's 11 loops.
    assert!(row("Selection_28(Build)")[5].contains("loops:11,"), "{rows:?}");
    assert_eq!(row_text(session.run(sql)).len(), 50);
}

/// Go's `AddSelectionConditionForGlobalIndex` runs `PartitionPruning`, whose
/// HASH and plain RANGE pruners `PlanID.Add(1)` before parsing the partition
/// expression: every global index scan over such a table spends a plan id
/// after its scans, before its Selection and reader (oracle-captured on a
/// real tidb-server; RANGE COLUMNS, KEY and LIST spend none).
#[test]
fn a_global_index_scan_spends_gos_partition_pruning_plan_id() {
    let mut session = Session::new();
    for sql in [
        "create table h (a int, b int, c int, primary key (a) nonclustered, unique key ub (b) global, key kc (c)) partition by hash(a) partitions 2",
        "create table r (a int, b int, c int, primary key (a) nonclustered, unique key ub (b) global) partition by range(a) (partition p0 values less than (10), partition p1 values less than (maxvalue))",
        "create table rc (a int, b int, c int, primary key (a) nonclustered, unique key ub (b) global) partition by range columns(a) (partition p0 values less than (10), partition p1 values less than (maxvalue))",
        "create table k (a int, b int, c int, primary key (a) nonclustered, unique key ub (b) global) partition by key(a) partitions 2",
        "create table l (a int, b int, c int, primary key (a) nonclustered, unique key ub (b) global) partition by list(a) (partition p0 values in (1,2), partition p1 values in (3,4))",
    ] {
        session.run(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    let lookup = |reader: &str| vec![reader.to_owned(), "├─IndexRangeScan_5(Build)".into(), "└─TableRowIDScan_6(Probe)".into()];
    for (sql, ids) in [
        ("explain select * from h use index(ub) where b > 1", lookup("IndexLookUp_8")),
        ("explain select b from h use index(ub) where b > 1", vec!["IndexReader_7".into(), "└─IndexRangeScan_5".into()]),
        (
            "explain select * from h partition(p1) use index(ub) where b > 1",
            vec![
                "IndexLookUp_9".into(),
                "├─Selection_8(Build)".into(),
                "│ └─IndexRangeScan_5".into(),
                "└─TableRowIDScan_6(Probe)".into(),
            ],
        ),
        (
            "explain select /*+ use_index_merge(h, ub, kc) */ * from h where b > 1 or c > 1",
            vec![
                "IndexMerge_9".into(),
                "├─IndexRangeScan_5(Build)".into(),
                "├─IndexRangeScan_7(Build)".into(),
                "└─TableRowIDScan_8(Probe)".into(),
            ],
        ),
        ("explain select * from r use index(ub) where b > 1", lookup("IndexLookUp_8")),
        ("explain select * from rc use index(ub) where b > 1", lookup("IndexLookUp_7")),
        ("explain select * from k use index(ub) where b > 1", lookup("IndexLookUp_7")),
        ("explain select * from l use index(ub) where b > 1", lookup("IndexLookUp_7")),
    ] {
        let rows = row_text(session.run(sql));
        let got = rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>();
        assert_eq!(got, ids, "{sql}: {rows:?}");
    }
}

/// Go `PhysicalProjection.ToPB`: a Projection the planner pushed into a
/// reader is the request's last executor, over a table scan or an index scan,
/// whether it selects columns or computes. The reader's memory is the
/// Projection's response and the Projection reports its rows. Oracle: Go
/// testkit `EXPLAIN ANALYZE` over the same 64 rows.
#[test]
fn a_readers_pushed_projection_is_a_coprocessor_executor_like_go() {
    let mut session = Session::new();
    session
        .run("create table ct (a int, b int, c int, s varchar(64), key ks(s), key kab(a, b))")
        .unwrap();
    session.run("insert into ct select 1, 1, 1, '{\"x\": 1}'").unwrap();
    for step in [1, 2, 4, 8, 16, 32] {
        session
            .run(&format!(
                "insert into ct select a+{step}, b+{step}, c+{step}, concat('{{\"x\": ', a+{step}, '}}') from ct"
            ))
            .unwrap();
    }
    for (sql, reader, memory, projection, rows) in [
        ("select a from ct ignore index(kab) where b > 10", "TableReader_11", "677 Bytes", "Projection_5", "54"),
        ("select c, a from ct where b > 10", "TableReader_11", "1.09 KB", "Projection_5", "54"),
        ("select a from ct use index(kab) where b > 10", "IndexReader_11", "677 Bytes", "Projection_5", "54"),
        ("select json_valid(s) from ct use index(ks)", "IndexReader_8", "761 Bytes", "Projection_4", "64"),
        (
            "select json_valid(s), s from ct use index(ks) where s like '%3%'",
            "IndexReader_11",
            "660 Bytes",
            "Projection_5",
            "16",
        ),
    ] {
        let plan = row_text(session.run(&format!("explain analyze {sql}")));
        let row = |name: &str| {
            plan.iter()
                .find(|row| row[0].contains(name))
                .unwrap_or_else(|| panic!("{sql}: {name}: {plan:?}"))
                .clone()
        };
        assert_response_memory(&row(reader)[7], memory, &format!("{sql}: {plan:?}"));
        assert_eq!(row(reader)[2], rows, "{sql}: {plan:?}");
        let pushed = row(projection);
        assert_eq!((pushed[2].as_str(), pushed[3].as_str()), (rows, "cop[tikv]"), "{sql}: {plan:?}");
    }
    assert_eq!(
        row_text(session.run("select json_valid(s), s from ct use index(ks) where s like '%33%' order by s")),
        [["1", "{\"x\": 33}"]]
    );
    assert_eq!(
        row_text(session.run("select c, a from ct where b > 62 order by a")),
        [["63", "63"], ["64", "64"]]
    );
    assert_eq!(
        row_text(session.run("select json_valid(s), count(*) from ct use index(ks) group by 1")),
        [["1", "64"]]
    );
}

/// Runs one Go `correlate_suite_out.json` suite: every case's brief plan and
/// rows, as Go's `TestCorrelate` checks them.
fn check_correlate_suite(session: &mut Session, name: &str) {
    let suites: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../pkg/planner/core/casetest/rule/testdata/correlate_suite_out.json"
    ))
    .unwrap();
    let cases = suites
        .as_array()
        .unwrap()
        .iter()
        .find(|suite| suite["Name"] == name)
        .unwrap()["Cases"]
        .as_array()
        .unwrap();
    // Go records an empty result as `null`.
    let strings = |value: &serde_json::Value| -> Vec<String> {
        value.as_array().into_iter().flatten().map(|line| line.as_str().unwrap().to_owned()).collect()
    };
    let mut failures = Vec::new();
    for (index, case) in cases.iter().enumerate() {
        let sql = case["SQL"].as_str().unwrap();
        let plan: Vec<String> = row_text(session.run(&format!("explain format = 'brief' {sql}")))
            .iter()
            .map(|row| row.join(" "))
            .collect();
        if plan != strings(&case["Plan"]) {
            failures.push(format!("{index} plan {sql}\n  got  {plan:#?}\n  want {:#?}", strings(&case["Plan"])));
        }
        let rows: Vec<String> = row_text(session.run(sql)).iter().map(|row| row.join(" ")).collect();
        if rows != strings(&case["Result"]) {
            failures.push(format!("{index} rows {sql}: got {rows:?} want {:?}", strings(&case["Result"])));
        }
    }
    assert!(failures.is_empty(), "{name}: {} of {} cases\n{}", failures.len(), cases.len(), failures.join("\n"));
}

fn correlate_suite_session() -> Session {
    let mut session = Session::new();
    for sql in [
        "create table t1 (a int, b int, key(a))",
        "create table t2 (a int, b int, key(a))",
        "create table t3 (a int, b int, key(a))",
        "insert into t1 values (1,1),(2,2),(3,3)",
        "insert into t2 values (1,10),(2,20)",
        "insert into t3 values (10,1),(20,2)",
        "set tidb_opt_enable_alternative_logical_plans = ON",
    ] {
        session.run(sql).unwrap();
    }
    session
}

/// Go `TestCorrelate`: with alternative logical plans on, `planner.optimize`
/// runs its extra rounds and keeps the cheapest plan.
#[test]
fn alternative_logical_plan_rounds_pick_gos_correlate_suite_plans() {
    check_correlate_suite(&mut correlate_suite_session(), "TestCorrelate");
}

/// Go `TestCorrelateWithCostFactors`: costly hash and merge joins let the
/// correlate and semi-join-rewrite rounds win.
#[test]
fn alternative_logical_plan_rounds_pick_gos_plans_under_cost_factors() {
    let mut session = correlate_suite_session();
    session.run("set tidb_opt_hash_join_cost_factor = 1000").unwrap();
    session.run("set tidb_opt_merge_join_cost_factor = 1000").unwrap();
    check_correlate_suite(&mut session, "TestCorrelateWithCostFactors");
}

/// Go `TestCorrelateNullSemantics` and `TestCorrelateAlternativeChoosesApply`:
/// the correlate round turns a non-correlated IN semi join into an Apply only
/// where a NULL key cannot change the answer.
#[test]
fn the_correlate_round_keeps_null_semantics_and_chooses_apply_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table tn (a int)",
        "create table sn (a int, key(a))",
        "insert into tn values (1)",
        "insert into sn values (null)",
        "set tidb_opt_enable_alternative_logical_plans = ON",
    ] {
        session.run(sql).unwrap();
    }
    let scalar_in = "select tn.a in (select sn.a from sn) as r from tn";
    assert_eq!(row_text(session.run(scalar_in)), [["NULL"]]);
    for sql in ["truncate table tn", "truncate table sn", "insert into tn values (null)", "insert into sn values (1)"] {
        session.run(sql).unwrap();
    }
    assert_eq!(row_text(session.run(scalar_in)), [["NULL"]]);
    for sql in [
        "create table tnn (a int not null)",
        "create table snn (a int not null, key(a))",
        "insert into tnn values (1), (2), (3)",
        "insert into snn values (1), (2)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        row_text(session.run("select tnn.a in (select snn.a from snn) as r from tnn order by tnn.a")),
        [["1"], ["1"], ["0"]]
    );

    for sql in [
        "create table t1 (a int not null, b int, key(a))",
        "create table t2 (a int not null, b int, key(a))",
        "insert into t1 values (1,1),(2,2),(3,3)",
        "insert into t2 values (1,10),(2,20)",
    ] {
        session.run(sql).unwrap();
    }
    let sql = "select * from t1 where b = 1 and a in (select a from t2)";
    let has = |session: &mut Session, operator: &str| {
        let plan = row_text(session.run(&format!("explain format = 'brief' {sql}")));
        assert!(plan.iter().any(|row| row[0].contains(operator)), "{operator}: {plan:#?}");
    };
    session.run("set tidb_opt_enable_alternative_logical_plans = OFF").unwrap();
    has(&mut session, "IndexJoin");
    assert_eq!(row_text(session.run(sql)), [["1", "1"]]);
    session.run("set tidb_opt_enable_alternative_logical_plans = ON").unwrap();
    has(&mut session, "Apply");
    assert_eq!(row_text(session.run(sql)), [["1", "1"]]);
}

/// Go's plans and rows for the correlate round, captured from a Go testkit
/// run of the same statements (`testdata/alternative_rounds_go.json`): the
/// Apply's inner side is the cloned subquery under a `Limit 1` with the join
/// key pushed into its index range, a nullable key of a scalar `IN` keeps the
/// join, and a decorrelated `EXISTS` beside a preferred `IN` is its own Apply.
/// The unordered `limit 5` subquery's plan and rows are Go master's with the
/// fix for pingcap/tidb#73169 (`cloneDataSource` keeping the clone's
/// `PossibleAccessPaths` the derived `AllPossibleAccessPaths` objects); without
/// it Go's probe side is a `TableDual` and the query returns no rows.
#[test]
fn the_correlate_round_builds_gos_apply_plans() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../testdata/alternative_rounds_go.json")).unwrap();
    let mut session = Session::new();
    let mut failures = Vec::new();
    for case in cases.as_array().unwrap() {
        let sql = case["SQL"].as_str().unwrap();
        let Some(want) = case["Rows"].as_array() else {
            session.run(sql).unwrap();
            continue;
        };
        let want: Vec<&str> = want.iter().map(|row| row.as_str().unwrap()).collect();
        let got: Vec<String> = row_text(session.run(sql)).iter().map(|row| row.join(" ")).collect();
        if got != want {
            failures.push(format!("{sql}\n  got  {got:#?}\n  want {want:#?}"));
        }
    }
    assert!(failures.is_empty(), "{} cases\n{}", failures.len(), failures.join("\n"));
}

/// Go `buildDataSource` / `findBestTask4LogicalDataSource` (issue 39543): a
/// FOR UPDATE read in an explicit transaction keeps its TiKV paths whatever
/// `tidb_isolation_read_engines` says; every other read is filtered by it.
/// The results are a Go testkit's.
#[test]
fn a_for_update_read_in_an_explicit_txn_keeps_its_tikv_paths_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t(id int primary key, a int, key(a))",
        "insert into t values (1,1),(2,2)",
        "set tidb_isolation_read_engines = 'tiflash'",
    ] {
        session.run(sql).unwrap();
    }
    const NO_PATH: &str = "Internal : No access path for table 't' is found with \
                           'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tikv'. \
                           Please check tiflash replica";
    let refused = |session: &mut Session, sql: &str, help: &str| {
        let error = session.run(sql).unwrap_err().to_string();
        assert!(error.ends_with(&format!("{NO_PATH}{help}.")), "{sql}: {error}");
    };
    const STRICT: &str = " or check if the query is not readonly and sql mode is strict";
    let for_update = "select * from t where id = 1 for update";
    refused(&mut session, "select * from t where id = 1", "");
    refused(&mut session, for_update, STRICT);
    refused(&mut session, &format!("explain format = 'brief' {for_update}"), STRICT);

    session.run("begin").unwrap();
    refused(&mut session, "select * from t where id = 1", "");
    assert_eq!(row_text(session.run(for_update)), [["1", "1"]]);
    assert_eq!(row_text(session.run("select * from t where a = 1 for update")), [["1", "1"]]);
    assert_eq!(
        row_text(session.run(&format!("explain format = 'brief' {for_update}"))),
        [["Point_Get", "1.00", "root", "table:t", "handle:1, lock"]]
    );
    assert_eq!(
        row_text(session.run("explain format = 'brief' select * from t where a > 0 for update")),
        [
            ["SelectLock", "3333.33", "root", "", "for update 0"],
            ["└─IndexReader", "3333.33", "root", "", "index:IndexRangeScan"],
            [
                "  └─IndexRangeScan",
                "3333.33",
                "cop[tikv]",
                "table:t, index:a(a)",
                "range:(0,+inf], keep order:false, stats:pseudo"
            ],
        ]
    );
    session.run("update t set a = 3 where id = 1").unwrap();
    assert_eq!(
        row_text(session.run("select * from t for update")),
        [["2", "2"], ["1", "3"]]
    );
    session.run("rollback").unwrap();

    session.run("begin optimistic").unwrap();
    assert_eq!(row_text(session.run(for_update)), [["1", "1"]]);
    session.run("rollback").unwrap();

    // A pending `autocommit = 0` transaction is not explicit before it
    // activates.
    session.run("set autocommit = 0").unwrap();
    refused(&mut session, "select * from t where id = 2 for update", STRICT);
    refused(&mut session, "select * from t where id = 2 for update", STRICT);
    session.run("rollback").unwrap();
    session.run("set autocommit = 1").unwrap();

    session.run("set tidb_isolation_read_engines = 'tikv,tiflash'").unwrap();
    session.run("begin").unwrap();
    assert_eq!(
        row_text(session.run(&format!("explain format = 'brief' {for_update}"))),
        [["Point_Get", "1.00", "root", "table:t", "handle:1, lock"]]
    );
    session.run("rollback").unwrap();
}

/// Go `SessionVars.AllowDistinctAggPushDown` (`tidb_opt_distinct_agg_push_down`):
/// on, a DISTINCT aggregate prefers its cop candidate
/// (`applyLogicalAggregationHint`) and a stream aggregate skips the orders
/// its distinct arguments do not meet (`DistinctArgsMeetsProperty`); off, the
/// root candidate is preferred. Expected plans are Go's (gorun).
#[test]
fn distinct_agg_push_down_follows_the_session_switch_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT, b INT, c INT, KEY c(c))").unwrap();
    let plan = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")))
            .into_iter()
            .map(|row| row.join("|"))
            .collect()
    };
    session.run("SET @@session.tidb_opt_distinct_agg_push_down = 1").unwrap();
    assert_eq!(
        plan(&mut session, "SELECT count(distinct c) FROM t"),
        [
            "HashAgg|1.00|root||funcs:count(distinct test.t.c)->Column#6",
            "└─IndexReader|1.00|root||index:HashAgg",
            "  └─HashAgg|1.00|cop[tikv]||group by:test.t.c, ",
            "    └─IndexFullScan|10000.00|cop[tikv]|table:t, index:c(c)|keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan(&mut session, "SELECT /*+ STREAM_AGG() */ count(distinct a) FROM t GROUP BY c"),
        [
            "StreamAgg|8000.00|root||group by:test.t.c, funcs:count(distinct test.t.a)->Column#6",
            "└─Projection|10000.00|root||test.t.a, test.t.c",
            "  └─IndexLookUp|10000.00|root||",
            "    ├─IndexFullScan(Build)|10000.00|cop[tikv]|table:t, index:c(c)|keep order:true, stats:pseudo",
            "    └─TableRowIDScan(Probe)|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan(&mut session, "SELECT count(distinct c) FROM t GROUP BY c"),
        [
            "StreamAgg|8000.00|root||group by:test.t.c, funcs:count(distinct test.t.c)->Column#6",
            "└─IndexReader|8000.00|root||index:StreamAgg",
            "  └─StreamAgg|8000.00|cop[tikv]||group by:test.t.c, ",
            "    └─IndexFullScan|10000.00|cop[tikv]|table:t, index:c(c)|keep order:true, stats:pseudo",
        ]
    );
    session.run("CREATE TABLE t2(a INT, b INT, c INT, KEY c(c), KEY ca(c, a))").unwrap();
    assert_eq!(
        plan(&mut session, "SELECT count(distinct a) FROM t2 GROUP BY c"),
        [
            "HashAgg|8000.00|root||group by:test.t2.c, funcs:count(distinct test.t2.a)->Column#6",
            "└─IndexReader|8000.00|root||index:HashAgg",
            "  └─HashAgg|8000.00|cop[tikv]||group by:test.t2.a, test.t2.c, ",
            "    └─IndexFullScan|10000.00|cop[tikv]|table:t2, index:ca(c, a)|keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan(&mut session, "SELECT count(distinct b) FROM t2 GROUP BY c"),
        [
            "HashAgg|8000.00|root||group by:test.t2.c, funcs:count(distinct test.t2.b)->Column#6",
            "└─TableReader|8000.00|root||data:HashAgg",
            "  └─HashAgg|8000.00|cop[tikv]||group by:test.t2.b, test.t2.c, ",
            "    └─TableFullScan|10000.00|cop[tikv]|table:t2|keep order:false, stats:pseudo",
        ]
    );
    session.run("SET @@session.tidb_opt_distinct_agg_push_down = 0").unwrap();
    assert_eq!(
        plan(&mut session, "SELECT count(distinct c) FROM t"),
        [
            "HashAgg|1.00|root||funcs:count(distinct test.t.c)->Column#6",
            "└─IndexReader|10000.00|root||index:IndexFullScan",
            "  └─IndexFullScan|10000.00|cop[tikv]|table:t, index:c(c)|keep order:false, stats:pseudo",
        ]
    );
}

/// Go `doOptimize` takes `CascadesOptimize` under
/// `tidb_enable_cascades_planner`: the memo interns the two `SELECT 1`
/// derived tables' equal `TableDual`s as one group, whose best task both
/// parents take (`ImplementGroupAndCost`), so both print one plan id, and
/// the search draws fewer ids than `VolcanoOptimize`'s per-operator search.
/// Expected plans are Go's (gorun, both settings).
#[test]
fn cascades_planner_implements_the_memo_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT, b INT, c INT, KEY a(a), KEY b(b))").unwrap();
    let plan = |session: &mut Session| -> Vec<String> {
        row_text(session.run("EXPLAIN SELECT * FROM t, (SELECT 1 x) d1, (SELECT 1 y) d2"))
            .into_iter()
            .map(|row| row.join("|"))
            .collect()
    };
    let expected = |dual: &str, reader: &str, scan: &str| {
        vec![
            "Projection_18|10000.00|root||test.t.a, test.t.b, test.t.c, Column#6, Column#7".to_owned(),
            "└─HashJoin_20|10000.00|root||CARTESIAN inner join".to_owned(),
            "  ├─HashJoin_33(Build)|1.00|root||CARTESIAN inner join".to_owned(),
            "  │ ├─Projection_53(Build)|1.00|root||1->Column#7".to_owned(),
            format!("  │ │ └─TableDual_{dual}|1.00|root||rows:1"),
            "  │ └─Projection_47(Probe)|1.00|root||1->Column#6".to_owned(),
            "  │   └─TableDual_48|1.00|root||rows:1".to_owned(),
            format!("  └─TableReader_{reader}(Probe)|10000.00|root||data:TableFullScan_{scan}"),
            format!("    └─TableFullScan_{scan}|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo"),
        ]
    };
    assert_eq!(plan(&mut session), expected("54", "64", "63"));
    session.run("SET @@tidb_enable_cascades_planner = 1").unwrap();
    assert_eq!(plan(&mut session), expected("48", "63", "62"));
}

/// Two equal children share one memo group. Go checks that a group's parent is
/// new with `intest.Assert`, so only in test builds; a server answers.
#[test]
fn cascades_planner_takes_equal_children() {
    let mut session = Session::new();
    session.run("SET @@tidb_enable_cascades_planner = 1").unwrap();
    tidb_intest::set_in_test(false);
    let rows = row_text(session.run("(SELECT 1) UNION ALL (SELECT 1)"));
    tidb_intest::set_in_test(true);
    assert_eq!(rows, [["1"], ["1"]]);
}

/// Go `cascades_test.go`'s `TestCascadesDrive` and
/// `TestXFormedOperatorShouldDeriveTheirStatsOwn`: the cascades planner
/// answers a dual query, and the semi-join an `EXISTS` decorrelates to
/// plans the same under both optimizers, hinted or not, with analyzed
/// statistics.
#[test]
fn cascades_planner_plans_like_volcano_as_go_tests() {
    let mut session = Session::new();
    session.run("SET @@tidb_enable_cascades_planner = 1").unwrap();
    session.run("CREATE TABLE t0(a INT NOT NULL, b INT NOT NULL, KEY(a, b))").unwrap();
    session.run("INSERT INTO t0 VALUES (1,1),(1,2),(2,1),(2,2),(1,1)").unwrap();
    assert_eq!(row_text(session.run("SELECT 1")), vec![vec!["1".to_owned()]]);
    let brief = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")))
            .into_iter()
            .map(|row| row.join("|"))
            .collect()
    };
    assert_eq!(
        brief(&mut session, "SELECT 1"),
        ["Projection|1.00|root||1->Column#1", "└─TableDual|1.00|root||rows:1"]
    );

    session.run("CREATE TABLE t1 (a1 INT DEFAULT NULL, b1 INT DEFAULT NULL, c1 INT DEFAULT NULL)").unwrap();
    session.run("CREATE TABLE t2 (a2 INT DEFAULT NULL, b2 INT DEFAULT NULL, KEY idx (a2))").unwrap();
    session
        .run("INSERT INTO t1 (a1, b1, c1) VALUES (1, 2, 3), (4, NULL, 5), (NULL, 6, 7), (8, 9, NULL), (10, 11, 12)")
        .unwrap();
    session.run("INSERT INTO t2 VALUES (1,1),(2,2),(3,3)").unwrap();
    for _ in 0..10 {
        session.run("INSERT INTO t2 SELECT * FROM t2").unwrap();
    }
    session.run("ANALYZE TABLE t1, t2").unwrap();
    for hint in ["", "/*+ inl_join(tab, t2@sel_2) */", "/*+ inl_hash_join(tab, t2@sel_2) */", "/*+ hash_join(tab, t2@sel_2) */"] {
        if hint.contains("hash_join(") && !hint.contains("inl_") {
            session.run("SET tidb_hash_join_version = optimized").unwrap();
        }
        let sql = format!("SELECT {hint} 1 FROM t1 AS tab WHERE (EXISTS(SELECT 1 FROM t2 WHERE a2 = a1))");
        session.run("SET @@tidb_enable_cascades_planner = 0").unwrap();
        let volcano = brief(&mut session, &sql);
        session.run("SET @@tidb_enable_cascades_planner = 1").unwrap();
        assert_eq!(brief(&mut session, &sql), volcano, "{sql}");
    }
}

/// Go `TestIssues` (`planner/core/issuetest/planner_issue_test.go`,
/// issue-72560): `ORDER BY NULL - c` / `c + NULL` is NULL for every row and
/// must not take the index order; a non-NULL constant (`1 - c`) still serves
/// the order from the index with no Sort (Go
/// `GetPropByOrderByItemsContainScalarFunc` / `GetSingleColumn`); and a
/// parameter that may become NULL keeps the Sort in the cached plan.
#[test]
fn order_by_null_constant_arithmetic_does_not_use_the_index_order() {
    let mut session = Session::new();
    for sql in [
        "create table t (id int primary key, c int not null, key i(c))",
        "insert into t values (1, 30), (2, 10), (3, 20)",
        "analyze table t",
    ] {
        session.run(sql).unwrap();
    }
    let ids = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(sql)).into_iter().map(|row| row[0].clone()).collect()
    };
    for order_by in ["null-c desc, id", "null-c, id", "c-null, id", "null+c desc, id", "c+null, id"] {
        for hint in ["use index(i)", "ignore index(i)"] {
            let sql = format!("select /* issue:72560 */ id from t {hint} order by {order_by}");
            assert_eq!(ids(&mut session, &sql), ["1", "2", "3"], "{sql}");
        }
    }
    let query = "select /* issue:72560 */ id from t use index(i) order by 1-c desc, id";
    assert_eq!(ids(&mut session, query), ["2", "3", "1"]);
    let plan = row_text(session.run(&format!("explain format = 'brief' {query}")))
        .into_iter()
        .map(|row| row.join("\t"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("index:i(c)"), "{plan}");
    assert!(plan.contains("keep order:true"), "{plan}");
    assert!(!plan.contains("Sort"), "{plan}");

    session.run("set @@tidb_enable_prepared_plan_cache = 1").unwrap();
    session
        .run("prepare s from 'select /* issue:72560 */ id from t use index(i) order by nullif(?, 0) - c desc, id'")
        .unwrap();
    session.run("set @p = 1").unwrap();
    assert_eq!(ids(&mut session, "execute s using @p"), ["2", "3", "1"]);
    assert_eq!(ids(&mut session, "execute s using @p"), ["2", "3", "1"]);
    assert_eq!(ids(&mut session, "select @@last_plan_from_cache"), ["1"]);
    session.run("set @p = 0").unwrap();
    assert_eq!(ids(&mut session, "execute s using @p"), ["1", "2", "3"]);
    assert_eq!(ids(&mut session, "select @@last_plan_from_cache"), ["1"]);
}

/// Go `TestPartialIndexInvalidTimestampRange` (2a6eaa16c20): a partial
/// index whose predicate has an invalid TIMESTAMP bound is not proven
/// implied by an unrelated range, since its range is only a superset; an
/// exactly matching predicate still selects it.
#[test]
fn test_partial_index_invalid_timestamp_range() {
    let mut tk = Session::new();
    for sql in [
        "set time_zone = 'UTC'",
        "set sql_mode = 'ALLOW_INVALID_DATES'",
        "create table t_invalid_timestamp (k int, ts timestamp, index idx(k) where ts < '0000-00-00 12:00:00')",
        "insert into t_invalid_timestamp values (0, '0000-00-00 00:00:00'), (1, '2017-03-01 00:00:00')",
    ] {
        tk.run(sql).unwrap();
    }
    let rows = |tk: &mut Session, sql: &str| row_text(tk.run(sql));
    assert_eq!(rows(&mut tk, "select k from t_invalid_timestamp ignore index (idx) where ts >= '2017-03-01'"), [["1"]]);
    assert_eq!(rows(&mut tk, "select k from t_invalid_timestamp force index (idx) where ts >= '2017-03-01'"), [["1"]]);
    let plan = format!("{:?}", rows(&mut tk, "explain select k from t_invalid_timestamp force index (idx) where ts >= '2017-03-01'"));
    assert!(!plan.contains("index:idx"), "{plan}");

    // Exact predicate matching remains valid even when its range is approximate.
    assert_eq!(rows(&mut tk, "select k from t_invalid_timestamp force index (idx) where ts < '0000-00-00 12:00:00'"), [["0"]]);
    let plan = format!("{:?}", rows(&mut tk, "explain select k from t_invalid_timestamp force index (idx) where ts < '0000-00-00 12:00:00'"));
    assert!(plan.contains("index:idx"), "{plan}");
}

/// Go `TestInvalidTimestampRange` (2a6eaa16c20): a calendar-invalid date
/// bound on a TIMESTAMP index column (near a DST transition, day zero, month
/// zero, correlated or constant) answers through the index exactly what the
/// table scan answers -- the range widens and the predicate stays a filter.
#[test]
fn test_invalid_timestamp_range() {
    let rows = |session: &mut Session, sql: &str| {
        let result = session.run(sql);
        if let Err(error) = &result {
            panic!("{sql}: {error:?}");
        }
        row_text(result)
    };

    // invalidDateNearDST
    let mut tk = Session::new();
    for sql in [
        "set time_zone = 'Europe/London'",
        "create table dst_range (k int, ts timestamp, index idx_ts(ts), index idx(k, ts))",
        "insert into dst_range values (0, '2024-03-31 00:00:00'), (1, '2024-03-31 00:00:00'), (1, '2024-03-31 03:00:00')",
    ] {
        tk.run(sql).unwrap();
    }
    for mode in ["DEFAULT", "'ALLOW_INVALID_DATES'"] {
        tk.run(&format!("set sql_mode = {mode}")).unwrap();
        for bound in ["'2024-04-00'", "cast('2024-04-00' as datetime)", "'0000-00-00 00:00:00'"] {
            for op in ["<", "<=", "=", "!=", ">=", ">"] {
                let query = |hint: &str| format!("select ts from dst_range {hint} where k = 1 and ts {op} {bound} order by ts");
                let expected = rows(&mut tk, &query("ignore index(idx_ts, idx)"));
                if op == "<" && bound == "'2024-04-00'" {
                    assert_eq!(expected, [["2024-03-31 00:00:00"], ["2024-03-31 03:00:00"]]);
                }
                for index in ["idx_ts", "idx"] {
                    assert_eq!(rows(&mut tk, &query(&format!("force index({index})"))), expected, "{mode} {bound} {op} {index}");
                }
            }
        }
    }

    // correlated
    for zone in ["UTC", "+00:00", "+08:00", "America/Goose_Bay"] {
        for index in ["index idx(ts)", "index idx(k,ts,n)", "primary key(k,ts,n) clustered"] {
            let mut tk = Session::new();
            for sql in [
                "set sql_mode='ALLOW_INVALID_DATES'".to_owned(),
                format!("set time_zone='{zone}'"),
                "create table cor_outer(id int primary key, d datetime)".to_owned(),
                "insert into cor_outer values (1,'2017-02-28'),(2,'2017-02-30'),(3,'2017-03-01'),(4,'2017-03-00'),(5,NULL),(6,'0000-00-00')".to_owned(),
                format!("create table cor_inner(k int, ts timestamp(6), n int,{index})"),
                "create table cor_plain(k int, ts timestamp(6), n int)".to_owned(),
                "insert into cor_inner values (1,'2017-02-28',1),(1,'2017-03-01',1),(1,'2017-03-01',2),(2,'2017-03-01',1),(1,'0000-00-00',1)".to_owned(),
                "insert into cor_plain select * from cor_inner".to_owned(),
            ] {
                tk.run(&sql).unwrap();
            }
            let hint = if index.starts_with("primary") { "primary" } else { "idx" };
            if index == "index idx(k,ts,n)" {
                for order in ["asc", "desc"] {
                    let query = format!(
                        "select o.id,(select /*+ NO_DECORRELATE() */ i.n from cor_inner i force index(idx) where i.k=1 and i.ts=o.d order by i.n {order} limit 1) from cor_outer o order by o.id"
                    );
                    let baseline = query.replace("cor_inner i force index(idx)", "cor_plain i");
                    let third = if order == "desc" { "2" } else { "1" };
                    let expected = [["1", "1"], ["2", "NULL"], ["3", third], ["4", "NULL"], ["5", "NULL"], ["6", "1"]];
                    assert_eq!(rows(&mut tk, &baseline), expected, "{zone} {order} baseline");
                    assert_eq!(rows(&mut tk, &query), expected, "{zone} {order}");
                    let plan_rows = rows(&mut tk, &format!("explain format='brief' {query}"));
                    let plan = format!("{plan_rows:?}");
                    assert!(plan.contains("IndexRangeScan"), "{plan}");
                    assert!(plan.contains("table:i, index:idx(k, ts, n)"), "{plan}");
                    assert!(
                        plan.contains("range: decided by [eq(test.cor_inner.k, 1) eq(test.cor_inner.ts, test.cor_outer.d)]"),
                        "{plan}"
                    );
                    if order == "asc" {
                        // ConstCols lets the scan provide n's order after the
                        // two equality columns.
                        assert!(!plan.contains("Sort") && !plan.contains("TopN"), "{plan}");
                        for row in &plan_rows {
                            if row[0].contains("IndexRangeScan") {
                                assert!(format!("{row:?}").contains("keep order:true"), "{plan}");
                            }
                        }
                    } else {
                        assert!(plan.contains("TopN"), "{plan}");
                        assert!(plan.contains("test.cor_inner.n:desc, offset:0, count:1"), "{plan}");
                    }
                }
            }
            for op in ["=", "<", "<=", ">", ">=", "!="] {
                for body in ["count(*)", "min(i.ts)", "i.ts"] {
                    let limit = if body == "i.ts" { " order by i.ts limit 1" } else { "" };
                    let query = format!(
                        "select o.id,(select /*+ NO_DECORRELATE() */ {body} from cor_inner i force index({hint}) where i.k=1 and i.ts {op} o.d and i.n=1{limit}) from cor_outer o order by o.id"
                    );
                    let baseline = query.replace(&format!("cor_inner i force index({hint})"), "cor_plain i");
                    let expected = rows(&mut tk, &baseline);
                    assert_eq!(rows(&mut tk, &query), expected, "{zone} {index} {op} {body}");
                }
            }
        }
    }

    // constant bounds over several zones
    for zone in ["UTC", "+00:00", "Etc/UTC", "+08:00", "-05:00", "America/New_York"] {
        let mut tk = Session::new();
        for sql in [
            format!("set time_zone = '{zone}'"),
            "set sql_mode = 'ALLOW_INVALID_DATES'".to_owned(),
            "create table timestamp_range (k int, ts timestamp(6) null, index idx(k, ts), index ts_idx(ts))".to_owned(),
            "insert into timestamp_range values (0, '2017-02-28 00:00:00'), (1, '2017-02-28 00:00:00'), \
             (1, '2017-02-28 23:59:59.999999'), (1, '2017-03-01 00:00:00'), (1, '2017-03-02 00:00:00'), \
             (2, '2017-03-01 00:00:00'), (1, '0000-00-00 00:00:00'), (1, null)".to_owned(),
        ] {
            tk.run(&sql).unwrap();
        }
        for bound in ["cast('2017-02-30' as date)", "cast('2017-03-00 12:00:00' as datetime)", "cast('2017-00-10' as date)"] {
            for op in ["<", "<=", ">", ">=", "=", "!=", "<=>"] {
                let query = |hint: &str| format!("select k, ts from timestamp_range {hint} where k = 1 and ts {op} {bound} order by k, ts");
                let expected = rows(&mut tk, &query("ignore index (idx, ts_idx)"));
                for idx in ["idx", "ts_idx"] {
                    assert_eq!(rows(&mut tk, &query(&format!("force index ({idx})"))), expected, "{zone} {bound} {op} {idx}");
                }
            }
        }
        for predicate in [
            "k = 1 and ts >= cast('2017-02-28' as datetime) and ts < cast('2017-02-30' as date)",
            "k = 1 and ts >= cast('2017-02-30' as date) and ts < cast('2017-03-02' as datetime)",
            "k = 1 and ts in (cast('2017-02-30' as date), cast('2017-03-01' as date))",
            "k = 1 and (ts < cast('2017-02-30' as date) or ts >= cast('2017-03-02' as date))",
            "(k = 1 and ts < cast('2017-02-30' as date)) or (k = 2 and ts >= cast('2017-03-00' as date))",
        ] {
            let query = |hint: &str| format!("select k, ts from timestamp_range {hint} where {predicate} order by k, ts");
            let expected = rows(&mut tk, &query("ignore index (idx, ts_idx)"));
            assert_eq!(rows(&mut tk, &query("force index (idx)")), expected, "{zone} {predicate}");
        }
    }
}

/// Go `TestCorColEqProvidesIndexOrder` (684ced8facb): an
/// `index_col = correlated_col` access equality pins that column per
/// execution, so the index columns after it satisfy an ORDER BY -- a Limit
/// over an ordered scan replaces the TopN. A correlated range does not.
#[test]
fn test_cor_col_eq_provides_index_order() {
    let mut tk = Session::new();
    for sql in [
        "create table tc (k1 bigint unsigned not null, k2 bigint unsigned not null, v int not null, \
         primary key (k1, k2) clustered, key ik (k1, v, k2))",
        "insert into tc values (1,10,1),(1,20,1),(2,30,1),(2,40,0),(3,50,0)",
    ] {
        tk.run(sql).unwrap();
    }
    // The operator name, task and operator info of each explain row.
    let explain_of = |tk: &mut Session, sql: &str| -> Vec<String> {
        row_text(tk.run(&format!("explain format='plan_tree' {sql}")))
            .into_iter()
            .map(|row| format!("{} {} {}", row[0], row[1], row[3]))
            .collect()
    };
    let has_operator = |infos: &[String], substrs: &[&str]| {
        infos.iter().any(|row| substrs.iter().all(|substr| row.contains(substr)))
    };
    // The subquery reads a single row from an ordered scan rather than
    // sorting the whole matched range.
    let require_early_stop_plan = |infos: &[String], scan_op: &str| {
        assert!(has_operator(infos, &[scan_op, "keep order:true"]), "{scan_op} should keep order: {infos:?}");
        assert!(has_operator(infos, &["Limit", "cop[tikv]", "count:1"]), "{infos:?}");
        assert!(has_operator(infos, &["Limit", "root", "count:1"]), "{infos:?}");
        assert!(!has_operator(infos, &["TopN"]), "the sort should be eliminated: {infos:?}");
    };
    let rows = |tk: &mut Session, sql: &str| row_text(tk.run(sql));

    let min_over_pk = "select (select /*+ NO_DECORRELATE() */ min(t2.k2) from tc t2 use index (`primary`) \
                       where t1.k1 = t2.k1) from tc t1";
    require_early_stop_plan(&explain_of(&mut tk, min_over_pk), "TableRangeScan");
    assert_eq!(rows(&mut tk, &format!("{min_over_pk} order by 1")), [["10"], ["10"], ["30"], ["30"], ["50"]]);

    let min_over_idx = "select (select /*+ NO_DECORRELATE() */ min(t2.k2) from tc t2 use index (ik) \
                        where t1.k1 = t2.k1 and t2.v = 1) from tc t1";
    require_early_stop_plan(&explain_of(&mut tk, min_over_idx), "IndexRangeScan");
    assert_eq!(rows(&mut tk, &format!("{min_over_idx} order by 1")), [["NULL"], ["10"], ["10"], ["30"], ["30"]]);

    let limit_over_pk = "select (select /*+ NO_DECORRELATE() */ t2.k2 from tc t2 use index (`primary`) \
                         where t1.k1 = t2.k1 order by t2.k2 limit 1) from tc t1";
    require_early_stop_plan(&explain_of(&mut tk, limit_over_pk), "TableRangeScan");
    assert_eq!(rows(&mut tk, &format!("{limit_over_pk} order by 1")), [["10"], ["10"], ["30"], ["30"], ["50"]]);

    for sql in [
        "create table tr (a int, b int, c int, d int, key idx (b, c, d))",
        "insert into tr values (1,1,1,4),(2,1,2,3),(3,1,3,2),(4,2,1,1)",
    ] {
        tk.run(sql).unwrap();
    }
    let min_after_range = "select (select /*+ NO_DECORRELATE() */ min(t2.d) from tr t2 use index (idx) \
                           where t2.b = t1.b and t2.c < t1.c) from tr t1";
    let infos = explain_of(&mut tk, min_after_range);
    assert!(has_operator(&infos, &["TopN"]), "a correlated range must not claim order on later columns: {infos:?}");
    assert_eq!(rows(&mut tk, &format!("{min_after_range} order by 1")), [["NULL"], ["NULL"], ["3"], ["4"]]);
}

/// Go `TestPartialUniqueIndexDoesNotImplyGlobalUniqueness` (3045c5aad75): a
/// partial unique index guarantees uniqueness only among the rows its
/// condition admits, so it is no key of the relation -- not for DISTINCT or
/// GROUP BY elimination, outer join elimination, max-one-row, or
/// ONLY_FULL_GROUP_BY.
#[test]
fn test_partial_unique_index_does_not_imply_global_uniqueness() {
    let mut tk = Session::new();
    let rows = |tk: &mut Session, sql: &str| {
        let result = tk.run(sql);
        if let Err(error) = &result {
            panic!("{sql}: {error:?}");
        }
        row_text(result)
    };
    let plan = |tk: &mut Session, sql: &str| format!("{:?}", rows(tk, &format!("explain format = 'plan_tree' {sql}")));
    tk.run(
        "create table partial_unique (id bigint primary key, domain varchar(253) not null, \
         deleted_at datetime null, unique index uk_domain_active(domain) where deleted_at is null)",
    )
    .unwrap();
    tk.run(
        "insert into partial_unique values (1, 'example.com', null), (2, 'example.com', '2026-01-01'), \
         (3, 'example.com', '2026-01-02'), (4, 'example.com', '2026-01-03')",
    )
    .unwrap();

    assert_eq!(rows(&mut tk, "select count(distinct domain) from partial_unique"), [["1"]]);
    assert!(plan(&mut tk, "select count(distinct domain) from partial_unique").contains("Agg"));
    assert_eq!(rows(&mut tk, "select distinct domain from partial_unique"), [["example.com"]]);
    assert!(plan(&mut tk, "select distinct domain from partial_unique").contains("Agg"));
    assert_eq!(rows(&mut tk, "select domain, count(*) from partial_unique group by domain"), [["example.com", "4"]]);
    assert!(plan(&mut tk, "select domain, count(*) from partial_unique group by domain").contains("Agg"));

    tk.run("create table partial_outer (id bigint primary key, domain varchar(253) not null)").unwrap();
    tk.run("insert into partial_outer values (1, 'example.com')").unwrap();
    assert_eq!(
        rows(
            &mut tk,
            "select o.id from partial_outer o left join partial_unique i on o.domain = i.domain and i.deleted_at is not null"
        ),
        [["1"], ["1"], ["1"]]
    );
    let error = tk
        .run("select (select i.id from partial_unique i where i.domain = o.domain and i.deleted_at is not null) from partial_outer o")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!((error.code, error.message.as_str()), (1242, "Subquery returns more than 1 row"));
    assert_eq!(
        rows(
            &mut tk,
            "select o.id from partial_outer o left join partial_unique i on o.domain = i.domain order by o.id limit 2 offset 1"
        ),
        [["1"], ["1"]]
    );

    tk.run("set @@session.sql_mode = 'ONLY_FULL_GROUP_BY'").unwrap();
    for enabled in ["off", "on"] {
        tk.run(&format!("set @@session.tidb_enable_new_only_full_group_by_check = {enabled}")).unwrap();
        let error = tk.run("select domain, id from partial_unique group by domain").unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1055, "{enabled}: {}", error.message);
    }

    assert!(plan(
        &mut tk,
        "select * from partial_unique use index(uk_domain_active) where domain = 'example.com' and deleted_at is null"
    )
    .contains("uk_domain_active"));
    assert_eq!(
        rows(&mut tk, "select id from partial_unique use index(uk_domain_active) where domain = 'example.com' and deleted_at is null"),
        [["1"]]
    );
    assert!(!plan(&mut tk, "select * from partial_unique use index(uk_domain_active) where domain = 'example.com'")
        .contains("uk_domain_active"));
    assert_eq!(
        rows(&mut tk, "select id from partial_unique use index(uk_domain_active) where domain = 'example.com' order by id"),
        [["1"], ["2"], ["3"], ["4"]]
    );

    tk.run("create table partial_composite (a int null, b int not null, c int, unique index uk_ab_active(a, b) where c = 1)").unwrap();
    tk.run("insert into partial_composite values (1, 1, 1), (1, 1, 2), (1, 1, 3), (null, 1, 1), (null, 1, 2)").unwrap();
    assert_eq!(
        rows(&mut tk, "select a, b, count(*) from partial_composite group by a, b order by a"),
        [["NULL", "1", "2"], ["1", "1", "3"]]
    );
    assert_eq!(
        rows(&mut tk, "select a, b, count(*) from partial_composite where a is not null group by a, b"),
        [["1", "1", "3"]]
    );

    tk.run("create table regular_keys (id int primary key, a int not null unique, payload int)").unwrap();
    tk.run("insert into regular_keys values (1, 10, 100), (2, 20, 200)").unwrap();
    for enabled in ["off", "on"] {
        tk.run(&format!("set @@session.tidb_enable_new_only_full_group_by_check = {enabled}")).unwrap();
        assert_eq!(rows(&mut tk, "select a, payload from regular_keys group by a order by a"), [["10", "100"], ["20", "200"]]);
        assert_eq!(rows(&mut tk, "select id, payload from regular_keys group by id order by id"), [["1", "100"], ["2", "200"]]);
    }
}

/// Go `TestNaturalJoinWithCorrelatedSubquery`'s "nested filtering apply"
/// (e343a53e558): a true Selection over a chain of Applies is pruned only
/// when every Apply in the chain is an outer join; a filtering (semi) Apply
/// below keeps the chain.
#[test]
fn test_nested_filtering_apply_is_not_pruned() {
    let mut tk = Session::new();
    let rows = |tk: &mut Session, sql: &str| {
        let result = tk.run(sql);
        if let Err(error) = &result {
            panic!("{sql}: {error:?}");
        }
        row_text(result)
    };
    tk.run("create table t(c1 int, c2 int)").unwrap();
    tk.run("insert into t values(null,null),(-7,null)").unwrap();
    let predicate = "(o.c2 in(select i.c1 from t i where o.c1 is not null)) and ((o.c1 in(select 1 from t)) or true)";
    assert!(rows(&mut tk, &format!("select o.c2 from t o where {predicate}")).is_empty());
    assert_eq!(
        rows(&mut tk, &format!("select o.c2 from t o where not({predicate}) or ({predicate}) is null")),
        [["NULL"], ["NULL"]]
    );
    tk.run("insert into t values(1,1)").unwrap();
    assert_eq!(rows(&mut tk, &format!("select o.c2 from t o where {predicate}")), [["1"]]);
    for (condition, count) in [
        ("exists(select 1 from t i where i.c1=o.c1)", "2"),
        ("not exists(select 1 from t i where i.c1=o.c1)", "1"),
        ("o.c2 not in(select i.c1 from t i where o.c1 is not null)", "1"),
    ] {
        assert_eq!(
            rows(&mut tk, &format!("select count(*) from t o where ({condition}) and ((o.c1 in(select 1 from t)) or true)")),
            [[count]],
            "{condition}"
        );
    }
}

/// Go `TestRuleAggElimination4Join`'s rows from d8f573642c6: a binary unique key
/// admits both 'A' and 'a', and a case-insensitive join matches both to the
/// same l.id, so the join keeps no key from r's side -- COUNT(*) counts both
/// matches in either inner join order and when l is the preserved side.
#[test]
fn test_rule_agg_elimination_4_join_collation() {
    let mut tk = Session::new();
    tk.run("create table l (id int primary key, s varchar(10) collate utf8mb4_general_ci)").unwrap();
    tk.run("create table r (s varchar(10) collate utf8mb4_bin not null unique)").unwrap();
    tk.run("insert into l values (1, 'a')").unwrap();
    tk.run("insert into r values ('A'), ('a')").unwrap();
    for sql in [
        "select l.id, count(*) from l join r on l.s collate utf8mb4_general_ci = r.s group by l.id",
        "select l.id, count(*) from r join l on r.s = l.s collate utf8mb4_general_ci group by l.id",
        "select l.id, count(*) from l left join r on l.s collate utf8mb4_general_ci = r.s group by l.id",
    ] {
        assert_eq!(row_text(tk.run(sql)), [["1", "2"]], "{sql}");
    }
}

/// Go `TestUnionAllCorrelatedQuantifiedPredicate` (2b2fddf8b68): a
/// correlated quantified predicate over a UNION ALL view plans and answers
/// (Go's UNION ALL FD set had a nil expression map).
#[test]
fn test_union_all_correlated_quantified_predicate() {
    let mut tk = Session::new();
    let rows = |tk: &mut Session, sql: &str| {
        let result = tk.run(sql);
        if let Err(error) = &result {
            panic!("{sql}: {error:?}");
        }
        row_text(result)
    };
    tk.run("create table t_union_fd (id bigint)").unwrap();
    tk.run("create view v_union_fd as select * from t_union_fd union all select * from t_union_fd").unwrap();
    let query = "select 1 from v_union_fd as t1 where (t1.id < all (select 1)) in (select t1.id)";
    assert!(rows(&mut tk, query).is_empty());
    rows(&mut tk, &format!("explain {query}"));
    let corr_all_query = "select t1.id from v_union_fd as t1 where t1.id <= all (select t1.id)";
    assert!(rows(&mut tk, corr_all_query).is_empty());
    rows(&mut tk, &format!("explain {corr_all_query}"));
    tk.run("insert into t_union_fd values (null), (-1), (0), (1), (2)").unwrap();
    assert!(rows(&mut tk, query).is_empty());
    assert_eq!(
        rows(&mut tk, "select t1.id from v_union_fd as t1 where (t1.id <= all (select 1)) in (select t1.id)"),
        [["1"], ["1"]]
    );
    let mut sorted = rows(&mut tk, corr_all_query);
    sorted.sort();
    assert_eq!(sorted, [["-1"], ["-1"], ["0"], ["0"], ["1"], ["1"], ["2"], ["2"]]);
}

/// Go `TestUnionStringCastLength` (3a3d5ef359b): a pure NULL branch makes the
/// union nullable without changing its value type, and one branch's CAST
/// does not narrow the shared UNION type or the other branches' casts.
#[test]
fn test_union_string_cast_length() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table union_text(v longtext)");
    tk.must_query("select 2 in (select 5 union select null)").check(["<nil>"]);
    tk.must_query("select 2 in (select null union select 5)").check(["<nil>"]);
    tk.must_exec("create view nullable_union as select 'a' c union all select null");
    tk.must_query("show fields from nullable_union").check(["c varchar(1) YES  <nil> "]);
    tk.must_exec("drop view nullable_union");
    tk.must_exec("create view nullable_union as select null c union select 'a'");
    tk.must_query("show fields from nullable_union").check(["c varchar(1) YES  <nil> "]);
    tk.must_exec("drop view nullable_union");
    tk.must_exec("insert into union_text values(repeat('z',1592)),(repeat('界',600)),(null)");
    tk.must_query("select 2 in (select 5 union select null) from union_text").check(["<nil>", "<nil>", "<nil>"]);
    let short = "select cast('q' as char(255)) as v where false";
    let text = "select v from union_text";
    let numeric = "select cast(10 as double)*cast(10 as double) as v where false";
    let z = "z".repeat(1592);
    let jie = "界".repeat(600);
    for sql in [
        format!("{short} union all {text} union all {numeric}"),
        format!("{numeric} union all {short} union all {text}"),
        format!("({short} union all {text}) union all {numeric}"),
    ] {
        // Go `tk.Exec(sql)` and `rs.Fields()`.
        let (result, error) = tk.exec_rs(&sql);
        assert!(error.is_none(), "{sql}: {error:?}");
        let field_type = &result.fields()[0].field_type;
        let flen = field_type.flen.map_or_else(
            || tidb_mysql::util::get_default_field_length_and_decimal(field_type.code.mysql_type()).0,
            i64::from,
        );
        assert!(flen >= 1592, "{sql}: flen {flen}");
        result.sort().check(["<nil>", z.as_str(), jie.as_str()]);
    }
    tk.must_query(
        "select char_length(v) from (select cast('q' as char(255)) v where false union all select repeat('z',1592) \
         union all select cast(10 as double)*cast(10 as double) where false)u",
    )
    .check(["1592"]);
}

/// Go `TestIndexJoin...`'s "prefix index inner aggregation" (710e9404923):
/// an ordered parent (StreamAgg over a semi join's probe) does not take an
/// index-join probe that cannot keep order, so the answers stay complete.
#[test]
fn test_prefix_index_inner_aggregation() {
    let mut tk = Session::new();
    for (column_type, index_column) in [("blob(54)", "c0(58)"), ("blob(54)", "c0(11)"), ("varbinary(54)", "c0")] {
        for sql in [
            format!("create table t0(c0 {column_type} not null)"),
            format!("create table t1(c0 {column_type} not null)"),
            "insert into t0 values (unhex('')),(unhex('')),(unhex('302E36313136373338343339313134343736')),(unhex('2D5E097B69')),(unhex('2D31353234393434393733')),(unhex('3147')),(unhex('')),(unhex('534A4959EC92A54F5075'))".to_owned(),
            format!("insert into t1 values {}('-1524944973')", "(''),".repeat(32)),
            format!("create index i0 on t0({index_column})"),
            "analyze table t0,t1".to_owned(),
            "drop stats t0".to_owned(),
            "drop stats t1".to_owned(),
        ] {
            tk.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        let mut expected = vec![vec![String::new()]; 33];
        expected[32] = vec!["-1524944973".to_owned()];
        expected.sort();
        for sql in [
            "select t1.c0 from t1 where t1.c0 in (select t0.c0 from t0)",
            "select ref0 from (select t1.c0 as ref0,t1.c0 in (select t0.c0 from t0) as ref1 from t1) s where ref1",
        ] {
            let mut got = row_text(tk.run(sql));
            got.sort();
            assert_eq!(got, expected, "{column_type} {index_column}: {sql}");
        }
        tk.run("drop table t0,t1").unwrap();
    }
}

/// Go master `partialindex.test`'s index-join cases (b7806e885b0, issue
/// 69524): a partial index whose predicate the join implies serves an
/// IndexJoin probe -- inner and left outer equality joins on `idx1(a) where
/// a is not null` -- while one the join does not imply (`idx2(b) where b >
/// 2`) or a NULL-safe equality leaves a HashJoin.
#[test]
fn partial_indexes_serve_index_join_probes_their_predicate_admits() {
    let mut session = Session::new();
    for sql in [
        "create table t (a int, b int, c int, index idx1(a) where a is not null, index idx2(b) where b > 2, unique index idx3(c) where b > 10)",
        "create table tt (a int, b int, c int, index idx1(a), index idx2(b), unique index idx3(c))",
    ] {
        session.run(sql).unwrap();
    }
    let plan = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(&format!("explain format='plan_tree' {sql}")))
            .into_iter()
            .map(|row| format!("{} {}", row[0], row[2]))
            .collect()
    };
    assert_eq!(
        plan(&mut session, "select /*+ inl_join(t2) */ t1.a, t2.b from t t1, t t2 where t1.a=t2.b"),
        [
            "HashJoin ",
            "├─TableReader(Build) ",
            "│ └─Selection ",
            "│   └─TableFullScan table:t2",
            "└─IndexReader(Probe) ",
            "  └─IndexFullScan table:t1, index:idx1(a)",
        ]
    );
    assert_eq!(
        plan(&mut session, "select /*+ inl_join(t2) */ t1.a, t2.b from tt t1, tt t2 where t1.a=t2.b"),
        [
            "IndexJoin ",
            "├─IndexReader(Build) ",
            "│ └─IndexFullScan table:t1, index:idx1(a)",
            "└─IndexReader(Probe) ",
            "  └─Selection ",
            "    └─IndexRangeScan table:t2, index:idx2(b)",
        ]
    );
    session.run("insert into t values (1, 100, 10), (2, 200, 20), (null, 999, 30)").unwrap();
    let join_probe = |join: &str| {
        vec![
            "Projection ".to_owned(),
            "└─Sort ".to_owned(),
            format!("  └─{join} "),
            "    ├─TableReader(Build) ".to_owned(),
        ]
    };
    let inner = plan(
        &mut session,
        "select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 join t t2 on t1.a = t2.a order by t1.c",
    );
    assert_eq!(inner[..4], join_probe("IndexJoin")[..]);
    assert_eq!(inner.last().unwrap(), "        └─IndexRangeScan table:t2, index:idx1(a)");
    assert_eq!(
        row_text(session.run("select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 join t t2 on t1.a = t2.a order by t1.c")),
        vec![vec!["1", "100", "1"], vec!["2", "200", "2"]]
    );
    let left = plan(
        &mut session,
        "select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 left join t t2 on t1.a = t2.a order by t1.c",
    );
    assert_eq!(left[..4], join_probe("IndexJoin")[..]);
    assert_eq!(left.last().unwrap(), "        └─IndexRangeScan table:t2, index:idx1(a)");
    assert_eq!(
        row_text(session.run("select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 left join t t2 on t1.a = t2.a order by t1.c")),
        vec![vec!["1", "100", "1"], vec!["2", "200", "2"], vec!["NULL", "999", "NULL"]]
    );
    let null_safe = plan(
        &mut session,
        "select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 join t t2 on t1.a <=> t2.a order by t1.c, t2.a",
    );
    assert_eq!(null_safe[..4], join_probe("HashJoin")[..]);
    assert_eq!(
        row_text(session.run("select /*+ inl_join(t2) */ t1.a, t1.b, t2.a from t t1 join t t2 on t1.a <=> t2.a order by t1.c, t2.a")),
        vec![vec!["1", "100", "1"], vec!["2", "200", "2"], vec!["NULL", "999", "NULL"]]
    );
}

/// Go master `TestPartialIndexWithPlanCache`'s issue 69524 tail
/// (`casetest/index/index_test.go`, b7806e885b0): a prepared INL_JOIN probing
/// a partial index answers each parameter and is served from the plan cache.
#[test]
fn a_prepared_partial_index_join_reuses_its_cached_plan() {
    let mut session = Session::new();
    for sql in [
        "create table pi_pc_outer(a int, b int)",
        "create table pi_pc_inner(a int, b int, index idx_a(a) where a is not null)",
        "insert into pi_pc_outer values (1, 10), (2, 20), (null, 30), (3, 40)",
        "insert into pi_pc_inner values (1, 100), (2, 200), (null, 999), (3, 300)",
        "prepare stmt from 'select /* issue:69524 */ /*+ INL_JOIN(pi_pc_inner) */ pi_pc_outer.a, pi_pc_inner.b from pi_pc_outer join pi_pc_inner on pi_pc_outer.a = pi_pc_inner.a where pi_pc_inner.a = ? order by pi_pc_outer.b'",
    ] {
        session.run(sql).unwrap();
    }
    for (value, expected) in [("1", ["1", "100"]), ("2", ["2", "200"]), ("3", ["3", "300"])] {
        session.run(&format!("set @a = {value}")).unwrap();
        assert_eq!(row_text(session.run("execute stmt using @a")), vec![expected.to_vec()]);
    }
    assert_eq!(row_text(session.run("select @@last_plan_from_cache")), vec![vec!["1"]]);
}

/// Go `doPhysicalProjectionElimination` hands a child Projection the
/// eliminated projection's schema before its `ColRefFromUpdatePlan` rename
/// check, so the union's per-child identity projections go even though the
/// UPDATE assigns from the union's columns (Go master
/// `tests/integrationtest/t/planner/core/casetest/integration.test`).
#[test]
fn update_over_a_union_drops_the_union_children_identity_projections() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table tt(a bigint, b bigint, c bigint, d bigint, e bigint, primary key(c,d))");
    let plan: Vec<String> = tk
        .must_query("explain format='plan_tree' update tt, (select 1 as c1 ,2 as c2 ,3 as c3, 4 as c4 union all select 2,3,4,5 union all select 3,4,5,6) tmp set tt.a=tmp.c1, tt.b=tmp.c2 where tt.c=tmp.c3 and tt.d=tmp.c4 and (tt.c,tt.d) in ((11,111),(22,222),(33,333),(44,444))")
        .rows()
        .iter()
        .map(|row| format!("{} {}", row[0], row[3]))
        .collect();
    assert_eq!(
        plan[..9],
        [
            "Update N/A",
            "└─IndexJoin inner join, inner:TableReader, outer key:Column, Column, inner key:test.tt.c, test.tt.d, equal cond:eq(Column, test.tt.c), eq(Column, test.tt.d)",
            "  ├─Union(Build) ",
            "  │ ├─Projection 1->Column, 2->Column, 3->Column, 4->Column",
            "  │ │ └─TableDual rows:1",
            "  │ ├─Projection 2->Column, 3->Column, 4->Column, 5->Column",
            "  │ │ └─TableDual rows:1",
            "  │ └─Projection 3->Column, 4->Column, 5->Column, 6->Column",
            "  │   └─TableDual rows:1",
        ]
    );
    tk.must_exec("insert into tt values (0, 0, 3, 4, 0), (0, 0, 4, 5, 0)");
    tk.must_exec("update tt, (select 1 as c1 ,2 as c2 ,3 as c3, 4 as c4 union all select 2,3,4,5 union all select 3,4,5,6) tmp set tt.a=tmp.c1, tt.b=tmp.c2 where tt.c=tmp.c3 and tt.d=tmp.c4");
    tk.must_query("select a, b, c, d from tt order by c").check(["1 2 3 4", "2 3 4 5"]);
}

/// Go `unionJoinFieldType` ends with `expression.SetBinFlagOrBinStr(b,
/// resultTp)`: a branch type carrying the binary flag (here `concat_ws`
/// over a FLOAT) gives the union column `BINARY`, which its casts print
/// (Go master `tests/integrationtest/t/planner/core/plan.test`).
#[test]
fn union_column_takes_the_binary_flag_of_a_binary_flagged_branch() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE `t1`(`c1` bigint(20) NOT NULL DEFAULT '-2312745469307452950', `c2` datetime DEFAULT '5316-02-03 06:54:49', `c3` tinyblob DEFAULT NULL, PRIMARY KEY (`c1`) /*T![clustered_index] CLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin");
    tk.must_exec("CREATE TABLE `t2`(`c1` set('kn8pu','7et','vekx6','v3','liwrh','q14','1met','nnd5i','5o0','8cz','l') DEFAULT '7et,vekx6,liwrh,q14,1met', `c2` float DEFAULT '1.683167', KEY `k1` (`c2`,`c1`), KEY `k2` (`c2`)) ENGINE=InnoDB DEFAULT CHARSET=gbk COLLATE=gbk_chinese_ci");
    let plan: Vec<String> = tk
        .must_query("explain format='plan_tree' (select /*+ agg_to_cop()*/ locate(t1.c3, t1.c3) as r0, t1.c3 as r1 from t1 where not( IsNull(t1.c1)) order by r0,r1) union all (select concat_ws(',', t2.c2, t2.c1) as r0, t2.c1 as r1 from t2 order by r0, r1) order by 1 limit 273")
        .rows()
        .iter()
        .map(|row| format!("{} {}", row[0], row[3]))
        .collect();
    assert_eq!(
        plan[2],
        "  ├─Projection cast(Column, varbinary(274) BINARY)->Column, test.t1.c3->Column"
    );
}

/// Go numbers query blocks once, in AST order, so rebuilding a recursive
/// CTE's seed and recursive part keeps each block's offset. The recursive
/// part's `NO_DECORRELATE()` EXISTS stays an Apply, and no block wrongly
/// receives the hint (Go master `tests/integrationtest/t/cte.test`
/// sub case-3).
#[test]
fn recursive_cte_rebuild_keeps_the_query_block_hints() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("use test");
    for t in ["tt", "tt1", "tt2"] {
        tk.must_exec(&format!("create table {t}(c1 int, c2 int)"));
    }
    let plan: Vec<String> = tk
        .must_query("explain format='plan_tree' with recursive cte2 as (select c1 from tt union all select c1 from cte2 where exists(select /*+ no_decorrelate() */ c1 from tt1 where tt1.c1 = cte2.c1) limit 300) select c1 from tt2 where exists (select /*+ no_decorrelate() */ * from cte2 where cte2.c1 = tt2.c1)")
        .rows()
        .iter()
        .map(|row| format!("{} {}", row[0], row[3]))
        .collect();
    assert!(
        plan.iter().any(|row| row.contains("Apply(Recursive Part) CARTESIAN semi join")),
        "{plan:#?}"
    );
    tk.must_query("show warnings").check(Vec::<&str>::new());
}

/// Go `ExplainExec` over `ALTER TABLE`: plain EXPLAIN renders the DDL plan,
/// which has no operator row (gorun-master: `RS:` for the row formats,
/// `null\n` for tidb_json); EXPLAIN ANALYZE runs the DDL first, with its
/// own errors.
#[test]
fn explain_of_alter_table_follows_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").expect("create table");
    let columns = |session: &mut Session| row_text(session.run("SHOW COLUMNS FROM t")).len();
    assert!(row_text(session.run("EXPLAIN ALTER TABLE t ADD COLUMN c INT")).is_empty());
    assert_eq!(row_text(session.run("EXPLAIN FORMAT = 'hint' ALTER TABLE t ADD COLUMN c INT")), vec![vec![""]]);
    for (format, column) in [("hint", "hint"), ("binary", "binary plan"), ("tidb_json", "TiDB_JSON"), ("dot", "dot contents")] {
        let sql = format!("EXPLAIN FORMAT = '{format}' ALTER TABLE t ADD COLUMN c INT");
        let Ok(StmtOutput::Rows { columns, .. }) = session.run_with_columns(&sql) else { panic!("{sql}") };
        assert_eq!(columns.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [column], "{sql}");
    }
    assert_eq!(row_text(session.run("EXPLAIN FORMAT = 'tidb_json' ALTER TABLE t ADD COLUMN c INT")), vec![vec!["null\n"]]);
    assert_eq!(columns(&mut session), 1, "plain EXPLAIN runs nothing");
    // Go's own check of a finished job refuses an EXPLAIN's text in tests.
    tidb_intest::set_in_test(false);
    assert!(row_text(session.run("EXPLAIN ANALYZE ALTER TABLE t ADD COLUMN b INT")).is_empty());
    tidb_intest::set_in_test(true);
    assert_eq!(columns(&mut session), 2, "EXPLAIN ANALYZE runs the DDL");
    let error = session.run("EXPLAIN ANALYZE ALTER TABLE t ADD COLUMN b INT").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1060, "{}", error.message);
}

/// Go `TestSingleScanUnderJoin` (b7007a1a7ef): join reorder derives stats,
/// and with them `IsSingleScan`, before the last column pruning, so an
/// index covering the query once its conditions are pushed down was read
/// with a needless table lookup under a join.
#[test]
fn single_scan_under_join_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t (id int primary key, b int, c varchar(20), d int, key ibc(b, c(5)))",
        "create table k (id int primary key)",
        "insert into t values (1, 1, null, 1), (2, 1, 'abcdefg', 2), (3, 1, null, 3), (4, 2, null, 4)",
        "insert into k values (1), (2), (3), (4)",
    ] {
        session.run(sql).unwrap();
    }
    for (sql, single_scan, result) in [
        ("select /*+ use_index(t, ibc) hash_join(t) */ count(*) from k join t on t.id = k.id where t.b = 1 and t.c is null", true, vec![vec!["2"]]),
        ("select /*+ use_index(t, ibc) merge_join(t) */ k.id from k join t on t.id = k.id where t.b = 1 and t.c is null order by k.id", true, vec![vec!["1"], vec!["3"]]),
        ("select /*+ inl_join(t) use_index(t, ibc) */ k.id, t.id from k join t on t.b = k.id where t.c is null order by k.id, t.id", true, vec![vec!["1", "1"], vec!["1", "3"], vec!["2", "4"]]),
        ("select /*+ use_index(t, ibc) hash_join(t) */ k.id, t.d from k join t on t.id = k.id where t.b = 1 and t.c is null order by k.id", false, vec![vec!["1", "1"], vec!["3", "3"]]),
        ("select /*+ use_index(t, ibc) hash_join(t) */ k.id, t.c from k join t on t.id = k.id where t.b = 1 and t.c is null order by k.id", false, vec![vec!["1", "NULL"], vec!["3", "NULL"]]),
        ("select /*+ use_index(t, ibc) hash_join(t) */ k.id from k join t on t.id = k.id where t.b = 1 and t.c = 'abcdefg' order by k.id", false, vec![vec!["2"]]),
    ] {
        let plan = format!("{:?}", row_text(session.run(&format!("explain format = 'brief' {sql}"))));
        assert!(plan.contains("index:ibc"), "{sql}: {plan}");
        assert_eq!(!plan.contains("IndexLookUp"), single_scan, "{sql}: {plan}");
        assert_eq!(row_text(session.run(sql)), result, "{sql}");
    }
}

/// Go 86e528b330b (`rule_constant_propagation.result`): an inner join
/// propagates `col IN (constants)` to the other child; an IN on the inner
/// child of an outer join does not reach the outer one.
#[test]
fn in_list_predicates_propagate_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t (id int, name varchar(10))",
        "create table s (id int, name varchar(10))",
    ] {
        session.run(sql).unwrap();
    }
    let plan = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("explain format='plan_tree' {sql}")))
            .into_iter()
            .map(|row| row.join("\t"))
            .collect::<Vec<_>>()
    };
    let inner = plan(&mut session, "select * from t, (select * from s where s.id in (1, 2)) tmp where t.id=tmp.id");
    assert!(inner.iter().any(|line| line.contains("in(test.t.id, 1, 2), not(isnull(test.t.id))")), "{inner:#?}");
    let outer = plan(&mut session, "select * from t left join (select * from s where s.id in (1, 2)) tmp on t.id=tmp.id");
    assert!(!outer.iter().any(|line| line.contains("in(test.t.id")), "{outer:#?}");
}

/// Go `TestGreedyOutputRowsAlternativeRound` (62c036ff635), over Go's
/// statistics fixtures (`casetest/rule/testdata/stats.zip`, loaded by LOAD
/// STATS). Go also asserts with its `failIfAlternativeLogicalPlanRoundTriggered`
/// failpoint which statements attempt the round; that failpoint matches the
/// statement's original text, which the Rust rounds do not see, so those
/// checks are left to the plans.
#[test]
fn test_greedy_output_rows_alternative_round() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/greedy_output_rows");
    let mut session = Session::new_on_mock_store();
    session.set_client_local_file_reader(std::sync::Arc::new(move |path: &str| std::fs::read(dir.join(path))));
    let run = |session: &mut Session, sql: &str| {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    };
    for sql in [
        "set tidb_opt_enable_advanced_join_reorder = on",
        "set tidb_opt_join_reorder_threshold = 0",
        "set tidb_enable_cascades_planner = off",
    ] {
        run(&mut session, sql);
    }
    // Go's `Column#\d+` -> `Column#`.
    let explain = |session: &mut Session, query: &str| -> String {
        let rows = row_text(session.run(&format!("explain format='plan_tree' {query}")));
        let text = rows.iter().map(|row| row.join(" ")).collect::<Vec<_>>().join("\n");
        let mut out = String::with_capacity(text.len());
        let mut rest = text.as_str();
        while let Some(at) = rest.find("Column#") {
            out.push_str(&rest[..at + "Column#".len()]);
            rest = rest[at + "Column#".len()..].trim_start_matches(|c: char| c.is_ascii_digit());
        }
        out.push_str(rest);
        out
    };
    let plan = |session: &mut Session, alternative: &str, query: &str| -> String {
        session
            .run(&format!("set tidb_opt_enable_alternative_logical_plans = {alternative}"))
            .unwrap();
        explain(session, query)
    };

    // aggregation over a large join drives index lookups
    for sql in [
        "create database jr_inflate",
        "use jr_inflate",
        "create table members (id bigint primary key, v int not null)",
        "create table memberships (id bigint primary key, group_id bigint not null, member_id bigint not null, \
         member_type varchar(32) not null, key idx_group(group_id, member_id, member_type))",
        "create table principals (id bigint primary key, owner_type varchar(32) not null, owner_id bigint not null, \
         key idx_owner(owner_type, owner_id))",
        "create table roles (id bigint primary key, principal_type varchar(32) not null, principal_id bigint not null, \
         key idx_principal(principal_id, principal_type))",
        "load stats 'inflate_members.json'",
        "load stats 'inflate_memberships.json'",
        "load stats 'inflate_principals.json'",
        "load stats 'inflate_roles.json'",
    ] {
        run(&mut session, sql);
    }
    let query = |group: i32| {
        format!(
            "select r.id from roles r join principals p on r.principal_id = p.id \
             join (select distinct m.id from members m join memberships g on m.id = g.member_id \
             where g.group_id = {group} and g.member_type = 'M') x on p.owner_id = x.id \
             where r.principal_type = 'P' and p.owner_type = 'M'"
        )
    };
    // Group 12345 has 10 members, but by default its aggregation is costed with
    // the 1,000,000 member rows below it, so it is joined last and roles is scanned.
    let small = query(12345);
    let original = plan(&mut session, "off", &small);
    assert!(original.contains("TableFullScan"), "{original}");
    let alternative = plan(&mut session, "on", &small);
    assert!(!alternative.contains("TableFullScan"), "{alternative}");
    assert!(alternative.contains("table:r, index:idx_principal(principal_id, principal_type)"), "{alternative}");
    // A SET_VAR hint, which a binding can carry, enables the round for one statement.
    let hinted = small.replacen("select ", "select /*+ SET_VAR(tidb_opt_enable_alternative_logical_plans=ON) */ ", 1);
    assert_eq!(plan(&mut session, "off", &hinted), alternative);
    // Group 0 has 50,000 members, so members is read in full in either order.
    let big = query(0);
    for alternative in ["off", "on"] {
        let got = plan(&mut session, alternative, &big);
        assert!(got.contains("TableFullScan cop[tikv] table:m keep order:true"), "{alternative}: {got}");
    }
    // Only greedy join reorder of the advanced implementation arms the round.
    run(&mut session, "set tidb_opt_join_reorder_threshold = 10");
    let dp = plan(&mut session, "off", &small);
    assert_eq!(plan(&mut session, "on", &small), dp);
    run(&mut session, "set tidb_opt_join_reorder_threshold = 0");

    // aggregation over a large table drives index probes
    for sql in [
        "create database jr_repro",
        "use jr_repro",
        "create table anchors (k int primary key, v int not null)",
        "create table fanout (id int primary key, k int not null, v int not null, index ix_k(k))",
        "create table agg_input (id int primary key, k int not null, v int not null)",
        "load stats 'greedy_anchors.json'",
        "load stats 'greedy_fanout.json'",
        "load stats 'greedy_agg_input.json'",
    ] {
        run(&mut session, sql);
    }
    let query = "select sum(a.v + b.v + x.mx) from anchors a join fanout b on a.k = b.k \
                 join (select k, max(v) as mx from agg_input group by k) x on x.k = a.k";
    let original = plan(&mut session, "off", query);
    let alternative = plan(&mut session, "on", query);
    assert_ne!(original, alternative);
    assert!(alternative.contains("table:b, index:ix_k(k)"), "{alternative}");
    // These aggregations rank the same way under both costings, so the round
    // builds the same plan, and the plan of round 1 is kept.
    let aggs = "select count(*) from (select k, max(v) as mx from agg_input group by k) x \
                join (select k, max(v) as mx from agg_input group by k) y on x.k = y.k \
                join (select k, max(v) as mx from agg_input group by k) z on y.k = z.k";
    assert_eq!(plan(&mut session, "off", aggs), plan(&mut session, "on", aggs));
    // The round raises the same join hint conflicts, and only the warnings of
    // the chosen plan are kept.
    let hinted = "select /*+ hash_join(x) merge_join(y) */ count(*) from (select k, max(v) as mx from agg_input group by k) x \
                  join (select k, max(v) as mx from agg_input group by k) y on x.k = y.k \
                  join (select k, max(v) as mx from agg_input group by k) z on y.k = z.k";
    let off_plan = plan(&mut session, "off", hinted);
    let off_warnings = row_text(session.run("show warnings"));
    assert!(!off_warnings.is_empty());
    assert_eq!(plan(&mut session, "on", hinted), off_plan);
    assert_eq!(row_text(session.run("show warnings")), off_warnings);
    // A cached plan is only reused under the setting it was built with.
    run(&mut session, &format!("prepare st from '{query}'"));
    for (alternative, first_from_cache) in [("off", "0"), ("on", "0"), ("off", "1")] {
        run(&mut session, &format!("set tidb_opt_enable_alternative_logical_plans = {alternative}"));
        run(&mut session, "execute st");
        // The setting is in the cache key (Go `NewPlanCacheKey`).
        assert_eq!(row_text(session.run("select @@last_plan_from_cache")), [[first_from_cache]], "{alternative}");
        run(&mut session, "execute st");
        assert_eq!(row_text(session.run("select @@last_plan_from_cache")), [["1"]], "{alternative}");
    }
}

/// Go `TestVirtualColumnEstimatedFromBaseColumn` (e55756b2312): ANALYZE builds
/// no statistics for a virtual generated column, so conditions on
/// lc = lower(c) used to get the pseudo estimate; they are now estimated by
/// evaluating them over the statistics of c. Go's `selectivityOfWhere`
/// cases are read off the TableReader's estimate over the table's rows.
#[test]
fn virtual_column_estimated_from_base_column() {
    let mut session = Session::new();
    let est = |session: &mut Session, sql: &str| -> f64 {
        let rows = row_text(session.run(&format!("explain format = 'brief' {sql}")));
        rows[0][1].parse::<f64>().unwrap_or_else(|_| panic!("{sql}: {rows:?}"))
    };
    for sql in [
        "set @@session.tidb_analyze_version=2",
        "create table t(id int primary key, c varchar(32) collate utf8mb4_bin, k int,
            lc varchar(32) collate utf8mb4_bin as (lower(c)) virtual,
            uc varchar(32) collate utf8mb4_bin as (upper(c)) virtual,
            ck varchar(64) collate utf8mb4_bin as (concat(c, k)) virtual)",
        // 1000 rows: 'Alpha' in three letter cases, 100 rows each; 'Beta' in
        // three letter cases, 30 rows each; 10 NULLs; 600 distinct
        // 'Item-<n>' values.
        "insert into t(id, c, k)
            select x.a,
                case when x.a <= 300 then elt(1 + mod(x.a, 3), 'Alpha', 'ALPHA', 'alpha')
                    when x.a <= 390 then elt(1 + mod(x.a, 3), 'Beta', 'BETA', 'beta')
                    when x.a <= 400 then null
                    else concat('Item-', x.a) end,
                mod(x.a, 10)
            from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t all columns with 64 buckets, 100 topn",
    ] {
        session.run(sql).unwrap();
    }
    assert!(row_text(session.run(
        "show stats_histograms where db_name = 'test' and table_name = 't' and column_name = 'lc'"
    ))
    .is_empty());
    for (cond, min, max) in [
        ("lc = 'alpha'", 270.0, 330.0),
        ("lc in ('alpha', 'beta')", 350.0, 430.0),
        ("lc like '%lph%'", 270.0, 330.0),
        ("lc = 'alpha' and lc like 'al%'", 270.0, 330.0),
        // 'item-500' is a bucket bound: evaluating the bounds samples the
        // histogram, so a matching bound counts as a whole bucket.
        ("lc = 'item-500'", 0.5, 15.0),
        ("lc is null", 5.0, 15.0),
        // lc is estimated from c and combined with k by independence.
        ("lc = 'alpha' and k = 1", 15.0, 60.0),
    ] {
        let rows = est(&mut session, &format!("select * from t where {cond}"));
        assert!((min..=max).contains(&rows), "{cond}: {rows}");
    }
    // Conditions on the virtual columns over c are estimated together, not
    // multiplied as independent: 0.3 (Go's `selectivityOfWhere` 0.3). With
    // c = 'Alpha' as well, Go's EXPLAIN estimates the root Selection on lc
    // over the cop Selection's 100 rows: 30 (gorun-master).
    let rows = est(&mut session, "select * from t where c = 'Alpha' and lc = 'alpha'");
    assert!((29.0..=31.0).contains(&rows), "{rows}");
    let rows = est(&mut session, "select * from t where lc = 'alpha' and uc = 'ALPHA'");
    assert!((290.0..=310.0).contains(&rows), "{rows}");
    // The join's estimate reads the DataSource's own row count, where c's
    // point condition and lc are estimated together: 1000 * 0.1, not
    // 1000 * 0.1 * 0.3 (gorun-master: IndexJoin 100).
    let rows = est(&mut session, "select * from t a join t b on a.id = b.id where a.c = 'Alpha' and a.lc = 'alpha'");
    assert!((99.0..=101.0).contains(&rows), "{rows}");
    // Evaluating lc = 5 casts the statistics values to numbers; the
    // truncation warnings of that evaluation are not the statement's.
    session.run("explain format = 'brief' select * from t where lc = 5").unwrap();
    assert!(row_text(session.run("show warnings")).is_empty());
    // A virtual column over more than one column is not estimated from a
    // base column: it keeps the statistics-less estimate, 1 row here as in
    // gorun-master (Go's test reaches its 0.8 default only after clearing
    // the statistics cache to InitStatsLite).
    let rows = est(&mut session, "select * from t where ck = 'Alpha1'");
    assert!((rows - 1.0).abs() < 0.01, "{rows}");

    // Many base values per virtual column value: g IN (0, 1) selects every
    // row. A temporal base column's statistics values can't be evaluated, so
    // y keeps the pseudo equality estimate.
    for sql in [
        "create table t2(id int primary key, c int, g bigint as (mod(c, 2)) virtual,
            d date, y int as (year(d)) virtual)",
        "insert into t2(id, c, d)
            select x.a, mod(crc32(concat('c', x.a)), 1000000), date_add('2020-01-01', interval mod(x.a, 3) year)
            from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t2 all columns with 64 buckets, 0 topn",
    ] {
        session.run(sql).unwrap();
    }
    for (cond, min, max) in [("g in (0, 1)", 900.0, 1000.0), ("g = 0", 400.0, 600.0), ("y = 2021", 0.99, 1.01)] {
        let rows = est(&mut session, &format!("select * from t2 where {cond}"));
        assert!((min..=max).contains(&rows), "{cond}: {rows}");
    }

    // A read converts a virtual column's value in ways a CAST doesn't: these
    // columns keep the default estimate.
    for sql in [
        "create table t8(id int primary key, c int, s varchar(8) collate utf8mb4_bin,
            ti tinyint as (c) virtual, nn int not null as (c) virtual, bv bigint as (s) virtual,
            av varchar(8) charset ascii collate ascii_bin as (s) virtual)",
        "insert ignore into t8(id, c, s)
            select x.a, if(x.a <= 500, 200, null), if(x.a <= 500, '1e3', 'café')
            from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t8 all columns with 64 buckets, 10 topn",
    ] {
        session.run(sql).unwrap();
    }
    for cond in ["ti = 200", "nn is null", "bv = 1"] {
        let rows = est(&mut session, &format!("select * from t8 where {cond}"));
        assert!(rows <= 10.0, "{cond}: {rows}");
    }
    assert!(est(&mut session, "select * from t8 where length(av) = 4") >= 100.0);

    // With point conditions on c, g is evaluated at the points, so c keeps
    // its estimate of 1 row per value.
    for sql in [
        "create table t10(id int primary key, c int, g bigint as (c * 2) virtual)",
        "insert into t10(id, c)
            select x.a, x.a from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t10 all columns with 1 buckets, 0 topn",
    ] {
        session.run(sql).unwrap();
    }
    let rows = est(&mut session, "select * from t10 where c between 100 and 199 and g > 0");
    assert!((80.0..=120.0).contains(&rows), "{rows}");
    let rows = est(&mut session, "select * from t10 where c in (1, 2) and g > 2");
    assert!(rows <= 1.5, "{rows}");
    // Estimating a condition must not change session state.
    assert_eq!(row_text(session.run("select last_insert_id(123)")), [["123"]]);
    session.run("explain select * from t10 where last_insert_id(g) > 0").unwrap();
    assert_eq!(row_text(session.run("select last_insert_id()")), [["123"]]);

    // Points are weighted by their frequency in c's statistics.
    for sql in [
        "create table t16(id int primary key, c int, g bigint as (c * 2) virtual)",
        "insert into t16(id, c)
            select x.a, if(x.a = 1000, 2, 1) from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t16 all columns with 64 buckets, 100 topn",
    ] {
        session.run(sql).unwrap();
    }
    let rows = est(&mut session, "select * from t16 where c in (1, 2) and g = 4");
    assert!(rows <= 1.5, "{rows}");
    let rows = est(&mut session, "select * from t16 where c in (1, 2) and g = 2");
    assert!((998.0..=1000.0).contains(&rows), "{rows}");

    // Estimating g must not change its value.
    for sql in [
        "create table t11(id int primary key, c decimal(10,3), g double as (cast(c as decimal(10,2))) virtual)",
        "insert into t11(id, c) values (1, 1.235), (2, 2.5)",
        "analyze table t11 all columns",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(row_text(session.run("select g from t11 where g > 1 and g < 2")), [["1.24"]]);

    // The statistics values of c lose trailing spaces under utf8mb4_bin, a
    // PAD SPACE collation: g = LENGTH(c) keeps the default estimate.
    for sql in [
        "create table t13(id int primary key, c varchar(8) collate utf8mb4_bin, g bigint as (length(c)) virtual)",
        "insert into t13(id, c)
            select x.a, 'a ' from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t13 all columns with 64 buckets, 100 topn",
    ] {
        session.run(sql).unwrap();
    }
    let one = est(&mut session, "select * from t13 where g = 1");
    assert!(one < 500.0, "{one}");
    assert_eq!(one, est(&mut session, "select * from t13 where g = 2"));

    // Nor can a NO PAD comparison or a LIKE pattern that can tell trailing
    // spaces apart be estimated from 'a'; a pattern ending in % with no space
    // or _ still is (gorun-master: 1, 800, 25 and 1000).
    for sql in [
        "create table t18(id int primary key, c varchar(8) collate utf8mb4_bin,
            g varchar(8) collate utf8mb4_bin as (lower(c)) virtual)",
        "insert into t18(id, c)
            select x.a, 'A ' from (with recursive x as (select 1 as a union all select a + 1 from x where a < 1000) select a from x) as x",
        "analyze table t18 all columns with 64 buckets, 100 topn",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(row_text(session.run("select count(*) from t18 where g = 'a' collate utf8mb4_0900_bin")), [["0"]]);
    for (cond, want) in [
        ("g = 'a' collate utf8mb4_0900_bin", 1.0),
        ("g like '% '", 800.0),
        ("g like 'a_'", 25.0),
        ("g like 'a%'", 1000.0),
    ] {
        let rows = est(&mut session, &format!("select * from t18 where {cond}"));
        assert!((rows - want).abs() < 0.5, "{cond}: {rows}");
    }
}

/// Go `convertToPointGet`'s partition guard (`find_best_task.go`): several
/// ranges of a partitioned table become a Batch_Point_Get only under static
/// pruning on a HASH/KEY column, and a global index is no exception; a
/// statement naming partitions skips `tryWhereIn2BatchPointGet`. Expected
/// operators (sorted, with their access objects): gorun-master.
#[test]
fn partitioned_batch_point_get_follows_gos_partition_guard() {
    let mut session = Session::new();
    for sql in [
        "create table g (a int, b int, unique key uk(b) global) partition by hash(a) partitions 4",
        "create table r (a int primary key, b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (100))",
        "create table h (a int primary key, b int) partition by hash(a) partitions 4",
        "create table ru (a int, b int, unique key k(a,b)) partition by range(a) (partition p0 values less than (10), partition p1 values less than (100))",
    ] {
        session.run(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    let ops = |session: &mut Session, sql: &str| {
        let mut ops: Vec<String> = row_text(session.run(&format!("explain format='brief' {sql}")))
            .iter()
            .map(|row| format!("{}[{}]", row[0].trim_start_matches(|c: char| "│└─├ ".contains(c)), row[3]))
            .collect();
        ops.sort();
        ops.join(" ; ")
    };
    session.run("set tidb_partition_prune_mode='static'").unwrap();
    // A RANGE partitioning has no column `getPhysID` can route a batch by.
    assert_eq!(
        ops(&mut session, "select * from r where a in (1,2) and b > 0"),
        "Selection[] ; TableRangeScan[table:r, partition:p0] ; TableReader[]"
    );
    assert_eq!(
        ops(&mut session, "select * from ru where (a,b) in ((1,1),(2,2)) and b > 0"),
        "IndexRangeScan[table:ru, partition:p0, index:k(a, b)] ; IndexReader[] ; Selection[]"
    );
    // A HASH partitioning converts per partition.
    assert_eq!(
        ops(&mut session, "select * from h where a in (1,2) and b > 0"),
        "Batch_Point_Get[table:h, partition:p1] ; Batch_Point_Get[table:h, partition:p2] ; PartitionUnion[] ; Selection[] ; Selection[]"
    );
    session.run("set tidb_partition_prune_mode='dynamic'").unwrap();
    assert_eq!(
        ops(&mut session, "select * from g where b in (1,2) and a > 0"),
        "IndexLookUp[partition:all] ; IndexRangeScan(Build)[table:g, index:uk(b)] ; Selection(Probe)[] ; TableRowIDScan[table:g]"
    );
    assert_eq!(
        ops(&mut session, "select * from g partition(p1) where b in (1,2,3)"),
        "IndexLookUp[partition:p1] ; IndexRangeScan[table:g, index:uk(b)] ; Selection(Build)[] ; TableRowIDScan(Probe)[table:g]"
    );
    // One range still converts; so does the fast plan without PARTITION.
    assert_eq!(ops(&mut session, "select * from g partition(p1) where b = 1"), "Point_Get[table:g, index:uk(b)]");
    assert_eq!(ops(&mut session, "select * from g where b in (1,2,3)"), "Batch_Point_Get[table:g, index:uk(b)]");
}

/// Go `TestPartialIndexCoversItsCondition` and `testPartialIndexReaderOutput`
/// (15c040c615d): a partial index `WHERE col IS NOT NULL` whose predicate the
/// query repeats is read by an IndexReader when nothing else needs `col`
/// (`NotNullIndexSchema`), and keeps the lookup when anything does; a
/// TableSample keeps its filters above the sample. Not ported: the plan
/// cache, `explain for connection`, Cascades runs and the text-query cases.
#[test]
fn partial_index_covers_its_not_null_condition() {
    let mut s = Session::new();
    let mut fails: Vec<String> = Vec::new();
    let plan = |s: &mut Session, sql: &str| format!("{:?}", row_text(s.run(&format!("explain format='brief' {sql}"))));
    macro_rules! exec { ($sql:expr) => { if let Err(e) = s.run($sql) { fails.push(format!("EXEC {} -> {:?}", $sql, e)); } } }
    macro_rules! check_plan { ($sql:expr, $op:expr) => {{ let p = plan(&mut s, $sql); if !p.contains($op) { fails.push(format!("PLAN want {} in {}: {}", $op, $sql, p)); } }} }
    macro_rules! check_rows { ($sql:expr, $rows:expr) => {{ let got: Vec<String> = row_text(s.run($sql)).into_iter().map(|r| r.join(" ")).collect(); let want: Vec<String> = $rows.iter().map(|r: &&str| r.to_string()).collect(); if got != want { fails.push(format!("ROWS {}: got {:?} want {:?}", $sql, got, want)); } }} }
    exec!("create table t(a bigint not null, b bigint not null, c bigint not null, id bigint not null, j json, primary key(a,b,id,c) clustered, key idx_j(a,b,c,id) where j is not null)");
    exec!("insert into t values(1,1,1,1,null), (1,1,1,2,'null'), (1,1,1,3,'{}'), (2,1,1,0,'[]')");
    let count = "select count(*) from t where a=1 and b=1 and c=1 and j is not null";
    for setting in ["0", "1"] {
        exec!(&format!("set tidb_opt_prefix_index_single_scan={setting}"));
        check_plan!(count, "IndexReader");
        check_rows!(count, ["2"]);
    }
    for threshold in ["0", "100"] {
        exec!(&format!("set tidb_opt_index_prune_threshold={threshold}"));
        check_plan!(count, "IndexReader");
        check_plan!("select count(*) from t where a=1 and j is not null", "IndexReader");
    }
    exec!("set tidb_opt_index_prune_threshold=default");
    let forced = " from t force index(idx_j) where a=1 and b=1 and c=1 and j is not null";
    check_plan!(&format!("select id{forced} order by id limit 1"), "IndexReader");
    check_rows!(&format!("select id{forced} order by id limit 1"), ["2"]);
    check_plan!(&format!("select j{forced}"), "IndexLookUp");
    check_plan!(&format!("select count(*){forced} and json_type(j)='OBJECT'"), "IndexLookUp");
    check_rows!(&format!("select count(*){forced} and json_type(j)='OBJECT'"), ["1"]);
    check_rows!("select 1 from t force index(idx_j) where j is not null limit 1", ["1"]);
    for (typ, value) in [("int","0"),("decimal(8,2)","1.25"),("double","2.5"),("varchar(16)","''"),("blob","x'00'"),("bit(4)","b'0000'"),("enum('x','y')","'x'"),("date","'2025-01-01'"),("timestamp","'2025-01-01 01:02:03'"),("time","'00:00:00'"),("vector(2)","'[1,2]'")] {
        exec!("drop table if exists typed");
        exec!(&format!("create table typed(a int, v {typ}, key ix(a) where v is not null)"));
        exec!(&format!("insert into typed values (1,null),(2,{value})"));
        let from = " from typed force index(ix) where v is not null";
        check_plan!(&format!("select a{from}"), "IndexReader");
        check_rows!(&format!("select a{from}"), ["2"]);
        check_plan!(&format!("select v{from}"), "IndexLookUp");
        check_rows!(&format!("select count(v){from}"), ["1"]);
        check_rows!("select a from typed where v is not null order by a limit 1", ["2"]);
    }
    exec!("drop table typed");
    exec!("create table typed(a int, b int, v set('x'), unique key ub(b), key ix(a) where v is not null)");
    exec!("insert into typed values (1,10,null),(2,20,'x')");
    check_plan!("select a from typed where b in (10,20) and v is not null", "Batch_Point_Get");
    check_rows!("select a from typed where b in (10,20) and v is not null", ["2"]);
    exec!("drop table typed");
    exec!("create table typed(a int, v varchar(16), key ix(a) where v is not null)");
    exec!("insert into typed values (1,'invalid'),(2,'2025-01-01'),(3,null)");
    let with_cast = "select a from typed force index(ix) where v is not null and cast(v as date) is not null";
    check_plan!(with_cast, "IndexLookUp");
    check_rows!(with_cast, ["2"]);
    exec!("create table competing(a int, v int, key ix(a) where v is not null, key broad(a,v) where a>1000)");
    exec!("set tidb_opt_index_prune_threshold=1");
    check_plan!("select a from competing where a between 1 and 100 and v is not null", "index:ix(a)");
    exec!("set tidb_opt_index_prune_threshold=default");
    exec!("create table prefix_keys(a varchar(40), v int, p int, key full_a(a), key prefix_a(a(1)) where v is not null)");
    exec!("set tidb_opt_index_prune_threshold=1");
    check_plan!("select p from prefix_keys where a='abc' and v is not null", "index:full_a(a)");
    exec!("set tidb_opt_index_prune_threshold=default");
    exec!("create table generated_cols(id int primary key, s varchar(20), v int, g varchar(20) as (lower(s)) virtual, gn varchar(20) as (lower(s)) virtual not null, key ix(gn,id) where v is not null)");
    exec!("insert ignore into generated_cols(id,s,v) values(1,null,1),(2,'A',1)");
    let gen_from = " from generated_cols force index(ix) where v is not null";
    check_plan!(&format!("select g,gn{gen_from}"), "IndexLookUp");
    exec!("alter table generated_cols drop column g");
    check_plan!(&format!("select gn{gen_from}"), "IndexReader");
    exec!("create table u(id int)");
    exec!("insert into u values(1)");
    for typ in ["int", "set('x')"] {
        exec!(&format!("create table sampled(a int, v {typ}, payload int, key ix(a) where v is not null)"));
        exec!("insert into sampled values(1,null,42)");
        for hint in ["", " force index(ix)"] {
            let from = format!(" from sampled{hint} tablesample regions() cross join u");
            check_rows!(&format!("select sampled.*{from}"), ["1 NULL 42"]);
            check_rows!(&format!("select sampled.*{from} where sampled.v is not null"), [] as [&str; 0]);
        }
        exec!("drop table sampled");
    }
    // gorun-master: the sampled side's filter is a root Selection right
    // above the TableSample (below the join), not pushed into the sample.
    exec!("create table sampled(a int, v int, payload int, key ix(a) where v is not null)");
    check_plan!("select sampled.* from sampled tablesample regions() cross join u where sampled.v is not null", "Selection(Build)");
    exec!("drop table sampled");
    exec!("create table l(j json, k longblob, key ix(k(8)) where j is not null)");
    exec!("insert into l values ('{}', null), (null, null), ('null', 'a')");
    let sql = "select 1 from l force index(ix) where j is not null and k is null limit 1";
    check_plan!(sql, "IndexLookUp");
    check_rows!(sql, ["1"]);
    exec!("set time_zone='+00:00'");
    exec!("create table tz(a int, v time, key ix(a) where v > '2026-01-01 00:00:00+00:00')");
    exec!("insert into tz values(1,'01:00:00')");
    exec!("set time_zone='+02:00'");
    check_rows!("select count(*) from tz force index(ix) where a=1 and v > '2026-01-01 00:00:00+00:00'", ["0"]);
    exec!("set time_zone=default");
    // reader output
    exec!("create table s(v tinyint, a bigint, key ix(a) where v is not null)");
    exec!("insert into s values (null,1),(1,2),(1,3)");
    exec!("create table r(a bigint, b bigint)");
    exec!("insert into r values (1,4),(2,4),(3,4)");
    check_rows!("select 1 from s where v is not null order by a limit 1", ["1"]);
    check_rows!("select count(*) from s join r on s.a=r.a and s.a+1<r.b where s.v is not null", ["1"]);
    exec!("create table w(v varchar(128), a tinyint, key ix(a) where v is not null)");
    exec!("insert into w values ('x',1),('y',2),(null,3)");
    check_rows!("select sum(1) over () from w force index(ix) where a>0 and v is not null", ["2", "2"]);
    exec!("create table m(id int primary key, a int, b int, v set('x'), key ix(a) where v is not null, key x(a), key y(b))");
    exec!("insert into m values(1,1,1,null),(2,1,2,'x'),(3,2,1,'x')");
    for (cond, rows) in [("(a=1 or b=1)", "2,3"), ("a=1 and b=1", "NULL")] {
        let query = format!("select /*+ use_index_merge(m,x,y) */ group_concat(id order by id) from m where {cond} and v is not null");
        check_plan!(&query, "IndexMerge");
        check_rows!(&query, [rows]);
    }
    exec!("delete /*+ use_index_merge(m,x,y) */ from m where (a=1 or b=1) and v is not null");
    check_rows!("select id from m", ["1"]);
    exec!("create table payload(v tinyint, a bigint, p bigint, key ix(a) where v is not null)");
    check_plan!("select sum(p) from payload where v is not null", "data:HashAgg");
    check_plan!("select p from payload where v is not null order by p limit 10", "data:TopN");
    let rows = "select a from s force index(ix) where v is not null order by a";
    exec!("begin");
    exec!("update s set v=1 where a=1");
    exec!("update s set v=null where a=2");
    exec!("delete from s where a=3");
    exec!("insert into s values (1,4),(null,5)");
    check_plan!(rows, "UnionScan");
    check_plan!(rows, "IndexLookUp");
    check_rows!(rows, ["1", "4"]);
    exec!("rollback");
    check_rows!(rows, ["2", "3"]);
    assert!(fails.is_empty(), "{}", fails.join("\n"));
}

/// Go `PhysicalTableSample` implements no `AccessObject`, so EXPLAIN prints
/// none for it (gorun-master: `TableSample|1.00|root||`).
#[test]
fn table_sample_has_no_access_object() {
    let mut session = Session::new();
    session.run("create table ts1(a int primary key, b int)").unwrap();
    assert_eq!(
        row_text(session.run("explain format='brief' select * from ts1 tablesample regions()")),
        [
            ["Projection", "10000.00", "root", "", "test.ts1.a, test.ts1.b"],
            ["└─TableSample", "1.00", "root", "", ""],
        ]
    );
}

/// Go `rewriteFuncCall`'s `ast.Ifnull` arm: `IFNULL(col, x)` over a NOT NULL
/// column is the column itself when the IFNULL would have the column's own
/// type, and stays an IFNULL otherwise. Oracle: Go master 77d801c00b.
#[test]
fn ifnull_of_not_null_column_is_the_column() {
    let mut session = Session::new();
    session.run("create table t(a int not null, b int)").unwrap();
    session.run("insert into t values (1, null), (2, 5)").unwrap();
    assert_eq!(
        row_text(session.run("explain format='brief' select ifnull(a, null) from t")),
        [
            ["TableReader", "10000.00", "root", "", "data:TableFullScan"],
            ["└─TableFullScan", "10000.00", "cop[tikv]", "table:t", "keep order:false, stats:pseudo"],
        ]
    );
    assert_eq!(
        row_text(session.run("explain format='brief' select * from t where ifnull(a, null) > 1")),
        [
            ["TableReader", "3333.33", "root", "", "data:Selection"],
            ["└─Selection", "3333.33", "cop[tikv]", "", "gt(test.t.a, 1)"],
            ["  └─TableFullScan", "10000.00", "cop[tikv]", "table:t", "keep order:false, stats:pseudo"],
        ]
    );
    assert_eq!(row_text(session.run("select ifnull(a, null) from t order by a")), [["1"], ["2"]]);
    // The IFNULL's type differs from `a`'s: it stays.
    assert_eq!(
        row_text(session.run("explain format='brief' select ifnull(a, b) from t")),
        [
            ["Projection", "10000.00", "root", "", "ifnull(test.t.a, test.t.b)->Column#5"],
            ["└─TableReader", "10000.00", "root", "", "data:TableFullScan"],
            ["  └─TableFullScan", "10000.00", "cop[tikv]", "table:t", "keep order:false, stats:pseudo"],
        ]
    );
}

/// Go's `estRows` on a table without statistics: every condition's estimate
/// is a pseudo one, and `Selectivity` combines them.
#[test]
fn unanalyzed_predicates_estimate_rows_as_go() {
    let mut session = Session::new();
    session.run("create table pseudo_est (a int, b int, c varchar(32), d int unique, e int, f int)").unwrap();
    // Past 63 conditions `pseudoSelectivity` answers.
    let many = (100..164).map(|k| format!("a != {k}")).collect::<Vec<_>>().join(" and ");
    let (many_unique, many_range) = (format!("{many} and d = 7"), format!("{many} and b > 3"));
    for (predicate, rows) in [
        ("a = 1", "10.00"),
        // Never below one row.
        ("a = 1 and b = 2", "1.00"),
        ("a = 1 and b = 2 and e = 3", "1.00"),
        ("a in (1,2,3)", "30.00"),
        ("a in (1,2,3) and b in (4,5)", "1.00"),
        ("a > 1", "3333.33"),
        ("a > 1 and b > 2", "1111.11"),
        ("a between 1 and 5", "250.00"),
        ("a between 1 and 5 and b between 2 and 9", "6.25"),
        ("c like 'a%'", "250.00"),
        ("a = 1 and c like 'a%'", "1.00"),
        ("c like '%a%'", "8000.00"),
        ("c not like '%a%'", "2000.00"),
        // The default is charged once for all conditions left.
        ("c like '%a%' and c like '%b%'", "8000.00"),
        ("a = 1 and c like '%a%'", "8.00"),
        ("a + b > 1", "8000.00"),
        ("a = 1 or b = 2", "19.99"),
        (many.as_str(), "8000.00"),
        (many_unique.as_str(), "1.00"),
        (many_range.as_str(), "3333.33"),
    ] {
        let plan = row_text(session.run(&format!("explain format = 'brief' select * from pseudo_est where {predicate}")));
        assert_eq!(plan[0][1], rows, "{predicate}: {plan:?}");
    }
    // `GetStrMatchDefaultSelectivity` / `GetNegateStrMatchDefaultSelectivity`:
    // 0.8 is both sides' value, any other one is negated.
    for (setting, like, not_like) in [("0.8", "8000.00", "8000.00"), ("0.25", "2500.00", "7500.00")] {
        session.run(&format!("set tidb_default_string_match_selectivity = {setting}")).unwrap();
        for (operator, rows) in [("like", like), ("not like", not_like)] {
            let plan = row_text(session.run(&format!("explain format = 'brief' select * from pseudo_est where c {operator} '%a%'")));
            assert_eq!(plan[0][1], rows, "{setting} {operator}: {plan:?}");
        }
    }
}

/// Go `GetTableReferredForeignKeys` answers by child schema, child table and
/// key name in both information schemas, so a parent's write runs its foreign
/// keys in that order, whatever order the child declares them in.
#[test]
fn a_parents_foreign_keys_run_by_name_in_both_schemas() {
    for cache_size in ["0", "536870912"] {
        let mut session = Session::new();
        session.run(&format!("set global tidb_schema_cache_size = {cache_size}")).unwrap();
        session.run("create table fk_parent (id int primary key)").unwrap();
        session
            .run("create table fk_child (x int, y int, constraint z_fk foreign key (x) references fk_parent (id) on delete cascade, constraint a_fk foreign key (y) references fk_parent (id) on delete cascade)")
            .unwrap();
        let plan = row_text(session.run("explain format = 'brief' delete from fk_parent where id = 1"));
        let keys: Vec<_> = plan
            .iter()
            .filter_map(|row| row[4].split("foreign_key:").nth(1)?.split(',').next().map(str::to_owned))
            .collect();
        assert_eq!(keys, ["a_fk", "z_fk"], "tidb_schema_cache_size {cache_size}: {plan:?}");
    }
}

/// Go `dealWithPossibleHybridType`: a constant an ENUM column of the outer
/// side equals takes that column's place in the ON condition.
#[test]
fn an_enum_constant_of_the_outer_side_reaches_the_join_condition() {
    let mut session = Session::new();
    for sql in [
        "create table en (e enum('a','b','c'), k int, key (e))",
        "create table en2 (e enum('a','b','c'), k int)",
    ] {
        session.run(sql).unwrap();
    }
    for (on, filter) in [("en.e = en2.e", "eq(test.en2.e, \"b\")"), ("en.e < en2.e", "lt(\"b\", test.en2.e)")] {
        let plan = crate::tests_support::query_text(
            &mut session,
            &format!("explain format = 'brief' select * from en left join en2 on {on} where en.e = 'b'"),
        )
        .1;
        let selection: Vec<_> = plan.iter().filter(|row| row[0].contains("Selection")).collect();
        assert_eq!(selection.len(), 1, "{plan:?}");
        assert_eq!(selection[0][4], filter, "{plan:?}");
    }
}

/// Go's `PointGetPlan` and `BatchPointGetPlan` hold the index they read, so
/// under `tidb_opt_use_invisible_indexes` they read an invisible one.
#[test]
fn a_point_get_reads_an_invisible_index_it_was_planned_on() {
    for partition in ["", "PARTITION BY HASH(a) PARTITIONS 2"] {
        let mut session = Session::new();
        for sql in [
            &*format!("CREATE TABLE t (a INT, b INT, UNIQUE KEY ua (a) INVISIBLE) {partition}"),
            "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
            "SET tidb_opt_use_invisible_indexes = ON",
        ] {
            session.run(sql).unwrap();
        }
        for (sql, operator, want) in [
            ("SELECT b FROM t WHERE a = 2", "Point_Get", vec![["20"]]),
            ("SELECT b FROM t WHERE a IN (1, 3)", "Batch_Point_Get", vec![["10"], ["30"]]),
        ] {
            let plan = row_text(session.run(&format!("EXPLAIN FORMAT = 'brief' {sql}")));
            assert!(plan.iter().any(|row| row[0].contains(operator)), "{partition} {sql}: {plan:?}");
            let mut rows = row_text(session.run(sql));
            rows.sort();
            assert_eq!(rows, want, "{partition} {sql}");
        }
    }
}
