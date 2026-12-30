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


//! Physical readers through Go's planner, as the executor's in-memory tier
//! used to check them (X11): index-join compare filters and prefix lookup keys,
//! a prepared index join rebinding its parameter, a fresh and a cached
//! execution answering alike, a dirty table's union scan, and the taobench
//! edge reads over a non-clustered composite primary key.

use super::sql_kit::*;
use super::*;

#[test]
fn index_join_compare_filters_intersect_on_go_one_column_range() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 870);
    exec_all(&mut tk, &[
        "CREATE TABLE ij_outer (a BIGINT, lo1 BIGINT, lo2 BIGINT)",
        "CREATE TABLE ij_inner (a BIGINT, b BIGINT, KEY ab(a,b))",
        "INSERT INTO ij_outer VALUES (1,10,12)",
        "INSERT INTO ij_inner VALUES (1,9),(1,10),(1,11),(1,12),(1,13),(2,99)",
    ]);
    let sql = "SELECT /*+ TIDB_INLJ(i) */ i.b FROM ij_outer o JOIN ij_inner i ON i.a=o.a AND i.b>o.lo1 AND i.b>=o.lo2 ORDER BY i.b";
    assert!(plan_lines(&mut tk, sql).iter().any(|line| line.contains("IndexJoin")));
    assert_eq!(q(&mut tk, sql), [["12"], ["13"]]);
}

#[test]
fn index_join_cuts_equality_probe_to_go_prefix_index_key() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 871);
    exec_all(&mut tk, &[
        "CREATE TABLE pij_outer (s VARCHAR(20))",
        "CREATE TABLE pij_inner (s VARCHAR(20), KEY s3(s(3)))",
        "INSERT INTO pij_outer VALUES ('abcdef')",
        "INSERT INTO pij_inner VALUES ('abcdef'),('abcxyz'),('zzz')",
    ]);
    assert_eq!(q(&mut tk, "SELECT /*+ TIDB_INLJ(i) */ i.s FROM pij_outer o JOIN pij_inner i ON i.s=o.s"), [["abcdef"]]);
}

/// Go cuts `dLookUpKey` before `sortAndDedupLookUpContents`, so one prefix
/// range is read once and each row still meets its own outer row.
#[test]
fn index_join_deduplicates_go_prefix_lookup_keys_before_reading() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 872);
    exec_all(&mut tk, &[
        "CREATE TABLE pdij_outer (s VARCHAR(20))",
        "CREATE TABLE pdij_inner (s VARCHAR(20), KEY s3(s(3)))",
        "INSERT INTO pdij_outer VALUES ('abcdef'),('abcxyz')",
        "INSERT INTO pdij_inner VALUES ('abcdef'),('abcxyz')",
    ]);
    assert_eq!(q(&mut tk, "SELECT /*+ TIDB_INLJ(i) */ i.s FROM pdij_outer o JOIN pdij_inner i ON i.s=o.s ORDER BY i.s"), [["abcdef"], ["abcxyz"]]);
}

#[test]
fn cached_index_join_compare_filter_rebinds_its_parameter() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 873);
    exec_all(&mut tk, &[
        "CREATE TABLE cij_outer (a BIGINT, lo BIGINT)",
        "CREATE TABLE cij_inner (a BIGINT, b BIGINT, KEY ab(a,b))",
        "INSERT INTO cij_outer VALUES (1,10)",
        "INSERT INTO cij_inner VALUES (1,10),(1,11),(1,12),(1,13)",
        "PREPARE st FROM 'SELECT /*+ TIDB_INLJ(i) */ i.b FROM cij_outer o JOIN cij_inner i ON i.a=o.a AND i.b>o.lo+? ORDER BY i.b'",
        "SET @p = 0",
    ]);
    assert_eq!(q(&mut tk, "EXECUTE st USING @p"), [["11"], ["12"], ["13"]]);
    rows(&mut tk, "SET @p = 2");
    assert_eq!(q(&mut tk, "EXECUTE st USING @p"), [["13"]]);
    assert_eq!(q(&mut tk, "SELECT @@last_plan_from_cache"), [["1"]]);
}

#[test]
fn fresh_and_cached_physical_execution_returns_the_same_rows_and_metadata() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 874);
    exec_all(&mut tk, &[
        "CREATE TABLE shared_physical_builder (id BIGINT PRIMARY KEY, value BIGINT NOT NULL)",
        "INSERT INTO shared_physical_builder VALUES (1,10),(2,20),(3,30)",
        "PREPARE st FROM 'SELECT value FROM shared_physical_builder WHERE id BETWEEN ? AND ? ORDER BY id'",
        "SET @a = 1, @b = 2",
    ]);
    let ordinary_sql = "SELECT value FROM shared_physical_builder WHERE id BETWEEN 1 AND 2 ORDER BY id";
    assert_eq!(q(&mut tk, "SELECT COUNT(*) FROM shared_physical_builder"), [["3"]]);
    let ordinary = (field_names(&mut tk, ordinary_sql), q(&mut tk, ordinary_sql));
    for _ in 0..2 {
        assert_eq!((field_names(&mut tk, "EXECUTE st USING @a, @b"), q(&mut tk, "EXECUTE st USING @a, @b")), ordinary);
    }
}

/// A dirty table's reads merge the transaction's rows through a union scan,
/// keeping index order and conditions.
#[test]
fn dirty_table_union_scan_plan_executes_conditions_and_index_order() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 875);
    exec_all(&mut tk, &[
        "CREATE TABLE union_scan_build (id BIGINT PRIMARY KEY, value BIGINT, INDEX value_idx(value))",
        "BEGIN",
        "INSERT INTO union_scan_build VALUES (3,30),(1,10),(2,20)",
    ]);
    let sql = "SELECT id, value FROM union_scan_build USE INDEX(value_idx) WHERE value >= 20 ORDER BY value";
    assert!(plan_lines(&mut tk, sql).iter().any(|line| line.contains("UnionScan")));
    assert_eq!(q(&mut tk, sql), [["2", "20"], ["3", "30"]]);
    assert_eq!(q(&mut tk, "SELECT value FROM union_scan_build WHERE id = 2"), [["20"]]);
    rows(&mut tk, "ROLLBACK");
}

fn edges(tk: &mut Session) {
    exec_all(tk, &[
        "CREATE TABLE t (id1 BIGINT NOT NULL, id2 BIGINT NOT NULL, type VARCHAR(63) NOT NULL COLLATE utf8mb4_bin, ts BIGINT NOT NULL, value VARCHAR(150), PRIMARY KEY (id1, id2, type) NONCLUSTERED)",
        "INSERT INTO t VALUES (848250056732, 1947761684552, '3', 1660627540589311589, 'hello')",
    ]);
}

/// The string '3' coerces to the integer 3 under MySQL comparison rules.
#[test]
fn edge_point_read_with_int_type_literal_returns_the_row() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 876);
    edges(&mut tk);
    assert_eq!(q(&mut tk, "SELECT ts FROM t WHERE id1 = 848250056732 AND id2 = 1947761684552 AND type = 3"), [["1660627540589311589"]]);
    assert_eq!(q(&mut tk, "SELECT ts FROM t WHERE id1 = 848250056732 AND id2 = 1947761684552"), [["1660627540589311589"]]);
}

#[test]
fn bare_count_star_over_covering_primary_answers() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 877);
    edges(&mut tk);
    assert_eq!(q(&mut tk, "SELECT COUNT(*) FROM t USE INDEX (PRIMARY) LIMIT 1"), [["1"]]);
    assert_eq!(q(&mut tk, "SELECT COUNT(*) FROM t USE INDEX (PRIMARY)"), [["1"]]);
    assert_eq!(q(&mut tk, "SELECT 1 FROM t LIMIT 1"), [["1"]]);
}

/// Go `TestCoprocessorPagingReqKeyRangeSorted`: every paging request's key
/// ranges are sorted (`checkKeyRangeSortedForPaging` aborts the process
/// otherwise).
#[test]
fn test_coprocessor_paging_req_key_range_sorted() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 872);
    let _sorted =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/checkKeyRangeSortedForPaging", "return");
    exec_all(&mut tk, &[
        "CREATE TABLE `UK_COLLATION19523` (`COL1` binary(1) DEFAULT NULL,`COL2` varchar(20) COLLATE utf8_general_ci DEFAULT NULL,`COL4` datetime DEFAULT NULL,`COL3` bigint(20) DEFAULT NULL,`COL5` float DEFAULT NULL,UNIQUE KEY `U_COL1` (`COL1`)) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci",
        "prepare stmt from 'SELECT/*+ HASH_JOIN(t1, t2) */ * FROM UK_COLLATION19523 t1 JOIN UK_COLLATION19523 t2 ON t1.col1 > t2.col1 WHERE t1.col1 IN (?, ?, ?) AND t2.col1 < ?;';",
        "set @a=0x4F, @b=0xF8, @c=NULL, @d=0xBF;",
        "execute stmt using @a,@b,@c,@d;",
        "set @a=0x00, @b=0xD2, @c=9179987834981541375, @d=0xF8;",
        "execute stmt using @a,@b,@c,@d;",
        "CREATE TABLE `IDT_COLLATION26873` (`COL1` varbinary(20) DEFAULT NULL,`COL2` varchar(20) COLLATE utf8_general_ci DEFAULT NULL,`COL4` datetime DEFAULT NULL,`COL3` bigint(20) DEFAULT NULL,`COL5` float DEFAULT NULL,KEY `U_COL1` (`COL1`))",
        "prepare stmt from 'SELECT/*+ INL_JOIN(t1, t2) */ t2.* FROM IDT_COLLATION26873 t1 LEFT JOIN IDT_COLLATION26873 t2 ON t1.col1 = t2.col1 WHERE t1.col1 < ? AND t1.col1 IN (?, ?, ?);';",
        "set @a=NULL, @b=NULL, @c=NULL, @d=NULL;",
        "execute stmt using @a,@b,@c,@d;",
        "set @a=0xE3253A6AC72A3A168EAF0E34A4779A947872CCCD, @b=0xD67BB26504EE152C2C356D7F6CAD897F03462963, @c=NULL, @d=0xDE735FEB375A4CF33479A39CA925470BFB229DB4;",
        "execute stmt using @a,@b,@c,@d;",
        "set @a=2606738829406840179, @b=1468233589368287363, @c=5174008984061521089, @d=7727946571160309462;",
        "execute stmt using @a,@b,@c,@d;",
        "set @a=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @b=NULL, @c=6864108002939154648, @d=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE;",
        "execute stmt using @a,@b,@c,@d;",
        "set @a=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @b=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @c=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @d=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE;",
        "execute stmt using @a,@b,@c,@d;",
        "CREATE TABLE `PK_SNPRE10114` (`COL1` varbinary(10) NOT NULL DEFAULT 'S',`COL2` varchar(20) DEFAULT NULL,`COL4` datetime DEFAULT NULL,`COL3` bigint(20) DEFAULT NULL,`COL5` float DEFAULT NULL,PRIMARY KEY (`COL1`) CLUSTERED)",
        "prepare stmt from 'SELECT * FROM PK_SNPRE10114 WHERE col1 IN (?, ?, ?) AND (col2 IS NULL OR col2 IN (?, ?)) AND (col3 IS NULL OR col4 IS NULL);';",
        "set @a=0x0D5BDAEB79074756F203, @b=NULL, @c=0x6A911AAAC728F1ED3B4F, @d=\"鏖秿垙麜濇凗辯Ũ卮伄幖轒ƀ漭蝏雓轊恿磔徵\", @e=\"訇廵纹髺釖寒近槩靏詗膦潳陒錃粓悧闒摔)乀\";",
        "execute stmt using @a,@b,@c,@d,@e;",
        "set @a=7775448739068993371, @b=5641728652098016210, @c=6774432238941172824, @d=\"HqpP5rN\", @e=\"8Fy\";",
        "execute stmt using @a,@b,@c,@d,@e;",
        "set @a=0x61219F79C90D3541F70E, @b=5501707547099269248, @c=0xEC43EFD30131DEA2CB8B, @d=\"呣丼蒢咿卻鹻铴础湜僂頃ǆ縍套衞陀碵碼幓9\", @e=\"鹹楞睕堚尛鉌翡佾搁紟精廬姆燵藝潐楻翇慸嵊\";",
        "execute stmt using @a,@b,@c,@d,@e;",
    ]);
}

/// Go `TestCoprocessorBatchByStore`: one range per task (`setRangesPerTask`)
/// over split regions, batched by store at every `tidb_store_batch_size`, with
/// and without paging, and again when every batched task falls back on a
/// region error (`batchCopRegionError`).
#[test]
fn test_coprocessor_batch_by_store() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 871);
    exec_all(&mut tk, &[
        "drop table if exists t, t1",
        "create table t(id int primary key, c1 int, c2 int, key i(c1))",
        "create table t1(id int primary key, c1 int, c2 int, key i(c1)) partition by range(id) (
    	partition p0 values less than(10000),
    	partition p1 values less than (50000),
    	partition p2 values less than (100000))",
    ]);
    for i in 0..10 {
        exec_all(&mut tk, &[
            &format!("insert into t values({}, {}, {})", i * 10000, i * 10000, i % 2),
            &format!("insert into t1 values({}, {}, {})", i * 10000, i * 10000, i % 2),
        ]);
    }
    assert_eq!(q(&mut tk, "split table t between (0) and (100000) regions 20"), [["20", "1"]]);
    assert_eq!(q(&mut tk, "split table t1 between (0) and (100000) regions 20"), [["60", "1"]]);
    let _ranges_per_task =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/setRangesPerTask", "return(1)");
    let ranges = [
        "(c1 >= 0 and c1 < 5000)",
        "(c1 >= 10000 and c1 < 15000)",
        "(c1 >= 20000 and c1 < 25000)",
        "(c1 >= 30000 and c1 < 35000)",
        "(c1 >= 40000 and c1 < 45000)",
        "(c1 >= 50000 and c1 < 55000)",
        "(c1 >= 60000 and c1 < 65000)",
        "(c1 >= 70000 and c1 < 75000)",
        "(c1 >= 80000 and c1 < 85000)",
        "(c1 >= 90000 and c1 < 95000)",
    ];
    let even_rows = [
        ["0", "0", "0"],
        ["20000", "20000", "0"],
        ["40000", "40000", "0"],
        ["60000", "60000", "0"],
        ["80000", "80000", "0"],
    ];
    let odd_rows = [
        ["10000", "10000", "1"],
        ["30000", "30000", "1"],
        ["50000", "50000", "1"],
        ["70000", "70000", "1"],
        ["90000", "90000", "1"],
    ];
    let mut reverse_odd_rows = odd_rows;
    reverse_odd_rows.reverse();
    let sorted = |mut rows: Vec<Vec<String>>| {
        rows.sort();
        rows
    };
    for table in ["t", "t1"] {
        let base_sql =
            format!("select * from {table} force index(i) where id < 100000 and ({})", ranges.join(" or "));
        for paging in ["on", "off"] {
            rows(&mut tk, &format!("set session tidb_enable_paging={paging}"));
            for size in 0..10 {
                rows(&mut tk, &format!("set session tidb_store_batch_size={size}"));
                for region_error in [false, true] {
                    // every batched task will get region error and fallback.
                    let _region_error = region_error.then(|| {
                        tidb_failpoint::enable_for_test(
                            "github.com/pingcap/tidb/pkg/store/copr/batchCopRegionError",
                            "return",
                        )
                    });
                    let context = format!("{table} paging={paging} size={size} region_error={region_error}");
                    assert_eq!(sorted(q(&mut tk, &format!("{base_sql} and c2 = 0"))), even_rows, "{context}");
                    assert_eq!(sorted(q(&mut tk, &format!("{base_sql} and c2 = 1"))), odd_rows, "{context}");
                    assert_eq!(q(&mut tk, &format!("{base_sql} and c2 = 0 order by c1 asc")), even_rows, "{context}");
                    assert_eq!(
                        q(&mut tk, &format!("{base_sql} and c2 = 1 order by c1 desc")),
                        reverse_odd_rows,
                        "{context}"
                    );
                }
            }
        }
    }
}

/// Go `TestCoprocessorBlockIssues56916`: a read cooled down to one worker
/// and no small-task workers (`issue56916`) still finishes.
#[test]
fn test_coprocessor_block_issues_56916() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 872);
    let _issue56916 = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/issue56916", "return");
    exec_all(&mut tk, &[
        "use test",
        "drop table if exists t_cooldown",
        "create table t_cooldown (id int auto_increment, k int, unique index(id));",
        "insert into t_cooldown (k) values (1);",
        "insert into t_cooldown (k) select id from t_cooldown;",
        "insert into t_cooldown (k) select id from t_cooldown;",
        "insert into t_cooldown (k) select id from t_cooldown;",
        "insert into t_cooldown (k) select id from t_cooldown;",
        "split table t_cooldown by (1),(2),(3),(4),(5),(6),(7),(8),(9),(10);",
    ]);
    let contains_one = |rows: Vec<Vec<String>>| rows.iter().flatten().any(|cell| cell.contains('1'));
    assert!(contains_one(q(&mut tk, "select * from t_cooldown use index(id) where id > 0 and id < 10")));
    assert!(contains_one(q(
        &mut tk,
        "select * from t_cooldown use index(id) where id between 1 and 10 or id between 124660 and 132790;"
    )));
}

/// Go `BuildCopIterator`: a cooled-down read (`issue56916`) has one worker,
/// also for its small tasks, so its requests never overlap.
#[test]
fn a_cooled_down_read_sends_one_request_at_a_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 874);
    exec_all(&mut tk, &[
        "create table t_cooled(id int primary key, a int, b int, index a(a))",
        "insert into t_cooled values(1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8)",
        "split table t_cooled by (2),(3),(4),(5),(6),(7),(8)",
        "set @@tidb_index_lookup_concurrency = 1",
        "set @@tidb_store_batch_size = 0",
    ]);
    let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let rows_of_table = tidb_tablecodec::table_key::gen_table_record_prefix(table_id_of(&mut tk, "t_cooled"));
    let (inside, seen) = (Arc::clone(&now), Arc::clone(&most));
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx",
        move |req: &mut dyn std::any::Any| {
            let req = req.downcast_mut::<tidb_proto::CoprocessorRequest>().expect("a coprocessor request");
            if req.ranges.first().is_some_and(|range| range.start.starts_with(&rows_of_table)) {
                seen.fetch_max(inside.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
                inside.fetch_sub(1, Ordering::SeqCst);
            }
        },
    );
    let sql = "select sum(b) from t_cooled use index(a) where a > 0";
    assert_eq!(q(&mut tk, sql), [["36"]]);
    assert!(most.swap(0, Ordering::SeqCst) > 1, "the small tasks run beside each other");
    let _issue56916 = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/issue56916", "return");
    assert_eq!(q(&mut tk, sql), [["36"]]);
    assert_eq!(most.load(Ordering::SeqCst), 1);
}

/// Go `handleTaskOnce`'s `onBeforeSendReqCtx` (as Go
/// `TestIndexLookUpPushDownCopTask` hooks it): every coprocessor request
/// reaches the hook before it is sent, carrying the session's alias.
#[test]
fn on_before_send_req_ctx_sees_every_coprocessor_request() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 873);
    exec_all(&mut tk, &[
        "create table t_before_send(id int primary key, a int, b int, index a(a))",
        "insert into t_before_send values(1,10,100),(2,20,200),(3,30,300)",
        "set @@tidb_session_alias='test_before_send_req_ctx'",
    ]);
    let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let hooked = Arc::clone(&seen);
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx",
        move |req: &mut dyn std::any::Any| {
            let req = req.downcast_mut::<tidb_proto::CoprocessorRequest>().expect("a coprocessor request");
            if req.connection_alias == "test_before_send_req_ctx" {
                hooked.lock().unwrap().push(req.tp);
            }
        },
    );
    assert_eq!(q(&mut tk, "select * from t_before_send use index(a) where a > 0 order by id"), [
        ["1", "10", "100"],
        ["2", "20", "200"],
        ["3", "30", "300"],
    ]);
    let seen = seen.lock().unwrap().clone();
    assert!(!seen.is_empty(), "no coprocessor request reached the hook");
}

/// Go `TestPerStmtTaskID`: every execution of a statement has a task ID of
/// its own, by which TiKV schedules its reads: `SetFromSessionVars` gives it
/// to the coprocessor requests, `InitSnapshotWithSessCtx` to the point reads.
#[test]
fn test_per_stmt_task_id() {
    use tikv_client::proto::{coprocessor, kvrpcpb};
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2285);
    let mut other = session(&stack, 2286);
    exec_all(&mut tk, &[
        "create table task_id (id int primary key, v int)",
        "insert into task_id values (1, 11), (2, 12), (3, 3)",
    ]);
    let table = tidb_tablecodec::table_key::gen_table_record_prefix(table_id_of(&mut tk, "task_id"));
    let sent: Arc<tidb_goruntime::sync::Mutex<Vec<(&'static str, u64)>>> = Arc::default();
    let recorded = Arc::clone(&sent);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let any = request.as_any();
        let (kind, key, context) = if let Some(request) = any.downcast_ref::<coprocessor::Request>() {
            ("cop", request.ranges.first().map(|range| &range.start[..]), &request.context)
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::GetRequest>() {
            ("get", Some(request.key.as_slice()), &request.context)
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            ("batch get", request.keys.first().map(Vec::as_slice), &request.context)
        } else {
            return;
        };
        if key.is_some_and(|key| logical_rpc_key(key).starts_with(&table)) {
            recorded.lock().unwrap().push((kind, context.as_ref().map_or(0, |context| context.task_id)));
        }
    })));
    let task_id_of = |tk: &mut Session, kind: &str, sql: &str| {
        sent.lock().unwrap().clear();
        q(tk, sql);
        let id = tk.stmt_ctx_task_id();
        let sent = sent.lock().unwrap().clone();
        assert!(!sent.is_empty() && sent.iter().all(|request| *request == (kind, id)), "{sql}: {id}, {sent:?}");
        id
    };
    q(&mut tk, "begin");
    let ids = [
        task_id_of(&mut tk, "cop", "select * from task_id where v > 10"),
        task_id_of(&mut tk, "cop", "select * from task_id where v < 5"),
        task_id_of(&mut other, "cop", "select * from task_id where v < 5"),
        task_id_of(&mut tk, "get", "select * from task_id where id = 1"),
        task_id_of(&mut tk, "batch get", "select * from task_id where id in (2, 3)"),
        task_id_of(&mut other, "get", "select * from task_id where id = 1"),
    ];
    q(&mut tk, "commit");
    stack.rpc.set_send_hook(None);
    let distinct = ids.iter().collect::<std::collections::BTreeSet<_>>();
    assert!(distinct.len() == ids.len() && !distinct.contains(&0), "{ids:?}");
}

/// Go's `workerPool` with `tidb_index_lookup_concurrency = 1` never starts a
/// table worker beside the running index worker (`needSpawn` wants
/// `workers < 1`), so once the 50-slot result channel fills, the index worker
/// waits on a reader that waits on a queued table task. Go master 727915525b9
/// hangs on this statement (1500 rows: 47 table tasks, returns; 1800 rows:
/// hangs). The index worker runs a queued table task itself when the channel
/// is full.
#[test]
fn one_lookup_worker_drains_more_table_tasks_than_the_result_channel_holds() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 878);
    exec_all(&mut tk, &[
        "CREATE TABLE lookup_tasks (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, KEY ia(a))",
        "SET tidb_index_lookup_size = 1, tidb_index_lookup_concurrency = 1",
    ]);
    let query = "SELECT b FROM lookup_tasks FORCE INDEX (ia) WHERE a > 0 ORDER BY a";
    assert!(plan_lines(&mut tk, query).iter().any(|line| line.contains("IndexLookUp")));
    assert!(q(&mut tk, query).is_empty());

    let values = (1..=2000)
        .map(|i| format!("({i},{i},{i})"))
        .collect::<Vec<_>>()
        .join(",");
    rows(&mut tk, &format!("INSERT INTO lookup_tasks VALUES {values}"));
    let expected: Vec<_> = (1..=2000).map(|i| vec![i.to_string()]).collect();
    assert_eq!(q(&mut tk, query), expected);
    // More table tasks than the result channel's 50 slots.
    let analyzed = q(&mut tk, &format!("EXPLAIN ANALYZE {query}"));
    let lookup = analyzed
        .iter()
        .find(|row| row[0].contains("IndexLookUp"))
        .unwrap_or_else(|| panic!("no IndexLookUp: {analyzed:?}"));
    let info = lookup.iter().find(|cell| cell.contains("table_task:")).expect("table_task stats");
    let num: usize = info
        .split("table_task: {")
        .nth(1)
        .and_then(|rest| rest.split("num: ").nth(1))
        .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("table_task num in {info}"));
    assert!(num > 51, "{info}");
}

/// Go `TestSkipScanCoprocessorRequest` (0c55bd87c60): a skip-scan index or
/// common-handle scan carries `SkipScan{prefix_column_count}` in its
/// coprocessor request (descending for MAX), and none without
/// `tidb_opt_enable_skip_scan`. Storage may ignore it (unistore does), so
/// the answers are the same either way.
#[test]
fn skip_scan_reaches_the_coprocessor_request() {
    use prost::Message;
    const ALIAS: &str = "test_skip_scan_cop";
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 879);
    let index_values = (0..40)
        .flat_map(|i| {
            let n = if i % 2 == 0 { "null".to_string() } else { i.to_string() };
            [format!("(null, 1, {n})"), "(1, 1, null)".to_string(), format!("(2, null, {i})")]
        })
        .collect::<Vec<_>>()
        .join(",");
    let table_values = (0..120).map(|i| format!("({}, {i})", i % 3)).collect::<Vec<_>>().join(",");
    exec_all(&mut tk, &[
        "set session sql_mode = 'ONLY_FULL_GROUP_BY'",
        "create table skip_idx (a int, b int, n int, key idx(a, b, n))",
        "create table skip_pk (g int, n int, primary key(g, n) clustered)",
        &format!("insert into skip_idx values {index_values}"),
        &format!("insert into skip_pk values {table_values}"),
        "analyze table skip_idx, skip_pk",
        &format!("set session tidb_session_alias = '{ALIAS}'"),
    ]);
    let query_and_capture = |tk: &mut _, sql: &str, want: &[&str]| -> Vec<Vec<u8>> {
        let requests = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let hooked = Arc::clone(&requests);
        let _hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx",
            move |req: &mut dyn std::any::Any| {
                let req = req.downcast_mut::<tidb_proto::CoprocessorRequest>().expect("a coprocessor request");
                if req.connection_alias == ALIAS && req.tp == tidb_kv::REQ_TYPE_DAG {
                    hooked.lock().unwrap().push(req.data.to_vec());
                }
            },
        );
        let mut got: Vec<String> = q(tk, sql).into_iter().map(|row| row.join(" ")).collect();
        got.sort();
        assert_eq!(got, want, "{sql}");
        drop(_hook);
        let captured = std::mem::take(&mut *requests.lock().unwrap());
        captured
    };
    let cases: [(&str, &[&str], tidb_proto::tipb::ExecType, u32, bool); 4] = [
        (
            "select /*+ stream_agg() */ a, b, min(n) from skip_idx group by a, b",
            &["1 1 NULL", "2 NULL 0", "NULL 1 1"],
            tidb_proto::tipb::ExecType::TypeIndexScan,
            2,
            false,
        ),
        (
            "select /*+ stream_agg() */ a, b, max(n) from skip_idx group by a, b",
            &["1 1 NULL", "2 NULL 39", "NULL 1 39"],
            tidb_proto::tipb::ExecType::TypeIndexScan,
            2,
            true,
        ),
        (
            "select /*+ stream_agg() */ g, min(n) from skip_pk group by g",
            &["0 0", "1 1", "2 2"],
            tidb_proto::tipb::ExecType::TypeTableScan,
            1,
            false,
        ),
        (
            "select /*+ stream_agg() */ g, max(n) from skip_pk group by g",
            &["0 117", "1 118", "2 119"],
            tidb_proto::tipb::ExecType::TypeTableScan,
            1,
            true,
        ),
    ];
    for enabled in [1, 0] {
        exec_all(&mut tk, &[&format!("set session tidb_opt_enable_skip_scan = {enabled}")]);
        for (sql, want, scan_type, prefix_cols, desc) in cases {
            let requests = query_and_capture(&mut tk, sql, want);
            assert!(!requests.is_empty(), "expected a scan request for {sql}");
            for data in requests {
                let dag = tidb_proto::tipb::DagRequest::decode(data.as_slice()).expect(sql);
                let scan = dag.executors.first().unwrap_or_else(|| panic!("{sql}: no executors"));
                assert_eq!(scan.tp, Some(scan_type as i32), "{sql}");
                let (skip_scan, scan_desc) = if scan_type == tidb_proto::tipb::ExecType::TypeIndexScan {
                    let s = scan.idx_scan.as_ref().expect(sql);
                    (s.skip_scan.clone(), s.desc.unwrap_or_default())
                } else {
                    let s = scan.tbl_scan.as_ref().expect(sql);
                    (s.skip_scan.clone(), s.desc.unwrap_or_default())
                };
                if enabled == 0 {
                    assert!(skip_scan.is_none(), "{sql}");
                    continue;
                }
                let skip_scan = skip_scan.unwrap_or_else(|| panic!("{sql}: no SkipScan"));
                assert_eq!(skip_scan.prefix_column_count, Some(prefix_cols), "{sql}");
                assert_eq!(scan_desc, desc, "{sql}");
            }
        }
    }
}

/// Go `TestDMLWithLiteCopWorker`, before its split: a one-region read sends
/// its single cop task from the lite worker and never falls back to the
/// concurrent workers. The sysbench-shaped range reads below run with
/// paging on as well: a drained first page leaves no task either.
#[test]
fn test_dml_with_lite_cop_worker_before_split() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 879);
    exec_all(&mut tk, &[
        "use test",
        "create table t1 (id bigint auto_increment key, b int);",
        "insert into t1 (b) values (1),(2),(3),(4),(5),(6),(7),(8);",
    ]);
    for _ in 0..8 {
        exec_all(&mut tk, &["insert into t1 (b) select b from t1;"]);
    }
    assert_eq!(q(&mut tk, "select count(*) from t1"), [["2048"]]);
    let fallbacks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&fallbacks);
    tidb_copr::cop_paging::set_lite_worker_fallback_hook_for_test(Some(Arc::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    })));
    struct Unhook;
    impl Drop for Unhook {
        fn drop(&mut self) {
            tidb_copr::cop_paging::set_lite_worker_fallback_hook_for_test(None);
        }
    }
    let _unhook = Unhook;
    let fallbacks_now = || fallbacks.load(std::sync::atomic::Ordering::SeqCst);

    exec_all(&mut tk, &["set @@tidb_enable_paging = off", "update t1 set b=b+1 where id >= 0;"]);
    assert_eq!(fallbacks_now(), 0, "unexpected lite worker fallback before split");

    exec_all(&mut tk, &["set @@tidb_enable_paging = on"]);
    assert_eq!(q(&mut tk, "select count(b) from t1 where id between 1 and 100"), [["100"]]);
    assert_eq!(q(&mut tk, "select sum(b) from t1 where id between 1 and 2"), [["5"]]);
    assert_eq!(q(&mut tk, "select distinct b from t1 where id between 1 and 3 order by b"), [["2"], ["3"], ["4"]]);
    assert_eq!(fallbacks_now(), 0, "a drained first page fell back to the concurrent workers");
}

/// The coprocessor requests of one session in flight at once, as
/// `onBeforeSendReqCtx` sees them.
#[derive(Default)]
struct InFlightRequests {
    sent: std::sync::atomic::AtomicUsize,
    active: std::sync::atomic::AtomicUsize,
    max_active: std::sync::atomic::AtomicUsize,
}

impl InFlightRequests {
    /// Counts the requests of `alias` that `counts` admits, each held for
    /// `hold`.
    fn watch(
        self: &Arc<Self>,
        alias: &'static str,
        hold: std::time::Duration,
        counts: fn(&tidb_proto::CoprocessorRequest) -> bool,
    ) -> impl Drop {
        use std::sync::atomic::Ordering::SeqCst;
        let seen = Arc::clone(self);
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx",
            move |req: &mut dyn std::any::Any| {
                let req = req.downcast_mut::<tidb_proto::CoprocessorRequest>().expect("a coprocessor request");
                if req.connection_alias != alias || !counts(req) {
                    return;
                }
                seen.sent.fetch_add(1, SeqCst);
                let active = seen.active.fetch_add(1, SeqCst) + 1;
                seen.max_active.fetch_max(active, SeqCst);
                tidb_goruntime::proc::sleep(hold);
                seen.active.fetch_sub(1, SeqCst);
            },
        )
    }

    fn sent_and_max_active(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::SeqCst;
        (self.sent.load(SeqCst), self.max_active.load(SeqCst))
    }
}

/// Go `TestPartitionIndexLookUpMergeWithSkewedPartitions`' `isIndexScanReq`.
fn is_index_scan_request(req: &tidb_proto::CoprocessorRequest) -> bool {
    use prost::Message;
    let Ok(dag) = tidb_proto::tipb::DagRequest::decode(req.data.as_ref()) else {
        return false;
    };
    let has = |tp: tidb_proto::tipb::ExecType| dag.executors.iter().any(|executor| executor.tp == Some(tp as i32));
    has(tidb_proto::tipb::ExecType::TypeIndexScan)
        && !has(tidb_proto::tipb::ExecType::TypeTableScan)
        && !has(tidb_proto::tipb::ExecType::TypePartitionTableScan)
}

/// Go `RequestBuilder.SetFromSessionVars`: a paged request starts at
/// `tidb_min_paging_size` rows.
#[test]
fn the_first_page_holds_the_sessions_minimum() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2282);
    exec_all(&mut tk, &["create table t_page (id int primary key, v int)", "insert into t_page values (1, 1), (2, 2), (3, 3)"]);
    for minimum in [None, Some(7)] {
        if let Some(minimum) = minimum {
            exec_all(&mut tk, &[&format!("set @@tidb_min_paging_size={minimum}")]);
        }
        let pages = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&pages);
        stack.rpc.set_send_hook(Some(Arc::new(move |request| {
            if let Some(request) = request.as_any().downcast_ref::<tikv_client::proto::coprocessor::Request>() {
                if request.paging_size > 0 {
                    seen.lock().unwrap().push(request.paging_size);
                }
            }
        })));
        // A LIMIT below the first page asks for no page at all.
        assert_eq!(q(&mut tk, "select id from t_page where v > 1 limit 200"), [["2"], ["3"]]);
        stack.rpc.set_send_hook(None);
        assert_eq!(pages.lock().unwrap().first(), Some(&minimum.unwrap_or(128)));
    }
}

/// Go `TestQueryCopStoreLimiterLimitsSameStoreCoprRequests`:
/// `tidb_query_cop_store_limit` bounds the coprocessor requests one query has
/// in flight at a store.
#[test]
fn query_cop_store_limit_bounds_the_requests_at_one_store() {
    const ALIAS: &str = "test_query_cop_store_limit";
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 880);
    let values = (0..100).map(|i| format!("({i}, {i})")).collect::<Vec<_>>().join(",");
    exec_all(&mut tk, &[
        "set @@tidb_distsql_scan_concurrency=8",
        "set @@tidb_enable_paging=off",
        "create table t_store_limit (id int primary key, v int)",
        &format!("insert into t_store_limit values {values}"),
        "split table t_store_limit by (20), (40), (60), (80)",
        &format!("set @@tidb_session_alias='{ALIAS}'"),
    ]);
    // Every region task goes through the iterator's workers.
    let _lite = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker", "return(1)");
    for (limit, most) in [(1, 1), (2, 2)] {
        exec_all(&mut tk, &[&format!("set @@tidb_query_cop_store_limit={limit}")]);
        let requests = Arc::new(InFlightRequests::default());
        let _hook = requests.watch(ALIAS, std::time::Duration::from_millis(20), |_| true);
        assert_eq!(q(&mut tk, "select sum(v) from t_store_limit where id >= 0"), [["4950"]]);
        let (sent, max_active) = requests.sent_and_max_active();
        assert!(sent >= 5, "{sent} requests");
        assert!(max_active <= most, "limit {limit}: {max_active} requests at once");
    }
    let analyzed = q(&mut tk, "explain analyze select sum(v) from t_store_limit where id >= 0");
    assert!(!analyzed.is_empty());
}

/// Go `TestPartitionIndexLookUpMergeWithSkewedPartitions` and dd8253cf5d: an
/// index lookup over many partitions keeps `2 * tidb_distsql_scan_concurrency`
/// index requests in flight, whether it merges the partitions by the order-by
/// columns or reads them in turn.
#[test]
fn an_index_lookup_over_many_partitions_bounds_its_index_requests() {
    const ALIAS: &str = "test_partition_merge_skew";
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 881);
    let values = (0..1000)
        .map(|a| format!("({a}, {}, 0)", a % 23))
        .chain((1..100).flat_map(|p| {
            (0..100).map(move |i| {
                let a = 1_000_000 + p * 10_000 + i;
                format!("({a}, {}, {p})", a % 29)
            })
        }))
        .collect::<Vec<_>>()
        .join(",");
    exec_all(&mut tk, &[
        "set @@tidb_partition_prune_mode='dynamic'",
        "set @@tidb_distsql_scan_concurrency=2",
        // The limit under test is the merge's own.
        "set @@tidb_query_cop_store_limit=0",
        "set @@tidb_max_chunk_size=64",
        "create table t_merge_skew(a int, b int, p int, key idx_a(a)) partition by hash(p) partitions 100",
        &format!("insert into t_merge_skew values {values}"),
        &format!("set @@tidb_session_alias='{ALIAS}'"),
    ]);
    let _lite = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker", "return(1)");
    for (query, rows) in [
        ("select b from t_merge_skew force index(idx_a) where a >= 0 order by a limit 3000", 3000),
        ("select b from t_merge_skew force index(idx_a) where a >= 0", 10_900),
    ] {
        assert!(plan_lines(&mut tk, query).iter().any(|line| line.contains("IndexLookUp")), "{query}");
        let requests = Arc::new(InFlightRequests::default());
        let _hook = requests.watch(ALIAS, std::time::Duration::from_millis(15), is_index_scan_request);
        assert_eq!(q(&mut tk, query).len(), rows, "{query}");
        let (sent, max_active) = requests.sent_and_max_active();
        assert!(sent >= 100, "{query}: {sent} index requests");
        assert!((1..=5).contains(&max_active), "{query}: {max_active} index requests at once");
    }
}

/// Go `util.GenLogFields` reads the running statement's `StmtCtx`: what its
/// coprocessor tasks cost so far is on its process row while it runs, and
/// let go of when it ends, so that the next statement reuses the record.
#[test]
fn a_running_statements_execution_details_are_on_its_process_row() {
    let (stack, _users) = cop_backed_stack();
    let mut session = sql_kit::session(&stack, 2171);
    sql_kit::exec_all(&mut session, &["create table running (a int)", "insert into running values (1)"]);
    let processes = stack.factory.processes();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let watcher = std::thread::spawn({
        let (processes, seen) = (processes.clone(), Arc::clone(&seen));
        move || {
            use tidb_sessmgr::processinfo::SessionManager as _;
            for _ in 0..500 {
                if let Some(details) = processes.get_process_info(2171).and_then(|info| info.stmt_exec_details.clone()) {
                    let fields = details.exec_details().to_zap_fields();
                    if fields.iter().any(|field| field.key == "request_count") {
                        *seen.lock().unwrap() = fields.iter().map(|field| field.key.to_string()).collect();
                        return;
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
    });
    assert_eq!(sql_kit::q(&mut session, "select sleep(0.5) from running"), [["0"]]);
    watcher.join().unwrap();
    assert!(seen.lock().unwrap().iter().any(|key| key == "request_count"), "{:?}", seen.lock().unwrap());
    use tidb_sessmgr::processinfo::SessionManager as _;
    assert!(processes.get_process_info(2171).unwrap().stmt_exec_details.is_none());
}
