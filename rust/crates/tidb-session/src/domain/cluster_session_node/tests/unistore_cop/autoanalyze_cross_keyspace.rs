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

//! Go `pkg/dxf/autoanalyze/cross_keyspace_test.go`.

use super::super::super::auto_analyze_sessions::SESSIONS;
use super::*;
use std::collections::HashMap;
use std::time::Duration;

use tidb_dxf_autoanalyze::{run_cross_keyspace, TaskMeta};
use tidb_failpoint::enable_call_for_test;
use tidb_goruntime::chan;
use tidb_goruntime::sync::Mutex;

use crate::domain::mock_store::MockStoreDomain;

const BEFORE_SEND: &str = "github.com/pingcap/tidb/pkg/executor/analyzeBeforeSendToSaveResults";
const SOON: Duration = Duration::from_secs(30);

/// The user keyspace's session, with Go testkit's `MustExec` and `MustQuery`.
struct UserTk(Session);

impl UserTk {
    fn exec(&mut self, sql: &str) {
        rows(&mut self.0, sql);
    }

    /// The rows, each with its columns joined by a space.
    fn query(&mut self, sql: &str) -> Vec<String> {
        displayed(rows(&mut self.0, sql)).into_iter().map(|row| row.join(" ")).collect()
    }

    /// Go `tableRef`.
    fn table_ref(&mut self, domain: &Domain, name: &str) -> (i64, TaskMeta) {
        let catalog = domain.catalog.get_latest();
        let db_id = catalog.schema_by_name("test").expect("test").read().id;
        let table_id = table_id_of(&mut self.0, name);
        (table_id, TaskMeta { sql: String::new(), params: Vec::new(), db_id, table_id, process_id: 0 })
    }
}

/// Go `TestAnalyzeUserTableOnServiceNode`: runs ANALYZE of user keyspace
/// tables with the SYSTEM keyspace domain, the way a DXF service node of the
/// next-gen kernel does. The statement session sees only the table of the
/// task meta.
#[test]
fn test_analyze_user_table_on_service_node() {
    if tidb_config_kerneltype::is_classic() {
        return;
    }
    const USER_KS: &str = "ks1";
    let _skip_close = enable_call_for_test("github.com/pingcap/tidb/pkg/domain/crossks/skipCloseStore", |value| {
        *value.downcast_mut::<bool>().expect("the store's flag") = false;
    });
    let system = MockStoreDomain::create_for_keyspace("SYSTEM").expect("the SYSTEM store");
    let user = MockStoreDomain::create_for_keyspace(USER_KS).expect("the user store");
    let (sys_dom, user_dom) = (system.factory(), user.factory());
    let mut sys_tk = UserTk(system.new_session().expect("a SYSTEM session"));
    let mut tk = UserTk(user.new_session().expect("a user session"));
    tk.exec("create database if not exists test");
    tk.exec("use test");
    let runtime = crate::domain::cross_ks::SessionManager::create_session_manager(
        "SYSTEM",
        user.transaction_opener(),
        None,
        sys_dom.server_info.as_ref().expect("the node's info").get_local_server_info(),
        Duration::from_secs(1),
        user_dom.mpp_client.clone(),
        tidb_domain::global_sysvars::GlobalSysvars::new(),
    )
    .expect("the runtime of the user keyspace");
    let ctx = tidb_gocontext::Context::background();
    let run = |meta: &TaskMeta, sql: &str, params: &[&str]| {
        let meta = TaskMeta {
            sql: sql.to_owned(),
            params: params.iter().map(ToString::to_string).collect(),
            ..meta.clone()
        };
        run_cross_keyspace(&ctx, runtime.as_ref(), SESSIONS, sys_dom, &meta).map_err(|error| error.to_string())
    };
    const TABLE: &str = "analyze table %n.%n";

    // A plain table. The statistics go to the user keyspace, and nothing to the SYSTEM keyspace.
    tk.exec("create table t (a int primary key, b int, c varchar(16), index idx_b(b))");
    tk.exec("insert into t values (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 3, 'c')");
    let (t, t_ref) = tk.table_ref(user_dom, "t");
    run(&t_ref, TABLE, &["test", "t"]).expect("a plain table");
    assert_eq!(tk.query(&format!("select count, modify_count from mysql.stats_meta where table_id = {t}")), ["4 0"]);
    assert_eq!(
        tk.query("select table_schema, table_name, state from mysql.analyze_jobs where job_info like 'auto analyze%'"),
        ["test t finished"]
    );
    assert_eq!(sys_tk.query(&format!("select count(*) from mysql.stats_meta where table_id = {t}")), ["0"]);
    assert_eq!(sys_tk.query("select count(*) from mysql.analyze_jobs"), ["0"]);
    let options = format!("select count(*) from mysql.analyze_options where table_id = {t}");
    assert_eq!(tk.query(&options), ["1"]);
    assert_eq!(sys_tk.query(&options), ["0"]);
    // The result equals what the user keyspace gets when it analyzes the table itself.
    let histograms = |id: i64| {
        format!(
            "select hist_id, is_index, distinct_count, null_count, stats_ver from mysql.stats_histograms \
             where table_id = {id} order by is_index, hist_id"
        )
    };
    let from_service = tk.query(&histograms(t));
    tk.exec("analyze table t");
    assert_eq!(tk.query(&histograms(t)), from_service);

    // The statement plans with the stats of the user keyspace: the sample rate
    // follows the row count that the keyspace has recorded for the table.
    tk.exec(&format!("update mysql.stats_meta set count = 1100000 where table_id = {t}"));
    run(&t_ref, TABLE, &["test", "t"]).expect("a large table");
    assert_eq!(
        tk.query("select count(*) from mysql.analyze_jobs where table_name = 't' and job_info like '%, 0.1 samplerate'"),
        ["1"]
    );

    // Merge a saved option from the user keyspace with a new one from the statement.
    tk.exec(&format!("update mysql.analyze_options set buckets = 17 where table_id = {t}"));
    run(&t_ref, "analyze table %n.%n with 1 topn", &["test", "t"]).expect("saved options");
    assert_eq!(tk.query(&format!("select buckets, topn from mysql.analyze_options where table_id = {t}")), ["17 1"]);

    // Partitions of a partitioned table, with the global statistics merged from them.
    tk.exec(
        "create table pt (a int primary key, b int, index idx_b(b)) partition by range (a) \
         (partition p0 values less than (10), partition p1 values less than (20))",
    );
    tk.exec("insert into pt values (1, 1), (2, 2), (11, 11), (12, 12), (13, 13)");
    let (pt, pt_ref) = tk.table_ref(user_dom, "pt");
    {
        // The mock store has no PD. Force the sample-rate calculation to count the rows in SQL.
        let _count = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/internal/pdhelper/calcSampleRateByStorageCount",
            "return(true)",
        );
        let counts = Arc::new(Mutex::new(HashMap::new()));
        let seen = Arc::clone(&counts);
        let _counted =
            enable_call_for_test("github.com/pingcap/tidb/pkg/executor/internal/pdhelper/afterCountTableRows", move |value| {
                let (partition, count) = value.downcast_ref::<(String, i64)>().expect("a partition's count").clone();
                seen.lock().unwrap().insert(partition, count);
            });
        run(&pt_ref, "analyze table %n.%n partition %n, %n", &["test", "pt", "p0", "p1"]).expect("small partitions");
        assert_eq!(*counts.lock().unwrap(), HashMap::from([("p0".to_owned(), 2), ("p1".to_owned(), 3)]));
    }
    assert_eq!(tk.query(&format!("select count from mysql.stats_meta where table_id = {pt}")), ["5"]);
    assert_eq!(
        tk.query(
            "select partition_name, left(job_info, 18), state from mysql.analyze_jobs \
             where table_name = 'pt' order by partition_name, id"
        ),
        [
            " merge global stats finished",
            " merge global stats finished",
            "p0 auto analyze table finished",
            "p1 auto analyze table finished",
        ]
    );

    // A schema change of the user keyspace is seen by the next statement.
    tk.exec("alter table t add column d int default 7");
    run(&t_ref, TABLE, &["test", "t"]).expect("a changed table");
    assert_eq!(
        tk.query(&format!(
            "select count(*) from mysql.stats_histograms where table_id = {t} and is_index = 0 and hist_id = 4 and stats_ver = 2"
        )),
        ["1"]
    );

    // A cached table is analyzed like a normal one.
    tk.exec("create table ct (a int primary key, b int)");
    tk.exec("insert into ct values (1, 1), (2, 2), (3, 3)");
    tk.exec("alter table ct cache");
    let (ct, ct_ref) = tk.table_ref(user_dom, "ct");
    run(&ct_ref, TABLE, &["test", "ct"]).expect("a cached table");
    assert_eq!(tk.query(&format!("select count from mysql.stats_meta where table_id = {ct}")), ["3"]);

    // The analyze settings come from the user keyspace. The process-level values
    // hold those of the SYSTEM keyspace on a service node, so they are set apart here.
    tk.exec("create table st (a int primary key, b int, c int, e int, index idx_b(b))");
    tk.exec("insert into st values (1, 1, 1, 1), (2, 2, 2, 2)");
    tk.query("select * from st where c > 0");
    user_dom.stats_handle().usage().dump_col_stats_usage_to_kv().expect("the column usage");
    tk.exec("create table skew (a int)");
    tk.exec(&format!(
        "insert into skew values {}(2),(2),(2),(3),(3),(3),(4),(4),(4),(5),(5),(5),(6),(6),(6)",
        "(1),".repeat(20)
    ));
    tk.exec("create table singles (a int) partition by hash(a) partitions 6");
    tk.exec("insert into singles values (1),(2),(3),(4),(5),(6)");
    user_dom.stats_handle().usage().dump_stats_delta_to_kv(true, &[]).expect("the stats deltas");
    let ndv_threshold = tk.query("select @@global.tidb_analyze_sampled_ndv_threshold").remove(0);
    tk.exec("set global tidb_analyze_default_num_buckets = 64");
    tk.exec("set global tidb_analyze_default_num_topn = 4");
    tk.exec("set global tidb_analyze_column_options = 'predicate'");
    tk.exec("set global tidb_analyze_sampled_ndv_threshold = 0");
    // The runtime caches the global variables of the user keyspace. Like the
    // sysvar cache of a domain, it reloads them when etcd notifies a change.
    let user_global_vars = runtime.global_var_accessor();
    user_global_vars.load().expect("the user keyspace's variables");
    // The user keyspace keeps the default of tidb_persist_analyze_options, which is ON.
    tidb_vardef::PERSIST_ANALYZE_OPTIONS.store(false, Ordering::SeqCst);
    tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS.store(256, Ordering::SeqCst);
    tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.store(100, Ordering::SeqCst);
    // The table has more rows than this threshold, so this value would sample NDV.
    tidb_vardef::ANALYZE_SAMPLED_NDV_THRESHOLD.store(1, Ordering::SeqCst);
    let top_n_count =
        |id: i64| format!("select count(*) from mysql.stats_top_n where table_id = {id} and is_index = 0 and hist_id = 1");
    {
        // Prune using the user defaults.
        let (id, meta) = tk.table_ref(user_dom, "skew");
        run(&meta, "analyze table %n.%n all columns", &["test", "skew"]).expect("a skewed table");
        // Only 1 is frequent. The other five values fit into two buckets.
        assert_eq!(tk.query(&top_n_count(id)), ["1"]);
        assert_eq!(
            tk.query(&format!(
                "select count(*) from mysql.stats_buckets where table_id = {id} and is_index = 0 and hist_id = 1"
            )),
            ["2"]
        );
    }
    {
        // Prune the global TopN.
        let (id, meta) = tk.table_ref(user_dom, "singles");
        run(&meta, "analyze table %n.%n all columns", &["test", "singles"]).expect("one row per partition");
        // One singleton per partition gives the merge six candidates for four slots.
        assert_eq!(tk.query(&top_n_count(id)), ["0"]);
        assert_eq!(
            tk.query(&format!(
                "select sum(count) from mysql.stats_buckets where table_id = {id} and is_index = 0 and hist_id = 1"
            )),
            ["6"]
        );
    }
    let (st, st_ref) = tk.table_ref(user_dom, "st");
    run(&st_ref, TABLE, &["test", "st"]).expect("the user keyspace's settings");
    tidb_vardef::PERSIST_ANALYZE_OPTIONS.store(true, Ordering::SeqCst);
    tk.exec("set global tidb_analyze_default_num_buckets = 256");
    tk.exec("set global tidb_analyze_default_num_topn = 100");
    tk.exec("set global tidb_analyze_column_options = 'ALL'");
    tk.exec(&format!("set global tidb_analyze_sampled_ndv_threshold = {ndv_threshold}"));
    assert_eq!(
        tk.query("select job_info like '%64 buckets%', job_info like '%all columns%' from mysql.analyze_jobs where table_name = 'st'"),
        ["1 0"]
    );
    // The options are saved only if the planner reads ON from the user keyspace.
    assert_eq!(tk.query(&format!("select count(*) from mysql.analyze_options where table_id = {st}")), ["1"]);
    assert_eq!(
        tk.query("select count(*) from mysql.analyze_jobs where table_name = 'st' and job_info like '%ndvrate%'"),
        ["0"]
    );

    // The usage of a dropped column is removed before the statement reads the predicate columns.
    tk.exec("create table dc (a int primary key, b int, c int)");
    tk.exec("insert into dc values (1, 1, 1), (2, 2, 2)");
    tk.query("select * from dc where c > 0");
    user_dom.stats_handle().usage().dump_col_stats_usage_to_kv().expect("the column usage");
    let (dc, dc_ref) = tk.table_ref(user_dom, "dc");
    let usage = format!("select count(*) from mysql.column_stats_usage where table_id = {dc} and column_id = 3");
    assert_eq!(tk.query(&usage), ["1"]);
    tk.exec("alter table dc drop column c");
    run(&dc_ref, "analyze table %n.%n predicate columns", &["test", "dc"]).expect("a dropped column");
    assert_eq!(tk.query(&usage), ["0"]);

    // Indexes, a global index, generated columns and a foreign key. The results equal those of the
    // user keyspace's own ANALYZE.
    run(&t_ref, "analyze table %n.%n index %n", &["test", "t", "idx_b"]).expect("an index");
    run(&pt_ref, "analyze table %n.%n partition %n index %n", &["test", "pt", "p0", "idx_b"]).expect("a partition's index");
    tk.exec(
        "create table gpt (a int, b int, c int, primary key (a) nonclustered, unique key ub(b) global, index ic(c)) \
         partition by hash(a) partitions 2",
    );
    tk.exec("insert into gpt values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, 5)");
    let (gpt, gpt_ref) = tk.table_ref(user_dom, "gpt");
    run(&gpt_ref, "analyze table %n.%n partition %n, %n", &["test", "gpt", "p0", "p1"]).expect("partitions");
    run(&gpt_ref, "analyze table %n.%n index %n", &["test", "gpt", "ub"]).expect("a global index");
    let from_service = tk.query(&histograms(gpt));
    tk.exec("analyze table gpt");
    assert_eq!(tk.query(&histograms(gpt)), from_service);
    tk.exec("create table gc (a int, b int as (a + 1) virtual, c int, index ib(b), index ie((a + c)))");
    tk.exec("insert into gc (a, c) values (1, 1), (2, 2), (3, 3)");
    let (gc, gc_ref) = tk.table_ref(user_dom, "gc");
    run(&gc_ref, TABLE, &["test", "gc"]).expect("generated columns");
    let from_service = tk.query(&histograms(gc));
    tk.exec("analyze table gc");
    assert_eq!(tk.query(&histograms(gc)), from_service);
    tk.exec("create table fkp (id int primary key)");
    tk.exec("create table fkc (id int primary key, pid int, foreign key (pid) references fkp(id))");
    tk.exec("insert into fkp values (1)");
    tk.exec("insert into fkc values (1, 1)");
    let (_, fkc_ref) = tk.table_ref(user_dom, "fkc");
    run(&fkc_ref, TABLE, &["test", "fkc"]).expect("a foreign key");
    assert_eq!(
        tk.query(
            "select count(*) from mysql.analyze_jobs where table_name in ('t', 'pt', 'gpt', 'gc', 'fkc') and state != 'finished'"
        ),
        ["0"]
    );

    // With tidb_enable_analyze_snapshot of the user keyspace, the rows written during the statement
    // are added to the count that the statement reads at its start.
    tk.exec("set global tidb_enable_analyze_snapshot = ON");
    user_global_vars.load().expect("the user keyspace's variables");
    tk.exec("create table sn (a int primary key, b int, index ib(b))");
    tk.exec("insert into sn values (1, 1), (2, 2), (3, 3)");
    // The dispatcher flushes the stats deltas before it submits a task, and `run` does not.
    let (sn, sn_ref) = tk.table_ref(user_dom, "sn");
    tk.exec("flush stats_delta test.sn");
    run(&sn_ref, TABLE, &["test", "sn"]).expect("a snapshot");
    // A delta that was not flushed before the statement would add its rows again.
    user_dom.stats_handle().usage().dump_stats_delta_to_kv(true, &[]).expect("the stats deltas");
    let meta_of_sn = format!("select count, modify_count from mysql.stats_meta where table_id = {sn}");
    assert_eq!(tk.query(&meta_of_sn), ["3 0"]);
    {
        let writer = Mutex::new(Some(user.new_session().expect("the writer")));
        let dom = Arc::clone(user_dom);
        let (wrote, written) = chan::unbounded();
        let _write = enable_call_for_test(BEFORE_SEND, move |_| {
            let Some(mut writer) = writer.lock().unwrap().take() else { return };
            rows(&mut writer, "insert into test.sn values (4, 4), (5, 5)");
            let _ = wrote.send(dom.stats_handle().usage().dump_stats_delta_to_kv(true, &[]));
        });
        run(&sn_ref, TABLE, &["test", "sn"]).expect("a write during the statement");
        written.try_recv().expect("the write ran").expect("the write's delta");
    }
    // The statement read 3 rows. With the snapshot OFF, the count would be 3.
    assert_eq!(tk.query(&meta_of_sn), ["5 2"]);
    tk.exec("set global tidb_enable_analyze_snapshot = OFF");

    // A kill while a save worker holds a result. The jobs show the process of the dispatcher, and
    // the statement ends after the worker: the jobs end even though the pool closes after it.
    tk.exec("create table kp (a int, b int) partition by hash(a) partitions 4");
    tk.exec("insert into kp values (1, 1), (2, 2), (3, 3), (4, 4)");
    let (_, kp_ref) = tk.table_ref(user_dom, "kp");
    let kp_ref = TaskMeta { process_id: 12345, ..kp_ref };
    {
        let (worker_paused, worker_pauses) = chan::unbounded();
        let (release_worker, worker_released) = chan::unbounded::<()>();
        let worker_calls = AtomicU64::new(0);
        let _worker = enable_call_for_test("github.com/pingcap/tidb/pkg/executor/analyzeSaveWorkerBeforeHandleSignal", move |_| {
            if worker_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = worker_paused.send(());
                let _ = worker_released.recv();
            }
        });
        let (send_paused, send_pauses) = chan::unbounded();
        let (release_send, send_released) = chan::unbounded::<()>();
        let send_calls = AtomicU64::new(0);
        let _send = enable_call_for_test(BEFORE_SEND, move |_| {
            if send_calls.fetch_add(1, Ordering::SeqCst) == 2 {
                let _ = send_paused.send(());
                let _ = send_released.recv();
            }
        });
        tidb_goruntime::thread::scope(|scope| {
            let (done, ended) = chan::unbounded();
            let (run, kp_ref) = (&run, &kp_ref);
            scope.spawn(move || {
                let _ = done.send(run(kp_ref, TABLE, &["test", "kp"]));
            });
            worker_pauses.recv_timeout(SOON).expect("a save worker holds a result");
            send_pauses.recv_timeout(SOON).expect("the statement sends its results");
            assert_eq!(
                tk.query("select distinct process_id from mysql.analyze_jobs where table_name = 'kp' and process_id is not null"),
                ["12345"]
            );
            let processes = sys_dom.processes();
            let running: Vec<u64> = processes.get_sys_process_list().into_keys().collect();
            assert_eq!(running.len(), 1);
            processes.kill_sys_process(running[0]);
            drop(release_send);
            // The worker goes on after a while, or once the statement has ended.
            let early = ended.recv_timeout(Duration::from_secs(1)).ok();
            drop(release_worker);
            let outcome = early.unwrap_or_else(|| ended.recv_timeout(SOON).expect("the statement ends after the kill"));
            outcome.expect_err("the statement was killed");
        });
    }
    assert_eq!(
        tk.query("select count(*) from mysql.analyze_jobs where table_name = 'kp' and state in ('pending', 'running')"),
        ["0"]
    );

    // A table dropped after the dispatch is not analyzed.
    tk.exec("drop table dc");
    let error = run(&dc_ref, TABLE, &["test", "dc"]).expect_err("a dropped table");
    assert!(error.contains("doesn't exist"), "{error}");

    // Only the table of the task meta is visible to the statement.
    let error = run(&t_ref, TABLE, &["test", "pt"]).expect_err("another table");
    assert!(error.contains("doesn't exist"), "{error}");
    runtime.close(None);
}
