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

//! Go `pkg/statistics/handle/autoanalyze/priorityqueue`'s tests over a real
//! store: `queue_ddl_handler_test.go`, `queue_test.go` and `interval_test.go`.

use super::*;
use std::time::Duration;

use tidb_model::ActionType;
use tidb_stats_handle_autoanalyze_priorityqueue::{AnalysisJobContext, AnalysisPriorityQueue, RunningAnalysisJob};

const RANGE: &str =
    "create table t (c1 int, c2 int, index idx(c1, c2)) partition by range (c1) (partition p0 values less than (10), partition p1 values less than (20))";
const RANGE_COLUMNS: &str =
    "create table t (c1 int, c2 int, index idx(c1, c2)) partition by range columns (c1) (partition p0 values less than (5), partition p1 values less than (10))";
const PLAIN: &str = "create table t (c1 int, c2 int, index idx(c1, c2))";
const FIVE_ROWS: &str = "insert into t values (1,2),(2,2),(6,2),(11,2),(16,2)";
const TWO_ROWS: &str = "insert into t values (1,2),(2,2)";

/// Go's `testkit.CreateMockStoreAndDomain`, `enableAutoAnalyze` and
/// `newQueue(h)`, with `statistics.AutoAnalyzeMinCnt` left to the test.
struct Kit {
    domain: Arc<Domain>,
    tk: Session,
    pq: Arc<AnalysisPriorityQueue>,
    _stack: UnistoreClusterStack,
}

impl Kit {
    fn new(connection: u64) -> Self {
        let (stack, _users) =
            cop_backed_stack_with_stats_lease(Some(tidb_domain_core::node_config::StatsLease::Zero));
        let domain = Arc::clone(&stack.factory);
        // The test alone gives the queue its events.
        stop_domain_ddl_notifier(&domain);
        let mut tk = domain.open_session(session_context(connection)).expect("session opens");
        rows(&mut tk, "use test");
        rows(&mut tk, "set @@global.tidb_enable_auto_analyze = 1");
        // Go's tests give `exec.NewRunner` no dispatcher.
        rows(&mut tk, "set @@global.tidb_enable_dist_task_auto_analyze = 0");
        let pq = domain.auto_analyze_priority_queue(Duration::ZERO);
        Self { domain, tk, pq, _stack: stack }
    }

    fn exec(&mut self, statements: &[&str]) {
        for sql in statements {
            rows(&mut self.tk, sql);
        }
    }

    /// Go `flush stats_delta *.*` and `h.Cache().Update`.
    fn flush(&mut self) {
        rows(&mut self.tk, "flush stats_delta *.*");
        self.tk.update_stats_cache().expect("statsHandle.Update");
    }

    /// Creates the tables, handling their events.
    fn create(&mut self, tables: &[&str]) {
        self.exec(tables);
        drain_stats_ddl_events(&self.domain, &mut self.tk);
    }

    /// Go `statistics.AutoAnalyzeMinCnt = 0` and `pq.Initialize(ctx)`.
    fn initialize(&self) {
        tidb_stats::AUTO_ANALYZE_MIN_CNT.store(0, std::sync::atomic::Ordering::SeqCst);
        self.pq.initialize().expect("pq.Initialize");
    }

    /// Go `FindEvent`.
    fn find_event(&self, action: ActionType) -> SchemaChangeEvent {
        loop {
            let event = self.domain.ddl_event_ch().try_recv().expect("the DDL sent the event");
            if event.get_type() == action {
                return event;
            }
        }
    }

    /// `FindEvent`, `HandleDDLEventWithTxn` and `pq.HandleDDLEvent`.
    fn handle(&mut self, action: ActionType) -> SchemaChangeEvent {
        let event = self.find_event(action);
        handle_stats_schema_change(&mut self.tk, &event);
        self.pq.handle_ddl_event(&event).expect("pq.HandleDDLEvent");
        event
    }

    fn id(&mut self, table: &str) -> i64 {
        table_id_of(&mut self.tk, table)
    }

    /// Go `pq.Pop()`, `ValidateAndPrepare` and `Analyze`: the analyzed table.
    fn pop_and_analyze(&mut self) -> i64 {
        analyze(self.pq.pop().unwrap())
    }

    /// `flush` and `pq.ProcessDMLChanges()`.
    fn process_dml_changes(&mut self) {
        self.flush();
        self.pq.process_dml_changes();
    }

    /// The handle's reads of `mysql.analyze_jobs`.
    fn source(&self) -> ClusterPriorityQueueSource {
        ClusterPriorityQueueSource {
            factory: Arc::downgrade(&self.domain),
            stats_lease: Duration::ZERO,
            session_pool: self.domain.advanced_sys_session_pool(),
        }
    }

    /// Go `insertFinishedJob` and `insertFailedJobWithStartTime`.
    fn insert_job(&mut self, state: &str, schema: &str, table: &str, partition: &str, start: &str, end: &str) {
        rows(
            &mut self.tk,
            &format!(
                "insert into mysql.analyze_jobs (table_schema, table_name, partition_name, job_info, start_time, end_time, state, fail_reason, instance) \
                 values ('{schema}', '{table}', '{partition}', 'Job information', '{start}', '{end}', '{state}', \
                 if('{state}' = 'failed', 'Some reason for failure', null), 'example_instance')"
            ),
        );
    }

    /// Go `initJobs`: a pending and a running job, which count for nothing.
    fn init_jobs(&mut self) {
        self.exec(&[
            "insert into mysql.analyze_jobs (table_schema, table_name, partition_name, job_info, start_time, state, instance) values \
             ('example_schema', 'example_table', 'example_partition', 'Job information for pending job', null, 'pending', 'example_instance'), \
             ('example_schema', 'example_table', 'example_partition', 'Job information for running job', '2022-01-01 10:00:00', 'running', 'example_instance')",
        ]);
    }

    /// Go `insertMultipleFinishedJobs`: the first, of 30 minutes, is older
    /// than the five that count.
    fn insert_multiple_finished_jobs(&mut self, table: &str, partition: &str) {
        for (start, end) in [("7:00", "7:30"), ("9:00", "10:00"), ("10:00", "11:00"), ("11:00", "12:00"), ("13:00", "14:00"), ("14:00", "15:00")] {
            self.insert_job("finished", "example_schema", table, partition, &format!("2022-01-01 {start}:00"), &format!("2022-01-01 {end}:00"));
        }
    }

    /// The indexes of a physical table that have statistics.
    fn analyzed_indexes(&mut self, physical_id: i64) -> Vec<Vec<String>> {
        displayed(rows(
            &mut self.tk,
            &format!(
                "select hist_id from mysql.stats_histograms \
                 where table_id = {physical_id} and is_index = 1 and stats_ver > 0 order by hist_id"
            ),
        ))
    }
}

impl Drop for Kit {
    fn drop(&mut self) {
        self.pq.close();
    }
}

#[track_caller]
fn analyze(mut job: RunningAnalysisJob) -> i64 {
    let valid = job.validate_and_prepare();
    assert!(valid.valid, "{valid:?}");
    let id = job.table_id();
    assert!(job.analyze());
    id
}

/// A DDL that ends the table's or the partition's job leaves the queue empty.
#[track_caller]
fn the_event_empties_the_queue(connection: u64, before: &[&str], create: &str, analyze: bool, insert: &str, ddl: &str, action: ActionType) -> Kit {
    let mut kit = Kit::new(connection);
    kit.exec(before);
    kit.create(&[create]);
    let id = kit.id("t");
    if analyze {
        kit.exec(&["analyze table t"]);
        kit.tk.update_stats_cache().expect("statsHandle.Update");
    }
    kit.exec(&[insert]);
    kit.flush();
    kit.initialize();
    assert!(!kit.pq.is_empty().unwrap(), "a job before {ddl}");
    if before.is_empty() {
        assert_eq!(kit.pq.peek().unwrap().table_id(), id);
    }
    kit.exec(&[ddl]);
    kit.handle(action);
    assert!(kit.pq.is_empty().unwrap(), "no job after {ddl}");
    kit
}

#[test]
fn test_truncate_table() {
    the_event_empties_the_queue(2209, &[], PLAIN, false, FIVE_ROWS, "truncate table t", ActionType::ACTION_TRUNCATE_TABLE);
}

#[test]
fn test_truncate_partitioned_table_with_static_partition() {
    let mode = ["set global tidb_partition_prune_mode='static'"];
    the_event_empties_the_queue(2210, &mode, RANGE, true, FIVE_ROWS, "truncate table t", ActionType::ACTION_TRUNCATE_TABLE);
}

#[test]
fn test_truncate_partitioned_table_with_dynamic_partition() {
    let mode = ["set global tidb_partition_prune_mode='dynamic'"];
    the_event_empties_the_queue(2211, &mode, RANGE, true, FIVE_ROWS, "truncate table t", ActionType::ACTION_TRUNCATE_TABLE);
}

#[test]
fn test_drop_table() {
    the_event_empties_the_queue(2212, &[], PLAIN, false, FIVE_ROWS, "drop table t", ActionType::ACTION_DROP_TABLE);
}

#[test]
fn test_drop_partitioned_table_with_static_partition() {
    let mode = ["set global tidb_partition_prune_mode='static'"];
    the_event_empties_the_queue(2213, &mode, RANGE, true, FIVE_ROWS, "drop table t", ActionType::ACTION_DROP_TABLE);
}

#[test]
fn test_drop_partitioned_table_with_dynamic_partition() {
    let mode = ["set global tidb_partition_prune_mode='dynamic'"];
    the_event_empties_the_queue(2214, &mode, RANGE, true, FIVE_ROWS, "drop table t", ActionType::ACTION_DROP_TABLE);
}

#[test]
fn test_truncate_table_partition() {
    the_event_empties_the_queue(
        2215,
        &[],
        RANGE,
        true,
        TWO_ROWS,
        "alter table t truncate partition p0",
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
    );
}

#[test]
fn test_drop_table_partition() {
    the_event_empties_the_queue(
        2216,
        &[],
        RANGE,
        true,
        TWO_ROWS,
        "alter table t drop partition p0",
        ActionType::ACTION_DROP_TABLE_PARTITION,
    );
}

#[test]
fn test_reorganize_table_partition() {
    the_event_empties_the_queue(
        2217,
        &[],
        RANGE,
        true,
        TWO_ROWS,
        "alter table t reorganize partition p0 into (partition p0 values less than (5), partition p2 values less than (10))",
        ActionType::ACTION_REORGANIZE_PARTITION,
    );
}

#[test]
fn test_alter_table_partitioning() {
    the_event_empties_the_queue(
        2218,
        &[],
        PLAIN,
        true,
        TWO_ROWS,
        "alter table t partition by range columns (c1) (partition p0 values less than (5), partition p1 values less than (10))",
        ActionType::ACTION_ALTER_TABLE_PARTITIONING,
    );
}

#[test]
fn test_remove_partitioning() {
    the_event_empties_the_queue(
        2219,
        &[],
        RANGE_COLUMNS,
        true,
        TWO_ROWS,
        "alter table t remove partitioning",
        ActionType::ACTION_REMOVE_PARTITIONING,
    );
}

#[test]
fn test_exchange_table_partition() {
    let mut kit = Kit::new(2220);
    kit.create(&[&RANGE.replace("table t ", "table t1 "), "create table t2 (c1 int, c2 int, index idx(c1, c2))"]);
    let (t1, t2) = (kit.id("t1"), kit.id("t2"));
    kit.exec(&["analyze table t1", "analyze table t2"]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.exec(&["insert into t1 values (1,2),(2,2),(3,3),(4,4)", "insert into t2 values (1,2)"]);
    kit.flush();
    kit.initialize();
    assert_eq!(kit.pq.peek().unwrap().table_id(), t2);
    kit.exec(&["alter table t1 exchange partition p0 with table t2"]);
    kit.handle(ActionType::ACTION_EXCHANGE_TABLE_PARTITION);
    assert_eq!(kit.pq.peek().unwrap().table_id(), t1, "The job should be updated to the exchanged table");
}

#[test]
fn test_drop_schema_event_with_dynamic_partition() {
    let mut kit = Kit::new(2221);
    kit.create(&[RANGE_COLUMNS]);
    let id = kit.id("t");
    kit.exec(&["analyze table t"]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.exec(&[TWO_ROWS]);
    kit.flush();
    kit.create(&["create table t2 (c1 int, c2 int, index idx(c1, c2))"]);
    kit.exec(&["analyze table t2", "insert into t2 values (1,2),(2,2)"]);
    kit.flush();
    kit.initialize();
    assert_eq!(kit.pq.peek().unwrap().table_id(), id);
    assert_eq!(kit.pq.len().unwrap(), 2);
    kit.exec(&["drop database test"]);
    kit.handle(ActionType::ACTION_DROP_SCHEMA);
    assert!(kit.pq.is_empty().unwrap());
}

#[test]
fn test_drop_schema_event_with_static_partition() {
    let mut kit = Kit::new(2222);
    kit.create(&[RANGE_COLUMNS]);
    kit.exec(&["set global tidb_partition_prune_mode='static'", "insert into t values (1,2),(6,6)"]);
    kit.flush();
    kit.initialize();
    assert_eq!(kit.pq.len().unwrap(), 2);
    kit.exec(&["drop database test"]);
    kit.handle(ActionType::ACTION_DROP_SCHEMA);
    assert!(kit.pq.is_empty().unwrap());
}

#[test]
fn test_add_index_trigger_auto_analyze() {
    let mut kit = Kit::new(2223);
    kit.create(&[RANGE_COLUMNS]);
    let id = kit.id("t");
    kit.exec(&["analyze table t", TWO_ROWS]);
    kit.flush();
    kit.exec(&["alter table t add index idx1(c1)", "alter table t add index idx2(c2)"]);
    kit.initialize();
    assert_eq!(kit.pop_and_analyze(), id);
    assert_eq!(kit.analyzed_indexes(id), [["1"], ["2"], ["3"]]);
}

#[test]
fn test_add_index_trigger_auto_analyze_with_static_partition() {
    let mut kit = Kit::new(2224);
    kit.exec(&["set @@global.tidb_partition_prune_mode='static'"]);
    // The session takes the global value when it opens.
    kit.exec(&["set @@session.tidb_partition_prune_mode='static'"]);
    kit.create(&[RANGE_COLUMNS]);
    kit.exec(&["analyze table t", TWO_ROWS]);
    kit.flush();
    kit.pq.initialize().expect("pq.Initialize");
    assert!(kit.pq.is_empty().unwrap());
    kit.exec(&["alter table t add index idx1(c1)", "alter table t add index idx2(c2)"]);
    tidb_stats::AUTO_ANALYZE_MIN_CNT.store(0, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..2 {
        let event = kit.find_event(ActionType::ACTION_ADD_INDEX);
        kit.pq.handle_ddl_event(&event).expect("pq.HandleDDLEvent");
    }
    for partition in [kit.pop_and_analyze(), kit.pop_and_analyze()] {
        assert_eq!(kit.analyzed_indexes(partition), [["1"], ["2"], ["3"]]);
    }
}

#[test]
fn test_create_index_under_ddl_analyze_enabled() {
    let mut kit = Kit::new(2225);
    kit.create(&["create table t (c1 int, c2 int)"]);
    let id = kit.id("t");
    kit.exec(&[FIVE_ROWS]);
    kit.flush();
    kit.pq.initialize().expect("pq.Initialize");
    assert!(kit.pq.is_empty().unwrap());
    kit.exec(&["set @@tidb_stats_update_during_ddl = 1", "alter table t add index idx(c1, c2)"]);
    let event = kit.handle(ActionType::ACTION_ADD_INDEX);
    let (table, indexes, analyzed) = event.get_add_index_info();
    assert_eq!((table.id, indexes[0].name.lowercase(), analyzed), (id, "idx", true));
    assert!(kit.pq.is_empty().unwrap());
    kit.exec(&["alter table t modify c1 varchar(10)"]);
    let event = kit.find_event(ActionType::ACTION_MODIFY_COLUMN);
    let (table, columns, analyzed) = event.get_modify_column_info();
    assert_eq!((table.id, columns[0].name.lowercase(), analyzed), (id, "c1", true));
}

#[test]
fn test_turn_off_auto_analyze_after_queue_init() {
    let mut kit = Kit::new(2226);
    kit.create(&[PLAIN]);
    let id = kit.id("t");
    kit.exec(&[FIVE_ROWS]);
    kit.flush();
    kit.initialize();
    assert_eq!(kit.pq.peek().unwrap().table_id(), id);
    kit.exec(&["alter table t add index idx1(c1)", "set @@global.tidb_enable_auto_analyze = 0"]);
    kit.handle(ActionType::ACTION_ADD_INDEX);
    assert!(!kit.pq.is_empty().unwrap());
}

#[test]
fn test_turn_off_auto_analyze_before_queue_init() {
    let mut kit = Kit::new(2227);
    kit.create(&[PLAIN]);
    kit.exec(&[FIVE_ROWS]);
    kit.flush();
    kit.exec(&["set @@global.tidb_enable_auto_analyze = 0", "alter table t add index idx1(c1)"]);
    kit.handle(ActionType::ACTION_ADD_INDEX);
    assert_eq!(kit.pq.is_empty().unwrap_err().to_string(), "priority queue not initialized");
}

/// The job of an index added while the table's job runs waits for that job.
#[test]
fn test_handle_ddl_events_with_running_jobs() {
    const STUCK: &str = "github.com/pingcap/tidb/pkg/executor/mockStuckAnalyze";
    let mut kit = Kit::new(2228);
    kit.create(&["create table t1 (a int)"]);
    let id = kit.id("t1");
    kit.exec(&["insert into t1 values (1)"]);
    kit.flush();
    kit.exec(&["analyze table t1"]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.initialize();
    assert!(kit.pq.running_jobs().is_empty());
    assert!(kit.pq.is_empty().unwrap());

    kit.exec(&["insert into t1 values (2), (3)"]);
    kit.flush();
    kit.pq.process_dml_changes();
    let mut job = kit.pq.pop().unwrap();
    assert_eq!(job.table_id(), id);
    assert!(job.validate_and_prepare().valid);
    assert_eq!(kit.pq.running_jobs().len(), 1);

    let stuck = tidb_failpoint::enable_for_test(STUCK, "return(1)");
    let analyze = std::thread::spawn(move || job.analyze());
    // The analysis has read the table without the index once its job ends.
    while displayed(rows(&mut kit.tk, "select count(*) from mysql.analyze_jobs where table_name = 't1' and state = 'finished'")) != [["2"]] {
        tidb_goruntime::proc::sleep(Duration::from_millis(5));
    }
    kit.exec(&["alter table t1 add index idx (a)"]);
    kit.handle(ActionType::ACTION_ADD_INDEX);
    assert!(kit.pq.is_empty().unwrap());
    kit.pq.requeue_must_retry_jobs();
    assert!(kit.pq.is_empty().unwrap(), "the job still runs");

    drop(stuck);
    assert!(analyze.join().unwrap());
    kit.pq.requeue_must_retry_jobs();
    let job = kit.pq.pop().unwrap();
    assert_eq!(job.table_id(), id);
    assert!(job.has_newly_added_index());
}

#[test]
fn test_call_api_before_initialize() {
    let kit = Kit::new(2229);
    assert!(kit.pq.is_empty().is_err());
    assert!(kit.pq.pop().is_err());
    assert!(kit.pq.running_jobs().is_empty());
    assert!(kit.pq.peek().is_err());
}

#[test]
fn test_analysis_priority_queue() {
    let mut kit = Kit::new(2230);
    kit.create(&["create table t1 (a int)", "create table t2 (a int)"]);
    kit.exec(&["insert into t1 values (1)", "insert into t2 values (1)"]);
    kit.flush();
    kit.initialize();
    assert!(kit.pq.is_initialized());
    kit.pq.initialize().expect("a second initialization");
    assert!(!kit.pq.is_empty().unwrap());
    let _jobs = [kit.pq.pop().unwrap(), kit.pq.pop().unwrap()];
    assert!(kit.pq.is_empty().unwrap());
    assert_eq!(kit.pq.running_jobs().len(), 2);
}

#[test]
fn test_refresh_last_analysis_duration() {
    const NO_ANALYSIS: i64 = 30 * 60 * 1_000_000_000;
    let mut kit = Kit::new(2231);
    kit.create(&["create table t1 (a int)", "create table t2 (a int)"]);
    kit.exec(&["insert into t1 values (1)", "insert into t2 values (1)"]);
    kit.flush();
    kit.initialize();
    let before = kit.pq.peek().unwrap();
    assert_eq!(before.get_indicators().last_analysis_duration, NO_ANALYSIS);
    kit.exec(&["analyze table t1", "analyze table t2"]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.pq.refresh_last_analysis_duration();
    for _ in 0..2 {
        let job = kit.pq.peek().unwrap();
        assert_ne!(job.get_weight(), 0.0);
        let duration = job.get_indicators().last_analysis_duration;
        assert!(duration != 0 && duration != NO_ANALYSIS, "{duration}");
        kit.pq.pop().unwrap();
    }
    assert_eq!(kit.pq.running_jobs().len(), 2);
}

fn process_dml_changes(connection: u64, partitioned: bool) {
    let mut kit = Kit::new(connection);
    if partitioned {
        let partitions = "partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))";
        kit.create(&[&format!("create table t1 (a int) {partitions}"), &format!("create table t2 (a int) {partitions}")]);
        kit.exec(&["insert into t1 values (11)", "insert into t2 values (12)"]);
        kit.flush();
        kit.exec(&["analyze table t1", "analyze table t2"]);
        kit.tk.update_stats_cache().expect("statsHandle.Update");
    } else {
        kit.create(&["create table t1 (a int)", "create table t2 (a int)"]);
    }
    let (t1, t2) = (kit.id("t1"), kit.id("t2"));
    kit.exec(&["insert into t1 values (1)", "insert into t2 values (1), (2)"]);
    kit.flush();
    kit.initialize();
    let job1 = kit.pq.pop().unwrap();
    assert_eq!(job1.table_id(), t1);
    let job2 = kit.pq.pop().unwrap();
    assert_eq!(job2.table_id(), t2);
    // Go analyzes t1 first. The time since the analysis raises the weight, so
    // on a slow machine that order can keep t1 ahead at the end.
    analyze(job2);
    analyze(job1);
    kit.tk.update_stats_cache().expect("statsHandle.Update");

    kit.exec(&["insert into t1 values (3), (4), (5), (6), (7), (8), (9), (10), (11)", "insert into t2 values (3)"]);
    kit.process_dml_changes();
    let job = kit.pq.peek().unwrap();
    assert_ne!(job.get_weight(), 0.0);
    assert_eq!(job.table_id(), t1);

    for i in 0..15 {
        kit.exec(&[&format!("update t2 set a = a + 1 where a = {}", i + 3)]);
    }
    kit.process_dml_changes();
    let job = kit.pq.peek().unwrap();
    assert_ne!(job.get_weight(), 0.0);
    assert_eq!(job.table_id(), t2, "t2 should have higher weight due to smaller table size and more changes");
}

#[test]
fn test_process_dml_changes() {
    process_dml_changes(2232, false);
}

#[test]
fn test_process_dml_changes_partitioned() {
    process_dml_changes(2233, true);
}

#[test]
fn test_process_dml_changes_with_running_jobs() {
    let mut kit = Kit::new(2234);
    kit.create(&["create table t1 (a int)", "create table t2 (a int)"]);
    let (t1, t2) = (kit.id("t1"), kit.id("t2"));
    kit.exec(&["insert into t1 values (1)", "insert into t2 values (1)"]);
    kit.flush();
    kit.exec(&["analyze table t1", "analyze table t2"]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.initialize();
    assert!(kit.pq.running_jobs().is_empty());
    assert!(kit.pq.is_empty().unwrap());

    kit.exec(&["insert into t1 values (2), (3)", "insert into t2 values (2), (3)"]);
    kit.process_dml_changes();
    let first = kit.pq.pop().unwrap();
    assert_eq!(kit.pq.running_jobs().len(), 1);
    let second = kit.pq.pop().unwrap();
    // The two weigh the same, so either may come first.
    let (job1, _job2) = if first.table_id() == t1 { (first, second) } else { (second, first) };
    assert_eq!((job1.table_id(), _job2.table_id()), (t1, t2));
    analyze(job1);

    kit.exec(&["insert into t1 values (4), (5), (6), (7), (8), (9), (10), (11), (12), (13)"]);
    kit.process_dml_changes();
    let job = kit.pq.peek().unwrap();
    assert_ne!(job.get_weight(), 0.0);
    assert_eq!(job.table_id(), t1, "t1 has been removed from running jobs and should be in the queue");
}

#[test]
fn test_requeue_must_retry_jobs() {
    let mut kit = Kit::new(2235);
    kit.exec(&["create database example_schema", "use example_schema"]);
    kit.create(&["create table example_table (a int)"]);
    kit.init_jobs();
    kit.insert_multiple_finished_jobs("example_table", "");
    let now = displayed(rows(&mut kit.tk, "select now()"))[0][0].clone();
    kit.insert_job("failed", "example_schema", "example_table", "", &now, "2024-01-01 10:00:00");
    kit.exec(&["insert into example_table values (11), (12), (13), (14), (15), (16), (17), (18), (19)"]);
    kit.flush();
    kit.initialize();
    let mut job = kit.pq.pop().unwrap();
    assert!(!job.validate_and_prepare().valid);

    kit.exec(&["insert into example_table values (20), (21), (22), (23), (24), (25), (26), (27), (28), (29)"]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.len().unwrap(), 0);
    kit.pq.requeue_must_retry_jobs();
    assert_eq!(kit.pq.len().unwrap(), 1);
}

#[test]
fn test_process_dml_changes_with_locked_tables() {
    let mut kit = Kit::new(2236);
    kit.create(&["create table t1 (a int)", "create table t2 (a int)"]);
    let (t1, t2) = (kit.id("t1"), kit.id("t2"));
    kit.exec(&["insert into t1 values (1)", "insert into t2 values (1)"]);
    kit.flush();
    kit.initialize();
    let mut jobs: Vec<i64> = kit.pq.snapshot().unwrap().current_jobs.iter().map(|job| job.table_id).collect();
    jobs.sort_unstable();
    assert_eq!(jobs, [t1, t2]);

    kit.exec(&["lock stats t1"]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.len().unwrap(), 1);
    assert_eq!(kit.pq.peek().unwrap().table_id(), t2);
    kit.pq.rebuild().expect("pq.Rebuild");
    assert_eq!(kit.pq.len().unwrap(), 1, "Rebuild must also skip the locked table");
    assert_eq!(kit.pq.peek().unwrap().table_id(), t2);

    kit.exec(&["unlock stats t1"]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.len().unwrap(), 2);
}

/// `lock` ends the job of `t1` or its first partition, and `unlock` brings it back.
fn process_dml_changes_with_locked_partitions(connection: u64, mode: &str, lock: &str, unlock: &str) {
    let mut kit = Kit::new(connection);
    kit.create(&["create table t1 (a int) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))"]);
    kit.exec(&["insert into t1 values (1)"]);
    if mode == "static" {
        // Go's session reads the global value at each ANALYZE.
        kit.exec(&["set global tidb_partition_prune_mode = 'static'", "set tidb_partition_prune_mode = 'static'"]);
    }
    kit.flush();
    kit.exec(&["analyze table t1", &format!("set global tidb_partition_prune_mode = '{mode}'")]);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.exec(&["insert into t1 partition (p0) values (2), (3), (4), (5), (6), (7), (8), (9)"]);
    kit.flush();
    kit.initialize();
    let id = if mode == "static" {
        displayed(rows(
            &mut kit.tk,
            "select tidb_partition_id from information_schema.partitions where table_schema = 'test' and table_name = 't1' and partition_name = 'p0'",
        ))[0][0]
            .parse()
            .unwrap()
    } else {
        kit.id("t1")
    };
    assert_eq!(kit.pq.peek().unwrap().table_id(), id);
    kit.exec(&[lock]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.len().unwrap(), 0);
    kit.pq.rebuild().expect("pq.Rebuild");
    assert_eq!(kit.pq.len().unwrap(), 0, "Rebuild must also skip what is locked");
    kit.exec(&[unlock]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.peek().unwrap().table_id(), id);
}

#[test]
fn test_process_dml_changes_with_locked_partitions_and_dynamic_prune_mode() {
    process_dml_changes_with_locked_partitions(2237, "dynamic", "lock stats t1", "unlock stats t1");
}

#[test]
fn test_process_dml_changes_with_locked_partitions_and_static_prune_mode() {
    process_dml_changes_with_locked_partitions(2238, "static", "lock stats t1 partition p0", "unlock stats t1 partition (p0)");
}

#[test]
fn test_pq_can_be_closed_and_re_initialized() {
    let kit = Kit::new(2239);
    kit.pq.initialize().expect("pq.Initialize");
    kit.pq.close();
    assert!(!kit.pq.is_initialized());
    kit.pq.initialize().expect("pq.Initialize");
    assert!(kit.pq.is_initialized());
}

#[test]
fn test_pq_handles_table_deletion_gracefully() {
    let mut kit = Kit::new(2240);
    kit.create(&["create table t1 (a int)"]);
    kit.exec(&["insert into t1 values (1)"]);
    kit.flush();
    kit.initialize();
    assert_ne!(kit.pq.len().unwrap(), 0);
    kit.exec(&["drop table t1"]);
    let event = kit.find_event(ActionType::ACTION_DROP_TABLE);
    handle_stats_schema_change(&mut kit.tk, &event);
    kit.tk.update_stats_cache().expect("statsHandle.Update");
    kit.pq.refresh_last_analysis_duration();
}

#[test]
fn test_concurrent_close() {
    let kit = Kit::new(2241);
    kit.pq.initialize().expect("pq.Initialize");
    let closers: Vec<_> = (0..20)
        .map(|_| {
            let pq = Arc::clone(&kit.pq);
            std::thread::spawn(move || pq.close())
        })
        .collect();
    for closer in closers {
        closer.join().expect("no panic in Close");
    }
    assert!(!kit.pq.is_initialized());
}

#[test]
fn test_concurrent_initialize_and_close() {
    let kit = Kit::new(2242);
    let pq = Arc::clone(&kit.pq);
    let closer = std::thread::spawn(move || {
        for _ in 0..10 {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
            pq.close();
        }
    });
    for _ in 0..5 {
        kit.pq.initialize().expect("pq.Initialize");
        tidb_goruntime::proc::sleep(Duration::from_millis(10));
    }
    closer.join().expect("no panic in Close");
    kit.pq.close();
    assert!(!kit.pq.is_initialized());
}

#[test]
fn test_analysis_priority_queue_skips_materialized_view_log() {
    let mut kit = Kit::new(2243);
    kit.exec(&["set tidb_mview_enable=on"]);
    kit.create(&["create table t (a int not null, b int not null)"]);
    kit.create(&["create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)"]);
    kit.exec(&["insert into t values (1, 10), (2, 20)"]);
    kit.flush();
    let base = kit.id("t");
    kit.initialize();
    assert_eq!(kit.pq.len().unwrap(), 1);
    let job = kit.pq.pop().unwrap();
    assert_eq!(job.table_id(), base);
    kit.exec(&["insert into t values (3, 30)"]);
    kit.process_dml_changes();
    assert_eq!(kit.pq.len().unwrap(), 0);
}

const SECOND: i64 = 1_000_000_000;
const NO_RECORD: i64 = -1;

#[test]
fn test_get_average_analysis_duration() {
    let mut kit = Kit::new(2244);
    let source = kit.source();
    let average = |table: &str, partitions: &[String]| {
        source.average_analysis_duration("example_schema", table, partitions).expect("the average")
    };
    let partitions = ["example_partition".to_owned(), "example_partition1".to_owned()];
    assert_eq!(average("example_table", &partitions[..1]), NO_RECORD);
    kit.init_jobs();
    kit.insert_multiple_finished_jobs("example_table", "example_partition");
    assert_eq!(average("example_table", &partitions[..1]), 3600 * SECOND);
    assert_eq!(average("example_table", &partitions), 3600 * SECOND);
    kit.insert_multiple_finished_jobs("example_table1", "");
    assert_eq!(average("example_table1", &[]), 3600 * SECOND);
}

/// A clock set back makes a job end before it starts.
#[test]
fn test_get_average_analysis_duration_negative_record() {
    let mut kit = Kit::new(2245);
    kit.insert_job("finished", "neg_schema", "neg_table", "", "2024-01-01 10:00:00", "2024-01-01 09:00:00");
    assert_eq!(kit.source().average_analysis_duration("neg_schema", "neg_table", &[]).unwrap(), NO_RECORD);
}

#[test]
fn test_get_last_failed_analysis_duration() {
    let mut kit = Kit::new(2246);
    let source = kit.source();
    let last = |table: &str, partitions: &[String]| {
        source.last_failed_analysis_duration("example_schema", table, partitions).expect("the last failure")
    };
    let partitions = ["example_partition".to_owned(), "example_partition1".to_owned()];
    assert_eq!(last("example_table", &partitions[..1]), NO_RECORD);
    kit.init_jobs();
    for (table, partition) in [("example_table", "example_partition"), ("example_table", "example_partition1"), ("example_table1", "")] {
        kit.insert_job("failed", "example_schema", table, partition, "2024-01-01 09:00:00", "2024-01-01 10:00:00");
    }
    let day = 24 * 3600 * SECOND;
    assert!(last("example_table", &partitions[..1]) >= day);
    assert!(last("example_table", &partitions) >= day);
    assert!(last("example_table1", &[]) >= day);
}

#[test]
fn test_get_last_failed_analysis_duration_negative_record() {
    let mut kit = Kit::new(2247);
    kit.insert_job("failed", "neg_schema", "neg_table", "", "2037-01-01 00:00:00", "2024-01-01 10:00:00");
    assert_eq!(kit.source().last_failed_analysis_duration("neg_schema", "neg_table", &[]).unwrap(), 30 * 60 * SECOND);
}
