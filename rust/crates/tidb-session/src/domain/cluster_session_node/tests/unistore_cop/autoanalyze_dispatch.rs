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

//! Go `pkg/dxf/autoanalyze/dispatch_test.go`, and the shutdown of the
//! auto-analyze that Go's server tests do not cover.

use super::*;
use std::time::Duration;

use tidb_dxf_autoanalyze::TaskMeta;
use tidb_failpoint::enable_call_for_test;
use tidb_goruntime::chan;
use tidb_goruntime::sync::Mutex;
use tidb_sqlescape::SqlArg;
use tidb_stats_handle_autoanalyze_exec::AutoAnalyzeSessionContext;

const AFTER_FIND_ACTIVE_TASK: &str = "github.com/pingcap/tidb/pkg/dxf/autoanalyze/afterFindActiveTask";
const SLOW_ANALYZE: &str = "github.com/pingcap/tidb/pkg/executor/mockSlowAnalyzeV2";
const SOON: Duration = Duration::from_secs(60);

/// Go `testkit.CreateMockStoreAndDomain`, whose domain runs the DXF loop on
/// both kernels, with one session in `test`.
fn store_and_domain(connection: u64) -> (UnistoreClusterStack, Session) {
    let (mut stack, _users) = cop_backed_stack_with_stats_lease(Some(tidb_domain_core::node_config::StatsLease::Zero));
    if stack.dist_task_loop.is_none() {
        stack.dist_task_loop = Some(stack.factory.init_dist_task_loop().expect("dist task loop"));
    }
    let mut session = stack.factory.open_session(session_context(connection)).expect("session opens");
    rows(&mut session, "use test");
    (stack, session)
}

/// Go `statistics.AutoAnalyzeMinCnt = 0` until dropped.
struct NoMinCount(i64);

impl NoMinCount {
    fn set() -> Self {
        Self(tidb_stats::AUTO_ANALYZE_MIN_CNT.swap(0, Ordering::SeqCst))
    }
}

impl Drop for NoMinCount {
    fn drop(&mut self) {
        tidb_stats::AUTO_ANALYZE_MIN_CNT.store(self.0, Ordering::SeqCst);
    }
}

/// Go `require.Eventually(t, f, 30*time.Second, 50*time.Millisecond)`.
fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + SOON;
    while !f() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tidb_goruntime::proc::sleep(Duration::from_millis(20));
    }
}

/// Runs `f` with a session of the statistics handle's pool, as Go
/// `statsutil.CallWithSCtx(h.Pool().SPool(), f)`.
fn with_stats_session<T>(domain: &Arc<Domain>, f: impl FnOnce(&dyn AutoAnalyzeSessionContext) -> T) -> T {
    let mut answer = None;
    tidb_stats_handle_util::call_with_sctx(
        domain.advanced_sys_session_pool().as_ref(),
        |sctx| {
            answer = Some(f(sctx));
            Ok(())
        },
        &[],
    )
    .expect("a session of the statistics handle");
    answer.expect("the session ran it")
}

/// Runs the statement the way the priority queue does.
fn auto_analyze(domain: &Arc<Domain>, sctx: &dyn AutoAnalyzeSessionContext, table_id: i64, sql: &str, params: &[&str]) -> bool {
    let params: Vec<SqlArg<'_>> = params.iter().map(|param| SqlArg::from(*param)).collect();
    tidb_stats_handle_autoanalyze_exec::new_runner(
        &domain.auto_analyze_proc_id_generator(),
        &domain.sys_proc_tracker(),
        domain.auto_analyze_dispatcher(),
    )
    .auto_analyze(sctx, 2, false, table_id, sql, &params)
}

/// Go `h.AutoAnalyze().HandleAutoAnalyze()`: one tick, to the end of the
/// analysis it starts.
fn handle_auto_analyze(domain: &Arc<Domain>) {
    let refresher = domain.auto_analyze_refresher(Duration::ZERO);
    domain.handle_auto_analyze_tick(true, Duration::ZERO);
    refresher.lock().unwrap_or_else(std::sync::PoisonError::into_inner).wait_auto_analyze_finished_for_test();
}

/// Go `TestAutoAnalyzeThroughDXF`. (Its placement part is
/// `tidb-dxf-autoanalyze`'s own test.)
#[test]
fn test_auto_analyze_through_dxf() {
    let (stack, mut tk) = store_and_domain(2184);
    let domain = &stack.factory;
    rows(&mut tk, "create table t (a int, index idx(a))");
    rows(&mut tk, "insert into t values (1), (2), (3)");
    // The stats owner has a service scope of its own, which the tasks must not follow.
    struct Scope(String);
    impl Drop for Scope {
        fn drop(&mut self) {
            tidb_vardef::set_service_scope(std::mem::take(&mut self.0));
        }
    }
    let _scope = Scope(tidb_vardef::service_scope());
    tidb_vardef::set_service_scope("stats-owner".to_owned());
    let target_scope =
        if tidb_config_kerneltype::is_next_gen() { tidb_dxf_handle::NEXT_GEN_TARGET_SCOPE } else { "" };

    drain_stats_ddl_events(domain, &mut tk);
    rows(&mut tk, "flush stats_delta *.*");
    tk.update_stats_cache().expect("statsHandle.Update");
    let table_id = table_id_of(&mut tk, "t");
    const ALL_TASKS: &str =
        "select type, state, concurrency, target_scope, json_extract(extra_params, '$.non_preemptible') from mysql.tidb_global_task union all \
         select type, state, concurrency, target_scope, json_extract(extra_params, '$.non_preemptible') from mysql.tidb_global_task_history";
    const FINISHED_JOBS: &str = "select count(*) from mysql.analyze_jobs \
         where table_name = 't' and job_info like 'auto analyze%' and state = 'finished'";
    let succeeded = ["AutoAnalyze", "succeed", "1", target_scope, "true"].map(str::to_owned).to_vec();
    let _min_count = NoMinCount::set();
    // The scheduler has placed the task when it is about to create the subtask.
    let placed_before_subtask = Arc::new(AtomicU64::new(0));
    let placed = Arc::clone(&placed_before_subtask);
    let _placed = enable_call_for_test("github.com/pingcap/tidb/pkg/dxf/framework/scheduler/cancelBeforeUpdateTask", move |_| {
        placed.store(tidb_dxf_autoanalyze::placed_tasks() as u64, Ordering::SeqCst);
    });

    // The statement can run on another node, which does not update the cache of the stats
    // owner. The test has one node, so it drops the cache after the subtask to get that state.
    {
        let stats = Arc::clone(&domain.stats);
        let clear: Arc<tidb_dxf_taskexecutor::AfterRunSubtask> = Arc::new(move |_, _, _| stats.store(Default::default()));
        let _cleared = tidb_failpoint::enable_call_ref_for_test(
            "github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/afterRunSubtask",
            clear,
        );
        handle_auto_analyze(domain);
    }

    // The statement went through DXF and succeeded there, as a non-preemptible task with one slot and
    // outside the scope of the stats owner.
    assert_eq!(displayed(rows(&mut tk, ALL_TASKS)), [succeeded.clone()]);
    // The scheduler held a place for the task, and has released it.
    assert_eq!(placed_before_subtask.load(Ordering::SeqCst), 1);
    assert_eq!(tidb_dxf_autoanalyze::placed_tasks(), 0);
    // It is still recorded as an auto analyze job, and the dispatcher has loaded the new stats into
    // the cache of the stats owner.
    assert_eq!(displayed(rows(&mut tk, FINISHED_JOBS)), [["1"]]);
    let loaded = tk.stats_table_for_test(table_id).expect("the dispatcher loaded the statistics");
    assert_eq!(loaded.hist_coll.realtime_count, 3);

    // Another stats owner has left a task for the table. If it runs the same statement, or the same
    // statement on more partitions in any order, this statement waits for it and submits nothing. If
    // it runs another statement, this one submits its own task while that one is active.
    rows(
        &mut tk,
        "create table pt (a int) partition by range (a) (partition p0 values less than (10), \
         partition p1 values less than (20), partition p2 values less than (30))",
    );
    let keyspace = domain.store_keyspace().to_owned();
    let dxf_ctx = tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_DIST_TASK);
    const ACTIVE_TASKS: &str = "select count(*) from mysql.tidb_global_task where state in ('pending', 'running')";
    const TABLE: &str = "analyze table %n.%n";
    const PARTITION: &str = "analyze table %n.%n partition %n";
    const PARTITIONS: &str = "analyze table %n.%n partition %n, %n";
    type Case<'a> = (&'a str, &'a str, &'a [&'a str], &'a str, &'a [&'a str], bool);
    let cases: [Case<'_>; 5] = [
        ("t", TABLE, &["test", "t"], TABLE, &["test", "t"], true),
        ("t", "analyze table %n.%n index %n", &["test", "t", "idx"], TABLE, &["test", "t"], false),
        ("pt", PARTITIONS, &["test", "pt", "p0", "p1"], PARTITION, &["test", "pt", "p1"], true),
        ("pt", PARTITIONS, &["test", "pt", "p1", "p0"], PARTITIONS, &["test", "pt", "p0", "p1"], true),
        ("pt", PARTITIONS, &["test", "pt", "p0", "p1"], PARTITIONS, &["test", "pt", "p1", "p2"], false),
    ];
    let mut tasks = 1;
    for (i, (table, sql, params, new_sql, new_params, is_adopted)) in cases.into_iter().enumerate() {
        let table_id = table_id_of(&mut tk, table);
        let db_id = domain.catalog.get_latest().table_info_by_name("test", table).expect("the table").1.read().db_id;
        // The task of the other owner starts when `release` is dropped. The timeout only lets the
        // test fail instead of hang.
        let (release, released) = chan::bounded::<()>(0);
        let release = Arc::new(Mutex::new(Some(release)));
        let _held = enable_call_for_test(
            "github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/beforeCallStartTaskExecutor",
            move |_| {
                let _ = released.recv_timeout(SOON);
            },
        );
        let meta = TaskMeta {
            sql: sql.to_owned(),
            params: params.iter().map(ToString::to_string).collect(),
            db_id,
            table_id,
            process_id: 0,
        };
        // The other owner submits the task as the dispatcher does.
        tidb_dxf_handle::submit_task_with_extra_params(
            &dxf_ctx,
            &format!("{keyspace}/AutoAnalyze/{table_id}/other-owner-{i}"),
            &tidb_dxf::AUTO_ANALYZE,
            &keyspace,
            1,
            target_scope,
            1,
            &tidb_dxf::ExtraParams { non_preemptible: true, ..Default::default() },
            &serde_json::to_vec(&meta).unwrap(),
        )
        .expect("the other owner submits its task");
        let active_at_submit = Arc::new(AtomicU64::new(0));
        let (found, submitted) = (Arc::clone(&release), Arc::clone(&release));
        let _found = enable_call_for_test(AFTER_FIND_ACTIVE_TASK, move |_| {
            if is_adopted {
                found.lock().unwrap().take();
            }
        });
        let active = Arc::clone(&active_at_submit);
        let mut other = domain.open_session(session_context(2185)).expect("session opens");
        let active_tasks = Mutex::new(move || displayed(rows(&mut other, ACTIVE_TASKS))[0][0].parse::<u64>().unwrap());
        let _submitted = enable_call_for_test("github.com/pingcap/tidb/pkg/dxf/framework/handle/afterDXFTaskSubmitted", move |_| {
            active.store(active_tasks.lock().unwrap()(), Ordering::SeqCst);
            submitted.lock().unwrap().take();
        });
        assert!(
            with_stats_session(domain, |sctx| auto_analyze(domain, sctx, table_id, new_sql, new_params)),
            "case {i}"
        );
        if is_adopted {
            // The statement has waited for the task of the other owner.
            assert_eq!(active_at_submit.load(Ordering::SeqCst), 0, "case {i}");
            assert_eq!(displayed(rows(&mut tk, ACTIVE_TASKS)), [["0"]], "case {i}");
            tasks += 1;
        } else {
            assert_eq!(active_at_submit.load(Ordering::SeqCst), 2, "case {i}");
            // The statement has waited for its own task only. The other one can still run.
            eventually("the other task ends", || displayed(rows(&mut tk, ACTIVE_TASKS)) == [["0"]]);
            tasks += 2;
        }
        assert_eq!(displayed(rows(&mut tk, ALL_TASKS)), vec![succeeded.clone(); tasks], "case {i}");
    }
    // The schedulers have released the places of all these tasks.
    assert_eq!(tidb_dxf_autoanalyze::placed_tasks(), 0);
}

const TASKS: &str =
    "select type, state from mysql.tidb_global_task union all select type, state from mysql.tidb_global_task_history";
const RUNNING_TASK: &str = "select concurrency from mysql.tidb_global_task where state = 'running'";

/// Waits until the statement runs: a second auto-analyze process then shows
/// the same statement as the waiting process, whose ID it answers.
fn wait_for_statement(domain: &Domain, waiting: &AtomicU64) -> u64 {
    eventually("the statement runs", || {
        let processes = domain.processes().get_sys_process_list();
        let Some(waiting) = processes.get(&waiting.load(Ordering::SeqCst)) else { return false };
        processes.len() == 2 && processes.values().all(|info| info.info == waiting.info)
    });
    waiting.load(Ordering::SeqCst)
}

/// Go `TestKillDispatchedAutoAnalyze`: kills the auto-analyze process of the
/// stats owner while the statement runs as a DXF task. A kill must cancel the
/// task, except a kill by the graceful shutdown of the stats owner.
#[test]
fn test_kill_dispatched_auto_analyze() {
    let (stack, mut tk) = store_and_domain(2186);
    let domain = &stack.factory;
    let processes = domain.processes();
    rows(
        &mut tk,
        "create table t (a int) partition by range (a) \
         (partition p0 values less than (2), partition p1 values less than (10))",
    );
    rows(&mut tk, "insert into t values (1), (2), (3)");
    drain_stats_ddl_events(domain, &mut tk);
    rows(&mut tk, "flush stats_delta *.*");
    tk.update_stats_cache().expect("statsHandle.Update");
    let table_id = table_id_of(&mut tk, "t");
    let _min_count = NoMinCount::set();
    let analyze = |domain: &Arc<Domain>, sctx: &dyn AutoAnalyzeSessionContext| {
        auto_analyze(domain, sctx, table_id, "analyze table %n.%n partition %n, %n", &["test", "t", "p0", "p1"])
    };

    // The process that waits for a task shows nothing of the last statement of its session: the
    // runaway checker would get the process killed, and the start TS would hold back GC.
    {
        let (seen, sees) = chan::unbounded();
        let registry = processes.clone();
        let _kill = enable_call_for_test(AFTER_FIND_ACTIVE_TASK, move |_| {
            for (id, info) in registry.get_sys_process_list() {
                let row = registry.snapshot().into_iter().find(|row| row.id == id).expect("its row");
                let has_plan = !matches!(registry.plan_of(id), tidb_sessmgr::ProcessPlan::None);
                let _ = seen.send((info, row.command, has_plan));
                registry.kill_sys_process(id);
            }
        });
        let analyzed = with_stats_session(domain, |sctx| {
            // The last statement of the session had a plan.
            let session = sctx.dispatching_session().expect("a session of the node");
            tidb_stats_handle_util::exec_rows(
                session.stats_session(),
                "select count from mysql.stats_meta where table_id = %?",
                &[SqlArg::Signed(table_id)],
            )
            .expect("the last statement");
            analyze(domain, sctx)
        });
        // The kill comes between the lookup of an active task and the submit: there is no task.
        assert!(!analyzed);
        let (info, command, has_plan) = sees.try_recv().expect("one process waits");
        assert!(sees.try_recv().is_err(), "only one process waits");
        assert_eq!(info.info, "analyze table `test`.`t` partition `p0`, `p1`");
        assert_eq!(command, "Sleep");
        assert!(!has_plan);
        assert!(info.runaway_rule_kill_action.is_none());
        assert_eq!(info.cur_txn_start_ts, 0);
    }
    assert!(rows(&mut tk, TASKS).is_empty());
    assert!(processes.get_sys_process_list().is_empty());

    // When the dispatcher has looked for an active task, no task runs the statement yet. The only
    // auto-analyze process is then the one that waits, and the hook takes its ID.
    let waiting = Arc::new(AtomicU64::new(0));
    let (registry, hooked) = (processes.clone(), Arc::clone(&waiting));
    let _waiting = enable_call_for_test(AFTER_FIND_ACTIVE_TASK, move |_| {
        for id in registry.get_sys_process_list().into_keys() {
            hooked.store(id, Ordering::SeqCst);
        }
    });

    // The statement blocks until it is killed.
    let _slow = tidb_failpoint::enable_for_test(SLOW_ANALYZE, "return");
    let ticking = Arc::clone(domain);
    let done = std::thread::spawn(move || handle_auto_analyze(&ticking));
    let waiting_id = wait_for_statement(domain, &waiting);
    // The task has one slot, which does not limit the statement: it analyzes both partitions at once,
    // as tidb_auto_build_stats_concurrency allows.
    assert_eq!(displayed(rows(&mut tk, RUNNING_TASK)), [["1"]]);
    eventually("both partitions run", || {
        displayed(rows(&mut tk, "select count(*) from mysql.analyze_jobs where state = 'running'")) == [["2"]]
    });
    // A DXF service node that stops during the statement leaves its job running, with the ID of the
    // waiting process.
    rows(
        &mut tk,
        &format!(
            "insert into mysql.analyze_jobs (table_schema, table_name, job_info, state, instance, process_id) \
             values ('test', 't', 'left running', 'running', '10.0.0.9:4000', {waiting_id})"
        ),
    );
    assert!(processes.kill_sys_process(waiting_id));
    done.join().expect("the auto analyze stops after it is killed");
    // The dispatcher waits for the end of a cancelled task for a limited time only, so the task can
    // still be on its way to the reverted state here.
    eventually("the task is reverted", || {
        displayed(rows(&mut tk, TASKS)) == [["AutoAnalyze", "reverted"]] && processes.get_sys_process_list().is_empty()
    });
    // The task carried the ID of the waiting process, which a KILL can reach.
    assert_eq!(
        displayed(rows(
            &mut tk,
            "select json_extract(convert(meta using utf8mb4), '$.process_id') from (select meta from mysql.tidb_global_task \
             union all select meta from mysql.tidb_global_task_history) tasks",
        )),
        [[waiting_id.to_string()]]
    );
    // The job fails when the task stops. Only a service node of the next-gen kernel shows that ID.
    if tidb_config_kerneltype::is_next_gen() {
        assert_eq!(
            displayed(rows(&mut tk, "select state from mysql.analyze_jobs where job_info = 'left running'")),
            [["failed"]]
        );
    }
    rows(&mut tk, "delete from mysql.analyze_jobs where job_info = 'left running'");

    // The stats owner shuts down gracefully. The test kills only the process that waits for the task,
    // as for a task that runs on another node. The wait ends, and the task continues.
    let analyzing = Arc::clone(domain);
    let analyzed = std::thread::spawn(move || {
        with_stats_session(&analyzing, |sctx| {
            auto_analyze(&analyzing, sctx, table_id, "analyze table %n.%n partition %n, %n", &["test", "t", "p0", "p1"])
        })
    });
    let waiting_id = wait_for_statement(domain, &waiting);
    domain.stop_auto_analyze();
    assert!(processes.kill_sys_process(waiting_id));
    assert!(!analyzed.join().expect("the auto analyze stops when the stats owner shuts down"));
    assert_eq!(displayed(rows(&mut tk, RUNNING_TASK)), [["1"]]);
    assert_eq!(processes.get_sys_process_list().len(), 1);

    // Stop the statement, which blocks until it is killed.
    processes.kill_sys_processes();
    eventually("the task ends", || {
        rows(&mut tk, RUNNING_TASK).is_empty() && processes.get_sys_process_list().is_empty()
    });

    // A statement that starts after the shutdown kill submits no task: no later kill would end its
    // wait, which can then block the shutdown.
    let tasks = rows(&mut tk, TASKS).len();
    assert!(!with_stats_session(domain, |sctx| analyze(domain, sctx)));
    assert_eq!(rows(&mut tk, TASKS).len(), tasks);
}

/// Go `Server.cleanup`: `StopAutoAnalyze` lets no tick start another analyze,
/// and `KillSysProcesses` ends the one that runs, which would hold up the exit
/// (Go issue 41318).
#[test]
fn a_shutdown_stops_the_auto_analyze() {
    let (stack, mut tk) = store_and_domain(2187);
    let domain = &stack.factory;
    rows(&mut tk, "set global tidb_enable_dist_task_auto_analyze = off");
    rows(&mut tk, "create table t (a int)");
    rows(&mut tk, "insert into t values (1), (2), (3)");
    drain_stats_ddl_events(domain, &mut tk);
    rows(&mut tk, "flush stats_delta *.*");
    tk.update_stats_cache().expect("statsHandle.Update");
    let _min_count = NoMinCount::set();
    let _slow = tidb_failpoint::enable_for_test(SLOW_ANALYZE, "return");
    let ticking = Arc::clone(domain);
    let done = std::thread::spawn(move || handle_auto_analyze(&ticking));
    let processes = domain.processes();
    const JOBS: &str = "select state from mysql.analyze_jobs where table_name = 't'";
    eventually("the statement runs", || displayed(rows(&mut tk, JOBS)) == [["running"]]);
    // With the variable off, the statement runs on this node and there is no task.
    assert_eq!(processes.get_sys_process_list().len(), 1);
    assert!(rows(&mut tk, TASKS).is_empty());

    domain.stop_auto_analyze();
    processes.kill_sys_processes();
    done.join().expect("the kill ends the running analyze");
    eventually("the job failed", || displayed(rows(&mut tk, JOBS)) == [["failed"]]);
    assert!(processes.get_sys_process_list().is_empty());
    // The table is still to analyze, but no tick starts that.
    handle_auto_analyze(domain);
    assert_eq!(displayed(rows(&mut tk, JOBS)), [["failed"]]);
    rows(&mut tk, "set global tidb_enable_dist_task_auto_analyze = on");
}
