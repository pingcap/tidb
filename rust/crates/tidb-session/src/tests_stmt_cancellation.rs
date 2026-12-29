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

#![cfg(test)]

//! Go `TestConnCopRPCExecutionTimeout` (cfb54f9e87c): a kill that lands
//! while the statement's coprocessor RPC is in flight answers with the
//! killer's own error (`NormalizeStmtCancellationError`).

use crate::Session;

/// Whether a request's key is the table's: it carries the keyspace prefix
/// under API V2 (the NextGen kernel), so the logical key is compared.
fn of_table(context: Option<&tikv_client::proto::kvrpcpb::Context>, key: &[u8], prefix: &[u8]) -> bool {
    let api_version = context.map_or(Default::default(), |context| context.api_version());
    tikv_client::request::decode_api_key(key, api_version).is_ok_and(|(_, key)| key.starts_with(prefix))
}

/// Whether a coprocessor request reads the table.
fn reads_table(request: &tikv_client::proto::coprocessor::Request, prefix: &[u8]) -> bool {
    request.ranges.iter().any(|range| of_table(request.context.as_ref(), &range.start, prefix))
}

fn kill_during_cop(signal: tidb_sqlkiller::KillSignal) -> Result<(), tidb_terror::MysqlError> {
    let mut session = Session::new();
    session.run("create table cop_rpc_timeout (v int)").unwrap();
    session.run("insert into cop_rpc_timeout values (1)").unwrap();
    let table_id: i64 = crate::tests_support::row_text(session.run(
        "select tidb_table_id from information_schema.tables where table_name = 'cop_rpc_timeout'",
    ))[0][0]
        .parse()
        .unwrap();
    let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
    let killer = session.sql_killer();
    let sent = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_sent = std::sync::Arc::clone(&sent);
    session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
        // Go keys on the connection; the statement's own request is the one
        // over this table.
        let ours = request
            .as_any()
            .downcast_ref::<tikv_client::proto::coprocessor::Request>()
            .is_some_and(|request| reads_table(request, &prefix));
        if ours && !hook_sent.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            killer.send_kill_signal(signal);
        }
    })));
    let result = session
        .run("select /*+ MAX_EXECUTION_TIME(100000) */ v from cop_rpc_timeout")
        .map(drop)
        .map_err(|error| error.to_mysql_error());
    session.set_store_send_hook(None);
    assert!(sent.load(std::sync::atomic::Ordering::SeqCst), "the cop RPC reached the store");
    session.run("select v from cop_rpc_timeout").expect("the next statement runs");
    result
}

#[test]
fn a_max_execution_time_kill_during_a_cop_rpc_answers_the_timeout() {
    let error = kill_during_cop(tidb_sqlkiller::KillSignal::MaxExecTimeExceeded).unwrap_err();
    assert_eq!(error.code, 3024, "{}", error.message);
}

#[test]
fn a_query_kill_during_a_cop_rpc_answers_interrupted() {
    let error = kill_during_cop(tidb_sqlkiller::KillSignal::QueryInterrupted).unwrap_err();
    assert_eq!(error.code, 1317, "{}", error.message);
}

/// Go server `killQuery` cancels the command's ctx (`cancelDispatch`), which
/// every request in flight waits on: against TiKV the statement ends at once
/// (measured: Go 1.0 s, Rust 184 s before the request had the ctx). The
/// embedded store cannot abort a running request, so the request itself says
/// whether its ctx ended.
#[test]
fn a_kill_ends_the_request_in_flight() {
    for (signal, code) in
        [(tidb_sqlkiller::KillSignal::QueryInterrupted, 1317), (tidb_sqlkiller::KillSignal::MaxExecTimeExceeded, 3024)]
    {
        for sql in [
            "select v from cop_rpc_kill",
            "select count(*) from cop_rpc_kill where v > 0",
            "select /*+ use_index(cop_rpc_kill, k) */ * from cop_rpc_kill where k > 0",
            "insert into cop_rpc_kill_to select * from cop_rpc_kill",
            "update cop_rpc_kill set v = v + 1 where v > 0",
        ] {
            let mut session = Session::new();
            session.run("create table cop_rpc_kill (v int, k int, c int, key k(k))").unwrap();
            session.run("create table cop_rpc_kill_to (v int, k int, c int)").unwrap();
            session.run("insert into cop_rpc_kill values (1, 1, 1)").unwrap();
            let table_id: i64 = crate::tests_support::row_text(session.run(
                "select tidb_table_id from information_schema.tables where table_name = 'cop_rpc_kill'",
            ))[0][0]
                .parse()
                .unwrap();
            let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
            let command = session.begin_command();
            let ended = std::sync::Arc::new(std::sync::Mutex::new(None));
            let hook_ended = std::sync::Arc::clone(&ended);
            session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
                let ours = request
                    .as_any()
                    .downcast_ref::<tikv_client::proto::coprocessor::Request>()
                    .is_some_and(|request| reads_table(request, &prefix));
                if ours && hook_ended.lock().unwrap().is_none() {
                    command.cancel_with(signal);
                    let ctx = tikv_client::async_util::rpc_cancellation();
                    *hook_ended.lock().unwrap() = Some(ctx.is_some_and(|ctx| ctx.is_cancelled()));
                }
            })));
            let error = session.run(sql).map(drop).unwrap_err().to_mysql_error();
            session.set_store_send_hook(None);
            assert_eq!(*ended.lock().unwrap(), Some(true), "{sql}: the request's ctx ended");
            assert_eq!(error.code, code, "{sql}: {}", error.message);
            // The next command has a ctx of its own.
            let _command = session.begin_command();
            assert_eq!(crate::tests_support::row_text(session.run("select v from cop_rpc_kill")), [["1"]], "{sql}");
        }
    }
}

/// Go `runJobs`: a kill cancels the BATCH statement's ctx, so the jobs left do not run, whether or not
/// failed jobs are ignored (Go master answers `1105 context canceled`).
#[test]
fn a_killed_batch_dml_runs_no_further_job() {
    let mut session = Session::new();
    session.run("create table batch_kill (id int primary key, v int)").unwrap();
    session.run("insert into batch_kill values (1, 0), (2, 0), (3, 0), (4, 0), (5, 0)").unwrap();
    session.run("set tidb_nontransactional_ignore_error = 1").unwrap();
    let table_id: i64 = crate::tests_support::row_text(session.run(
        "select tidb_table_id from information_schema.tables where table_name = 'batch_kill'",
    ))[0][0]
        .parse()
        .unwrap();
    let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
    let command = session.begin_command();
    let writes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hook_writes = std::sync::Arc::clone(&writes);
    session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
        let ours = request
            .as_any()
            .downcast_ref::<tikv_client::proto::kvrpcpb::PrewriteRequest>()
            .is_some_and(|request| {
                request.mutations.iter().any(|mutation| of_table(request.context.as_ref(), &mutation.key, &prefix))
            });
        if ours && hook_writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
        {
            command.cancel_with(tidb_sqlkiller::KillSignal::QueryInterrupted);
        }
    })));
    let result = session.run("batch on id limit 1 update batch_kill set v = v + 1");
    session.set_store_send_hook(None);
    let error = result.map(drop).unwrap_err().to_mysql_error();
    assert_eq!((error.code, error.message.as_str()), (1105, "context canceled"));
    let _command = session.begin_command();
    assert_eq!(crate::tests_support::row_text(session.run("select count(*) from batch_kill where id > 2 and v > 0")), [["0"]]);
}

/// Go `builtinSleepSig` in a query that reads a table answers the kill error;
/// `buildIndexLookUpReader` is such a reader (`StmtCtx.IsReadOnly` readers
/// mark the statement), as a table scan is.
#[test]
fn a_killed_sleep_over_an_index_lookup_answers_the_kill() {
    let mut session = Session::new();
    session.run("create table sleep_kill (a int, b int, key ia(a))").unwrap();
    session.run("insert into sleep_kill values (1, 1), (2, 2)").unwrap();
    for hint in ["use index()", "use index(ia)"] {
        let command = session.begin_command();
        let killer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            command.cancel_with(tidb_sqlkiller::KillSignal::MaxExecTimeExceeded);
            command
        });
        let result = session.run(&format!("select a, b, sleep(3) from sleep_kill {hint} where a > 0"));
        drop(killer.join().unwrap());
        let error = result.map(drop).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 3024, "{hint}: {}", error.message);
    }
}

/// Go runs a statement's internal SQL under the statement's ctx, so a kill
/// ends the internal request in flight as well: ANALYZE's approximate row
/// count (`pdhelper.countTableRows`) reads the table with an internal
/// `count(*)`.
#[test]
fn a_kill_ends_the_internal_request_in_flight() {
    let _small_table = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/internal/pdhelper/calcSampleRateByStorageCount",
        "return(1)",
    );
    let count = |session: &mut Session| {
        session.exec_restricted_sql(tidb_kv::INTERNAL_TXN_OTHERS, "select count(*) from test.cop_rpc_internal").map(drop)
    };
    let analyze = |session: &mut Session| session.run("analyze table cop_rpc_internal").map(drop);
    type Run<'a> = &'a dyn Fn(&mut Session) -> Result<(), tidb_driver_error::DriverError>;
    for (name, run) in [("restricted SQL", &count as Run), ("ANALYZE", &analyze as Run)] {
        let mut session = Session::new();
        session.run("create table cop_rpc_internal (v int)").unwrap();
        session.run("insert into cop_rpc_internal values (1)").unwrap();
        let table_id: i64 = crate::tests_support::row_text(session.run(
            "select tidb_table_id from information_schema.tables where table_name = 'cop_rpc_internal'",
        ))[0][0]
            .parse()
            .unwrap();
        let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
        let command = session.begin_command();
        let ended = std::sync::Arc::new(std::sync::Mutex::new(None));
        let hook_ended = std::sync::Arc::clone(&ended);
        session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
            let ours = request
                .as_any()
                .downcast_ref::<tikv_client::proto::coprocessor::Request>()
                .is_some_and(|request| reads_table(request, &prefix));
            if ours && hook_ended.lock().unwrap().is_none() {
                command.cancel_with(tidb_sqlkiller::KillSignal::QueryInterrupted);
                let ctx = tikv_client::async_util::rpc_cancellation();
                *hook_ended.lock().unwrap() = Some(ctx.is_some_and(|ctx| ctx.is_cancelled()));
            }
        })));
        let result = run(&mut session).map_err(|error| error.to_mysql_error());
        session.set_store_send_hook(None);
        assert_eq!(*ended.lock().unwrap(), Some(true), "{name}: the internal request's ctx ended ({result:?})");
        assert!(result.is_err(), "{name}");
        let _command = session.begin_command();
        run(&mut session).unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

/// Go `ExecStmt.Exec`'s `checkMaxExecutionTimeExceeded` before Open
/// (b82bed1eca2): the process info's `Time` is the statement's start before
/// `Compile` (`SetProcessInfo` keeps it), so a deadline spent while planning
/// -- here an uncorrelated scalar subquery evaluated by the rewriter --
/// fails the statement before its executor opens (gorun-master: 3024 for
/// both forms; the same statements run without the limit).
#[test]
fn a_deadline_spent_while_planning_fails_before_open() {
    let mut session = Session::new();
    session.run("create table tt (a int)").unwrap();
    session.run("insert into tt values (1)").unwrap();
    session.run("set max_execution_time = 100").unwrap();
    for sql in ["select a, (select sleep(0.3)) from tt", "select a from tt where a > (select sleep(0.3))"] {
        let error = session.run(sql).map(drop).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 3024, "{sql}: {}", error.message);
    }
    session.run("set max_execution_time = 0").unwrap();
    assert_eq!(crate::tests_support::row_text(session.run("select a, (select sleep(0.3)) from tt")), [["1", "0"]]);
}

/// Go copr's request context carries the statement deadline
/// (`WithTimeoutCause(..., ErrMaxExecTimeExceeded)`); unistore's
/// `SendRequest` checks `ctx.Done()` after its hooks, so a cop RPC whose
/// send outlives `MAX_EXECUTION_TIME` fails with `DeadlineExceeded` and
/// `recordSet.Next` answers 3024 (b82bed1eca2; Go master testkit probe with
/// the send hook sleeping 300 ms under `MAX_EXECUTION_TIME(100)`).
#[test]
fn a_cop_rpc_that_outlives_the_deadline_answers_the_timeout() {
    let mut session = Session::new();
    session.run("create table cop_rpc_deadline (v int)").unwrap();
    session.run("insert into cop_rpc_deadline values (1)").unwrap();
    let table_id: i64 = crate::tests_support::row_text(session.run(
        "select tidb_table_id from information_schema.tables where table_name = 'cop_rpc_deadline'",
    ))[0][0]
        .parse()
        .unwrap();
    let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
    let slept = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_slept = std::sync::Arc::clone(&slept);
    session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
        let ours = request
            .as_any()
            .downcast_ref::<tikv_client::proto::coprocessor::Request>()
            .is_some_and(|request| reads_table(request, &prefix));
        if ours {
            hook_slept.store(true, std::sync::atomic::Ordering::SeqCst);
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(300));
        }
    })));
    let result = session
        .run("select /*+ MAX_EXECUTION_TIME(100) */ v from cop_rpc_deadline")
        .map(|result| crate::tests_support::row_text(Ok(result)))
        .map_err(|error| error.to_mysql_error());
    session.set_store_send_hook(None);
    assert!(slept.load(std::sync::atomic::Ordering::SeqCst), "the cop RPC reached the store");
    let error = result.expect_err("the statement outlived its deadline");
    assert_eq!(error.code, 3024, "{}", error.message);
    assert_eq!(crate::tests_support::row_text(session.run("select v from cop_rpc_deadline")), [["1"]]);
}
