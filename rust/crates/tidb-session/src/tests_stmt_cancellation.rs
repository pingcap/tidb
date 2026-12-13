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

/// Whether a coprocessor request reads the table: its ranges carry the
/// keyspace prefix under API V2 (the NextGen kernel), so the logical key is
/// compared.
fn reads_table(request: &tikv_client::proto::coprocessor::Request, prefix: &[u8]) -> bool {
    let api_version = request.context.as_ref().map_or(Default::default(), |context| context.api_version());
    request.ranges.iter().any(|range| {
        tikv_client::request::decode_api_key(&range.start, api_version).is_ok_and(|(_, key)| key.starts_with(prefix))
    })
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
