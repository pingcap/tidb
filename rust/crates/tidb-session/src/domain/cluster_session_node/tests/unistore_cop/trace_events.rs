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

//! What Go's `util/traceevent` ties together: the trace ID and the source
//! statement on a statement's requests, and the events its trace records.

use super::*;
use tidb_traceevent::{DumpTriggerConfig, FlightRecorderConfig, SuspiciousEventConfig};
use tidb_tracing::Event;
use tikv_client::proto::{coprocessor, kvrpcpb};
use tikv_client::trace::TraceContext;

type Contexts = Arc<tidb_goruntime::sync::Mutex<Vec<(&'static str, kvrpcpb::Context)>>>;

/// Keeps the context of each read and write request `stack` sends.
fn record_requests(stack: &UnistoreClusterStack) -> Contexts {
    let sent = Contexts::default();
    let recorded = Arc::clone(&sent);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let request = request.as_any();
        macro_rules! context_of {
            ($($name:literal => $kind:ty),*) => {$(
                if let Some(request) = request.downcast_ref::<$kind>() {
                    recorded.lock().unwrap().push(($name, request.context.clone().unwrap_or_default()));
                }
            )*};
        }
        context_of!(
            "cop" => coprocessor::Request, "get" => kvrpcpb::GetRequest, "lock" => kvrpcpb::PessimisticLockRequest,
            "prewrite" => kvrpcpb::PrewriteRequest, "commit" => kvrpcpb::CommitRequest
        );
    })));
    sent
}

/// The connection's ctx, as the server's command loop makes it.
fn connection_ctx(connection_id: u64, alias: &str) -> TraceContext {
    tidb_traceevent::recorded_context(&TraceContext::new()).with_source_stmt(kvrpcpb::SourceStmt {
        connection_id,
        session_alias: alias.to_owned(),
        ..Default::default()
    })
}

fn take(sent: &Contexts, ctx: &TraceContext, kinds: &[&str], run: impl FnOnce()) -> Vec<u8> {
    sent.lock().unwrap().clear();
    // Each command flushes the trace, which gives the next one a new ID.
    tidb_traceevent::run_recorded(ctx, run);
    let sent: Vec<_> = sent
        .lock()
        .unwrap()
        .iter()
        // The node's own work beside the statement's.
        .filter(|(_, context)| context.request_source.contains("external"))
        .cloned()
        .collect();
    for kind in kinds {
        assert!(sent.iter().any(|(sent, _)| sent == kind), "no {kind} request in {sent:?}");
    }
    let id = sent[0].1.trace_id.to_vec();
    assert_eq!(id.len(), 20, "{sent:?}");
    for (kind, context) in &sent {
        assert_eq!(context.trace_id[..], id[..], "{kind}");
        let source = context.source_stmt.as_ref().unwrap_or_else(|| panic!("{kind} has no source statement"));
        assert_eq!((source.connection_id, source.session_alias.as_str()), (7301, "billing"), "{kind}");
    }
    id
}

/// Go `resetStmtTraceID` with client-go `SendReqCtx`, and
/// `injectTraceClient`: all of a statement's requests name its trace, its
/// connection and its session alias, and the next statement has a new trace.
#[test]
fn a_statements_requests_carry_its_trace_and_connection() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 7301);
    rows(&mut tk, "create table trace_ids (id int primary key, v int)");
    rows(&mut tk, "insert into trace_ids values (1, 1), (2, 2)");
    let sent = record_requests(&stack);
    let ctx = connection_ctx(7301, "billing");
    let mut ids = Vec::new();
    ids.push(take(&sent, &ctx, &["cop"], || drop(rows(&mut tk, "select sum(v) from trace_ids"))));
    ids.push(take(&sent, &ctx, &["cop"], || drop(rows(&mut tk, "select sum(v) from trace_ids"))));
    ids.push(take(&sent, &ctx, &["get"], || drop(rows(&mut tk, "select v from trace_ids where id = 1"))));
    ids.push(take(&sent, &ctx, &["prewrite", "commit"], || drop(rows(&mut tk, "insert into trace_ids values (3, 3)"))));
    rows(&mut tk, "begin pessimistic");
    ids.push(take(&sent, &ctx, &["lock"], || drop(rows(&mut tk, "update trace_ids set v = 5 where id = 1"))));
    ids.push(take(&sent, &ctx, &["lock"], || drop(rows(&mut tk, "update trace_ids set v = 6 where id = 2"))));
    ids.push(take(&sent, &ctx, &["cop"], || drop(rows(&mut tk, "select sum(v) from trace_ids"))));
    ids.push(take(&sent, &ctx, &["prewrite"], || drop(rows(&mut tk, "commit"))));
    stack.rpc.set_send_hook(None);
    let distinct: std::collections::BTreeSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), ids.len(), "two statements share a trace: {ids:?}");
    // The transaction's statements share its start ts, and count up.
    assert_eq!(ids[4][..8], ids[5][..8]);
    assert_eq!(ids[5][..8], ids[6][..8]);
    // Go `TxnCtx.StatementCount`: the statements before this one, BEGIN
    // included, whether it writes, reads or ends the transaction.
    let counts: Vec<_> = ids.iter().map(|id| u64::from_be_bytes(id[8..16].try_into().unwrap())).collect();
    assert_eq!(counts, [0, 0, 0, 0, 1, 2, 3, 4]);
}

/// Starts a recorder that keeps the traces `dump_trigger` marks.
fn start_recorder(dump_trigger: DumpTriggerConfig) -> tidb_goruntime::chan::Receiver<Vec<Event>> {
    let (events, received) = tidb_goruntime::chan::bounded(4096);
    let mut config = FlightRecorderConfig::default();
    config.initialize();
    config.enabled_categories = Some(vec!["*".to_owned()]);
    config.dump_trigger = dump_trigger;
    tidb_traceevent::start_http_flight_recorder(events, config).expect("the recorder starts");
    received
}

fn every_trace() -> DumpTriggerConfig {
    DumpTriggerConfig { kind: "sampling".to_owned(), sampling: 1, ..Default::default() }
}

fn field(event: &Event, name: &str) -> Option<String> {
    event.fields.iter().find(|field| field.key == name).map(|field| match &field.value {
        tidb_log::Value::Str(text) => text.clone(),
        tidb_log::Value::U64(value) => value.to_string(),
        tidb_log::Value::Bool(value) => value.to_string(),
        other => format!("{other:?}"),
    })
}

/// Go's `query_fail` trigger: the trace of a failed statement is dumped, and
/// one that ended well is not.
#[test]
fn a_failed_query_dumps_its_trace() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 7302);
    rows(&mut tk, "create table trace_dump (id int primary key, v int)");
    let received = start_recorder(DumpTriggerConfig {
        kind: "suspicious_event".to_owned(),
        event: Some(SuspiciousEventConfig { kind: "query_fail".to_owned(), ..Default::default() }),
        ..Default::default()
    });
    let ctx = connection_ctx(7302, "");
    let of_connection = |events: Vec<Vec<Event>>| {
        let events = events.into_iter().flatten();
        events.filter(|event| field(event, "conn_id").as_deref() == Some("7302")).collect::<Vec<_>>()
    };
    tidb_traceevent::run_recorded(&ctx, || drop(rows(&mut tk, "insert into trace_dump values (1, 1)")));
    let kept = of_connection(received.try_iter().collect());
    assert!(kept.is_empty(), "{kept:#?}");
    tidb_traceevent::run_recorded(&ctx, || {
        assert_eq!(sql_kit::error(&mut tk, "insert into trace_dump values (1, 2)").code, 1062);
    });
    let events = of_connection(received.try_iter().collect());
    tidb_traceevent::get_flight_recorder().unwrap().close();
    let finished: Vec<_> = events.iter().filter(|event| event.name == "stmt.finish").collect();
    assert_eq!(finished.len(), 1, "{events:#?}");
    let error = field(finished[0], "error").expect("the failed statement names its error");
    assert!(error.contains("Duplicate entry '1' for key 'trace_dump.PRIMARY'"), "{error}");
}

/// Go's statement, plan and transaction events of an autocommit write.
#[test]
fn a_write_records_its_statement_and_transaction() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 7304);
    rows(&mut tk, "create table trace_write (id int primary key, v int)");
    rows(&mut tk, "insert into trace_write values (1, 1)");
    let previous = tk.stmt_trace_ids.current.clone();
    let received = start_recorder(every_trace());
    let ctx = connection_ctx(7304, "");
    tidb_traceevent::run_recorded(&ctx, || drop(rows(&mut tk, "update trace_write set v = 2 where id = 1")));
    tidb_traceevent::get_flight_recorder().unwrap().close();
    let events: Vec<Event> = received.try_iter().flatten().collect();
    let named = |name: &str| {
        let ours = |event: &&Event| event.name == name && field(event, "conn_id").as_deref() == Some("7304");
        events.iter().find(ours).unwrap_or_else(|| panic!("no {name} event in {events:#?}"))
    };
    let started = named("stmt.start");
    assert_eq!(field(started, "autocommit").as_deref(), Some("true"));
    assert_eq!(field(started, "prev_trace_id"), Some(tidb_redact::key(&previous).into_owned()));
    let finished = named("stmt.finish");
    assert_eq!(finished.trace_id, started.trace_id);
    assert_eq!(field(finished, "sql_digest"), field(started, "sql_digest"));
    assert_eq!(field(finished, "error"), None);
    let planned = named("stmt.plan.digest");
    assert_eq!(field(planned, "stmt_type").as_deref(), Some("Update"));
    assert_eq!(field(planned, "plan_digest").map(|digest| digest.len()), Some(64), "{planned:?}");
    assert_eq!(field(planned, "plan_digest"), field(finished, "plan_digest"));
    named("txn.enter");
    let commit = named("txn.commit.start");
    // NextGen runs autocommit writes pessimistically (Go `DefaultPessimisticTxn`).
    let pessimistic = tidb_config_kerneltype::is_next_gen().to_string();
    assert_eq!(field(commit, "pessimistic"), Some(pessimistic));
    let committed = named("txn.commit.finish");
    assert_eq!(field(committed, "start_ts"), field(commit, "start_ts"));
    assert!(field(committed, "commit_ts").is_some(), "{committed:?}");
    // Under a background ctx, so in no trace.
    assert!(events.iter().all(|event| event.name != "txn.end"));
}

/// Go `DoDDLJobWrapper`, `deliveryJob` and `getJobRunCtx`: a DDL job keeps
/// the trace ID of its statement, and the owner runs it under that ID.
#[test]
fn a_ddl_job_runs_under_its_statements_trace() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 7303);
    let received = start_recorder(every_trace());
    tidb_traceevent::run_recorded(&connection_ctx(7303, ""), || drop(rows(&mut tk, "create table trace_ddl (a int)")));
    let mut events: Vec<Event> = Vec::new();
    let ran = |events: &[Event]| events.iter().any(|event| event.name == "runDDLJob callback");
    while !ran(&events) {
        events.extend(received.recv_timeout(std::time::Duration::from_secs(20)).expect("the job's events come"));
    }
    tidb_traceevent::get_flight_recorder().unwrap().close();
    events.extend(received.try_iter().flatten());
    let statement = events
        .iter()
        .find(|event| event.name == "stmt.start" && field(event, "conn_id").as_deref() == Some("7303"))
        .expect("the statement's event");
    assert_eq!(statement.trace_id.len(), 20);
    let job = events
        .iter()
        .find(|event| event.name == "runDDLJob callback" && event.trace_id == statement.trace_id)
        .unwrap_or_else(|| panic!("no job ran under {:?}: {events:#?}", statement.trace_id));
    assert_eq!(field(job, "ActionType"), Some("create table".to_owned()));
    assert!(events.iter().any(|event| event.name == "ddlDelieverJobTask"));
}
