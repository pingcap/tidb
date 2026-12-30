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

//! The trace events and dump-trigger checks of Go `session.go`,
//! `txnmanager.go` and `executor/compiler.go`.

use std::sync::Arc;

use tidb_log::{Field, Value};
use tidb_traceevent::{
    check_client_dump_trigger, flight_recorder_started, is_enabled, trace_client_event, SuspiciousEventConfig, UserCommandConfig,
};
use tidb_tracing::TraceCategory;
use tikv_client::trace::{current_trace_context, with_active_trace_context, with_trace_context_blocking, TraceContext};

use crate::Session;

/// The trace IDs of the statement that runs and of the one before it (Go
/// `SessionVars.PrevTraceID`).
#[derive(Default)]
pub(crate) struct StmtTraceIds {
    pub(crate) current: bytes::Bytes,
    previous: bytes::Bytes,
}

fn event_is(config: Option<&tidb_traceevent::DumpTriggerConfig>, check: impl Fn(&SuspiciousEventConfig) -> bool) -> bool {
    config.and_then(|config| config.event.as_ref()).is_some_and(check)
}

fn command_is(config: Option<&tidb_traceevent::DumpTriggerConfig>, check: impl Fn(&UserCommandConfig) -> bool) -> bool {
    config.and_then(|config| config.user_command.as_ref()).is_some_and(check)
}

impl Session {
    /// Go `resetStmtTraceID`: the statement's trace ID from the transaction's
    /// start ts, its statement count and the trace's random number. Go resets
    /// it in `runStmt`; here the requests of the statement's own compile
    /// phase carry it too.
    pub(crate) fn reset_stmt_trace_id(&mut self) {
        // Outside a transaction `PrepareTxnCtx` gave the statement a new
        // `TxnCtx`.
        let (start_ts, statements) = if self.in_transaction() { (self.txn_ctx_start_ts(), self.txn_statement_count.get()) } else { (0, 0) };
        let generate = |ctx: &TraceContext| tidb_traceevent::generate_client_trace_id(ctx, start_ts, statements);
        let next = with_active_trace_context(generate).unwrap_or_else(|| generate(&TraceContext::new()));
        let ids = &mut self.stmt_trace_ids;
        ids.previous = std::mem::replace(&mut ids.current, next);
    }

    /// A new `TxnCtx`'s `StatementCount` (Go `PrepareTxnCtx`).
    pub(crate) fn reset_txn_statement_count(&self) {
        self.txn_statement_count.set(0);
    }

    /// Go `TxnCtx.StatementCount++`, counted once the statement has compiled;
    /// a `new_txn_ctx` starts over.
    pub(crate) fn count_txn_statement(&self, new_txn_ctx: bool) {
        let before = if new_txn_ctx { 0 } else { self.txn_statement_count.get() };
        self.txn_statement_count.set(before + 1);
    }

    /// Leaves the running statement, counted before its `Exec`, out of the
    /// count: `NewTxnInStmt` commits the transaction the statement found
    /// open, and Go counts a statement after its `Exec`, in the transaction
    /// that is open then.
    pub(crate) fn uncount_running_statement(&self) {
        self.txn_statement_count.set(self.txn_statement_count.get().saturating_sub(1));
    }

    /// Go `TxnCtx.StatementCount`.
    pub(crate) fn txn_ctx_statement_count(&self) -> u64 {
        self.txn_statement_count.get()
    }

    /// The statement's ctx (Go `session.currentCtx`).
    fn trace_ctx(&self) -> TraceContext {
        self.statement_kv_context
            .with(|context| context.caller_context.clone())
            .unwrap_or_else(current_trace_context)
    }

    fn conn_id_field(&self) -> Field {
        Field::new("conn_id", Value::U64(self.connection_id()))
    }

    /// Go `session.Parse`'s `dump_trigger.user_command.sql_regexp` check.
    pub(crate) fn check_sql_regexp_dump_trigger(sql: &str) {
        if !flight_recorder_started() {
            return;
        }
        check_client_dump_trigger(&current_trace_context(), "dump_trigger.user_command.sql_regexp", |config| {
            command_is(config, |command| {
                tidb_go_regexp::compile(&command.sql_regexp, true).is_ok_and(|regexp| regexp.is_match(sql))
            })
        });
    }

    /// The start of Go `ExecuteStmt`, `executeStmtImpl` and `runStmt`: the
    /// dump-trigger checks, and the `stmt.start` event.
    pub(crate) fn trace_stmt_start(&self) {
        if flight_recorder_started() {
            self.trace_recorded_stmt_start();
        }
    }

    #[cold]
    #[inline(never)]
    fn trace_recorded_stmt_start(&self) {
        let ctx = self.trace_ctx();
        if let Some(recorder) = tidb_traceevent::get_flight_recorder() {
            check_client_dump_trigger(&ctx, "dump_trigger.sampling", |config| {
                config.is_some_and(|config| recorder.check_sampling(config))
            });
        }
        let is_internal = self.vars.restricted_sql;
        check_client_dump_trigger(&ctx, "dump_trigger.suspicious_event.is_internal", |config| {
            event_is(config, |event| event.is_internal == is_internal)
        });
        let Some(observation) = &self.statement_observation else {
            return;
        };
        let digest = if observation.source.normalized.is_empty() { "" } else { observation.source.digest.as_str() };
        if is_enabled(TraceCategory::STMT_LIFECYCLE) {
            let mut fields = vec![
                Field::new("sql_digest", Value::Str(digest.to_owned())),
                Field::new("autocommit", Value::Bool(self.is_autocommit())),
                self.conn_id_field(),
            ];
            if !self.stmt_trace_ids.previous.is_empty() {
                fields.push(Field::new(
                    "prev_trace_id",
                    Value::Str(tidb_redact::key(&self.stmt_trace_ids.previous).into_owned()),
                ));
            }
            trace_client_event(&ctx, TraceCategory::STMT_LIFECYCLE, "stmt.start", fields);
        }
        check_client_dump_trigger(&ctx, "dump_trigger.user_command.sql_digest", |config| {
            command_is(config, |command| command.sql_digest == digest)
        });
        let user = self.vars.user.as_deref().map_or("", |user| user.username.as_str());
        if !user.is_empty() {
            check_client_dump_trigger(&ctx, "dump_trigger.user_command.by_user", |config| {
                command_is(config, |command| command.by_user == user)
            });
        }
        check_client_dump_trigger(&ctx, "dump_trigger.user_command.stmt_label", |config| {
            command_is(config, |command| command.stmt_label == observation.label)
        });
    }

    /// Go `Compile`'s `stmt.plan.digest` event. The digest exists once the
    /// plan is published, which a write does as it runs, so the event comes
    /// at the statement's end. `succeeded` tells a statement without a plan
    /// from one that failed to compile.
    fn trace_stmt_plan_digest(&self, ctx: &TraceContext, label: &str, succeeded: bool) {
        if !is_enabled(TraceCategory::STMT_PLAN) {
            return;
        }
        let (normalized, digest) = {
            let plan = self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let facts = plan.facts();
            (Arc::clone(&facts.normalized_plan), Arc::clone(&facts.plan_digest))
        };
        if digest.is_empty() && !succeeded {
            return;
        }
        let mut fields = vec![
            Field::new("plan_digest", Value::Str(digest.to_string())),
            Field::new("stmt_type", Value::Str(label.to_owned())),
            self.conn_id_field(),
        ];
        if !normalized.is_empty() {
            fields.push(Field::new(
                "normalized_plan",
                Value::Str(tidb_redact::string(self.vars.enable_redact_log(), &normalized)),
            ));
        }
        trace_client_event(ctx, TraceCategory::STMT_PLAN, "stmt.plan.digest", fields);
    }

    /// The end of Go `runStmt` and `ExecuteStmt`: `stmt.finish`, and the
    /// `query_fail` dump trigger.
    pub(crate) fn trace_stmt_finish(&self, sql_digest: &str, label: &str, succeeded: bool, error: Option<&str>) {
        if !flight_recorder_started() {
            return;
        }
        let ctx = self.trace_ctx();
        self.trace_stmt_plan_digest(&ctx, label, succeeded);
        if is_enabled(TraceCategory::STMT_LIFECYCLE) {
            let plan_digest = {
                let plan = self.process_plan_info.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                plan.facts().plan_digest.to_string()
            };
            let mut fields = vec![
                Field::new("sql_digest", Value::Str(sql_digest.to_owned())),
                Field::new("plan_digest", Value::Str(plan_digest)),
                Field::new("autocommit", Value::Bool(self.is_autocommit())),
                self.conn_id_field(),
                Field::new("retry_count", Value::I64(self.txn_statement_count.get().cast_signed())),
            ];
            if let Some(error) = error {
                fields.push(tidb_logutil::zap_error(error));
            }
            trace_client_event(&ctx, TraceCategory::STMT_LIFECYCLE, "stmt.finish", fields);
        }
        if !succeeded {
            check_client_dump_trigger(&ctx, "dump_trigger.suspicious_event", |config| {
                event_is(config, |event| event.kind == "query_fail")
            });
        }
    }

    /// Go `txnManager.EnterNewTxn`'s `txn.enter` event.
    pub(crate) fn trace_txn_enter(&self, tp: tidb_sessiontxn::EnterNewTxnType) {
        if !is_enabled(TraceCategory::TXN_LIFECYCLE) {
            return;
        }
        let mut fields = vec![
            Field::new("type", Value::I64(tp as i64)),
            self.conn_id_field(),
            Field::new("explicit", Value::Bool(tp == tidb_sessiontxn::EnterNewTxnType::WithBeginStmt)),
        ];
        let start_ts = self.txn_ctx_start_ts();
        if start_ts > 0 {
            fields.push(Field::new("start_ts", Value::U64(start_ts)));
        }
        trace_client_event(&self.trace_ctx(), TraceCategory::TXN_LIFECYCLE, "txn.enter", fields);
    }

    /// Go `txnManager.OnTxnEnd`'s `txn.end` event, under a background ctx.
    pub(crate) fn trace_txn_end(&self, duration: std::time::Duration, slow: bool) {
        if !is_enabled(TraceCategory::TXN_LIFECYCLE) {
            return;
        }
        let fields = vec![
            Field::duration("duration", duration),
            Field::new("stmt_count", Value::U64(self.txn_statement_count.get())),
            Field::new("slow", Value::Bool(slow)),
            self.conn_id_field(),
        ];
        trace_client_event(&TraceContext::new(), TraceCategory::TXN_LIFECYCLE, "txn.end", fields);
    }

    /// Go `RollbackTxn`'s `txn.rollback` event.
    pub(crate) fn trace_txn_rollback(&self) {
        if !is_enabled(TraceCategory::TXN_LIFECYCLE) {
            return;
        }
        let fields = vec![
            Field::new("start_ts", Value::U64(self.txn_ctx_start_ts())),
            Field::new("stmt_count", Value::U64(self.txn_statement_count.get())),
        ];
        trace_client_event(&self.trace_ctx(), TraceCategory::TXN_LIFECYCLE, "txn.rollback", fields);
    }
}

/// Go `doCommitWithRetry`'s pair of events, `txn.commit.start` and
/// `txn.commit.finish`.
pub(crate) struct CommitTrace {
    ctx: TraceContext,
    /// `start_ts`, `pessimistic`, `pipelined` and `conn_id`.
    fields: Vec<Field>,
    last_commit_ts: u64,
}

impl CommitTrace {
    /// `txn.commit.start`; `None` with the category off.
    pub(crate) fn start(
        session: &Session,
        transaction: &dyn tidb_store_driver_txn::open_transaction::OpenClusterTransaction,
        pipelined: bool,
        txn_size: isize,
    ) -> Option<Self> {
        if !is_enabled(TraceCategory::TXN_LIFECYCLE) {
            return None;
        }
        let fields = vec![
            Field::new("start_ts", Value::U64(session.txn_ctx_start_ts())),
            Field::new("pessimistic", Value::Bool(transaction.is_pessimistic())),
            Field::new("pipelined", Value::Bool(pipelined)),
            session.conn_id_field(),
        ];
        let ctx = session.trace_ctx();
        let mut started = fields.clone();
        started.insert(3, Field::new("txn_size", Value::I64(txn_size as i64)));
        trace_client_event(&ctx, TraceCategory::TXN_LIFECYCLE, "txn.commit.start", started);
        Some(Self { ctx, fields, last_commit_ts: session.vars.last_commit_ts })
    }

    /// `txn.commit.finish`.
    pub(crate) fn finish(self, session: &Session, result: &Result<(), tidb_terror::MysqlError>) {
        let Self { ctx, mut fields, last_commit_ts } = self;
        let commit_ts = session.vars.last_commit_ts;
        if commit_ts != last_commit_ts {
            fields.push(Field::new("commit_ts", Value::U64(commit_ts)));
        }
        if let Err(error) = result {
            fields.push(tidb_logutil::zap_error(&error.error_string()));
        }
        trace_client_event(&ctx, TraceCategory::TXN_LIFECYCLE, "txn.commit.finish", fields);
    }
}

/// Go `ExecuteInternal`'s ctx: `run` under the trace `context` carries, or
/// under one of its own that is flushed when it ends.
pub(crate) fn with_internal_trace<R>(context: Option<&TraceContext>, sql: &str, run: impl FnOnce() -> R) -> R {
    if let Some(context) = context.filter(|context| tidb_traceevent::client_trace(context).is_some()) {
        return with_trace_context_blocking(context.clone(), run);
    }
    let base = context.cloned().unwrap_or_default();
    // Go hands its ctx down; here the thread keeps the ctx of the statement
    // or the loop it runs, whose trace the SQL joins.
    if let Some(trace) = tidb_traceevent::client_trace(&current_trace_context()) {
        return with_trace_context_blocking(tidb_traceevent::with_flight_recorder(&base, Arc::clone(trace)), run);
    }
    let ctx = tidb_traceevent::recorded_context(&base);
    if is_enabled(TraceCategory::DEV_DEBUG) {
        // "A developer debugging event so we can see what trace is missing!"
        trace_client_event(
            &ctx,
            TraceCategory::DEV_DEBUG,
            "ExecuteInternal missing trace ctx",
            vec![Field::new("sql", Value::Str(sql.to_owned())), tidb_logutil::zap_stack()],
        );
        check_client_dump_trigger(&ctx, "dump_trigger.suspicious_event.dev_debug", |config| {
            event_is(config, |event| {
                event.dev_debug.as_ref().is_some_and(|debug| {
                    debug.kind == tidb_traceevent::DEV_DEBUG_TYPE_EXECUTE_INTERNAL_TRACE_MISSING
                })
            })
        });
    }
    tidb_traceevent::run_recorded(&ctx, run)
}
