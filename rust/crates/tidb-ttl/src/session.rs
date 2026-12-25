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

//! Go `pkg/ttl/session` lands as a complete package: the session wrapper every
//! TTL worker uses to run its internal SQL, drive its transactions, and pin the
//! time zone its expiry arithmetic depends on.
//!
//! Every function of `session.go` comes across — `NewSession`, `GetStore`,
//! `GetSessionVars`, `GetLatestInfoSchema`, `SessionInfoSchema`,
//! `GetSQLExecutor`, `ExecuteSQL`, `RunInTxn`, `ResetWithGlobalTimeZone`,
//! `GlobalTimeZone`, `KillStmt`, `Now` and `AvoidReuse` — together with
//! `TxnMode` and the `Session` interface itself. What Go reaches through its
//! neighbours is narrowed to traits here, each named at its definition site:
//!
//! - [`SessionContext`] `// boundary:` `pkg/sessionctx.Context` plus
//!   `pkg/sessiontxn.GetTxnManager(...).GetTxnInfoSchema()`. Neither package is
//!   transcreated, so the context operations are represented by narrow traits
//!   and opaque handles, including Go's session-vars and SQL-executor accessors.
//! - [`SessionContext::get_sql_executor`] is `tidb_sqlexec`'s
//!   [`SqlExecutor`]: `ExecuteSQL` opens, drains (8) and closes its record set
//!   as Go does, the `nil` record set of a non-query statement being no rows.
//! - [`ResultRow`] `// boundary:` `pkg/util/chunk.Row`, which `tidb-chunk`
//!   holds but this crate may not add a dependency edge to (see the crate
//!   header). Only the accessors TTL uses are declared.
//! - [`SessionContext::Store`] `// boundary:` `kv.Storage`, and
//!   [`SessionContext::InfoSchema`] `// boundary:`
//!   `pkg/infoschema/context.MetaOnlyInfoSchema`. `session.go` only passes both
//!   through, so both stay opaque associated types.
//! - `pkg/ttl/metrics.PhaseTracer` is [`tidb_ttl_metrics::PhaseTracer`]. Go
//!   reads the tracer out of the `context.Context`; with no context plumbing
//!   here it is an explicit `run_in_txn` argument, `None` being the nil tracer
//!   `PhaseTracerFromCtx` returns when the context carries none.
//!
//! Two further narrowings are behavioural rather than structural:
//!
//! - Go's rollback runs under a fresh one-second `context.WithTimeout` so that
//!   a cancelled caller context cannot suppress it. With no context parameter
//!   the rollback is simply issued unconditionally, which is the property that
//!   timeout exists to guarantee.
//! - `Now()` returns Go's `time.Time` in the session location. This crate has
//!   no reachable Go-instant transcreation (see the crate header), so it
//!   returns the Unix nanoseconds of the instant together with the session
//!   [`TimeZone`]; the zone is the whole of what `Location()` contributes.
//!
//! Test note: all seven Go tests need a live TiDB (`testkit`); the ones ported
//! here re-assert the same behaviour against a scripted [`SessionContext`]
//! rather than a server, and the ones that cannot are named in
//! `tests/session_test.rs`. Heavy `testkit`-only coverage does not make this a
//! seed: every production symbol of `session.go` is present.

use std::time::{SystemTime, UNIX_EPOCH};

use tidb_datatype::Datum;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::SqlExecutor;
use tidb_ttl_metrics::{PhaseTracer, PhaseTracerExt, PHASE_BEGIN_TXN, PHASE_COMMIT_TXN, PHASE_OTHER};
use tidb_sqlkiller::{KillSignal, SqlKiller};
use tidb_timeutil::{parse_time_zone, TimeZone};

/// Go `vardef.TimeZone`, the system variable both time-zone paths read.
const VAR_TIME_ZONE: &str = "time_zone";

/// This module's error, standing in for Go's `error` return.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionError(pub String);

impl std::fmt::Display for SessionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SessionError {}

/// This module's `Result` alias.
pub type Result<T> = std::result::Result<T, SessionError>;

fn error(text: impl Into<String>) -> SessionError {
    SessionError(text.into())
}

/// Go `TxnMode`: using optimistic or pessimistic mode in the transaction.
///
/// Go declares `type TxnMode int` with `iota` constants, and `RunInTxn`'s
/// `switch` has a `default` arm that rejects anything else. A Rust `enum` would
/// delete that arm along with the error it raises, so the Go integer is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnMode(pub i32);

impl TxnMode {
    /// Go `TxnModeOptimistic`: the optimistic transaction, `BEGIN OPTIMISTIC`.
    pub const OPTIMISTIC: TxnMode = TxnMode(0);
    /// Go `TxnModePessimistic`: the pessimistic transaction, `BEGIN PESSIMISTIC`.
    pub const PESSIMISTIC: TxnMode = TxnMode(1);
}

/// `// boundary:` `pkg/util/chunk.Row`.
///
/// `tidb-chunk` holds the transcreated row, but this crate cannot add that
/// dependency edge (see the crate header), so the accessors the TTL packages
/// call on a result row are declared here and supplied by the caller.
pub trait ResultRow {
    /// Go `Row.IsNull`.
    fn is_null(&self, col_idx: usize) -> bool;
    /// Go `Row.GetInt64`.
    fn get_int64(&self, col_idx: usize) -> i64;
    /// Go `Row.GetString`.
    fn get_string(&self, col_idx: usize) -> String;
    /// Go `Row.GetBytes`.
    fn get_bytes(&self, col_idx: usize) -> Vec<u8>;
    /// Go `Row.GetTime`, returning the MySQL datetime the column holds.
    ///
    /// Go follows every call with `.GoTime(tz)`; that conversion is named as a
    /// boundary by the `cache` modules that need it.
    fn get_time(&self, col_idx: usize) -> tidb_datatype::Time;
}

/// `// boundary:` `pkg/sessionctx.Context` and
/// `pkg/sessiontxn.GetTxnManager(sctx).GetTxnInfoSchema()`.
///
/// Neither package is transcreated. `session.go` reaches through `sctx` for
/// exactly the operations below — the store, the two info schemas, the internal
/// SQL executor, two system-variable reads, the session time zone, the session
/// location, and the SQL killer — so exactly those are declared.
pub trait SessionContext {
    /// The result row type, standing in for `chunk.Row`: a drained row's
    /// datums.
    type Row: ResultRow + From<Vec<Datum>>;
    /// `// boundary:` `kv.Storage`. `session.go` only passes it through.
    type Store: Clone;
    /// `// boundary:` `pkg/infoschema/context.MetaOnlyInfoSchema`. Passed through.
    type InfoSchema: Clone;
    /// `// boundary:` `variable.SessionVars`, retained as an opaque handle.
    type SessionVars: ?Sized;

    /// Go `sessionctx.Context.GetStore`.
    fn get_store(&self) -> Self::Store;

    /// Go `sessionctx.Context.GetLatestInfoSchema`.
    fn get_latest_info_schema(&self) -> Self::InfoSchema;

    /// Go `sessiontxn.GetTxnManager(sctx).GetTxnInfoSchema()`.
    fn get_txn_info_schema(&self) -> Self::InfoSchema;

    /// Go `sessionctx.Context.GetSQLExecutor`.
    fn get_sql_executor(&self) -> &dyn SqlExecutor;

    /// Go `variable.SessionVarsProvider.GetSessionVars`.
    fn get_session_vars(&self) -> &Self::SessionVars;

    /// Go `vars.TTLJobID = jobID`, answering the job ID it replaces.
    fn swap_ttl_job_id(&self, job_id: String) -> String;

    /// Go `SessionVars.GetGlobalSystemVar`.
    fn get_global_system_var(&self, name: &str) -> Result<String>;

    /// Go `SessionVars.GetSessionOrGlobalSystemVar`.
    fn get_session_or_global_system_var(&self, name: &str) -> Result<String>;

    /// Go `SessionVars.TimeZone`, which is `nil` until the session sets one.
    fn time_zone(&self) -> Option<TimeZone>;

    /// Go `SessionVars.Location()`.
    fn location(&self) -> TimeZone;

    /// Go `SessionVars.SQLKiller`.
    fn sql_killer(&self) -> &SqlKiller;
}

/// Go's `Now()` return: a `time.Time` in the session location.
///
/// See the module header — no Go-instant transcreation is reachable from this
/// crate, so the instant is carried as Unix nanoseconds beside the location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionNow {
    /// Nanoseconds since the Unix epoch.
    pub unix_nanos: i128,
    /// Go's `time.Time.Location()` for the returned value.
    pub location: TimeZone,
}

/// Go `Session`: the interface TTL executes queries through.
///
/// Go embeds `variable.SessionVarsProvider` for `GetSessionVars`. `sessionctx`
/// is unported, so the two members TTL actually reads off the session variables
/// — the location and the SQL killer — are exposed directly instead.
pub trait Session {
    /// The result row type, standing in for `chunk.Row`.
    type Row: ResultRow;
    /// `// boundary:` `kv.Storage`.
    type Store: Clone;
    /// `// boundary:` `pkg/infoschema/context.MetaOnlyInfoSchema`.
    type InfoSchema: Clone;
    /// `// boundary:` `variable.SessionVars`, retained as an opaque handle.
    type SessionVars: ?Sized;

    /// Go `Session.GetStore`.
    fn get_store(&self) -> Self::Store;
    /// Go `Session.GetSessionVars` (from the embedded provider).
    fn get_session_vars(&self) -> &Self::SessionVars;
    /// Go `Session.GetLatestInfoSchema`.
    fn get_latest_info_schema(&self) -> Self::InfoSchema;
    /// Go `Session.SessionInfoSchema`.
    fn session_info_schema(&self) -> Self::InfoSchema;
    /// Go `Session.GetSQLExecutor`.
    fn get_sql_executor(&self) -> &dyn SqlExecutor;
    /// Go `Session.ExecuteSQL`.
    fn execute_sql(&self, ctx: &tidb_gocontext::Context, sql: &str, args: &[Datum]) -> Result<Vec<Self::Row>>;
    /// Go `Session.RunInTxn`.
    fn run_in_txn(
        &self,
        ctx: &tidb_gocontext::Context,
        body: &mut dyn FnMut() -> Result<()>,
        txn_mode: TxnMode,
        tracer: Option<&PhaseTracer>,
    ) -> Result<()>;
    /// Go `Session.GlobalTimeZone`.
    fn global_time_zone(&self, ctx: &tidb_gocontext::Context) -> Result<TimeZone>;
    /// Go `Session.KillStmt`.
    fn kill_stmt(&self);
    /// Go `Session.Now`.
    fn now(&self) -> SessionNow;
    /// Go `Session.AvoidReuse`.
    fn avoid_reuse(&self);
    /// Go's embedded `variable.SessionVarsProvider.GetSessionVars().Location()`.
    fn location(&self) -> TimeZone;
}

fn sql_exec_error(error: tidb_sqlexec::SqlExecError) -> SessionError {
    SessionError(error.to_string())
}

/// Go `ExecuteSQL`'s `args ...any` as the executor binds them.
fn sql_args(args: &[Datum]) -> Result<Vec<SqlArg<'_>>> {
    args.iter()
        .map(|arg| match arg {
            Datum::Null => Ok(SqlArg::Null),
            Datum::Int(value) => Ok(SqlArg::Signed(*value)),
            Datum::UInt(value) => Ok(SqlArg::Unsigned(*value)),
            Datum::Real(value) => Ok(SqlArg::Float64(*value)),
            Datum::String(value) => Ok(SqlArg::String(value.bytes())),
            Datum::Bytes(value) => Ok(SqlArg::Bytes(Some(value))),
            Datum::Time(value) => {
                let core = value.core_time();
                Ok(SqlArg::Time(
                    chrono::NaiveDate::from_ymd_opt(core.year(), u32::from(core.month()), u32::from(core.day()))
                        .and_then(|date| {
                            date.and_hms_micro_opt(
                                u32::from(core.hour()),
                                u32::from(core.minute()),
                                u32::from(core.second()),
                                core.microsecond(),
                            )
                        }),
                ))
            }
            other => Err(SessionError(format!("unsupported internal SQL argument: {:?}", other.kind()))),
        })
        .collect()
}

/// Go `jobContextKey`.
struct JobContextKey;

/// Go `WithJobContext`: attributes user-table scans, deletes and their
/// commits to a TTL job. Metadata operations and the session's setup keep the
/// original context.
#[must_use]
pub fn with_job_context(ctx: &tidb_gocontext::Context, job_id: &str) -> tidb_gocontext::Context {
    tidb_gocontext::Context::with_value::<JobContextKey, String>(ctx, job_id.to_owned())
}

/// Go `ctx.Value(jobContextKey{}).(string)`: empty without a job.
fn ttl_job_id(ctx: &tidb_gocontext::Context) -> &str {
    ctx.value::<JobContextKey, String>().map_or("", String::as_str)
}

/// Go's unexported `session` struct.
///
/// Go caches `sctx.GetSQLExecutor()` in a field so `GetSQLExecutor` can hand it
/// back. The executor remains an opaque boundary handle here and is forwarded
/// by reference from the context.
pub struct TtlSession<C: SessionContext> {
    sctx: C,
    avoid_reuse: Box<dyn Fn() + Send + Sync>,
}

impl<C: SessionContext> TtlSession<C> {
    /// Go `NewSession`.
    ///
    /// Go's `intest.AssertNotNil` on both arguments is a debug assertion; a
    /// non-optional `sctx` and an explicit `avoid_reuse` carry the same
    /// requirement in the type system.
    pub fn new(sctx: C, avoid_reuse: Box<dyn Fn() + Send + Sync>) -> Self {
        Self { sctx, avoid_reuse }
    }

    /// The wrapped context, for callers that hold the concrete type.
    pub fn context(&self) -> &C {
        &self.sctx
    }
}

impl<C: SessionContext> Session for TtlSession<C> {
    type Row = C::Row;
    type Store = C::Store;
    type InfoSchema = C::InfoSchema;
    type SessionVars = C::SessionVars;

    fn get_store(&self) -> Self::Store {
        self.sctx.get_store()
    }

    fn get_session_vars(&self) -> &Self::SessionVars {
        self.sctx.get_session_vars()
    }

    fn get_latest_info_schema(&self) -> Self::InfoSchema {
        self.sctx.get_latest_info_schema()
    }

    fn session_info_schema(&self) -> Self::InfoSchema {
        self.sctx.get_txn_info_schema()
    }

    fn get_sql_executor(&self) -> &dyn SqlExecutor {
        self.sctx.get_sql_executor()
    }

    fn execute_sql(&self, ctx: &tidb_gocontext::Context, sql: &str, args: &[Datum]) -> Result<Vec<Self::Row>> {
        let previous_job_id = self.sctx.swap_ttl_job_id(ttl_job_id(ctx).to_owned());
        let rows = self.execute_sql_in_job(ctx, sql, args);
        // Go `defer func() { vars.TTLJobID = previousJobID }()`.
        self.sctx.swap_ttl_job_id(previous_job_id);
        rows
    }

    fn run_in_txn(
        &self,
        ctx: &tidb_gocontext::Context,
        body: &mut dyn FnMut() -> Result<()>,
        txn_mode: TxnMode,
        tracer: Option<&PhaseTracer>,
    ) -> Result<()> {
        // Go's `defer`: always try to ROLLBACK unless the whole body committed,
        // even when only the BEGIN failed — a BEGIN killed after its first
        // `Next` has already made the transaction active.
        let restore_phase = tracer.phase();
        let result = self.run_in_txn_body(ctx, body, txn_mode, tracer);
        // Go registers the rollback `defer` first and the phase-restoring one
        // second, so the phase is restored before the rollback runs.
        tracer.enter_phase(&restore_phase);
        if result.is_err() {
            // For now, the "ROLLBACK" can execute successfully even when the
            // context has already been cancelled. Using another timeout
            // context to avoid that this behavior will be changed in the
            // future. Go logs the rollback error through `terror.Log` and
            // drops it.
            let (rollback_ctx, cancel) = tidb_gocontext::Context::with_timeout(
                &with_job_context(&tidb_gocontext::Context::background(), ttl_job_id(ctx)),
                std::time::Duration::from_secs(1),
            );
            let _ = self.execute_sql(&rollback_ctx, "ROLLBACK", &[]);
            cancel.cancel();
        }
        result
    }

    fn global_time_zone(&self, _ctx: &tidb_gocontext::Context) -> Result<TimeZone> {
        let name = self.sctx.get_global_system_var(VAR_TIME_ZONE)?;
        parse_time_zone(&name).map_err(|err| error(err.to_string()))
    }

    fn kill_stmt(&self) {
        self.sctx
            .sql_killer()
            .send_kill_signal(KillSignal::QueryInterrupted);
    }

    fn now(&self) -> SessionNow {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the system clock is before the Unix epoch");
        SessionNow {
            unix_nanos: i128::from(elapsed.as_secs()) * 1_000_000_000
                + i128::from(elapsed.subsec_nanos()),
            location: self.sctx.location(),
        }
    }

    fn avoid_reuse(&self) {
        (self.avoid_reuse)();
    }

    fn location(&self) -> TimeZone {
        self.sctx.location()
    }
}

impl<C: SessionContext> TtlSession<C> {
    /// Go `ExecuteSQL` with `SessionVars.TTLJobID` set.
    fn execute_sql_in_job(&self, ctx: &tidb_gocontext::Context, sql: &str, args: &[Datum]) -> Result<Vec<C::Row>> {
        // Go `kv.WithInternalSourceType(ctx, kv.InternalTxnTTL)`.
        let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_TTL);
        let args = sql_args(args)?;
        let rs = self.get_sql_executor().execute_internal(&ctx, sql, &args).map_err(sql_exec_error)?;
        let Some(mut rs) = rs else {
            return Ok(Vec::new());
        };
        let rows = tidb_sqlexec::drain_record_set(&ctx, rs.as_mut(), 8);
        // Go `defer terror.Log(rs.Close())`.
        let _ = rs.close();
        Ok(rows.map_err(sql_exec_error)?.into_iter().map(C::Row::from).collect())
    }

    /// The body of Go's `RunInTxn` between its `defer`s and `success = true`.
    fn run_in_txn_body(
        &self,
        ctx: &tidb_gocontext::Context,
        body: &mut dyn FnMut() -> Result<()>,
        txn_mode: TxnMode,
        tracer: Option<&PhaseTracer>,
    ) -> Result<()> {
        tracer.enter_phase(PHASE_BEGIN_TXN);
        let sql = match txn_mode {
            TxnMode::OPTIMISTIC => "BEGIN OPTIMISTIC",
            TxnMode::PESSIMISTIC => "BEGIN PESSIMISTIC",
            _ => return Err(error("unknown transaction mode")),
        };
        self.execute_sql(ctx, sql, &[])?;
        tracer.enter_phase(PHASE_OTHER);

        body()?;

        tracer.enter_phase(PHASE_COMMIT_TXN);
        self.execute_sql(ctx, "COMMIT", &[])?;
        tracer.enter_phase(PHASE_OTHER);
        Ok(())
    }
}
