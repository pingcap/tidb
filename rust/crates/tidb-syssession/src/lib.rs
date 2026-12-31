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

//! Go `pkg/session/syssession`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

#[cfg(feature = "mock")]
pub mod mock;

use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Value};

use tidb_ast::Stmt;
use tidb_datatype::Datum;
use tidb_resolve::ResultFieldRef;
use tidb_sqlexec::{
    ExecutionContext, OptionFuncAlias, RecordSet, RestrictedSqlExecutor, SqlExecError, SqlExecutor,
};
pub use tidb_variable::SessionVars;
use tidb_sqlescape::SqlArg;
use tidb_timeutil::SessionTimeZone;

/// Maximum size of a system-session pool.
pub const POOL_MAX_SIZE: usize = 1024 * 1024 * 1024;

/// Package error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SysSessionError(String);

impl SysSessionError {
    /// Creates an error with the source message.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for SysSessionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for SysSessionError {}

impl From<SysSessionError> for String {
    fn from(error: SysSessionError) -> Self {
        error.0
    }
}

/// Result returned by this package.
pub type Result<T> = std::result::Result<T, SysSessionError>;

/// Go `variable.SessionVarsProvider`; its callers use [`GetSessionVars`].
pub trait SessionVarsProvider {
    /// Go `GetSessionVars().StmtCtx.AffectedRows()`: the rows the last
    /// statement changed.
    fn affected_rows(&self) -> u64;
    /// Go `GetSessionVars()`: runs `f` on the session's variables.
    ///
    /// # Errors
    /// The session is closed.
    fn with_session_vars(&self, f: &mut dyn FnMut(&mut SessionVars)) -> std::result::Result<(), SqlExecError>;
}

/// The `sessionctx.Context` operations used by this package.
pub trait SessionContext: SessionVarsProvider + Send + Sync {
    /// Closes the underlying context.
    fn close(&self);
    /// Rolls back its current transaction.
    fn rollback_txn(&self, context: &dyn ExecutionContext);
    /// Whether a transaction future is pending.
    fn has_prepared_txn_future(&self) -> bool;
    /// Whether the current transaction is valid.
    fn txn_valid(&self) -> std::result::Result<bool, tidb_sqlexec::SqlExecError>;
    /// Returns the ordinary SQL executor owned by this context.
    fn sql_executor(&self) -> Arc<dyn SqlExecutor>;
    /// Returns the restricted SQL executor owned by this context.
    fn restricted_sql_executor(&self) -> Arc<dyn RestrictedSqlExecutor>;
    /// Registers the context as an internal session.
    fn register_internal_session(&self);
    /// Removes the context from the internal-session registry.
    fn unregister_internal_session(&self);
    /// Whether the internal-session registry currently contains this context.
    fn contains_internal_session(&self) -> bool;
    /// Attempts to register the context, returning whether it is registered.
    fn store_internal_session(&self) -> bool;
    /// Go `ctx.SetValue(schemaReadOnlyBypassKey{}, databases)`, answering
    /// the previous value (see [`SchemaReadOnlyBypass`]).
    fn swap_schema_read_only_bypass(&self, databases: Vec<String>) -> Vec<String> {
        databases
    }
}

/// Go `sctx.GetSessionVars()`'s reads and writes by name.
pub trait GetSessionVars: SessionVarsProvider {
    /// What `f` answers for the session's variables.
    ///
    /// # Errors
    /// The session is closed, or `f`'s error.
    fn session_vars<T, E: Into<SqlExecError>>(
        &self,
        f: impl FnOnce(&mut SessionVars) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, SqlExecError> {
        let (mut f, mut answer) = (Some(f), None);
        self.with_session_vars(&mut |vars| answer = f.take().map(|f| f(vars)))?;
        answer.expect("the session runs the callback").map_err(Into::into)
    }

    /// Go `SessionVars.GetSessionOrGlobalSystemVar`.
    ///
    /// # Errors
    /// The variable is unknown.
    fn get_system_var(&self, name: &str) -> std::result::Result<String, SqlExecError> {
        self.session_vars(|vars| vars.get_system(name))
    }

    /// Go `SessionVars.GetGlobalSystemVar`.
    ///
    /// # Errors
    /// The variable is unknown, or its stored value cannot be read.
    fn get_global_system_var(&self, name: &str) -> std::result::Result<String, SqlExecError> {
        self.session_vars(|vars| vars.get_global(name))
    }

    /// Go `SessionVars.Location()`; UTC for a closed session.
    fn location(&self) -> SessionTimeZone {
        self.session_vars(|vars| Ok::<_, SqlExecError>(vars.session_time_zone().into()))
            .unwrap_or(SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC))
    }

    /// Go `SessionVars.SetSystemVar`.
    ///
    /// # Errors
    /// The variable refuses the value.
    fn set_system_var(&self, name: &str, value: impl Into<String>) -> std::result::Result<(), SqlExecError> {
        self.session_vars(|vars| vars.set_system(name, value.into()))
    }
}

impl<C: SessionVarsProvider + ?Sized> GetSessionVars for C {}

/// Go `privilege.WithInternalSchemaReadOnlyBypass` (bf712cf67f6):
/// "authorizes a trusted internal operation for the specified databases. The
/// caller must authorize the parent operation and restore the previous value
/// before returning a pooled session" — dropping this restores it.
#[must_use = "dropping it ends the authorization"]
pub struct SchemaReadOnlyBypass<'a, C: SessionContext + ?Sized> {
    context: &'a C,
    previous: Vec<String>,
}

impl<'a, C: SessionContext + ?Sized> SchemaReadOnlyBypass<'a, C> {
    /// Authorizes `context` for `databases`, lower-case names.
    pub fn new(context: &'a C, databases: Vec<String>) -> Self {
        Self { context, previous: context.swap_schema_read_only_bypass(databases) }
    }
}

impl<C: SessionContext + ?Sized> Drop for SchemaReadOnlyBypass<'_, C> {
    fn drop(&mut self) {
        self.context.swap_schema_read_only_bypass(std::mem::take(&mut self.previous));
    }
}

trait OwnerHook<C: SessionContext + ?Sized>: Send + Sync {
    fn on_became_owner(&self, context: &C) -> Result<()>;
    fn on_resign_owner(&self, context: &C) -> Result<()>;
}

struct NoopOwner;

impl<C: SessionContext + ?Sized> OwnerHook<C> for NoopOwner {
    fn on_became_owner(&self, _context: &C) -> Result<()> {
        Ok(())
    }

    fn on_resign_owner(&self, _context: &C) -> Result<()> {
        Ok(())
    }
}

struct Owner<C: SessionContext + ?Sized> {
    id: u64,
    hook: Arc<dyn OwnerHook<C>>,
}

impl<C: SessionContext + ?Sized> Clone for Owner<C> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            hook: Arc::clone(&self.hook),
        }
    }
}

/// Go `objectStr`, `%T(%p)`: this crate's owners have a number instead of an
/// address.
impl<C: SessionContext + ?Sized> fmt::Display for Owner<C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Owner({})", self.id)
    }
}

impl<C: SessionContext + ?Sized> Owner<C> {
    fn same(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

static NEXT_OWNER_ID: AtomicU64 = AtomicU64::new(1);

fn owner<C: SessionContext + ?Sized>(hook: Arc<dyn OwnerHook<C>>) -> Owner<C> {
    Owner {
        id: NEXT_OWNER_ID.fetch_add(1, Ordering::Relaxed),
        hook,
    }
}

/// Go `suppressAssertInTest`.
static SUPPRESS_ASSERT_IN_TEST: AtomicBool = AtomicBool::new(false);

/// Go `intest.Assert(suppressAssertInTest, msg)`: a state that must not occur
/// fails a test. A panic that is already unwinding goes on instead.
fn assert_unexpected(message: &str) {
    if !std::thread::panicking() {
        tidb_intest::assert_with_message(SUPPRESS_ASSERT_IN_TEST.load(Ordering::Relaxed), message);
    }
}

/// What Go `reportErrorWithoutLock` logs, kept until the state is unlocked:
/// writing a log line may park the goroutine.
struct Report {
    message: String,
    fields: Vec<Field>,
}

impl Report {
    fn new(message: impl Into<String>, owner: String, numbers: &[(&'static str, u64)]) -> Self {
        let mut fields: Vec<_> = numbers.iter().map(|(name, value)| Field::new(*name, Value::U64(*value))).collect();
        fields.push(Field::new("owner", Value::Str(owner)));
        Self { message: message.into(), fields }
    }

    fn with(mut self, field: Field) -> Self {
        self.fields.insert(0, field);
        self
    }

    fn with_caller<C: SessionContext + ?Sized>(mut self, caller: &Owner<C>) -> Self {
        self.fields.insert(self.fields.len() - 1, Field::new("caller", Value::Str(caller.to_string())));
        self
    }
}

struct InternalState<C: SessionContext + ?Sized> {
    owner: Option<Owner<C>>,
    sequence: u64,
    in_use: u64,
    unsafe_count: u64,
    avoid_reuse: bool,
}

impl<C: SessionContext + ?Sized> InternalState<C> {
    /// Go `seqIncWithoutLock`.
    fn next_sequence(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    fn owner_str(&self) -> String {
        self.owner.as_ref().map_or_else(|| "<nil>".to_owned(), ToString::to_string)
    }

    fn owned_by(&self, caller: &Owner<C>) -> bool {
        self.owner.as_ref().is_some_and(|current| current.same(caller))
    }

    /// Go `checkOwnerWithoutLock`.
    fn check_owner_without_lock(&self, caller: &Owner<C>, prefix: &str) -> Result<()> {
        if self.owned_by(caller) {
            return Ok(());
        }
        let message = if self.owner.is_none() { "session is closed" } else { "caller is not the owner" };
        Err(SysSessionError::new(format!("{prefix}{message}, caller: {caller}, owner: {}", self.owner_str())))
    }
}

/// Ends a session that no pool keeps: closes its context, or returns the
/// session to the source it was borrowed from.
type Destroy<C> = Box<dyn Fn(&C) + Send + Sync>;

struct InternalSession<C: SessionContext + ?Sized> {
    context: Mutex<Arc<C>>,
    destroy: Destroy<C>,
    state: Mutex<InternalState<C>>,
}

impl<C: SessionContext + ?Sized + 'static> InternalSession<C> {
    /// Go `newInternalSession`: a session that is not created is destroyed.
    fn new(context: Arc<C>, owner: Owner<C>, destroy: Destroy<C>) -> Result<Arc<Self>> {
        let created = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| owner.hook.on_became_owner(context.as_ref())));
        if !matches!(created, Ok(Ok(()))) {
            destroy(context.as_ref());
        }
        created.unwrap_or_else(|payload| std::panic::resume_unwind(payload))?;
        Ok(Arc::new(Self {
            context: Mutex::new(context),
            destroy,
            state: Mutex::new(InternalState {
                owner: Some(owner),
                sequence: 0,
                in_use: 0,
                unsafe_count: 0,
                avoid_reuse: false,
            }),
        }))
    }

    fn context(&self) -> Arc<C> {
        Arc::clone(
            &self
                .context
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn state(&self) -> tidb_goruntime::sync::MutexGuard<'_, InternalState<C>> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `zap.String("sctx", objectStr(s.sctx))`.
    fn context_field(&self) -> Field {
        let context = self.context();
        let address = Arc::as_ptr(&context).cast::<()>();
        Field::new("sctx", Value::Str(format!("{}({address:p})", std::any::type_name::<C>())))
    }

    fn log(&self, report: &Report) {
        let mut fields = report.fields.clone();
        fields.insert(fields.len() - 1, self.context_field());
        fields.push(tidb_logutil::zap_stack());
        tidb_logutil::bg_logger().error(&report.message, &fields);
    }

    /// Go `reportErrorWithoutLock`, once the state is unlocked: "does not
    /// return an error to the caller, it logs some message and stack
    /// information instead. However, it will panic in the test environment to
    /// make the test fail."
    fn report(&self, reports: impl IntoIterator<Item = Report>) {
        let mut first = None;
        for report in reports {
            self.log(&report);
            first.get_or_insert(report.message);
        }
        if let Some(message) = first {
            assert_unexpected(&message);
        }
    }

    fn owner_is(&self, caller: &Owner<C>) -> bool {
        self.state().owned_by(caller)
    }

    fn is_closed(&self) -> bool {
        self.state().owner.is_none()
    }

    fn is_avoid_reuse(&self) -> bool {
        self.state().avoid_reuse
    }

    fn transfer_owner(&self, from: &Owner<C>, to: Owner<C>) -> Result<()> {
        let mut state = self.state();
        let sequence = state.next_sequence();
        let prefix = format!("TransferOwner error, opSeq: {sequence}, ");
        state.check_owner_without_lock(from, &prefix)?;
        if from.same(&to) {
            return Ok(());
        }
        if state.in_use > 0 {
            return Err(SysSessionError::new(format!("{prefix}session is still inUse: {}", state.in_use)));
        }

        // A noop owner holds the session meanwhile, so that a failure below
        // can close it without resigning twice.
        state.owner = Some(Owner {
            id: 0,
            hook: Arc::new(NoopOwner),
        });
        let context = self.context();
        let transferred = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            from.hook.on_resign_owner(context.as_ref())?;
            to.hook.on_became_owner(context.as_ref())
        }));
        if matches!(transferred, Ok(Ok(()))) {
            state.owner = Some(to);
            return Ok(());
        }
        let report = self.do_close_without_lock(&mut state, sequence);
        drop(state);
        self.report(report);
        transferred.unwrap_or_else(|payload| std::panic::resume_unwind(payload))
    }

    /// Go `EnterOperation`.
    fn enter(self: &Arc<Self>, caller: &Owner<C>, thread_safe: bool) -> Result<Operation<C>> {
        let mut state = self.state();
        let sequence_start = state.next_sequence();
        if let Err(error) = state.check_owner_without_lock(caller, "EnterOperation error: ") {
            let report = Report::new(error.to_string(), state.owner_str(), &[("seqStart", sequence_start)]);
            drop(state);
            self.report([report.with_caller(caller)]);
            return Err(error);
        }
        if !thread_safe {
            state.unsafe_count += 1;
            if state.unsafe_count > 1 {
                let message = "EnterOperation error: race detected for concurrent thread-unsafe operations";
                let numbers = [("seqStart", sequence_start), ("unsafeCnt", state.unsafe_count)];
                let report = Report::new(message, state.owner_str(), &numbers);
                drop(state);
                self.report([report.with_caller(caller)]);
                return Err(SysSessionError::new(message));
            }
        }
        state.in_use += 1;
        drop(state);
        Ok(Operation {
            internal: Arc::clone(self),
            caller: caller.clone(),
            thread_safe,
            sequence_start,
        })
    }

    /// Go `OwnerMarkAvoidReuse`.
    fn owner_mark_avoid_reuse(&self, caller: &Owner<C>) {
        let mut state = self.state();
        if state.owned_by(caller) {
            state.avoid_reuse = true;
        }
    }

    fn owner_close(&self, caller: &Owner<C>) {
        let mut state = self.state();
        if state.owned_by(caller) {
            let sequence = state.next_sequence();
            let report = self.do_close_without_lock(&mut state, sequence);
            drop(state);
            self.report(report);
        }
    }

    fn close(&self) {
        let mut state = self.state();
        let sequence = state.next_sequence();
        let report = self.do_close_without_lock(&mut state, sequence);
        drop(state);
        self.report(report);
    }

    /// Go `doCloseWithoutLock`.
    fn do_close_without_lock(&self, state: &mut InternalState<C>, sequence: u64) -> Option<Report> {
        let owner_str = state.owner_str();
        let owner = state.owner.take()?;
        if state.in_use > 0 {
            // The last running operation closes the context.
            let numbers = [("inUse", state.in_use), ("seq", sequence)];
            return Some(Report::new("session owner is still in use when closing", owner_str, &numbers));
        }
        let error = self.resign_owner_and_close_sctx(&owner).err()?;
        let message = "error occurs when close context and resigning the owner";
        Some(Report::new(message, owner_str, &[("seq", sequence)]).with(tidb_logutil::zap_error(&error)))
    }

    /// Go `resignOwnerAndCloseSctx`.
    fn resign_owner_and_close_sctx(&self, owner: &Owner<C>) -> Result<()> {
        let context = self.context();
        let resigned = owner.hook.on_resign_owner(context.as_ref());
        (self.destroy)(context.as_ref());
        resigned
    }

    fn check_no_pending_txn(&self) -> Result<()> {
        let context = self.context();
        if context.has_prepared_txn_future() {
            return Err(SysSessionError::new("txn is pending for TSO"));
        }
        // Go returns `sctx.Txn(false)`'s error raw; this crate's
        // `SysSessionError` is message-only, so the source renders into the
        // message at the boundary.
        if context
            .txn_valid()
            .map_err(|error| SysSessionError::new(error.to_string()))?
        {
            return Err(SysSessionError::new("txn is still valid"));
        }
        Ok(())
    }
}

/// A running operation: [`Operation::run`] is Go's deferred `exit()`.
#[must_use]
struct Operation<C: SessionContext + ?Sized + 'static> {
    internal: Arc<InternalSession<C>>,
    caller: Owner<C>,
    thread_safe: bool,
    sequence_start: u64,
}

impl<C: SessionContext + ?Sized + 'static> Operation<C> {
    fn run<T>(self, work: impl FnOnce() -> T) -> T {
        let payload = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
            Ok(result) => {
                self.exit();
                return result;
            }
            Err(payload) => payload,
        };
        self.internal.owner_mark_avoid_reuse(&self.caller);
        // "The panic from internal operation has higher priority to throw
        // than the one from the assertions."
        let (sequence_end, reports) = self.leave();
        reports.iter().for_each(|report| self.internal.log(report));
        let numbers = [("seqStart", self.sequence_start), ("seqEnd", sequence_end)];
        let owner = self.internal.state().owner_str();
        let message = "EnterOperation error: panic occurs, avoid to use session again";
        let report = Report::new(message, owner, &numbers).with_caller(&self.caller);
        self.internal.log(&report.with(tidb_logutil::panic_field("panic", payload.as_ref())));
        std::panic::resume_unwind(payload)
    }

    fn exit(self) {
        let (_, reports) = self.leave();
        self.internal.report(reports);
    }

    fn leave(&self) -> (u64, Vec<Report>) {
        let mut state = self.internal.state();
        let sequence_end = state.next_sequence();
        state.in_use -= 1;
        let unsafe_count = if self.thread_safe { 0 } else { std::mem::take(&mut state.unsafe_count) };
        // Closed meanwhile: the last operation closes the context.
        let close = state.owner.is_none() && state.in_use == 0;
        let transferred = !state.owned_by(&self.caller);
        let owner = state.owner_str();
        drop(state);

        let mut reports = Vec::new();
        let mut report = |message: &str, number: Option<(&'static str, u64)>, error: Option<SysSessionError>| {
            let mut numbers = vec![("seqStart", self.sequence_start), ("seqEnd", sequence_end)];
            numbers.extend(number);
            let report = Report::new(message, owner.clone(), &numbers).with_caller(&self.caller);
            reports.push(match error {
                Some(error) => report.with(tidb_logutil::zap_error(&error)),
                None => report,
            });
        };
        if close {
            if let Err(error) = self.internal.resign_owner_and_close_sctx(&self.caller) {
                report("ExitOperation error: error occurs when close context and resigning the owner", None, Some(error));
            }
        }
        if transferred {
            report("ExitOperation error: session owner transferred when executing operation", None, None);
        }
        if unsafe_count > 1 {
            let message = "ExitOperation error: race detected for concurrent thread-unsafe operations";
            report(message, Some(("unsafeCnt", unsafe_count)), None);
        }
        (sequence_end, reports)
    }
}

struct SessionOwner;

impl<C: SessionContext + ?Sized> OwnerHook<C> for SessionOwner {
    fn on_became_owner(&self, context: &C) -> Result<()> {
        context.register_internal_session();
        Ok(())
    }

    fn on_resign_owner(&self, context: &C) -> Result<()> {
        context.unregister_internal_session();
        Ok(())
    }
}

/// Public proxy for one system-internal session.
pub struct Session<C: SessionContext + ?Sized = dyn SessionContext> {
    internal: Arc<InternalSession<C>>,
    owner: Owner<C>,
}

impl<C: SessionContext + ?Sized> Clone for Session<C> {
    fn clone(&self) -> Self {
        Self {
            internal: Arc::clone(&self.internal),
            owner: self.owner.clone(),
        }
    }
}

impl<C: SessionContext + ?Sized + 'static> Session<C> {
    /// Creates a session owned by the returned proxy.
    pub fn new_for_test(context: Arc<C>) -> Result<Self> {
        let owner = owner(Arc::new(SessionOwner));
        let internal = InternalSession::new(context, owner.clone(), Box::new(C::close))?;
        Ok(Self { internal, owner })
    }

    /// Closes the session if this proxy remains its owner.
    pub fn close(&self) {
        self.internal.owner_close(&self.owner);
    }

    /// Whether this proxy owns its internal session.
    pub fn is_owner(&self) -> bool {
        self.internal.owner_is(&self.owner)
    }

    /// Prevents the session from returning to its pool.
    pub fn avoid_reuse(&self) {
        self.internal.owner_mark_avoid_reuse(&self.owner);
    }

    /// Whether the internal session is closed.
    pub fn is_internal_closed(&self) -> bool {
        self.internal.is_closed()
    }

    /// Whether the internal session is quarantined from reuse.
    pub fn is_avoid_reuse(&self) -> bool {
        self.internal.is_avoid_reuse()
    }

    /// Executes a callback with the protected session context.
    pub fn with_session_context<T, E>(
        &self,
        callback: impl FnOnce(&C) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E>
    where
        E: From<SysSessionError>,
    {
        let operation = self.internal.enter(&self.owner, false).map_err(E::from)?;
        operation.run(|| {
            let context = self.internal.context();
            callback(context.as_ref())
        })
    }

    /// Returns the internal context for package-source tests.
    pub fn internal_context_for_test(&self) -> Arc<C> {
        self.internal.context()
    }

    /// Replaces the context while this proxy owns the session.
    pub fn reset_context_for_test(&self, replace: impl FnOnce(Arc<C>) -> Arc<C>) -> Result<()> {
        if !self.is_owner() {
            return Err(SysSessionError::new(
                "ResetSctxForTestcaller is not the owner",
            ));
        }
        let mut context = self
            .internal
            .context
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *context = replace(Arc::clone(&context));
        Ok(())
    }

    fn from_pool(internal: Arc<InternalSession<C>>, pool_owner: &Owner<C>) -> Result<Self> {
        let owner = owner(Arc::new(SessionOwner));
        internal.transfer_owner(pool_owner, owner.clone())?;
        Ok(Self { internal, owner })
    }
}

impl<C: SessionContext + ?Sized + 'static> SqlExecutor for Session<C> {
    fn execute(
        &self,
        context: &dyn ExecutionContext,
        sql: &str,
    ) -> tidb_sqlexec::Result<Vec<Box<dyn RecordSet>>> {
        self.with_session_context(|session| session.sql_executor().execute(context, sql))
    }

    fn execute_internal(
        &self,
        context: &dyn ExecutionContext,
        sql: &str,
        arguments: &[SqlArg<'_>],
    ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
        self.with_session_context(|session| {
            session
                .sql_executor()
                .execute_internal(context, sql, arguments)
        })
    }

    fn execute_stmt(
        &self,
        context: &dyn ExecutionContext,
        statement: &Stmt,
    ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
        self.with_session_context(|session| session.sql_executor().execute_stmt(context, statement))
    }
}

impl<C: SessionContext + ?Sized + 'static> RestrictedSqlExecutor for Session<C> {
    fn parse_with_params(
        &self,
        context: &dyn ExecutionContext,
        sql: &str,
        arguments: &[SqlArg<'_>],
    ) -> tidb_sqlexec::Result<Stmt> {
        self.with_session_context(|session| {
            session
                .restricted_sql_executor()
                .parse_with_params(context, sql, arguments)
        })
    }

    fn exec_restricted_stmt(
        &self,
        context: &dyn ExecutionContext,
        statement: &Stmt,
        options: &[OptionFuncAlias],
    ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>)> {
        self.with_session_context(|session| {
            session
                .restricted_sql_executor()
                .exec_restricted_stmt(context, statement, options)
        })
    }

    fn exec_restricted_sql(
        &self,
        context: &dyn ExecutionContext,
        options: &[OptionFuncAlias],
        sql: &str,
        arguments: &[SqlArg<'_>],
    ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>)> {
        self.with_session_context(|session| {
            session
                .restricted_sql_executor()
                .exec_restricted_sql(context, options, sql, arguments)
        })
    }
}

struct PoolOwner;

impl<C: SessionContext + ?Sized> OwnerHook<C> for PoolOwner {
    fn on_became_owner(&self, _context: &C) -> Result<()> {
        Ok(())
    }

    fn on_resign_owner(&self, _context: &C) -> Result<()> {
        Ok(())
    }
}

struct PoolState<C: SessionContext + ?Sized> {
    sessions: VecDeque<Arc<InternalSession<C>>>,
    closed: bool,
}

/// Recyclable pool of system-internal sessions.
pub struct AdvancedSessionPool<C: SessionContext + ?Sized + 'static = dyn SessionContext> {
    capacity: usize,
    factory: Arc<dyn Fn() -> Result<(Arc<C>, Destroy<C>)> + Send + Sync>,
    owner: Owner<C>,
    state: Mutex<PoolState<C>>,
}

/// Object-safe Go `Pool` surface used by package consumers.
pub trait Pool<C: SessionContext + ?Sized = dyn SessionContext>: Send + Sync {
    /// Gets a session from the pool.
    fn get(&self) -> Result<Session<C>>;
    /// Returns a session to the pool.
    fn put(&self, session: &Session<C>);
    /// Runs a callback and automatically returns a successful session.
    fn with_session(
        &self,
        callback: &mut dyn FnMut(&Session<C>) -> tidb_sqlexec::Result<()>,
    ) -> tidb_sqlexec::Result<()>;
    /// Runs a callback with a session registered strongly enough to block GC.
    fn with_force_block_gc_session(
        &self,
        cancelled: &dyn Fn() -> bool,
        callback: &mut dyn FnMut(&Session<C>) -> tidb_sqlexec::Result<()>,
    ) -> tidb_sqlexec::Result<()>;
    /// Closes the pool.
    fn close(&self);
}

impl<C: SessionContext + ?Sized + 'static> AdvancedSessionPool<C> {
    /// Constructs a pool with Go's capacity normalization.
    pub fn new(
        capacity: i64,
        factory: impl Fn() -> Result<Arc<C>> + Send + Sync + 'static,
    ) -> Self {
        Self::with_destroy(capacity, move || Ok((factory()?, Box::new(C::close))))
    }

    /// Go `NewAdvancedSessionPoolFromPool`: borrows sessions from `source`
    /// and reuses them only within the new pool. Discarding a session
    /// destroys it in the source instead of closing its context, so the
    /// source can unregister it. The caller still owns `source`. `cast` views
    /// a session of the source as one of this pool.
    pub fn from_pool<S: SessionContext + ?Sized + 'static>(
        capacity: i64,
        source: Arc<dyn Pool<S>>,
        cast: impl Fn(Arc<S>) -> Result<Arc<C>> + Send + Sync + 'static,
    ) -> Self {
        Self::with_destroy(capacity, move || {
            let borrowed = source.get()?;
            let context = cast(borrowed.internal.context()).inspect_err(|_| borrowed.close())?;
            Ok((context, Box::new(move |_: &C| borrowed.close())))
        })
    }

    fn with_destroy(
        capacity: i64,
        factory: impl Fn() -> Result<(Arc<C>, Destroy<C>)> + Send + Sync + 'static,
    ) -> Self {
        let capacity = if capacity <= 0 || capacity > POOL_MAX_SIZE as i64 {
            assert_unexpected(&format!("invalid capacity: {capacity}"));
            POOL_MAX_SIZE
        } else {
            capacity as usize
        };
        Self {
            capacity,
            factory: Arc::new(factory),
            owner: owner(Arc::new(PoolOwner)),
            state: Mutex::new(PoolState {
                sessions: VecDeque::new(),
                closed: false,
            }),
        }
    }

    /// Gets a session, reusing an idle entry before calling the factory.
    pub fn get(&self) -> Result<Session<C>> {
        let cached = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                return Err(SysSessionError::new("session pool closed"));
            }
            state.sessions.pop_front()
        };
        let internal = match cached {
            Some(internal) => internal,
            None => {
                let (context, destroy) = (self.factory)()?;
                InternalSession::new(context, self.owner.clone(), destroy)?
            }
        };
        tidb_intest::assert_func(Some(|| self.can_lend(&internal)));
        Session::from_pool(internal, &self.owner)
    }

    fn can_lend(&self, internal: &InternalSession<C>) -> bool {
        internal.owner_is(&self.owner) && !internal.is_avoid_reuse()
    }

    /// Puts a clean, reusable session back into the pool.
    pub fn put(&self, session: &Session<C>) {
        if !session.is_owner() {
            return;
        }
        let internal = &session.internal;
        // Go `zap.Error(err), zap.Stack("stack")` beside the session.
        let undetermined = |message: &str, error: &SysSessionError| {
            let fields = [internal.context_field(), tidb_logutil::zap_error(error), tidb_logutil::zap_stack()];
            tidb_logutil::bg_logger().error(message, &fields);
        };
        if let Err(error) = internal.transfer_owner(&session.owner, self.owner.clone()) {
            let message = "TransferOwner failed when put back a session";
            undetermined(message, &error);
            // Only its owner closes it: another `put` of the same proxy may
            // have returned it, and `get` handed it out again.
            session.close();
            assert_unexpected(message);
            return;
        }
        let mut cleanup = CloseUnlessReturned {
            internal: Some(Arc::clone(internal)),
        };
        if internal.is_avoid_reuse() {
            tidb_logutil::bg_logger().info(
                "the Session is marked as avoid-reusing when put back, close it instead",
                &[internal.context_field()],
            );
            return;
        }
        if let Err(error) = internal.check_no_pending_txn() {
            let message = "pending txn found when put back, close it instead to avoid undetermined state";
            undetermined(message, &error);
            assert_unexpected(message);
            return;
        }
        let context = internal.context();
        let reset = internal
            .enter(&self.owner, false)
            .map(|operation| operation.run(|| context.rollback_txn(&tidb_sqlexec::BackgroundContext)));
        if let Err(error) = reset {
            let message = "OwnerResetState failed when put back, close it instead to avoid undetermined state";
            undetermined(message, &error);
            assert_unexpected(message);
            return;
        }
        tidb_intest::assert_func(Some(|| self.can_lend(internal)));
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.closed {
            drop(state);
            tidb_logutil::bg_logger().info("session pool closed, close the session directly", &[]);
            return;
        }
        if state.sessions.len() < self.capacity {
            state.sessions.push_back(Arc::clone(internal));
            cleanup.internal = None;
        }
    }

    /// Runs a callback and returns only a successful, clean session.
    pub fn with_session<T>(&self, callback: impl FnOnce(&Session<C>) -> Result<T>) -> Result<T> {
        self.run_with_session(callback)
    }

    /// Go `WithSession`.
    fn run_with_session<T, E: From<SysSessionError>>(
        &self,
        callback: impl FnOnce(&Session<C>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let session = self.get()?;
        let mut lease = CheckedOutSession {
            session: &session,
            returned: false,
        };
        let value = callback(&session)?;
        self.put(&session);
        lease.returned = true;
        Ok(value)
    }

    /// Go `WithForceBlockGCSession`.
    pub fn with_force_block_gc_session<T, E: From<SysSessionError>>(
        &self,
        cancelled: &dyn Fn() -> bool,
        callback: impl FnOnce(&Session<C>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.run_with_session(|session| {
            let context = session.internal.context();
            if !context.contains_internal_session() {
                while !context.store_internal_session() {
                    // Go breaks this loop in test builds (`intest.InTest`)
                    // unless the ForceBlockGCInTest failpoint forces the
                    // retry: the internal session is only registered
                    // explicitly in tests, so a missing session manager must
                    // not spin a test forever.
                    if tidb_intest::in_test() && !force_block_gc_in_test() {
                        break;
                    }
                    if cancelled() {
                        return Err(SysSessionError::new("context canceled").into());
                    }
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(100));
                }
            }
            callback(session)
        })
    }

    /// Closes the pool and every idle session.
    pub fn close(&self) {
        let sessions = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                return;
            }
            state.closed = true;
            std::mem::take(&mut state.sessions)
        };
        for session in sessions {
            session.close();
        }
    }

    /// Whether the pool is closed.
    pub fn is_closed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed
    }

    /// Number of idle sessions in the pool.
    pub fn size(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sessions
            .len()
    }

    /// Configured channel capacity after Go normalization.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

/// Go `util.SessionPool` for a package that uses a session only as a `V`.
pub trait SessionPool<V: ?Sized>: Send + Sync {
    /// Go `pool.Get()`, `f`, then `pool.Put(se)`, or `pool.Destroy(se)` when
    /// `f` answers false.
    ///
    /// # Errors
    /// No session could be got.
    fn with_session(&self, f: &mut dyn FnMut(&V) -> bool) -> Result<()>;
}

impl<V: ?Sized> dyn SessionPool<V> + '_ {
    /// `f` on a pooled session, which goes back whatever `f` answers.
    ///
    /// # Errors
    /// No session could be got, or `f`'s error.
    pub fn call<T, E: From<SysSessionError>>(&self, f: impl FnOnce(&V) -> std::result::Result<T, E>) -> std::result::Result<T, E> {
        self.run(f, |_| true)
    }

    /// `f` on a pooled session, which is destroyed when `f` fails.
    ///
    /// # Errors
    /// No session could be got, or `f`'s error.
    pub fn call_or_destroy<T, E: From<SysSessionError>>(
        &self,
        f: impl FnOnce(&V) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.run(f, std::result::Result::is_ok)
    }

    fn run<T, E: From<SysSessionError>>(
        &self,
        f: impl FnOnce(&V) -> std::result::Result<T, E>,
        keeps: fn(&std::result::Result<T, E>) -> bool,
    ) -> std::result::Result<T, E> {
        let (mut f, mut answer) = (Some(f), None);
        self.with_session(&mut |session| {
            answer = f.take().map(|f| f(session));
            answer.as_ref().is_none_or(keeps)
        })?;
        answer.unwrap_or_else(|| Err(SysSessionError::new("the session pool ran nothing").into()))
    }
}

/// An [`AdvancedSessionPool`] whose sessions `view` shows as `V`s.
pub struct SessionPoolView<C: SessionContext + ?Sized + 'static, V: ?Sized> {
    pool: Arc<AdvancedSessionPool<C>>,
    view: fn(&C, &mut dyn FnMut(&V)),
}

impl<C: SessionContext + ?Sized + 'static, V: ?Sized> SessionPoolView<C, V> {
    /// The sessions of `pool` as `view` shows them.
    pub fn new(pool: Arc<AdvancedSessionPool<C>>, view: fn(&C, &mut dyn FnMut(&V))) -> Self {
        Self { pool, view }
    }
}

impl<C: SessionContext + ?Sized + 'static, V: ?Sized> SessionPool<V> for SessionPoolView<C, V> {
    fn with_session(&self, f: &mut dyn FnMut(&V) -> bool) -> Result<()> {
        let mut keep = true;
        let returned = self.pool.with_session(|session| {
            session.with_session_context(|context| {
                (self.view)(context, &mut |view| keep = f(view));
                if keep { Ok(()) } else { Err(SysSessionError::new("the session is not reused")) }
            })
        });
        if keep { returned.map_err(|error| SysSessionError::new(error.to_string())) } else { Ok(()) }
    }
}

struct CloseUnlessReturned<C: SessionContext + ?Sized + 'static> {
    internal: Option<Arc<InternalSession<C>>>,
}

struct CheckedOutSession<'session, C: SessionContext + ?Sized + 'static> {
    session: &'session Session<C>,
    returned: bool,
}

impl<C: SessionContext + ?Sized + 'static> Drop for CheckedOutSession<'_, C> {
    fn drop(&mut self) {
        if !self.returned {
            self.session.close();
        }
    }
}

impl<C: SessionContext + ?Sized + 'static> Drop for CloseUnlessReturned<C> {
    fn drop(&mut self) {
        if let Some(internal) = self.internal.take() {
            internal.close();
        }
    }
}

impl<C: SessionContext + ?Sized + 'static> Pool<C> for AdvancedSessionPool<C> {
    fn get(&self) -> Result<Session<C>> {
        AdvancedSessionPool::get(self)
    }

    fn put(&self, session: &Session<C>) {
        AdvancedSessionPool::put(self, session);
    }

    fn with_session(
        &self,
        callback: &mut dyn FnMut(&Session<C>) -> tidb_sqlexec::Result<()>,
    ) -> tidb_sqlexec::Result<()> {
        self.run_with_session(callback)
    }

    fn with_force_block_gc_session(
        &self,
        cancelled: &dyn Fn() -> bool,
        callback: &mut dyn FnMut(&Session<C>) -> tidb_sqlexec::Result<()>,
    ) -> tidb_sqlexec::Result<()> {
        AdvancedSessionPool::with_force_block_gc_session(self, cancelled, callback)
    }

    fn close(&self) {
        AdvancedSessionPool::close(self);
    }
}

impl<C: SessionContext + ?Sized + 'static> Drop for AdvancedSessionPool<C> {
    fn drop(&mut self) {
        self.close();
    }
}

/// Go `WithForceBlockGCSession`'s `ForceBlockGCInTest`: keep retrying the
/// registration in a test build.
fn force_block_gc_in_test() -> bool {
    let mut force = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/syssession/ForceBlockGCInTest", |value| {
        force = value.bool();
    });
    force
}

#[cfg(test)]
mod tests {
    mod worker_reuse;
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use tidb_sqlexec::BackgroundContext;

    /// Go `WithSuppressAssert`, until it drops.
    struct SuppressAssert {
        _one: tidb_goruntime::sync::MutexGuard<'static, ()>,
    }

    impl SuppressAssert {
        fn new() -> Self {
            static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
            let one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            SUPPRESS_ASSERT_IN_TEST.store(true, Ordering::SeqCst);
            Self { _one: one }
        }
    }

    impl Drop for SuppressAssert {
        fn drop(&mut self) {
            SUPPRESS_ASSERT_IN_TEST.store(false, Ordering::SeqCst);
        }
    }

    /// Go logs each state a session must not be in, with who asked and who
    /// owns it, and fails the test that brought it about.
    #[test]
    fn an_unexpected_state_is_logged_and_fails_the_test() {
        let _serial = tidb_logutil::global_logger_test_guard();
        let sink = Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
        let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
        let _restore = tidb_log::replace_globals(logger);
        let new = || Session::new_for_test(Arc::new(MockContext::new())).unwrap();
        // `work` logs `messages` in this order, and panics in a test build
        // unless the assertion is suppressed.
        let logged = |messages: &[&str], work: &dyn Fn()| {
            {
                let _suppressed = SuppressAssert::new();
                let before = sink.string().len();
                work();
                let text = sink.string().split_off(before);
                let lines: Vec<_> = text.lines().filter(|line| line.contains("[ERROR]")).collect();
                assert_eq!(lines.len(), messages.len(), "{text}");
                for (line, message) in lines.iter().zip(messages) {
                    assert!(line.contains(message) && line.contains("[sctx=") && line.contains("[stack="), "{line}");
                }
            }
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            assert!(panicked.is_err(), "{messages:?} passes a test");
        };

        logged(&["EnterOperation error: session is closed, caller: Owner("], &|| {
            let session = new();
            session.close();
            assert!(session.with_session_context(|_| Result::Ok(())).is_err());
        });
        let raced = "race detected for concurrent thread-unsafe operations";
        logged(&[&format!("EnterOperation error: {raced}"), &format!("ExitOperation error: {raced}")], &|| {
            let session = new();
            let first = session.internal.enter(&session.owner, false).unwrap();
            assert!(session.internal.enter(&session.owner, false).is_err());
            first.exit();
        });
        logged(
            &[
                "session owner is still in use when closing",
                "ExitOperation error: session owner transferred when executing operation",
            ],
            &|| {
                let session = new();
                let _ = session.with_session_context(|_| {
                    session.close();
                    Result::Ok(())
                });
            },
        );
        for (state, message) in [
            ("pending", "pending txn found when put back, close it instead to avoid undetermined state"),
            ("in use", "TransferOwner failed when put back a session"),
        ] {
            let _suppressed = SuppressAssert::new();
            let context = Arc::new(MockContext::new());
            context.pending.store(state == "pending", Ordering::SeqCst);
            let pool = AdvancedSessionPool::new(1, move || Ok(context.clone()));
            let session = pool.get().unwrap();
            if state == "in use" {
                let operation = session.internal.enter(&session.owner, true).unwrap();
                pool.put(&session);
                operation.exit();
            } else {
                pool.put(&session);
            }
            assert!(session.is_internal_closed());
            assert_eq!(sink.string().matches(message).count(), 1, "{message}");
        }

        // An operation's own panic is the one raised.
        let session = new();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: Result<()> = session.with_session_context(|_| panic!("panicTest"));
        }));
        assert_eq!(panicked.unwrap_err().downcast_ref::<&str>(), Some(&"panicTest"));
        let text = sink.string();
        let line = text.lines().rfind(|line| line.contains("panic occurs, avoid to use session again")).unwrap();
        assert!(line.contains("[panic=panicTest] [seqStart=1] [seqEnd=2] [caller=Owner("), "{line}");

        // What is not a fault is logged and passes.
        let pool = AdvancedSessionPool::new(1, || Ok(Arc::new(MockContext::new())));
        let session = pool.get().unwrap();
        session.avoid_reuse();
        pool.put(&session);
        let session = pool.get().unwrap();
        pool.close();
        pool.put(&session);
        for message in [
            "the Session is marked as avoid-reusing when put back, close it instead",
            "session pool closed, close the session directly",
        ] {
            assert_eq!(sink.string().matches(message).count(), 1, "{message}");
        }
    }

    #[derive(Default)]
    struct NoopExecutor {
        calls: Mutex<Vec<String>>,
    }

    impl SqlExecutor for NoopExecutor {
        fn execute(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
        ) -> tidb_sqlexec::Result<Vec<Box<dyn RecordSet>>> {
            self.calls.lock().unwrap().push(format!("execute:{_sql}"));
            Ok(Vec::new())
        }

        fn execute_internal(
            &self,
            _context: &dyn ExecutionContext,
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("internal:{_sql}:{}", _arguments.len()));
            Ok(None)
        }

        fn execute_stmt(
            &self,
            _context: &dyn ExecutionContext,
            _statement: &Stmt,
        ) -> tidb_sqlexec::Result<Option<Box<dyn RecordSet>>> {
            self.calls.lock().unwrap().push("statement".to_owned());
            Ok(None)
        }
    }

    impl RestrictedSqlExecutor for NoopExecutor {
        fn parse_with_params(
            &self,
            _context: &dyn ExecutionContext,
            sql: &str,
            arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Stmt> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("parse:{sql}:{}", arguments.len()));
            let sql = tidb_sqlescape::escape_sql_text(sql, arguments)?;
            tidb_parser::parse(&sql).map_err(|error| {
                Box::new(std::io::Error::other(format!("{error:?}"))) as tidb_sqlexec::SqlExecError
            })
        }

        fn exec_restricted_stmt(
            &self,
            _context: &dyn ExecutionContext,
            _statement: &Stmt,
            _options: &[OptionFuncAlias],
        ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>)> {
            self.calls
                .lock()
                .unwrap()
                .push("restricted-statement".to_owned());
            Ok((Vec::new(), Vec::new()))
        }

        fn exec_restricted_sql(
            &self,
            _context: &dyn ExecutionContext,
            _options: &[OptionFuncAlias],
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<ResultFieldRef>)> {
            self.calls.lock().unwrap().push("restricted-sql".to_owned());
            Ok((Vec::new(), Vec::new()))
        }
    }

    struct MockContext {
        closed: AtomicUsize,
        registered: AtomicBool,
        pending: AtomicBool,
        valid: AtomicBool,
        panic_register: AtomicBool,
        rollbacks: AtomicUsize,
        executor: Arc<NoopExecutor>,
        /// Go's session manager map (`infosync.StoreInternalSession`): how
        /// many stores it refuses first, as without a session manager.
        store_refusals: AtomicUsize,
        store_calls: AtomicUsize,
        stored: AtomicBool,
    }

    impl MockContext {
        fn new() -> Self {
            Self {
                closed: AtomicUsize::new(0),
                registered: AtomicBool::new(false),
                pending: AtomicBool::new(false),
                valid: AtomicBool::new(false),
                panic_register: AtomicBool::new(false),
                rollbacks: AtomicUsize::new(0),
                executor: Arc::new(NoopExecutor::default()),
                store_refusals: AtomicUsize::new(0),
                store_calls: AtomicUsize::new(0),
                stored: AtomicBool::new(false),
            }
        }
    }

    impl SessionVarsProvider for MockContext {
        fn affected_rows(&self) -> u64 {
            0
        }

        fn with_session_vars(&self, f: &mut dyn FnMut(&mut tidb_variable::SessionVars)) -> std::result::Result<(), tidb_sqlexec::SqlExecError> {
            f(&mut tidb_variable::SessionVars::new());
            Ok(())
        }
    }

    impl SessionContext for MockContext {
        fn close(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }

        fn rollback_txn(&self, _context: &dyn ExecutionContext) {
            self.rollbacks.fetch_add(1, Ordering::SeqCst);
        }

        fn has_prepared_txn_future(&self) -> bool {
            self.pending.load(Ordering::SeqCst)
        }

        fn txn_valid(&self) -> std::result::Result<bool, tidb_sqlexec::SqlExecError> {
            Ok(self.valid.load(Ordering::SeqCst))
        }

        fn sql_executor(&self) -> Arc<dyn SqlExecutor> {
            self.executor.clone()
        }

        fn restricted_sql_executor(&self) -> Arc<dyn RestrictedSqlExecutor> {
            self.executor.clone()
        }

        fn register_internal_session(&self) {
            if self.panic_register.load(Ordering::SeqCst) {
                panic!("register panic");
            }
            self.registered.store(true, Ordering::SeqCst);
        }

        fn unregister_internal_session(&self) {
            self.registered.store(false, Ordering::SeqCst);
        }

        fn contains_internal_session(&self) -> bool {
            self.stored.load(Ordering::SeqCst)
        }

        fn store_internal_session(&self) -> bool {
            self.store_calls.fetch_add(1, Ordering::SeqCst);
            if self.store_refusals.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
                return false;
            }
            self.stored.store(true, Ordering::SeqCst);
            true
        }
    }

    /// Go `ForceBlockGCInTest` (TestStatusPortBlockGC): a test build gives up
    /// a refused registration at once, unless the failpoint makes
    /// `WithForceBlockGCSession` retry until the session manager takes it.
    #[test]
    fn force_block_gc_in_test_retries_the_registration() {
        assert!(tidb_intest::in_test(), "the loop only breaks in a test build");
        let run = |refusals: usize| {
            let context = Arc::new(MockContext::new());
            context.store_refusals.store(refusals, Ordering::SeqCst);
            let factory_context = Arc::clone(&context);
            let pool = AdvancedSessionPool::new(1, move || Ok(Arc::clone(&factory_context) as Arc<dyn SessionContext>));
            pool.with_force_block_gc_session(&|| false, |_| Result::Ok(())).unwrap();
            context.store_calls.load(Ordering::SeqCst)
        };
        assert_eq!(run(2), 1);
        let _guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/session/syssession/ForceBlockGCInTest",
            "return(true)",
        );
        assert_eq!(run(2), 3);
    }

    #[test]
    fn new_pool_normalizes_capacity() {
        let factory = || Ok(Arc::new(MockContext::new()) as Arc<dyn SessionContext>);
        assert_eq!(AdvancedSessionPool::new(128, factory).capacity(), 128);
        let _suppressed = SuppressAssert::new();
        assert_eq!(
            AdvancedSessionPool::new(0, || Ok(Arc::new(MockContext::new()))).capacity(),
            POOL_MAX_SIZE
        );
        assert_eq!(
            AdvancedSessionPool::new(-1, || Ok(Arc::new(MockContext::new()))).capacity(),
            POOL_MAX_SIZE
        );
    }

    #[test]
    fn get_put_reuses_internal_session_and_registry_tracks_owner() {
        let contexts = Arc::new(Mutex::new(Vec::<Arc<MockContext>>::new()));
        let factory_contexts = Arc::clone(&contexts);
        let pool = AdvancedSessionPool::new(4, move || {
            let context = Arc::new(MockContext::new());
            factory_contexts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(Arc::clone(&context));
            Ok(context)
        });

        let first = pool.get().unwrap();
        let internal = Arc::as_ptr(&first.internal);
        assert!(first.is_owner());
        assert!(contexts.lock().unwrap()[0]
            .registered
            .load(Ordering::SeqCst));
        pool.put(&first);
        assert!(!first.is_owner());
        assert_eq!(pool.size(), 1);
        assert!(!contexts.lock().unwrap()[0]
            .registered
            .load(Ordering::SeqCst));

        let second = pool.get().unwrap();
        assert_eq!(Arc::as_ptr(&second.internal), internal);
        assert!(second.is_owner());
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn get_closes_new_context_when_owner_registration_panics() {
        let context = Arc::new(MockContext::new());
        context.panic_register.store(true, Ordering::SeqCst);
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(Arc::clone(&factory_context)));

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pool.get()));
        assert!(result.is_err());
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn dirty_sessions_are_closed_instead_of_reused() {
        let context = Arc::new(MockContext::new());
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(factory_context.clone()));
        let session = pool.get().unwrap();
        session.avoid_reuse();
        pool.put(&session);
        assert!(session.is_internal_closed());
        assert_eq!(pool.size(), 0);
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn close_during_operation_defers_context_close() {
        let context = Arc::new(MockContext::new());
        let session = Session::new_for_test(context.clone()).unwrap();
        let operation = session.internal.enter(&session.owner, true).unwrap();
        let _suppressed = SuppressAssert::new();
        session.close();
        assert!(session.is_internal_closed());
        assert_eq!(context.closed.load(Ordering::SeqCst), 0);
        operation.exit();
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn panic_marks_session_avoid_reuse_and_releases_operation() {
        let context = Arc::new(MockContext::new());
        let session = Session::new_for_test(context).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let operation = session.internal.enter(&session.owner, false).unwrap();
            operation.run(|| panic!("panicTest"));
        }));
        assert!(result.is_err());
        assert!(session.is_avoid_reuse());
        assert_eq!(session.internal.state.lock().unwrap().in_use, 0);
    }

    #[test]
    fn concurrent_thread_unsafe_entry_is_rejected_until_first_exit() {
        let context = Arc::new(MockContext::new());
        let session = Session::new_for_test(context).unwrap();
        let first = session.internal.enter(&session.owner, false).unwrap();
        let _suppressed = SuppressAssert::new();
        let error = match session.internal.enter(&session.owner, false) {
            Ok(_) => panic!("second thread-unsafe operation unexpectedly entered"),
            Err(error) => error,
        };
        assert_eq!(
            error.to_string(),
            "EnterOperation error: race detected for concurrent thread-unsafe operations"
        );
        first.exit();
        session.internal.enter(&session.owner, false).unwrap().exit();
    }

    #[test]
    fn with_session_closes_on_error_and_returns_on_success() {
        let contexts = Arc::new(Mutex::new(Vec::<Arc<MockContext>>::new()));
        let factory_contexts = Arc::clone(&contexts);
        let pool = AdvancedSessionPool::new(2, move || {
            let context = Arc::new(MockContext::new());
            factory_contexts.lock().unwrap().push(context.clone());
            Ok(context)
        });
        assert_eq!(pool.with_session(|_| Ok(())).unwrap(), ());
        assert_eq!(pool.size(), 1);
        let error = pool
            .with_session::<()>(|_| Err(SysSessionError::new("mockErr")))
            .unwrap_err();
        assert_eq!(error.to_string(), "mockErr");
        assert_eq!(pool.size(), 0);
        assert_eq!(contexts.lock().unwrap()[0].closed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn with_session_closes_on_panic() {
        let context = Arc::new(MockContext::new());
        let factory_context = Arc::clone(&context);
        let pool = AdvancedSessionPool::new(1, move || Ok(factory_context.clone()));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.with_session::<()>(|_| panic!("mockPanic"));
        }));
        assert!(result.is_err());
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn test_session_pool_close() {
        let pool = AdvancedSessionPool::new(1, || Ok(Arc::new(MockContext::new())));
        let session = pool.get().unwrap();
        pool.put(&session);
        pool.close();
        pool.close();
        assert!(pool.is_closed());
        assert!(matches!(
            pool.get(),
            Err(error) if error == SysSessionError::new("session pool closed")
        ));

        // A pool made from another pool destroys the sessions it borrows
        // instead of returning them.
        let source = Arc::new(AdvancedSessionPool::new(1, || Ok(Arc::new(MockContext::new()))));
        let pool = AdvancedSessionPool::from_pool(1, source.clone(), Ok);
        let idle = pool.get().unwrap();
        let discard = pool.get().unwrap();
        let first = idle.internal_context_for_test();
        let second = discard.internal_context_for_test();
        let closed = |context: &MockContext| context.closed.load(Ordering::SeqCst);
        pool.put(&idle);
        discard.close();
        assert_eq!((closed(&first), closed(&second)), (0, 1));
        pool.close();
        assert_eq!((closed(&first), closed(&second)), (1, 1));
        assert_eq!(source.size(), 0);
    }

    #[test]
    fn pending_or_valid_transaction_prevents_pool_reuse() {
        let _suppressed = SuppressAssert::new();
        let pending = Arc::new(MockContext::new());
        pending.pending.store(true, Ordering::SeqCst);
        let pending_factory = Arc::clone(&pending);
        let pool = AdvancedSessionPool::new(1, move || Ok(pending_factory.clone()));
        let session = pool.get().unwrap();
        pool.put(&session);
        assert!(session.is_internal_closed());
        assert_eq!(pool.size(), 0);

        let valid = Arc::new(MockContext::new());
        valid.valid.store(true, Ordering::SeqCst);
        let valid_factory = Arc::clone(&valid);
        let pool = AdvancedSessionPool::new(1, move || Ok(valid_factory.clone()));
        let session = pool.get().unwrap();
        pool.put(&session);
        assert!(session.is_internal_closed());
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn reset_context_requires_current_owner() {
        let first = Arc::new(MockContext::new());
        let second = Arc::new(MockContext::new());
        let session = Session::new_for_test(first.clone()).unwrap();
        let replacement = second.clone();
        session
            .reset_context_for_test(move |_| replacement)
            .unwrap();
        assert!(Arc::ptr_eq(&session.internal_context_for_test(), &second));

        let pool_context = Arc::new(MockContext::new());
        let factory_context = pool_context.clone();
        let pool = AdvancedSessionPool::new(1, move || Ok(factory_context.clone()));
        let checked_out = pool.get().unwrap();
        pool.put(&checked_out);
        assert!(checked_out
            .reset_context_for_test(|context| context)
            .is_err());
    }

    #[test]
    fn session_proxies_both_executor_interfaces_through_one_operation_path() {
        let context = Arc::new(MockContext::new());
        let session = Session::new_for_test(context.clone()).unwrap();
        let request = BackgroundContext;
        session.execute(&request, "select 1").unwrap();
        session
            .execute_internal(&request, "select %?", &[SqlArg::Signed(1)])
            .unwrap();
        session
            .parse_with_params(&request, "select %?", &[SqlArg::Signed(1)])
            .unwrap();
        session
            .exec_restricted_sql(&request, &[], "select 1", &[])
            .unwrap();
        assert_eq!(
            *context.executor.calls.lock().unwrap(),
            [
                "execute:select 1",
                "internal:select %?:1",
                "parse:select %?:1",
                "restricted-sql",
            ]
        );
        assert_eq!(session.internal.state.lock().unwrap().in_use, 0);
    }

    struct FailingOwner;

    impl OwnerHook<MockContext> for FailingOwner {
        fn on_became_owner(&self, _context: &MockContext) -> Result<()> {
            Err(SysSessionError::new("mockOnBecameOwner"))
        }

        fn on_resign_owner(&self, _context: &MockContext) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn transfer_owner_failure_closes_internal_session() {
        let context = Arc::new(MockContext::new());
        let original = owner::<MockContext>(Arc::new(NoopOwner));
        let internal = InternalSession::new(context.clone(), original.clone(), Box::new(MockContext::close)).unwrap();
        let replacement = owner::<MockContext>(Arc::new(FailingOwner));
        assert_eq!(
            internal
                .transfer_owner(&original, replacement)
                .unwrap_err()
                .to_string(),
            "mockOnBecameOwner"
        );
        assert!(internal.is_closed());
        assert_eq!(context.closed.load(Ordering::SeqCst), 1);
    }
}

pub mod mysql_system_tables;
pub mod stats_table_rows;
