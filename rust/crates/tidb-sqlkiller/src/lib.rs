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

//! Complete transcreation of Go `pkg/util/sqlkiller` (`sqlkiller.go`): the
//! per-query kill switch checked by executors.
//!
//! Faithful Rust adaptations, none changing observable behavior:
//! - Go's `chan struct{}` close-broadcast kill event becomes one native
//!   receiver per caller. Both a kill and `Reset` release every receiver,
//!   while a receiver created after reset waits for the next event.
//! - The `Signal` CAS (`0 -> reason`, first signal wins) is the same
//!   `compare_exchange` on an `AtomicU32`.
//! - `logutil.BgLogger()` lines map to `tracing`; Go's `randomPanic`
//!   injection is available under the crate's `failpoints` feature.
//! - Function-pointer fields (`Finish`, `IsConnectionAlive`) become guarded
//!   callback slots; liveness registration tokens preserve the source's
//!   conditional compare-and-swap removal.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_mysql::errors::FormatArg;
use tidb_terror::TerrorError;

use tidb_exeerrors as exeerrors;
use tidb_intest as intest;

fn lock_unpoison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Go's raw `uint32` kill signal.
///
/// The source field is public and may contain values outside the named
/// constants, so this remains a transparent value instead of a closed enum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct KillSignal(pub u32);

#[allow(non_upper_case_globals)]
impl KillSignal {
    /// No kill requested.
    pub const UnspecifiedKillSignal: Self = Self(0);
    /// `KILL QUERY` / connection dead.
    pub const QueryInterrupted: Self = Self(1);
    /// `max_execution_time` exceeded.
    pub const MaxExecTimeExceeded: Self = Self(2);
    /// Per-query memory quota exceeded.
    pub const QueryMemoryExceeded: Self = Self(3);
    /// Server memory limit exceeded.
    pub const ServerMemoryExceeded: Self = Self(4);
    /// Runaway-query watchdog.
    pub const RunawayQueryExceeded: Self = Self(5);
    /// Killed by the memory arbitrator.
    pub const KilledByMemArbitrator: Self = Self(6);

    /// Returns the source `uint32` representation.
    #[must_use]
    pub const fn raw(self) -> u32 {
        self.0
    }
}

#[derive(Default)]
struct KillEventState {
    triggered: bool,
    desc: String,
    /// The connection's current kill-event channel, shared until reset.
    channel: Option<(Option<Sender<()>>, Receiver<()>)>,
}

#[derive(Default)]
struct KillEventShared {
    state: Mutex<KillEventState>,
}

type AliveFn = Arc<dyn Fn() -> bool + Send + Sync>;
type FinishFn = Box<dyn Fn() + Send + Sync>;

struct AliveProbe {
    registration: u64,
    callback: AliveFn,
}

/// Identifies one installed connection-liveness callback.
///
/// It provides the same conditional removal behavior as Go's
/// `atomic.Pointer.CompareAndSwap`: clearing an older registration cannot
/// remove a callback installed later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectionAliveRegistration(u64);

/// Kills a query (Go `SQLKiller`).
#[derive(Default)]
pub struct SqlKiller {
    /// Go `Signal`, shared directly with storage request cancellation.
    pub signal: Arc<AtomicU32>,
    /// The connection ID.
    pub conn_id: AtomicU64,
    /// Whether the query is currently writing its result set.
    pub in_write_result_set: AtomicBool,
    /// Go `SessionVars.ConnectionStatus == ConnStatusShutdown`: the server
    /// closed the connection.
    connection_shutdown: AtomicBool,
    kill_event: Arc<KillEventShared>,
    finish: Mutex<Option<FinishFn>>,
    /// Whether [`Self::is_connection_alive`] holds a probe: a statement with
    /// none reads no lock.
    has_alive_probe: AtomicBool,
    /// Go `IsConnectionAlive atomic.Pointer[func() bool]`. A mutex, not an
    /// `ArcSwap`: an `ArcSwap` store scans the process-wide debt list every
    /// connection's loads write, and two stores a statement cost ~9 us at 256
    /// connections (g41's point select).
    is_connection_alive: Mutex<Option<AliveProbe>>,
    next_alive_registration: AtomicU64,
    /// Go `lastCheckTime atomic.Pointer[time.Time]`: nanoseconds past
    /// [`check_time_base`] plus one, `0` for Go's nil.
    last_check_time: AtomicU64,
}

/// The monotonic origin `SqlKiller::last_check_time` counts from
/// ([`tidb_goruntime::proc::nanotime`]).
fn check_time_base() -> u64 {
    static BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *BASE.get_or_init(tidb_goruntime::proc::nanotime)
}

impl SqlKiller {
    #[cfg(feature = "failpoints")]
    fn inject_random_panic(&self) {
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/util/sqlkiller/randomPanic", |value| {
            let Some(probability) = value.as_int() else {
                return;
            };
            let random = ((u64::from(tidb_fastrand::uint32()) << 31)
                | u64::from(tidb_fastrand::uint32() >> 1)) as f64
                / (1_u64 << 63) as f64;
            if random <= probability as f64 / 1000.0 || self.conn_id.load(SeqCst) == 0 {
                return;
            }

            let status = loop {
                let value = tidb_fastrand::uint32() >> 1;
                const MAX_MULTIPLE_OF_FIVE: u32 = i32::MAX as u32 - (1_u32 << 31) % 5;
                if value <= MAX_MULTIPLE_OF_FIVE {
                    break value % 5;
                }
            };
            let _state = lock_unpoison(&self.kill_event.state);
            self.signal.store(status, SeqCst);
        });
    }

    /// Returns the current statement's kill-event receiver (Go
    /// `GetKillEventChan`). A kill or reset disconnects the receiver.
    pub fn get_kill_event_chan(&self) -> Receiver<()> {
        let mut state = lock_unpoison(&self.kill_event.state);
        if let Some((_, rx)) = &state.channel {
            return rx.clone();
        }
        let (tx, rx) = bounded(0);
        state.channel = Some(((!state.triggered).then_some(tx), rx.clone()));
        rx
    }

    fn trigger_kill_event_locked(state: &mut KillEventState) {
        if state.triggered {
            return;
        }
        state.triggered = true;
        // Go `close(ch)`: keep the receiver so late subscribers observe
        // the same, now-disconnected channel.
        if let Some((tx, _)) = &mut state.channel {
            tx.take();
        }
    }

    fn reset_kill_event_locked(state: &mut KillEventState) {
        state.triggered = false;
        state.desc.clear();
        // Dropping the sender leaves older receivers permanently ready.
        state.channel = None;
    }

    /// Sets the kill-event reason and sends the signal (Go
    /// `SendKillSignalWithKillEventReason`).
    pub fn send_kill_signal_with_reason(&self, signal: KillSignal, desc: &str) {
        let (signal_sent, event_desc) = {
            let mut state = lock_unpoison(&self.kill_event.state);
            state.desc = desc.to_string();
            let result = self.send_kill_signal_locked(&state, signal);
            Self::trigger_kill_event_locked(&mut state);
            result
        };
        if signal_sent {
            self.log_kill_signal(signal, &event_desc);
        }
    }

    fn send_kill_signal_locked(
        &self,
        state: &KillEventState,
        reason: KillSignal,
    ) -> (bool, String) {
        if self
            .signal
            .compare_exchange(0, reason.raw(), SeqCst, SeqCst)
            .is_ok()
        {
            (true, state.desc.clone())
        } else {
            (false, String::new())
        }
    }

    fn log_kill_signal(&self, reason: KillSignal, desc: &str) {
        let err = self
            .kill_error(reason.raw(), desc, false)
            .expect("a newly installed kill signal must map to an error");
        tracing::warn!(
            connection_id = self.conn_id.load(SeqCst),
            reason = %err,
            "kill initiated"
        );
    }

    /// Sends a kill signal to the query (Go `SendKillSignal`).
    pub fn send_kill_signal(&self, reason: KillSignal) {
        let (signal_sent, event_desc) = {
            let mut state = lock_unpoison(&self.kill_event.state);
            let result = self.send_kill_signal_locked(&state, reason);
            Self::trigger_kill_event_locked(&mut state);
            result
        };
        if signal_sent {
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/util/sqlkiller/beforeLogKillSignal", &mut ());
            self.log_kill_signal(reason, &event_desc);
        }
    }

    /// Runs `f`, and interrupts the session's statement when `done` closes
    /// before it returns: some executors stop only on the kill signal.
    pub fn interrupt_when<R>(&self, done: Receiver<()>, f: impl FnOnce() -> R) -> R {
        let (stop, stopped) = tidb_goruntime::chan::bounded::<()>(0);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(move || {
                tidb_goruntime::select! {
                    recv(done) -> _ => self.send_kill_signal(KillSignal::QueryInterrupted),
                    recv(stopped) -> _ => {}
                }
            });
            // Dropped on every way out, a panic included, which ends the watch.
            let _stop = stop;
            f()
        })
    }

    /// Gets the current kill signal.
    pub fn get_kill_signal(&self) -> KillSignal {
        KillSignal(self.signal.load(SeqCst))
    }

    /// The error for a kill status (Go `getKillError`); `None` when no kill
    /// is pending.
    fn kill_error(&self, status: u32, desc: &str, with_stack: bool) -> Option<TerrorError> {
        let conn_id = || FormatArg::from(self.conn_id.load(SeqCst));
        let by_args = |proto: &TerrorError, args: &[FormatArg]| {
            if with_stack {
                proto.gen_with_stack_by_args(args)
            } else {
                proto.fast_gen_by_args(args)
            }
        };
        Some(match KillSignal(status) {
            KillSignal::UnspecifiedKillSignal => return None,
            KillSignal::QueryInterrupted => by_args(&exeerrors::ERR_QUERY_INTERRUPTED, &[]),
            KillSignal::MaxExecTimeExceeded => by_args(&exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED, &[]),
            KillSignal::QueryMemoryExceeded => {
                by_args(&exeerrors::ERR_MEMORY_EXCEED_FOR_QUERY, &[conn_id()])
            }
            KillSignal::ServerMemoryExceeded => {
                by_args(&exeerrors::ERR_MEMORY_EXCEED_FOR_INSTANCE, &[conn_id()])
            }
            KillSignal::RunawayQueryExceeded => {
                exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_INTERRUPTED
                    .fast_gen_by_args(&[FormatArg::from("runaway exceed tidb side")])
            }
            KillSignal::KilledByMemArbitrator => by_args(
                &exeerrors::ERR_QUERY_EXEC_STOPPED,
                &[FormatArg::from(desc), conn_id()],
            ),
            _ => return None,
        })
    }

    /// Whether the server closed the connection (Go
    /// `SessionVars.ConnectionStatus == ConnStatusShutdown`).
    #[must_use]
    pub fn is_connection_shutdown(&self) -> bool {
        self.connection_shutdown.load(SeqCst)
    }

    /// Closes the result set to release resources when a killed query is
    /// stuck writing to the client (Go `FinishResultSet`).
    pub fn finish_result_set(&self) {
        let finish = lock_unpoison(&self.finish);
        if let Some(f) = finish.as_ref() {
            f();
        }
    }

    /// Sets the finish function.
    pub fn set_finish_func(&self, f: FinishFn) {
        *lock_unpoison(&self.finish) = Some(f);
    }

    /// Clears the finish function.
    pub fn clear_finish_func(&self) {
        *lock_unpoison(&self.finish) = None;
    }

    /// Go `IsConnectionAlive.Store(&fn)`: installs the connection's
    /// liveness probe (built once per connection) and returns its
    /// registration.
    pub fn set_is_connection_alive(
        &self,
        callback: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> ConnectionAliveRegistration {
        let registration = self
            .next_alive_registration
            .fetch_add(1, SeqCst)
            .wrapping_add(1);
        *lock_unpoison(&self.is_connection_alive) = Some(AliveProbe { registration, callback });
        self.has_alive_probe.store(true, SeqCst);
        ConnectionAliveRegistration(registration)
    }

    /// Removes the probe only when `registration` still owns the slot.
    pub fn clear_is_connection_alive(&self, registration: ConnectionAliveRegistration) -> bool {
        // Go `IsConnectionAlive.CompareAndSwap(fn, nil)`.
        let mut probe = lock_unpoison(&self.is_connection_alive);
        if probe.as_ref().map(|probe| probe.registration) != Some(registration.0) {
            return false;
        }
        *probe = None;
        self.has_alive_probe.store(false, SeqCst);
        true
    }

    fn alive_probe(&self) -> Option<AliveFn> {
        // The flag is set and cleared under the slot's lock.
        if !self.has_alive_probe.load(SeqCst) {
            return None;
        }
        lock_unpoison(&self.is_connection_alive)
            .as_ref()
            .map(|probe| Arc::clone(&probe.callback))
    }

    /// Handles the kill signal, returning the pending kill error (Go
    /// `HandleSignal`). Also polls connection liveness at most once per
    /// second (1ms under `intest`), like the source.
    pub fn handle_signal(&self) -> Option<TerrorError> {
        #[cfg(feature = "failpoints")]
        self.inject_random_panic();

        // The probe is fetched (a lock and a count) only when a check is
        // due, once a second, not at every call: the flag says whether one
        // is installed.
        if self.has_alive_probe.load(SeqCst) {
            let check_dur = if intest::in_test() {
                Duration::from_millis(1)
            } else {
                Duration::from_secs(1)
            };
            // The runtime's clock (a counter read, not a clock_gettime):
            // every memory consume reaches this check.
            let now = tidb_goruntime::proc::nanotime().saturating_sub(check_time_base()) + 1;
            let last = self.last_check_time.load(SeqCst);
            let should_check = if last == 0 {
                self.last_check_time.store(now, SeqCst);
                false
            } else if now.saturating_sub(last) > check_dur.as_nanos() as u64 {
                self.last_check_time.store(now, SeqCst);
                true
            } else {
                false
            };
            if should_check && self.alive_probe().is_some_and(|fn_alive| !fn_alive()) {
                self.send_kill_signal(KillSignal::QueryInterrupted);
            }
        }

        let status = self.signal.load(SeqCst);
        let (status, desc) = if status == KillSignal::KilledByMemArbitrator.raw() {
            let state = lock_unpoison(&self.kill_event.state);
            (self.signal.load(SeqCst), state.desc.clone())
        } else {
            (status, String::new())
        };
        let err = self.kill_error(status, &desc, true);
        if status == KillSignal::ServerMemoryExceeded.raw() {
            tracing::warn!(
                conn = self.conn_id.load(SeqCst),
                "global memory controller, NeedKill signal is received successfully"
            );
        }
        err
    }

    /// Checks connection liveness immediately (Go `CheckConnectionAlive`).
    pub fn check_connection_alive(&self) {
        if let Some(fn_alive) = self.alive_probe() {
            if !fn_alive() {
                self.send_kill_signal(KillSignal::QueryInterrupted);
            }
        }
    }

    /// Resets the killer (Go `Reset`).
    pub fn reset(&self) {
        let status = {
            let mut state = lock_unpoison(&self.kill_event.state);
            let status = self.signal.swap(0, SeqCst);
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/util/sqlkiller/afterResetKillSignalSwap", &mut ());
            Self::reset_kill_event_locked(&mut state);
            status
        };
        if status != 0 {
            tracing::warn!(conn = self.conn_id.load(SeqCst), "kill finished");
        }
        self.last_check_time.store(0, SeqCst);
    }
}

/// The wire form of `exeerrors.ErrMemoryExceedForQuery` for `conn_id`,
/// rendered by the SAME path Go's `SQLKiller.getKillError` uses -- a killer
/// carrying a pending `QueryMemoryExceeded` signal.
///
/// Going through the killer rather than formatting the message here keeps one
/// source for the text, the errno and the SQL state.
#[must_use]
pub fn memory_exceed_for_query(conn_id: u64) -> tidb_mysql::errors::SqlError {
    let killer = SqlKiller::default();
    killer.conn_id.store(conn_id, SeqCst);
    killer.send_kill_signal(KillSignal::QueryMemoryExceeded);
    killer
        .handle_signal()
        .expect("a pending QueryMemoryExceeded signal always yields its error")
        .to_sql_error()
}

/// One connection's latched `KILL QUERY` request, across its commands: a
/// request that arrives before the command's statement exists stays latched
/// and is replayed onto the statement's freshly reset killer.
#[derive(Clone, Default)]
pub struct QueryCancellation(Arc<QueryCancellationState>);

#[derive(Default)]
struct QueryCancellationState {
    /// The command that owns the killer; held while its owner is checked and
    /// acted on.
    command: Mutex<Command>,
    /// Written under `generation`'s lock and read without it, by every
    /// statement: a request sets it before it signals the killer, so a
    /// statement that resets the killer first and reads it after misses none.
    requested: AtomicBool,
}

#[derive(Default)]
struct Command {
    generation: u64,
    /// Whether a kill cancelled the connection's dispatch scope since the
    /// scope was made.
    dispatch_cancelled: bool,
}

impl QueryCancellationState {
    /// Forgets the kill of the running command, which can be killed again.
    fn reset(&self, command: &mut Command, killer: &SqlKiller, renew_dispatch: impl FnOnce()) {
        self.requested.store(false, SeqCst);
        if std::mem::take(&mut command.dispatch_cancelled) {
            renew_dispatch();
        }
        killer.reset();
    }
}

impl QueryCancellation {
    /// Go `ResetContextOfStmt`'s `SQLKiller.Reset()`: a statement that does
    /// not start a command of its own forgets the kill that ended the
    /// statement before it. The command's handle can still kill it.
    pub fn reset(&self, killer: &SqlKiller, renew_dispatch: impl FnOnce()) {
        self.0.reset(&mut lock_unpoison(&self.0.command), killer, renew_dispatch);
    }

    /// Starts the cancellation lifetime of one wire command over the
    /// session's `killer`. `renew_dispatch` runs when a kill cancelled the
    /// connection's dispatch scope: Go's `dispatch` makes one per command,
    /// here the commands share it until one is killed.
    #[must_use]
    pub fn begin(&self, killer: Arc<SqlKiller>, renew_dispatch: impl FnOnce()) -> StatementCancellation {
        let generation = {
            let mut command = lock_unpoison(&self.0.command);
            command.generation = command.generation.wrapping_add(1);
            self.0.requested.store(false, SeqCst);
            if std::mem::take(&mut command.dispatch_cancelled) {
                renew_dispatch();
            }
            command.generation
        };
        StatementCancellation {
            killer,
            state: Arc::clone(&self.0),
            generation,
        }
    }

    /// Whether the current command's cancellation was requested.
    #[must_use]
    pub fn requested(&self) -> bool {
        self.0.requested.load(SeqCst)
    }
}

/// One command's handle for `KILL QUERY` and connection shutdown.
///
/// The handle is installed before parsing starts. If cancellation arrives
/// before `ResetContextOfStmt` creates the statement, the request stays
/// latched and is replayed onto the freshly reset statement killer.
pub struct StatementCancellation {
    killer: Arc<SqlKiller>,
    state: Arc<QueryCancellationState>,
    generation: u64,
}

impl StatementCancellation {
    /// Resets the current internal task at Track/UnTrack boundaries. A stale
    /// handle cannot clear the cancellation of a reused session's next task.
    pub fn reset(&self) {
        self.reset_command(|| {});
    }

    /// [`Self::reset`] for a command whose kill cancels a dispatch scope:
    /// `renew_dispatch` replaces a cancelled one, as in
    /// [`QueryCancellation::begin`].
    pub fn reset_command(&self, renew_dispatch: impl FnOnce()) {
        let mut command = lock_unpoison(&self.state.command);
        if command.generation == self.generation {
            self.state.reset(&mut command, &self.killer, renew_dispatch);
        }
    }

    /// Go `conn.setStatus(connStatusShutdown)`: marks the command's
    /// connection closed by the server. It stays closed.
    pub fn set_connection_shutdown(&self) {
        self.killer.connection_shutdown.store(true, SeqCst);
    }

    /// Interrupts the command that owns this handle.
    pub fn cancel(&self) {
        self.cancel_with(KillSignal::QueryInterrupted);
    }

    /// Interrupts the command with the watchdog's own signal (Go server
    /// `killQuery`: `MaxExecTimeExceeded` for `max_execution_time`,
    /// `RunawayQueryExceeded` for a runaway rule).
    pub fn cancel_with(&self, signal: KillSignal) {
        let command = lock_unpoison(&self.state.command);
        if command.generation != self.generation {
            return;
        }
        self.state.requested.store(true, SeqCst);
        drop(command);
        self.killer.send_kill_signal(signal);
    }

    /// Go server `killQuery`: [`Self::cancel_with`], then `cancel_dispatch`
    /// (`conn.cancelDispatch`) ends the requests the command waits for. The
    /// signal goes first, so whoever the cancel wakes finds its reason. The
    /// owner stays checked throughout: a late kill never reaches the scope of
    /// the next command.
    pub fn kill_query(&self, signal: KillSignal, cancel_dispatch: impl FnOnce()) {
        let mut command = lock_unpoison(&self.state.command);
        if command.generation != self.generation {
            return;
        }
        self.state.requested.store(true, SeqCst);
        command.dispatch_cancelled = true;
        self.killer.send_kill_signal(signal);
        cancel_dispatch();
    }
}

impl Drop for StatementCancellation {
    fn drop(&mut self) {
        let command = lock_unpoison(&self.state.command);
        if command.generation == self.generation {
            self.state.requested.store(false, SeqCst);
        }
    }
}

#[cfg(test)]
mod kill_event_channel_tests {
    use super::*;

    #[test]
    fn statements_share_one_kill_event_channel_until_reset() {
        let killer = SqlKiller::default();
        // Go's `GetKillEventChan` hands every caller the same channel; the
        // second statement of a connection allocates nothing new.
        let first = killer.get_kill_event_chan();
        let second = killer.get_kill_event_chan();
        assert!(first.same_channel(&second));
        assert!(matches!(
            first.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Empty)
        ));

        // `close(ch)`: every receiver becomes permanently ready.
        killer.send_kill_signal_with_reason(KillSignal::QueryInterrupted, "killed");
        assert_eq!(
            first.recv_timeout(std::time::Duration::from_secs(1)),
            Err(tidb_goruntime::chan::RecvTimeoutError::Disconnected)
        );
        assert!(matches!(
            second.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        ));
        // A receiver taken after the trigger is ready at once, and reset
        // starts a fresh, untriggered channel for the next statement.
        let late = killer.get_kill_event_chan();
        assert!(late.same_channel(&first));
        assert_eq!(
            late.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        );
        killer.reset();
        let fresh = killer.get_kill_event_chan();
        assert!(!fresh.same_channel(&first));
        assert!(matches!(
            fresh.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Empty)
        ));
    }

    #[test]
    fn late_subscribers_share_a_closed_channel_even_without_an_early_subscriber() {
        let killer = SqlKiller::default();
        killer.send_kill_signal(KillSignal::QueryInterrupted);
        let first = killer.get_kill_event_chan();
        let second = killer.get_kill_event_chan();
        assert!(first.same_channel(&second));
        assert_eq!(
            first.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        );
        assert_eq!(
            second.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn stale_liveness_registration_cannot_clear_the_active_probe() {
        let killer = SqlKiller::default();
        let replaced = killer.set_is_connection_alive(Arc::new(|| true));
        let active = killer.set_is_connection_alive(Arc::new(|| false));
        assert!(!killer.clear_is_connection_alive(replaced));
        killer.check_connection_alive();
        assert_eq!(killer.get_kill_signal(), KillSignal::QueryInterrupted);

        assert!(killer.clear_is_connection_alive(active));
        killer.reset();
        killer.check_connection_alive();
        assert_eq!(killer.get_kill_signal(), KillSignal::UnspecifiedKillSignal);
    }

    #[test]
    fn logging_uses_the_same_error_text_without_a_stack() {
        let killer = SqlKiller::default();
        killer.conn_id.store(123, SeqCst);
        for reason in 1..=6 {
            let logged = killer.kill_error(reason, "quota", false).unwrap();
            let returned = killer.kill_error(reason, "quota", true).unwrap();
            assert_eq!(logged.to_string(), returned.to_string());
            assert!(logged.stack().is_none());
            assert_eq!(
                returned.stack().is_some(),
                KillSignal(reason) != KillSignal::RunawayQueryExceeded
            );
        }
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use super::*;
    use tidb_goruntime::chan as mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn concurrent_reset_keeps_signal_and_event_state_consistent() {
        let killer = Arc::new(SqlKiller::default());
        let before_log_killer = Arc::clone(&killer);
        tidb_failpoint::enable_call("github.com/pingcap/tidb/pkg/util/sqlkiller/beforeLogKillSignal", move |_| {
            before_log_killer.reset();
        })
        .unwrap();

        killer.send_kill_signal(KillSignal::QueryInterrupted);
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/util/sqlkiller/beforeLogKillSignal");

        assert_eq!(killer.get_kill_signal(), KillSignal::UnspecifiedKillSignal);
        assert!(killer.handle_signal().is_none());
        let state = lock_unpoison(&killer.kill_event.state);
        assert!(!state.triggered);
        assert!(state.desc.is_empty());
        drop(state);
        let receiver = killer.get_kill_event_chan();
        assert!(matches!(
            receiver.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Empty)
        ));

        let killer = Arc::new(SqlKiller::default());
        let reason = "memory usage exceeds the instance limit";
        let after_reset_killer = Arc::clone(&killer);
        let (sent_tx, sent_rx) = mpsc::unbounded();
        let stale_receiver = killer.get_kill_event_chan();
        tidb_failpoint::enable_call("github.com/pingcap/tidb/pkg/util/sqlkiller/afterResetKillSignalSwap", move |_| {
            assert!(after_reset_killer.kill_event.state.try_lock().is_err());
            let sender_killer = Arc::clone(&after_reset_killer);
            let sent_tx = sent_tx.clone();
            thread::spawn(move || {
                sender_killer
                    .send_kill_signal_with_reason(KillSignal::KilledByMemArbitrator, reason);
                sent_tx.send(()).unwrap();
            });
        })
        .unwrap();

        killer.reset();
        assert!(matches!(
            stale_receiver.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        ));
        sent_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/util/sqlkiller/afterResetKillSignalSwap");

        assert_eq!(killer.get_kill_signal(), KillSignal::KilledByMemArbitrator);
        let error = killer.handle_signal().unwrap();
        assert!(error.to_string().contains(reason));
        assert!(error.stack().is_some());
        let state = lock_unpoison(&killer.kill_event.state);
        assert!(state.triggered);
        assert_eq!(state.desc, reason);
        drop(state);
        let receiver = killer.get_kill_event_chan();
        assert_eq!(
            receiver.try_recv(),
            Err(tidb_goruntime::chan::TryRecvError::Disconnected)
        );
    }
}
