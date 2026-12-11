//! The committed cluster this node's statements are tested against: the
//! stored rows, the timestamp source, the snapshots a statement binds, and
//! the optimistic 2PC a COMMIT publishes through.
//!
//! Stands in for the tiers under
//! [`ClusterTransactions`](crate::domain::cluster_session_node::ClusterTransactions) --
//! PD's timestamp oracle and TiKV's write-conflict rule in miniature -- so a
//! test can assert what Go's `pkg/session/session.go` transaction lifecycle
//! guarantees without a cluster. Every counter here exists because some
//! failure is only visible as a count: a leaked read handle, a second
//! publication, a snapshot taken twice.

use super::super::transactions::{PendingClusterSnapshot, PendingClusterTransaction};
use super::super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tidb_store_driver_txn::session_commit_protocol::{CommitHook, SessionTransactionOptions};

/// client-go's `onCommitted(err)` for the mock's two-phase publication:
/// the commit hook gets the `TxnInfo`, success or failure. The value is Go
/// `CommitTS()`; the error is Go `ToSQLError` of the commit's error.
fn on_committed(
    hook: Option<&CommitHook>,
    start_ts: u64,
    result: Result<u64, Box<dyn std::error::Error + Send + Sync>>,
) -> Result<u64, SqlQueryError> {
    if let Some(hook) = hook {
        let info = tikv_client::transaction::TxnInfo {
            txn_scope: "global".to_owned(),
            start_ts,
            commit_ts: *result.as_ref().unwrap_or(&0),
            txn_commit_mode: "2pc".to_owned(),
            err_msg: result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default(),
            ..Default::default()
        };
        (hook.0)(
            info.marshal(),
            result.as_ref().err().map(ToString::to_string),
        );
    }
    result.map_err(commit_error)
}

/// The session's conversion of a commit's client-go error: `tikvTxn.Commit`'s
/// `extractKeyErr`, then `ToSQLError`.
fn commit_error(error: Box<dyn std::error::Error + Send + Sync>) -> SqlQueryError {
    let error = tidb_store_driver_txn::txn_error::extract_key_err(error);
    sql_error(tidb_store_driver_txn::cluster_table_storage::commit_sql_error(&*error))
}
use tidb_kv::cluster_storage::SnapshotPairs;
use tidb_kv::storage::StorageError;
use tidb_kv::Key;

/// The committed cluster: what a statement's snapshot reads and what a
/// COMMIT publishes into. Nothing a statement stages may appear here
/// before its transaction commits, which is what most of these tests
/// assert.
#[derive(Debug, Default)]
pub(super) struct MockCluster {
    pub(super) advisory_locks: tidb_sessionctx::advisory_lock_state::LocalAdvisoryLockService,
    pub(super) committed: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    /// The committed rows as each publication left them, by commit
    /// timestamp, after the rows before the first one at timestamp 0: what
    /// the node's coprocessor reads a request's snapshot from.
    pub(super) history: Mutex<Vec<(u64, BTreeMap<Vec<u8>, Vec<u8>>)>>,
    /// Resource groups observed at snapshot/transaction request boundaries.
    pub(super) resource_groups: Mutex<Vec<String>>,
    pub(super) read_options: Mutex<Vec<tidb_kv::SnapshotReadOptions>>,
    /// The timestamp of the last commit that touched each key, which is
    /// what a prewrite at `start_ts` is checked against -- TiKV's own
    /// write-conflict rule in miniature.
    pub(super) versions: Mutex<BTreeMap<Vec<u8>, u64>>,
    /// Stands in for PD: every transaction and every commit takes one.
    pub(super) clock: AtomicU64,
    /// Autocommit read transactions opened, so "one statement, one
    /// snapshot" stays countable.
    pub(super) opened: AtomicUsize,
    /// Ordinary autocommit snapshot futures started after planning. A future
    /// spends a timestamp immediately but becomes an open snapshot only when a
    /// statement read waits for it.
    pub(super) prepared: AtomicUsize,
    /// Autocommit read transactions opened at `u64::MAX` -- the ones that
    /// spent no timestamp. Counted apart from `opened` so a pin can say
    /// which branch a statement took, not merely that it read once.
    pub(super) opened_at_max_ts: AtomicUsize,
    /// Explicit transactions opened by `BEGIN`.
    pub(super) begun: AtomicUsize,
    /// Explicit transactions opened specifically in pessimistic mode.
    pub(super) pessimistic_begun: AtomicUsize,
    /// Session wait settings observed at the lock boundary.
    /// The `lockWaitTime` of every `LockCtx` a lock was asked with.
    pub(super) lock_waits: Mutex<Vec<i64>>,
    /// One-shot failure for the next explicit transaction open. DDL subscriber
    /// tests use it after catalog publication to model a restricted-session
    /// statistics failure.
    pub(super) fail_next_begin: AtomicBool,
    /// Makes this many pessimistic lock attempts report a newer read timestamp.
    pub(super) retry_pessimistic_locks: AtomicUsize,
    /// One-shot statement-scoped failure for the next pessimistic lock
    /// attempt: the 3572 NOWAIT refusal or the 1205 timeout TiKV answers
    /// when another transaction holds the key.
    /// client-go's error the next statement lock fails with (Go
    /// `tikvTxn.LockKeys` applies `extractKeyErr` to it).
    pub(super) fail_next_lock: Mutex<Option<tikv_client::Error>>,
    /// The outcome of a lock the running statement took during execution
    /// (`SelectLockExec`'s `doLockKeys`) and failed on, for the statement
    /// owner to take back.
    pub(super) statement_lock_failure:
        Mutex<Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure>>,
    /// Read handles still bound. A statement that leaks one leaves this
    /// above zero, which is the lock-left-behind failure in miniature.
    pub(super) live: AtomicUsize,
    /// Publications that actually carried mutations.
    pub(super) publications: AtomicUsize,
    pub(super) fail_commit: AtomicBool,
    /// One-shot: the next publication loses its commit response, an
    /// undetermined verdict.
    pub(super) fail_next_commit_undetermined: AtomicBool,
    /// One-shot failure carried by the next ordinary snapshot future. Merely
    /// preparing and dropping it is harmless; waiting for a read reports it.
    pub(super) fail_next_prepared_snapshot: AtomicBool,
    /// One-shot explicit `tikv:9005` at the SQL commit boundary. Unlike a
    /// write conflict, Go reports this error without replaying the statement.
    pub(super) fail_next_region_commit: AtomicBool,
    /// One-shot untyped region diagnostic returned by the transaction
    /// coordinator. Go preserves its detail as an ordinary error rather than
    /// manufacturing the explicit client-go 9005 sentinel.
    pub(super) fail_next_generic_region_commit: AtomicBool,
    /// One-shot: the NEXT autocommit read snapshot opened is followed
    /// immediately by another session's commit of the row that already exists.
    ///
    /// That is the window the lost-update bug lived in, and the only way to
    /// express it: the racing commit has to land strictly after the reading
    /// statement took its timestamp and strictly before that statement
    /// publishes. Nothing a test can do from SQL alone lands inside a single
    /// statement.
    pub(super) race_next_read: AtomicBool,
    /// Not one-shot: EVERY autocommit read snapshot is followed by another
    /// session's commit, so no replay can ever win.
    ///
    /// This is the only way to reach the exhaustion contract. An autocommit
    /// statement now retries a write conflict, so a one-shot race proves the
    /// retry and this proves its BOUND -- that the budget runs out and the
    /// client is told, rather than the node spinning forever against a key it
    /// will never get.
    pub(super) race_every_read: AtomicBool,
}

impl MockCluster {
    /// The one-shot region failures a commit is told to report, whichever
    /// transaction commits.
    fn injected_commit_failure(&self) -> Option<SqlQueryError> {
        let error: tikv_client::Error =
            if self.fail_next_region_commit.swap(false, Ordering::AcqRel) {
                // client-go's backoffer returns `BoRegionMiss`'s sentinel.
                tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable)
            } else if self
                .fail_next_generic_region_commit
                .swap(false, Ordering::AcqRel)
            {
                tikv_client::Error::StringError(
                    "TiKV returned terminal region error: FlashbackInProgress region=42".to_owned(),
                )
            } else {
                return None;
            };
        Some(commit_error(Box::new(error)))
    }

    pub(super) fn rows(&self) -> usize {
        self.committed.lock().expect("committed").len()
    }

    pub(super) fn timestamp(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::AcqRel) + 1
    }

    pub(super) fn record_resource_group(&self, resource_group: &str) {
        self.resource_groups
            .lock()
            .expect("resource groups")
            .push(resource_group.to_owned());
    }

    /// Commits, as some other session, a new value for whatever single row the
    /// store already holds, at a timestamp of its own.
    ///
    /// The bytes are the row's OWN, re-committed unchanged: what makes this a
    /// race is the new `commit_ts` on the key, not a new value. It has to stay
    /// a decodable row because a statement that retries the conflict READS it
    /// on its next attempt -- an undecodable value would end the replay with a
    /// decode error and hide whether the retry worked.
    pub(super) fn commit_from_another_session(self: &Arc<Self>) {
        let Some((key, value)) = self
            .committed
            .lock()
            .expect("committed")
            .iter()
            .next()
            .map(|(key, value)| (key.clone(), value.clone()))
        else {
            return;
        };
        let start_ts = self.timestamp();
        self.publish(vec![(Key::from(key), Some(value))], start_ts)
            .expect("the racing session's own commit must land");
    }

    pub(super) fn snapshot(&self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        self.committed.lock().expect("committed").clone()
    }

    /// The rows a read at `start_ts` sees: the last publication at or before
    /// it, or the current rows (and whatever a test wrote into them directly)
    /// at or after the last one.
    pub(super) fn rows_at(&self, start_ts: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let history = self.history.lock().expect("history");
        match history
            .iter()
            .rposition(|(commit_ts, _)| *commit_ts <= start_ts)
        {
            Some(at) if at + 1 < history.len() => history[at].1.clone(),
            _ => self.snapshot(),
        }
    }

    /// Publishes `staged` at a new commit timestamp, refusing any key
    /// another transaction committed after `start_ts`.
    ///
    /// A refusal is the error Go's `tikvTxn.Commit` returns (its
    /// `extractKeyErr` applied), which the production conversion turns into
    /// what the client is told; success is Go `CommitTS()`.
    pub(super) fn publish(
        self: &Arc<Self>,
        staged: Vec<(Key, Option<Vec<u8>>)>,
        start_ts: u64,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        if self.fail_commit.load(Ordering::Acquire) {
            return Err(Box::new(tikv_client::Error::StringError(
                "the mock cluster refused this publication".to_owned(),
            )));
        }
        if self
            .fail_next_commit_undetermined
            .swap(false, Ordering::AcqRel)
        {
            return Err(Box::new(tikv_client::Error::UndeterminedError(Box::new(
                tikv_client::Error::StringError("commit response lost".to_owned()),
            ))));
        }
        let mut versions = self.versions.lock().expect("versions");
        for (key, _) in &staged {
            if let Some(last) = versions
                .get(key.as_bytes())
                .filter(|last| **last > start_ts)
            {
                // TiKV's conflict fields, rendered as Go's
                // `newWriteConflictError` renders them; the first staged key
                // stands in for the primary.
                return Err(Box::new(
                    tidb_store_driver_txn::txn_error::TransactionError::write_conflict(
                        tidb_kv::driver::transaction_error::WriteConflict {
                            start_ts,
                            conflict_ts: 0,
                            conflict_commit_ts: *last,
                            key: key.as_bytes().to_vec(),
                            primary: staged[0].0.as_bytes().to_vec(),
                            reason: "Optimistic".to_owned(),
                        },
                        tidb_kv::driver::transaction_error::Redaction::Disabled,
                    ),
                ));
            }
        }
        let commit_ts = self.timestamp();
        let mut committed = self.committed.lock().expect("committed");
        let mut history = self.history.lock().expect("history");
        if history.is_empty() {
            history.push((0, committed.clone()));
        }
        for (key, value) in staged {
            versions.insert(key.as_bytes().to_vec(), commit_ts);
            match value {
                Some(value) => committed.insert(key.into_bytes(), value),
                None => committed.remove(key.as_bytes()),
            };
        }
        history.push((commit_ts, committed.clone()));
        drop(history);
        drop(committed);
        drop(versions);
        self.publications.fetch_add(1, Ordering::AcqRel);
        Ok(commit_ts)
    }
}

#[derive(Debug)]
pub(super) struct MockSnapshot {
    pub(super) data: BTreeMap<Vec<u8>, Vec<u8>>,
    pub(super) cluster: Arc<MockCluster>,
    /// The timestamp this read is served at, so a test can assert that the
    /// statement's publication carries the SAME one. The mock's stored bytes
    /// are a clone of the committed map and so cannot themselves express MVCC,
    /// but `versions` plus this number reproduce TiKV's conflict rule exactly,
    /// which is the half the lost-update bug lived in.
    pub(super) start_ts: u64,
}

impl Drop for MockSnapshot {
    fn drop(&mut self) {
        self.cluster.live.fetch_sub(1, Ordering::AcqRel);
    }
}

impl ClusterSnapshot for MockSnapshot {
    fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
        self.cluster.read_options.lock().unwrap().push(options);
    }

    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.data.get(key.as_bytes()).cloned())
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        Ok(self
            .data
            .range(start.as_bytes().to_vec()..end.as_bytes().to_vec())
            .take(limit.unwrap_or(usize::MAX))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }

    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// `SelectLockExec`'s lock inside execution: the same outcomes as the
    /// transaction's lock entry point, kept for the statement owner as the
    /// real snapshot keeps them.
    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        _keys: &[Key],
    ) -> Result<(), StorageError> {
        use tidb_store_driver_txn::cluster_table_storage::StatementLockFailure;
        self.cluster
            .lock_waits
            .lock()
            .unwrap()
            .push(lock_ctx.lock_wait_time());
        let failure = if let Some(failure) = self.cluster.fail_next_lock.lock().unwrap().take() {
            StatementLockFailure::Statement(
                tidb_store_driver_error::pessimistic_lock_error::lock_error_to_sql_error(
                    &*tidb_store_driver_txn::txn_error::extract_key_err(Box::new(failure)),
                ),
            )
        } else if self
            .cluster
            .retry_pessimistic_locks
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            StatementLockFailure::Retry {
                lock_error:
                    tidb_store_driver_error::pessimistic_lock_error::lock_error_to_sql_error(
                        &tidb_kv::ERR_WRITE_CONFLICT.fast_gen_by_args(&[
                            0u64.into(),
                            0u64.into(),
                            1u64.into(),
                            "<unknown>".into(),
                            "".into(),
                            " primary=<unknown>".into(),
                            "".into(),
                            "LockedWithConflict".into(),
                        ]),
                    ),
            }
        } else {
            return Ok(());
        };
        *self.cluster.statement_lock_failure.lock().unwrap() = Some(failure);
        Err(StorageError::Backend("the lock failed".to_owned()))
    }
}

/// The transaction tier the session holds: an `Arc` so the test keeps its
/// own view of the committed store while the session writes through it.
#[derive(Debug)]
pub(super) struct MockTransactions(pub(super) Arc<MockCluster>);

struct MockPendingSnapshot {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    cluster: Arc<MockCluster>,
    start_ts: u64,
    failure: Option<String>,
}

/// The mock's autocommit write transaction between statement start and its
/// first use, carrying the mode the node decided for the attempt.
struct MockPendingTransaction {
    start_ts: u64,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    cluster: Arc<MockCluster>,
    pessimistic: bool,
    commit_hook: Option<CommitHook>,
}

impl PendingClusterTransaction for MockPendingTransaction {
    /// The autocommit statement's implicit transaction turns valid: that is
    /// the statement opening its read, which `opened` counts.
    fn wait(self: Box<Self>) -> Result<Box<dyn OpenClusterTransaction>, String> {
        self.cluster.opened.fetch_add(1, Ordering::AcqRel);
        Ok(Box::new(MockSessionTransaction {
            start_ts: self.start_ts,
            opened_at: std::time::Instant::now(),
            data: self.data,
            cluster: self.cluster,
            max_ts: false,
            pessimistic: self.pessimistic,
            commit_hook: self.commit_hook,
        }))
    }
}

impl PendingClusterSnapshot for MockPendingSnapshot {
    fn wait(self: Box<Self>) -> Result<Box<dyn ClusterSnapshot>, String> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        self.cluster.opened.fetch_add(1, Ordering::AcqRel);
        self.cluster.live.fetch_add(1, Ordering::AcqRel);
        Ok(Box::new(MockSnapshot {
            data: self.data,
            cluster: Arc::clone(&self.cluster),
            start_ts: self.start_ts,
        }))
    }
}

impl MockTransactions {
    /// The mock's publication of a restricted write plan at `read_ts`.
    fn publish(
        &self,
        buffer: &MutationBuffer,
        read_ts: Option<u64>,
        resource_group: &str,
        commit_hook: Option<&CommitHook>,
    ) -> Result<u64, SqlQueryError> {
        self.0.record_resource_group(resource_group);
        let staged = buffer.snapshot();
        if staged.is_empty() {
            return Ok(0);
        }
        if let Some(error) = self.0.injected_commit_failure() {
            return Err(error);
        }
        // Autocommit publishes at the timestamp the statement READ at, which is
        // what puts a commit that landed in between inside TiKV's conflict
        // check. A statement that read nothing has none and takes a fresh one.
        let start_ts = match read_ts {
            Some(u64::MAX) => {
                buffer.reset();
                return Err(SqlQueryError::unknown(
                    "refusing to publish at the max-ts read marker".to_owned(),
                ));
            }
            Some(read_ts) => read_ts,
            None => self.0.timestamp(),
        };
        let commit_ts = on_committed(commit_hook, start_ts, self.0.publish(staged, start_ts))?;
        buffer.reset();
        Ok(commit_ts)
    }
}

impl ClusterTransactions for MockTransactions {
    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        panic!("unexpected mock Store call")
    }
    /// A current read is at a fresh timestamp.
    fn fresh_timestamp(&self) -> Result<u64, String> {
        Ok(self.0.timestamp())
    }
    fn prepare_snapshot(
        &self,
        resource_group: &str,
        _low_resolution: bool,
    ) -> Result<Box<dyn PendingClusterSnapshot>, String> {
        self.0.record_resource_group(resource_group);
        self.0.prepared.fetch_add(1, Ordering::AcqRel);
        if self
            .0
            .fail_next_prepared_snapshot
            .swap(false, Ordering::AcqRel)
        {
            return Ok(Box::new(MockPendingSnapshot {
                data: BTreeMap::new(),
                cluster: Arc::clone(&self.0),
                start_ts: 0,
                failure: Some("mock prepared snapshot failed".to_owned()),
            }));
        }
        // Go's oracle future is requested after planning. Capture both the
        // timestamp and its MVCC image at that point; `wait` only exposes it.
        let data = self.0.snapshot();
        let start_ts = self.0.timestamp();
        if self.0.race_every_read.load(Ordering::Acquire)
            || self.0.race_next_read.swap(false, Ordering::AcqRel)
        {
            self.0.commit_from_another_session();
        }
        Ok(Box::new(MockPendingSnapshot {
            data,
            cluster: Arc::clone(&self.0),
            start_ts,
            failure: None,
        }))
    }

    fn open_snapshot(&self, resource_group: &str) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.0.record_resource_group(resource_group);
        self.0.opened.fetch_add(1, Ordering::AcqRel);
        self.0.live.fetch_add(1, Ordering::AcqRel);
        // The order is the whole point: this statement's rows and its
        // timestamp are taken FIRST, and only then does the racing session
        // commit -- so the race lands inside the statement.
        let data = self.0.snapshot();
        let start_ts = self.0.timestamp();
        if self.0.race_every_read.load(Ordering::Acquire)
            || self.0.race_next_read.swap(false, Ordering::AcqRel)
        {
            self.0.commit_from_another_session();
        }
        Ok(Box::new(MockSnapshot {
            data,
            cluster: Arc::clone(&self.0),
            start_ts,
        }))
    }

    fn open_max_ts_snapshot(
        &self,
        resource_group: &str,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.0.record_resource_group(resource_group);
        self.0.opened_at_max_ts.fetch_add(1, Ordering::AcqRel);
        self.0.live.fetch_add(1, Ordering::AcqRel);
        // No `timestamp()` call: that absence IS what this branch buys, and
        // the clock the tests read is what proves it.
        Ok(Box::new(MockSnapshot {
            data: self.0.snapshot(),
            cluster: Arc::clone(&self.0),
            // The shortcut's marker, not a timestamp. A statement that took it
            // and then tried to write must fail closed, exactly as
            // `RealOptimisticTransactionOpener::begin_at` makes it.
            start_ts: u64::MAX,
        }))
    }

    fn prepare_autocommit_txn(
        &self,
        resource_group: &str,
        pessimistic: bool,
        _fair_locking: bool,
        _low_resolution: bool,
        _pipelined: Option<tikv_client::PipelinedTxnOptions>,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn PendingClusterTransaction>, String> {
        self.0.record_resource_group(resource_group);
        // The mock's timestamp is taken now, as the real opener dispatches
        // its PD request now; the transaction opens when first needed. Its
        // rows are the image at that timestamp, and a race lands after it.
        self.0.prepared.fetch_add(1, Ordering::AcqRel);
        let data = self.0.snapshot();
        let start_ts = self.0.timestamp();
        if self.0.race_every_read.load(Ordering::Acquire)
            || self.0.race_next_read.swap(false, Ordering::AcqRel)
        {
            self.0.commit_from_another_session();
        }
        Ok(Box::new(MockPendingTransaction {
            start_ts,
            data,
            cluster: Arc::clone(&self.0),
            pessimistic,
            commit_hook: options.commit_hook,
        }))
    }

    fn commit_optimistic_mutations(
        &self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        read_ts: u64,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<(), SqlQueryError> {
        let buffer =
            tidb_store_driver_txn::cluster_table_storage::mutation_buffer_from_mutations(mutations)
                .map_err(|error| SqlQueryError::unknown(error.to_string()))?;
        self.publish(
            &buffer,
            Some(read_ts),
            resource_group,
            options.commit_hook.as_ref(),
        )
        .map(|_| ())
    }

    fn begin(
        &self,
        pessimistic: bool,
        _fair_locking: bool,
        resource_group: &str,
        options: SessionTransactionOptions,
    ) -> Result<Box<dyn OpenClusterTransaction>, String> {
        self.0.record_resource_group(resource_group);
        self.0.begun.fetch_add(1, Ordering::AcqRel);
        if self.0.fail_next_begin.swap(false, Ordering::AcqRel) {
            return Err("mock transaction begin failed".to_owned());
        }
        if pessimistic {
            self.0.pessimistic_begun.fetch_add(1, Ordering::AcqRel);
        }
        Ok(Box::new(MockSessionTransaction {
            start_ts: self.0.timestamp(),
            opened_at: std::time::Instant::now(),
            data: self.0.snapshot(),
            cluster: Arc::clone(&self.0),
            max_ts: false,
            pessimistic,
            commit_hook: options.commit_hook,
        }))
    }
}

/// One `BEGIN` ... `COMMIT` over the mock cluster: the rows it saw at
/// `start_ts`, served to every statement, and a publication checked against
/// that same `start_ts`.
#[derive(Debug)]
pub(super) struct MockSessionTransaction {
    pub(super) start_ts: u64,
    pub(super) data: BTreeMap<Vec<u8>, Vec<u8>>,
    pub(super) cluster: Arc<MockCluster>,
    pub(super) max_ts: bool,
    pub(super) pessimistic: bool,
    pub(super) opened_at: std::time::Instant,
    pub(super) commit_hook: Option<CommitHook>,
}

impl OpenClusterTransaction for MockSessionTransaction {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn opened_at(&self) -> std::time::Instant {
        self.opened_at
    }

    fn statement_count(&self) -> u64 {
        0
    }

    fn note_statement(&self) {}

    fn set_resource_group_name(&self, name: &str) -> Result<(), String> {
        self.cluster.record_resource_group(name);
        Ok(())
    }

    fn set_statement_assertion_level(
        &self,
        _level: tidb_proto::KvrpcAssertionLevel,
    ) -> Result<(), String> {
        Ok(())
    }

    fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String> {
        if self.max_ts {
            self.cluster.opened_at_max_ts.fetch_add(1, Ordering::AcqRel);
        }
        self.cluster.live.fetch_add(1, Ordering::AcqRel);
        Ok(Box::new(MockSnapshot {
            data: if self.max_ts {
                self.cluster.snapshot()
            } else {
                self.data.clone()
            },
            cluster: Arc::clone(&self.cluster),
            // Every statement of the transaction reads at what BEGIN took,
            // which is also what the eventual publication is checked against.
            start_ts: self.start_ts,
        }))
    }

    fn commit(self: Box<Self>, buffer: &MutationBuffer) -> Result<u64, SqlQueryError> {
        let staged = buffer.snapshot();
        if staged.is_empty() {
            return Ok(0);
        }
        if let Some(error) = self.cluster.injected_commit_failure() {
            buffer.reset();
            return Err(error);
        }
        for key in buffer.presume_not_exists_keys() {
            if self.data.contains_key(&key) {
                let hint = buffer.duplicate_key_hint_for(&key);
                buffer.reset();
                return Err(SqlQueryError::new(
                    1062,
                    *b"23000",
                    format!("Duplicate entry '{}' for key '{}'", hint.value, hint.key),
                ));
            }
        }
        let commit_ts = on_committed(
            self.commit_hook.as_ref(),
            self.start_ts,
            self.cluster.publish(staged, self.start_ts),
        )?;
        buffer.reset();
        Ok(commit_ts)
    }

    fn rollback(self: Box<Self>) -> Result<(), String> {
        Ok(())
    }

    fn is_pessimistic(&self) -> bool {
        self.pessimistic
    }

    fn take_statement_lock_failure(
        &self,
    ) -> Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure> {
        self.cluster.statement_lock_failure.lock().unwrap().take()
    }

    /// The provider's fresh for-update timestamp (`updateForUpdateTS`).
    fn set_for_update_ts(&self, _timestamp: u64) -> Result<(), String> {
        if self.pessimistic {
            Ok(())
        } else {
            Err("only a pessimistic transaction advances its for-update timestamp".to_owned())
        }
    }

    /// The fixture's snapshot takes no locks during execution, so every
    /// statement reads at the timestamp its provider answers (a kept one is
    /// still a fresh one here: the fixture tracks no for-update timestamp)
    /// and its keys are locked by the statement's lock step.
    fn deferred_statement_snapshot(
        &self,
        _locking: bool,
        source: tidb_domain_core::cluster_transactions::ForUpdateTsSource,
    ) -> Result<Box<dyn ClusterSnapshot>, String> {
        if !self.pessimistic {
            return Err("only a pessimistic transaction reads at a statement timestamp".to_owned());
        }
        let read_ts = source()?.unwrap_or_else(|| self.cluster.timestamp());
        self.snapshot_at(read_ts)
    }

    fn snapshot_at(&self, read_ts: u64) -> Result<Box<dyn ClusterSnapshot>, String> {
        self.cluster.live.fetch_add(1, Ordering::AcqRel);
        Ok(Box::new(MockSnapshot {
            data: self.cluster.snapshot(),
            cluster: Arc::clone(&self.cluster),
            start_ts: read_ts,
        }))
    }

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        _keys: Vec<Vec<u8>>,
        _duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Result<LockKeysOutcome, String> {
        self.cluster
            .lock_waits
            .lock()
            .unwrap()
            .push(lock_ctx.lock_wait_time());
        if !self.pessimistic {
            return Err("only a pessimistic transaction locks statement keys".to_owned());
        }
        if let Some(failure) = self.cluster.fail_next_lock.lock().unwrap().take() {
            return Ok(LockKeysOutcome::StatementError(
                tidb_store_driver_error::pessimistic_lock_error::lock_error_to_sql_error(
                    &*tidb_store_driver_txn::txn_error::extract_key_err(Box::new(failure)),
                ),
            ));
        }
        if self
            .cluster
            .retry_pessimistic_locks
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Ok(LockKeysOutcome::RetryStatement {
                lock_error:
                    tidb_store_driver_error::pessimistic_lock_error::lock_error_to_sql_error(
                        &tidb_kv::ERR_WRITE_CONFLICT.fast_gen_by_args(&[
                            0u64.into(),
                            0u64.into(),
                            1u64.into(),
                            "<unknown>".into(),
                            "".into(),
                            " primary=<unknown>".into(),
                            "".into(),
                            "LockedWithConflict".into(),
                        ]),
                    ),
            });
        }
        Ok(LockKeysOutcome::Locked {
            for_update_ts: self.start_ts,
        })
    }
}
