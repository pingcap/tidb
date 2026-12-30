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

use super::super::transactions::{
    PendingClusterSnapshot, TsFuture, TxnFuture,
};
use super::super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tidb_store_driver_txn::session_commit_protocol::{CommitHook, SessionTransactionOptions};

/// client-go's `onCommitted(err)` for the mock's two-phase publication:
/// the commit hook gets the `TxnInfo`, success or failure. The value is Go
/// `CommitTS()`; the error is `tikvTxn.Commit`'s, `extractKeyErr` applied.
fn on_committed(
    hook: Option<&CommitHook>,
    start_ts: u64,
    result: Result<u64, tidb_kv::Error>,
) -> Result<u64, tidb_kv::Error> {
    if let Some(hook) = hook {
        let info = tikv_client::transaction::TxnInfo {
            txn_scope: "global".to_owned(),
            start_ts,
            commit_ts: *result.as_ref().unwrap_or(&0),
            txn_commit_mode: "2pc".to_owned(),
            err_msg: result.as_ref().err().map(ToString::to_string).unwrap_or_default(),
            ..Default::default()
        };
        (hook.0)(info.marshal(), result.as_ref().err().map(ToString::to_string));
    }
    result.map_err(tidb_store_driver_txn::txn_error::extract_key_err)
}

use tidb_kv::cluster_storage::SnapshotPairs;
use tidb_kv::kv_storage::Transaction;
use tidb_kv::storage::StorageError;
use tidb_kv::Key;

/// The committed cluster: what a statement's snapshot reads and what a
/// COMMIT publishes into. Nothing a statement stages may appear here
/// before its transaction commits, which is what most of these tests
/// assert.
#[derive(Debug, Default)]
pub(super) struct MockCluster {
    pub(super) committed: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    /// The committed rows as each publication left them, by commit
    /// timestamp, after the rows before the first one at timestamp 0: what
    /// the node's coprocessor reads a request's snapshot from.
    pub(super) history: Mutex<Vec<(u64, BTreeMap<Vec<u8>, Vec<u8>>)>>,
    /// Resource groups observed at snapshot/transaction request boundaries.
    pub(super) resource_groups: Mutex<Vec<String>>,
    /// The `txn_source` each transaction carried into its commit.
    pub(super) txn_sources: Mutex<Vec<u64>>,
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
    /// Session wait settings observed at the lock boundary.
    /// The `lockWaitTime` of every `LockCtx` a lock was asked with.
    pub(super) lock_waits: Mutex<Vec<i64>>,
    /// Makes this many pessimistic lock attempts report a newer read timestamp.
    pub(super) retry_pessimistic_locks: AtomicUsize,
    /// One-shot statement-scoped failure for the next pessimistic lock
    /// attempt: the 3572 NOWAIT refusal or the 1205 timeout TiKV answers
    /// when another transaction holds the key.
    /// client-go's error the next statement lock fails with (Go
    /// `tikvTxn.LockKeys` applies `extractKeyErr` to it).
    pub(super) fail_next_lock: Mutex<Option<tikv_client::Error>>,
    /// The transactions and snapshots still open ([`Open`]). A statement that
    /// leaks one leaves this above zero, which is the lock-left-behind
    /// failure in miniature.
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
    /// `txn.LockKeys`: the failure the test asked for, or the lock.
    fn lock_keys(&self, lock_ctx: &mut tidb_kv::LockCtx) -> Result<(), tidb_kv::Error> {
        self.lock_waits.lock().unwrap().push(lock_ctx.lock_wait_time());
        if let Some(failure) = self.fail_next_lock.lock().unwrap().take() {
            return Err(tidb_store_driver_txn::txn_error::extract_key_err(Box::new(failure)));
        }
        let conflict = self.retry_pessimistic_locks.try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
            remaining.checked_sub(1)
        });
        if conflict.is_ok() {
            return Err(Box::new(tidb_kv::ERR_WRITE_CONFLICT.fast_gen_by_args(&[
                0u64.into(), 0u64.into(), 1u64.into(), "<unknown>".into(), "".into(), " primary=<unknown>".into(),
                "".into(), "LockedWithConflict".into(),
            ])));
        }
        Ok(())
    }

    /// The one-shot region failures a commit is told to report, whichever
    /// transaction commits.
    fn injected_commit_failure(&self) -> Option<tidb_kv::Error> {
        let error: tikv_client::Error = if self.fail_next_region_commit.swap(false, Ordering::AcqRel) {
            // client-go's backoffer returns `BoRegionMiss`'s sentinel.
            tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable)
        } else if self.fail_next_generic_region_commit.swap(false, Ordering::AcqRel) {
            tikv_client::Error::StringError(
                "TiKV returned terminal region error: FlashbackInProgress region=42".to_owned(),
            )
        } else {
            return None;
        };
        Some(tidb_store_driver_txn::txn_error::extract_key_err(Box::new(error)))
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
        match history.iter().rposition(|(commit_ts, _)| *commit_ts <= start_ts) {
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
                return Err(Box::new(tidb_store_driver_txn::txn_error::TransactionError::write_conflict(
                    tidb_proto::kvrpcpb::WriteConflict {
                        start_ts,
                        conflict_ts: 0,
                        conflict_commit_ts: *last,
                        key: key.as_bytes().to_vec(),
                        primary: staged[0].0.as_bytes().to_vec(),
                        reason: tidb_proto::kvrpcpb::write_conflict::Reason::Optimistic.into(),
                        ..Default::default()
                    },
                    tidb_mysql::errors::RedactionMode::Disabled,
                )));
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

/// One of [`MockCluster::live`]: a transaction with the snapshots it answers,
/// or a snapshot of no transaction.
#[derive(Debug)]
struct Open(Arc<MockCluster>);

impl Open {
    fn new(cluster: &Arc<MockCluster>) -> Arc<Self> {
        cluster.live.fetch_add(1, Ordering::AcqRel);
        Arc::new(Self(Arc::clone(cluster)))
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::AcqRel);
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
    _open: Arc<Open>,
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

    fn lock_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        _keys: &[Key],
    ) -> Result<(), StorageError> {
        self.cluster.lock_keys(lock_ctx).map_err(tidb_store_driver_txn::cluster_table_storage::lock_error)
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

/// The mock's transaction between the request of its timestamp and its
/// activation.
struct MockPendingTransaction {
    start_ts: u64,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    cluster: Arc<MockCluster>,
    pessimistic: bool,
}

impl TxnFuture for MockPendingTransaction {
    /// The transaction turns valid, which `opened` counts.
    fn wait(self: Box<Self>, options: SessionTransactionOptions) -> Result<Box<dyn Transaction>, StorageError> {
        self.cluster.opened.fetch_add(1, Ordering::AcqRel);
        let open = Open::new(&self.cluster);
        Ok(Box::new(MockSessionTransaction {
            start_ts: self.start_ts,
            data: self.data,
            cluster: self.cluster,
            pessimistic: self.pessimistic,
            commit_hook: options.commit_hook,
            memdb: Arc::default(),
            tables: Default::default(),
            snapshot: None,
            open,
        }))
    }
}

impl PendingClusterSnapshot for MockPendingSnapshot {
    fn wait(self: Box<Self>) -> Result<std::sync::Arc<dyn ClusterSnapshot>, String> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        self.cluster.opened.fetch_add(1, Ordering::AcqRel);
        Ok(std::sync::Arc::new(MockSnapshot {
            data: self.data,
            _open: Open::new(&self.cluster),
            cluster: Arc::clone(&self.cluster),
            start_ts: self.start_ts,
        }))
    }
}

/// The oracle of sessions whose transactions are [`MockTransactions`]'s; they
/// open none through the store.
impl tidb_kv::kv_storage::Oracle for MockTransactions {
    fn get_timestamp_async(&self) -> tidb_kv::kv_storage::TimestampFuture {
        let timestamp = self.0.timestamp();
        Box::new(move || Ok(timestamp))
    }

    fn validate_read_ts(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
}

impl tidb_kv::kv_storage::Storage for MockTransactions {
    fn get_oracle(&self) -> &dyn tidb_kv::kv_storage::Oracle {
        self
    }

    fn begin(&self) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, tidb_kv::Error> {
        panic!("unexpected mock Store call")
    }

    /// The cluster keeps one image, so a read at `start_ts` sees it.
    fn get_snapshot(&self, start_ts: u64) -> std::sync::Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot> {
        Arc::new(MockSnapshot {
            data: self.0.snapshot(),
            _open: Open::new(&self.0),
            cluster: Arc::clone(&self.0),
            start_ts,
        })
    }
}

impl ClusterTransactions for MockTransactions {
    fn store(&self) -> &dyn tidb_kv::kv_storage::Storage {
        self
    }

    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        Arc::new(Self(Arc::clone(&self.0)))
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

    fn open_snapshot(&self, resource_group: &str) -> Result<std::sync::Arc<dyn ClusterSnapshot>, String> {
        self.0.record_resource_group(resource_group);
        self.0.opened.fetch_add(1, Ordering::AcqRel);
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
        Ok(std::sync::Arc::new(MockSnapshot {
            data,
            _open: Open::new(&self.0),
            cluster: Arc::clone(&self.0),
            start_ts,
        }))
    }

    fn open_max_ts_snapshot(
        &self,
        resource_group: &str,
    ) -> Result<Arc<dyn ClusterSnapshot>, String> {
        self.0.record_resource_group(resource_group);
        self.0.opened_at_max_ts.fetch_add(1, Ordering::AcqRel);
        // No `timestamp()` call: that absence IS what this branch buys, and
        // the clock the tests read is what proves it.
        Ok(Arc::new(MockSnapshot {
            data: self.0.snapshot(),
            _open: Open::new(&self.0),
            cluster: Arc::clone(&self.0),
            // The shortcut's marker, not a timestamp. A statement that took it
            // and then tried to write must fail closed, exactly as
            // `TikvStorage::begin_with_options` makes it.
            start_ts: u64::MAX,
        }))
    }

    fn prepare_ts_future(
        &self,
        _future: TsFuture,
        resource_group: &str,
        pessimistic: bool,
        _pipelined: Option<tikv_client::PipelinedTxnOptions>,
    ) -> Box<dyn TxnFuture> {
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
        Box::new(MockPendingTransaction {
            start_ts,
            data,
            cluster: Arc::clone(&self.0),
            pessimistic,
        })
    }
}

/// One `BEGIN` ... `COMMIT` over the mock cluster: the rows it saw at
/// `start_ts`, served to every statement, and a publication checked against
/// that same `start_ts`.
pub(super) struct MockSessionTransaction {
    pub(super) start_ts: u64,
    pub(super) data: BTreeMap<Vec<u8>, Vec<u8>>,
    pub(super) cluster: Arc<MockCluster>,
    pub(super) pessimistic: bool,
    pub(super) commit_hook: Option<CommitHook>,
    memdb: Arc<tikv_client::transaction::unionstore::MemDb>,
    /// Go `tikvTxn.idxNameCache`.
    tables: tidb_kv::table_info_cache::TableInfoCache,
    /// Go `tikvTxn`'s snapshot, one for the timestamp the statement reads at.
    snapshot: Option<Arc<MockSnapshot>>,
    open: Arc<Open>,
}

impl Transaction for MockSessionTransaction {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn set_txn_source(&mut self, source: u64) {
        self.cluster.txn_sources.lock().unwrap().push(source);
    }

    fn set_resource_group_name(&mut self, name: &str) {
        self.cluster.record_resource_group(name);
    }

    fn get_mem_buffer(&mut self) -> Option<std::sync::Weak<tikv_client::transaction::unionstore::MemDb>> {
        Some(Arc::downgrade(&self.memdb))
    }

    fn set_table_info_cache(&mut self, tables: tidb_kv::table_info_cache::TableInfoCache) {
        self.tables = tables;
    }

    /// Every statement of the transaction reads at what BEGIN took, which is
    /// also what the eventual publication is checked against, unless its
    /// provider answers a later timestamp.
    fn snapshot_at(&mut self, read_ts: u64) -> Result<Arc<dyn ClusterSnapshot>, tidb_kv::Error> {
        if let Some(snapshot) = self.snapshot.as_ref().filter(|snapshot| snapshot.start_ts == read_ts) {
            return Ok(Arc::clone(snapshot) as _);
        }
        let snapshot = Arc::new(MockSnapshot {
            data: if read_ts == self.start_ts { self.data.clone() } else { self.cluster.rows_at(read_ts) },
            cluster: Arc::clone(&self.cluster),
            start_ts: read_ts,
            _open: Arc::clone(&self.open),
        });
        self.snapshot = Some(Arc::clone(&snapshot));
        Ok(snapshot)
    }

    fn set_snapshot_read_options(&mut self, options: &tidb_kv::SnapshotReadOptions) {
        self.cluster.read_options.lock().unwrap().push(options.clone());
    }

    fn is_pessimistic(&self) -> bool {
        self.pessimistic
    }

    fn lock_keys(&mut self, lock_ctx: &mut tidb_kv::LockCtx, _keys: &[Key]) -> Result<(), tidb_kv::Error> {
        self.cluster.lock_keys(lock_ctx)
    }

    fn commit(self: Box<Self>, _call: &tidb_gocontext::Context) -> Result<u64, tidb_kv::Error> {
        if let Some(error) = self.cluster.injected_commit_failure() {
            return Err(error);
        }
        let buffer = MutationBuffer::new();
        buffer.bind_native(self.start_ts, |_| Some(Arc::downgrade(&self.memdb)));
        for key in buffer.presume_not_exists_keys() {
            if self.data.contains_key(&key) {
                let value = tidb_store_driver_txn::cluster_storage::select_staged_value(&self.memdb, &key);
                let hint = tidb_store_driver_txn::txn_error::extract_key_exists_err(&key, &value, |id| {
                    self.tables.get_table_info(id)
                });
                return Err(Box::new(
                    tidb_kv::ERR_KEY_EXISTS.gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()]),
                ));
            }
        }
        let published = self.cluster.publish(buffer.snapshot(), self.start_ts);
        on_committed(self.commit_hook.as_ref(), self.start_ts, published)
    }
}
