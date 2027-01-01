//! The node these tests run on: Go testkit's mock store and domain with a
//! database `app`, and sessions whose transactions and requests a test counts
//! and disturbs. A second session on the same node is a racing writer, or a
//! peer that must notice a DDL.

use super::super::transactions::{PendingClusterSnapshot, TsFuture, TxnFuture};
use super::super::*;
use crate::domain::configured_user_store::ConfiguredUserStore;
use crate::domain::mock_store::MockStoreDomain;
use crate::domain::resultset_source::ResultSetSource;
use crate::domain::session_api::{ConnectionCancellation, ConnectionClose};
pub(super) use crate::testkit::scramble;
use std::any::Any;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tidb_datatype::Datum;
use tidb_kv::kv_storage::Transaction;
use tidb_kv::storage::StorageError;
use tidb_store_driver_txn::session_commit_protocol::{CommitHook, SessionTransactionOptions};
use tidb_terror::MysqlError;
use tikv_client::proto::kvrpcpb;

pub(super) const ABC_HASH: &str = "*0D3CED9BEC10A777AEC23CCC353A8C08A633045E";
pub(super) const SALT: [u8; 20] = [7; 20];

/// The verdict the MySQL front end turns into "close without a packet":
/// `write_query_error` refuses an undetermined error before writing anything.
pub(super) fn assert_undetermined_closes_without_packet(query_error: &MysqlError) {
    assert!(
        query_error.is_result_undetermined(),
        "an unknown commit verdict must close the connection"
    );
    assert_eq!(
        query_error.message,
        tidb_terror::ERR_RESULT_UNDETERMINED.message()
    );
}

/// The determinate error the front end writes as one protocol-41 ERR packet:
/// its code, `#HY000` and the message.
pub(super) fn assert_query_error_packet(
    query_error: &MysqlError,
    expected_code: u16,
    expected_message: &str,
) {
    assert!(
        !query_error.is_result_undetermined(),
        "a determinate error writes ERR"
    );
    assert_eq!(query_error.code, expected_code);
    assert_eq!(&query_error.state, b"HY000");
    assert!(
        query_error.message.contains(expected_message),
        "packet message {:?} did not contain {expected_message:?}",
        query_error.message
    );
}

/// The session's error for a commit that failed with client-go's `error`:
/// `tikvTxn.Commit`'s `extractKeyErr`, then `ToSQLError`.
pub(super) fn commit_error_of(error: tikv_client::Error) -> MysqlError {
    let error = tidb_store_driver_txn::txn_error::extract_key_err(Box::new(error));
    tidb_store_driver_txn::cluster_table_storage::commit_sql_error(&*error)
}

/// The tables of `app`. `hnd` has no primary key, so its row handles come from
/// Go's `_tidb_rowid`, and a unique index that fails after earlier rows of the
/// statement are staged; the server picks `ai`'s primary key; `acct` has the
/// column types of `mysql.user`.
const TABLES: [&str; 5] = [
    "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)",
    "CREATE TABLE g (id BIGINT PRIMARY KEY, grp BIGINT)",
    "CREATE TABLE hnd (v BIGINT, UNIQUE KEY uv (v))",
    "CREATE TABLE ai (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT)",
    "CREATE TABLE acct (id BIGINT PRIMARY KEY, select_priv ENUM('N','Y'), \
     table_priv SET('Select','Insert','Update','Grant'))",
];

/// What a request asked of the store.
#[derive(Clone, Debug)]
pub(super) struct Sent {
    pub(super) kind: &'static str,
    pub(super) context: kvrpcpb::Context,
}

/// The sessions' transactions over the store, counted, and the failures the
/// store answers them with.
#[derive(Default)]
pub(super) struct Observed {
    /// Transactions and snapshots that became valid at a timestamp.
    pub(super) opened: AtomicUsize,
    /// Timestamp futures requested.
    pub(super) prepared: AtomicUsize,
    /// Snapshots at `u64::MAX`, which take no timestamp.
    pub(super) opened_at_max_ts: AtomicUsize,
    /// Transactions that committed something.
    pub(super) publications: AtomicUsize,
    /// Whether each transaction committed or failed to, kept alive by its
    /// commit hook, and the snapshots.
    open: Mutex<Vec<Weak<AtomicBool>>>,
    snapshots: Mutex<Vec<Weak<dyn ClusterSnapshot>>>,
    /// The requests the sessions sent.
    pub(super) sent: Mutex<Vec<Sent>>,
    /// The `wait_timeout` of each pessimistic lock request.
    pub(super) lock_waits: Mutex<Vec<i64>>,
    /// Another session commits a row right after the next (or every)
    /// transaction took its timestamp.
    pub(super) race_next_read: AtomicBool,
    pub(super) race_every_read: AtomicBool,
    race: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// Every prewrite is refused.
    pub(super) fail_commit: AtomicBool,
    /// Every prewrite meets a newer version of its key.
    pub(super) conflict_commit: AtomicBool,
    /// Every prewrite meets this region error.
    pub(super) region_error: Mutex<Option<tikv_client::proto::errorpb::Error>>,
    /// The next timestamp future fails.
    pub(super) fail_next_prepared_snapshot: AtomicBool,
    /// This many pessimistic locks meet a newer version.
    pub(super) retry_pessimistic_locks: AtomicUsize,
}

impl Observed {
    /// The transactions and snapshots still open.
    pub(super) fn live(&self) -> usize {
        // A committed transaction's own cleanup may outlive it.
        let open = |ended: &Weak<AtomicBool>| ended.upgrade().is_some_and(|ended| !ended.load(Ordering::Acquire));
        let open = self.open.lock().unwrap().iter().filter(|ended| open(ended)).count();
        open + self.snapshots.lock().unwrap().iter().filter(|open| open.strong_count() > 0).count()
    }

    /// A transaction or snapshot took its timestamp.
    fn valid(&self) {
        self.opened.fetch_add(1, Ordering::AcqRel);
        if self.race_every_read.load(Ordering::Acquire) || self.race_next_read.swap(false, Ordering::AcqRel) {
            self.race.get().expect("the node has another session")();
        }
    }

    fn snapshot(&self, snapshot: Arc<dyn ClusterSnapshot>) -> Arc<dyn ClusterSnapshot> {
        self.snapshots.lock().unwrap().push(Arc::downgrade(&snapshot));
        snapshot
    }

    /// Go `mockstore.WithClientHijacker`: records the sessions' requests, and
    /// answers the ones a test wants to fail.
    fn hijack(&self, request: &dyn tikv_client::tikv::Request) -> Option<tikv_client::Result<Box<dyn Any>>> {
        let any = request.as_any();
        let sent = |kind, context: &Option<kvrpcpb::Context>| {
            let context = context.clone().unwrap_or_default();
            if context.request_source.contains("external") {
                self.sent.lock().unwrap().push(Sent { kind, context });
                return true;
            }
            false
        };
        if let Some(request) = any.downcast_ref::<kvrpcpb::GetRequest>() {
            sent("get", &request.context);
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            sent("batch get", &request.context);
        } else if let Some(request) = any.downcast_ref::<tikv_client::proto::coprocessor::Request>() {
            sent("cop", &request.context);
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::PrewriteRequest>() {
            if !sent("prewrite", &request.context) {
                return None;
            }
            if let Some(region_error) = self.region_error.lock().unwrap().clone() {
                let region_error = Some(Box::new(region_error));
                return Some(Ok(Box::new(kvrpcpb::PrewriteResponse { region_error, ..Default::default() })));
            }
            if self.conflict_commit.load(Ordering::Acquire) {
                let conflict = Some(kvrpcpb::WriteConflict {
                    start_ts: request.start_version,
                    key: request.mutations[0].key.clone(),
                    primary: request.primary_lock.clone(),
                    reason: kvrpcpb::write_conflict::Reason::Optimistic as i32,
                    ..Default::default()
                });
                let errors = vec![kvrpcpb::KeyError { conflict, ..Default::default() }];
                return Some(Ok(Box::new(kvrpcpb::PrewriteResponse { errors, ..Default::default() })));
            }
            if self.fail_commit.load(Ordering::Acquire) {
                let errors = vec![kvrpcpb::KeyError {
                    abort: "the store refused this prewrite".to_owned(),
                    ..Default::default()
                }];
                return Some(Ok(Box::new(kvrpcpb::PrewriteResponse { errors, ..Default::default() })));
            }
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::CommitRequest>() {
            sent("commit", &request.context);
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
            if !sent("lock", &request.context) {
                return None;
            }
            self.lock_waits.lock().unwrap().push(request.wait_timeout);
            let left = |left: usize| left.checked_sub(1);
            if self.retry_pessimistic_locks.try_update(Ordering::AcqRel, Ordering::Acquire, left).is_ok() {
                let conflict = Some(kvrpcpb::WriteConflict {
                    start_ts: request.start_version,
                    key: request.mutations[0].key.clone(),
                    primary: request.primary_lock.clone(),
                    reason: kvrpcpb::write_conflict::Reason::PessimisticRetry as i32,
                    ..Default::default()
                });
                let errors = vec![kvrpcpb::KeyError { conflict, ..Default::default() }];
                return Some(Ok(Box::new(kvrpcpb::PessimisticLockResponse { errors, ..Default::default() })));
            }
        }
        None
    }
}

/// The domain's transactions, observed.
pub(super) struct ObservedTransactions {
    pub(super) store: Arc<dyn ClusterTransactions>,
    pub(super) observed: Arc<Observed>,
}

struct ObservedSnapshot {
    future: Box<dyn PendingClusterSnapshot>,
    observed: Arc<Observed>,
    fails: bool,
}

impl PendingClusterSnapshot for ObservedSnapshot {
    fn wait(self: Box<Self>) -> Result<Arc<dyn ClusterSnapshot>, String> {
        if self.fails {
            return Err("the timestamp request failed".to_owned());
        }
        let snapshot = self.future.wait()?;
        self.observed.valid();
        Ok(self.observed.snapshot(snapshot))
    }
}

struct ObservedFuture {
    future: Box<dyn TxnFuture>,
    observed: Arc<Observed>,
}

impl TxnFuture for ObservedFuture {
    fn wait(self: Box<Self>, mut options: SessionTransactionOptions) -> Result<Box<dyn Transaction>, StorageError> {
        // The transaction owns its commit hook until it ends.
        let (hook, observed) = (options.commit_hook.take(), Arc::clone(&self.observed));
        let ended = Arc::new(AtomicBool::new(false));
        self.observed.open.lock().unwrap().push(Arc::downgrade(&ended));
        options.commit_hook = Some(CommitHook(Arc::new(move |info, error| {
            ended.store(true, Ordering::Release);
            if error.is_none() {
                observed.publications.fetch_add(1, Ordering::AcqRel);
            }
            if let Some(hook) = &hook {
                (hook.0)(info, error);
            }
        })));
        let transaction = self.future.wait(options)?;
        self.observed.valid();
        Ok(transaction)
    }
}

impl ClusterTransactions for ObservedTransactions {
    fn store(&self) -> &dyn tidb_kv::kv_storage::Storage {
        self.store.store()
    }

    fn kv_storage(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        self.store.kv_storage()
    }

    fn prepare_snapshot(
        &self,
        resource_group: &str,
        low_resolution: bool,
    ) -> Result<Box<dyn PendingClusterSnapshot>, String> {
        self.observed.prepared.fetch_add(1, Ordering::AcqRel);
        Ok(Box::new(ObservedSnapshot {
            future: self.store.prepare_snapshot(resource_group, low_resolution)?,
            observed: Arc::clone(&self.observed),
            fails: self.observed.fail_next_prepared_snapshot.swap(false, Ordering::AcqRel),
        }))
    }

    fn open_snapshot(&self, resource_group: &str) -> Result<Arc<dyn ClusterSnapshot>, String> {
        let snapshot = self.store.open_snapshot(resource_group)?;
        self.observed.valid();
        Ok(self.observed.snapshot(snapshot))
    }

    fn open_max_ts_snapshot(&self, resource_group: &str) -> Result<Arc<dyn ClusterSnapshot>, String> {
        self.observed.opened_at_max_ts.fetch_add(1, Ordering::AcqRel);
        Ok(self.observed.snapshot(self.store.open_max_ts_snapshot(resource_group)?))
    }

    fn prepare_ts_future(
        &self,
        future: TsFuture,
        resource_group: &str,
        pessimistic: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
    ) -> Box<dyn TxnFuture> {
        self.observed.prepared.fetch_add(1, Ordering::AcqRel);
        Box::new(ObservedFuture {
            future: self.store.prepare_ts_future(future, resource_group, pessimistic, pipelined),
            observed: Arc::clone(&self.observed),
        })
    }
}

/// The store's domain, and what its sessions did.
pub(super) struct MockNode {
    pub(super) domain: Arc<MockStoreDomain>,
    pub(super) cluster: Arc<Observed>,
    /// A session of its own that sets up what a test needs.
    root: Mutex<Session>,
}

impl std::ops::Deref for MockNode {
    type Target = Observed;

    fn deref(&self) -> &Observed {
        &self.cluster
    }
}

impl MockNode {
    /// A node with the tables of `app`.
    pub(super) fn start() -> Self {
        Self::with_tables(&[])
    }

    /// [`Self::start`] with the tables `creates` make in `app` as well.
    pub(super) fn with_tables(creates: &[&str]) -> Self {
        Self::over(MockStoreDomain::create().expect("the mock store starts"), creates)
    }

    /// [`Self::start`] on three stores, each with a replica of every region.
    pub(super) fn with_replicas() -> Self {
        let mut options = tidb_ddl::embedded_store::MockOptions::default();
        options.tikv_stores = 3;
        let lease = std::time::Duration::from_millis(500);
        Self::over(MockStoreDomain::create_with_options(lease, &options).expect("the mock store starts"), &[])
    }

    fn over(domain: Arc<MockStoreDomain>, creates: &[&str]) -> Self {
        let mut root = domain.new_session().expect("a session opens");
        for sql in ["CREATE DATABASE app", "USE app"].iter().chain(&TABLES).chain(creates) {
            rows(&mut root, sql);
        }
        let writer = Mutex::new(domain.new_session().expect("a session opens"));
        let cluster = Arc::new(Observed::default());
        let race = Box::new(move || commit_from_another_session(&writer.lock().unwrap()));
        assert!(cluster.race.set(race).is_ok());
        let observed = Arc::downgrade(&cluster);
        domain.stack().rpc.set_client_hijacker(Some(Arc::new(move |_, request| {
            observed.upgrade()?.hijack(request)
        })));
        Self { domain, cluster, root: Mutex::new(root) }
    }

    pub(super) fn factory(&self) -> &Arc<Domain> {
        self.domain.factory()
    }

    /// Runs `sql` in a root session that is not observed.
    pub(super) fn root(&self, sql: &str) -> Vec<Vec<Datum>> {
        rows(&mut self.root.lock().unwrap(), sql)
    }

    /// The committed rows of `app`.
    pub(super) fn rows(&self) -> usize {
        let count = |table| match self.root(&format!("SELECT COUNT(*) FROM app.{table}"))[0][0] {
            Datum::Int(count) => usize::try_from(count).unwrap(),
            ref other => panic!("{other:?}"),
        };
        ["t", "g", "hnd", "ai", "acct"].map(count).iter().sum()
    }

    /// A session of `context` whose transactions the node observes.
    pub(super) fn open(&self, context: SessionContext) -> Session {
        let transactions = Arc::new(ObservedTransactions {
            store: Arc::clone(&self.factory().transactions),
            observed: Arc::clone(&self.cluster),
        });
        let mut session = self.factory().open_session_over(context, transactions).expect("the session opens");
        session.node.as_mut().expect("a session on the store").store = Some(Arc::clone(&self.domain));
        session
    }

    /// A session of the account `user`, connected without a password.
    pub(super) fn open_as(&self, connection_id: u64, user: &str) -> Session {
        let identity = ConfiguredUserStore::from_accounts(self.factory().privileges.clone())
            .authenticate_native(user, "127.0.0.1", &SALT, &[])
            .expect("the account authenticates");
        self.open(session_context_with_identity(connection_id, identity))
    }
}

/// Another session commits the first row of `app` again, unchanged: a newer
/// version of its key, and a row the retried statement can read.
fn commit_from_another_session(session: &Session) {
    let schema = session.node().latest_info_schema();
    let prefixes = ["t", "g", "hnd", "ai"].map(|table| {
        let table = schema.table_by_name("app", table).expect("the table exists");
        tidb_tablecodec::table_key::gen_table_record_prefix(table.meta().read().id)
    });
    let store = session.node().transactions.kv_storage();
    let version = store.current_version().expect("a timestamp");
    let snapshot = store.get_snapshot(version);
    for prefix in prefixes {
        let end = tidb_kv::Key::from(prefix.clone()).prefix_next();
        let row = snapshot.scan(&prefix.into(), &end, Some(1)).expect("the store answers");
        if let Some((key, value)) = row.into_iter().next() {
            session.node().put_key_for_test(&key, &value).expect("the racing commit lands");
            return;
        }
    }
}

/// A session in `app` over a fresh node.
pub(super) fn open_session() -> (Session, MockNode) {
    open_session_with_tables(&[])
}

/// [`open_session`] on a node with the tables `creates` make as well.
pub(super) fn open_session_with_tables(creates: &[&str]) -> (Session, MockNode) {
    let node = MockNode::with_tables(creates);
    let session = open_session_on(&node);
    (session, node)
}

/// A session of root in `app`.
pub(super) fn open_session_on(node: &MockNode) -> Session {
    static CONNECTION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let mut session = node.open(session_context(CONNECTION.fetch_add(1, Ordering::Relaxed)));
    session.node_conn().execute_write("USE app").expect("USE app");
    session
}

pub(super) fn session_context(connection_id: u64) -> SessionContext {
    // A login store of its own, beside the node's: its table is not the
    // domain's, so its first read runs no SetGlobal hook (one would push its
    // defaults into the node's process state).
    let users =
        ConfiguredUserStore::parse(&format!("root\t%\tmysql_native_password\t{ABC_HASH}\n"))
            .expect("configured user store")
            .with_global_vars(crate::GlobalSysvars::before_domain());
    let identity = users
        .authenticate_native("root", "127.0.0.1", &SALT, &scramble(b"abc", &SALT))
        .expect("authenticated identity");
    session_context_with_identity(connection_id, identity)
}

pub(super) fn session_context_with_identity(
    connection_id: u64,
    identity: crate::domain::configured_user_store::AuthenticatedIdentity,
) -> SessionContext {
    session_context_with_identity_from(connection_id, identity, "127.0.0.1")
}

/// [`session_context_with_identity`] of a client connecting from `host`.
pub(super) fn session_context_with_identity_from(
    connection_id: u64,
    identity: crate::domain::configured_user_store::AuthenticatedIdentity,
    host: &str,
) -> SessionContext {
    let peer_addr: SocketAddr = format!("{host}:4000").parse().expect("peer address");
    SessionContext {
        connection_id,
        peer_addr: peer_addr.into(),
        identity,
        client_capability: 0,
        tls_state: None,
        compression_algorithm: tidb_mysql::consts::CompressionNone,
        compression_level: 0,
        cancellation: ConnectionCancellation::default(),
        close: ConnectionClose::default(),
    }
}

pub(super) fn rows(session: &mut Session, sql: &str) -> Vec<Vec<Datum>> {
    crate::testkit::commits_land_before_analyze(session, sql);
    let mut result = session.node_conn().execute(sql).expect("the query runs");
    let source = result.source();
    let mut rows = Vec::new();
    loop {
        let batch = source.next_batch(8).expect("batch");
        if batch.is_empty() {
            break;
        }
        rows.extend(batch);
    }
    source.finish().expect("finish");
    source.close().expect("close");
    rows
}
