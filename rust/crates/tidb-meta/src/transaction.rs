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

//! Transaction-backed operations owned by `pkg/meta/meta.go`,
//! `pkg/meta/meta_autoid.go`, and `pkg/meta/reader.go`.
//!
//! The Go owner builds its `Mutator` over `structure.TxStructure`; this module
//! keeps the same division. [`RawTransaction`] owns raw encoded bytes while
//! [`tidb_structure::TxStructure`] implements TiDB's string/hash/list data
//! model and [`Mutator`] implements catalog semantics. The in-memory
//! transaction is deterministic test infrastructure, not a second catalog
//! implementation.

use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::storage::{StorageError, TableStorage};
use tidb_kv::Key;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tidb_goruntime::sync::{Mutex, MutexGuard};

use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use tidb_ast::{CiString, MEDIUM_PRIORITY_VALUE};
use tidb_dxf::schstatus::TtlTuneFactors;
use tidb_metadef::system::MAX_USER_GLOBAL_ID;
use tidb_model::db::DBInfo;
use tidb_model::masking_policy::MaskingPolicyInfo;
use tidb_model::placement::PolicyInfo;
use tidb_model::AffinityTableGroupInfo;
use tidb_model::resource_group::{ResourceGroupInfo, ResourceGroupSettings};
use tidb_model::schema_diff::SchemaDiff;
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_partialjson::{extract_top_level_members, JsonToken};

use crate::error::{MetaError, Result};
use crate::{key, value};
use tidb_structure::transaction::{owned_reverse_iterator, RawKvIterator, RawRangeVisitor, RawTransaction};
use tidb_structure::{HashPair, TxStructure};
use tidb_tablecodec::table_key::{encode_meta_key, encode_meta_key_prefix, META_PREFIX};

// Go's three package-global ID mutexes serialize ID allocation across every
// Mutator, not merely clones of one transaction handle.
static GLOBAL_ID_MUTEX: Mutex<()> = Mutex::new(());
static POLICY_ID_MUTEX: Mutex<()> = Mutex::new(());
static MASKING_POLICY_ID_MUTEX: Mutex<()> = Mutex::new(());

/// Go `defaultGroupID`.
pub const DEFAULT_RESOURCE_GROUP_ID: i64 = 1;

static DEFAULT_RESOURCE_GROUP: OnceLock<Arc<ResourceGroupInfo>> = OnceLock::new();

/// Go `NextGenBootTableVersion`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NextGenBootTableVersion(pub i64);

impl NextGenBootTableVersion {
    /// Fresh cluster.
    pub const INIT: Self = Self(0);
    /// First next-generation bootstrap.
    pub const BASE: Self = Self(1);
    /// Adds `mysql.tidb_masking_policy`.
    pub const MASKING_POLICY: Self = Self(2);
    /// Adds `mysql.tidb_storage_class_transition_history`.
    pub const STORAGE_CLASS_TRANSITION: Self = Self(3);
    /// Adds materialized-view maintenance metadata tables.
    pub const MATERIALIZED_VIEW: Self = Self(4);
    /// Adds `mysql.tidb_mview_fast_refresh_source_info`.
    pub const MATERIALIZED_VIEW_REFRESH_SOURCE: Self = Self(5);
}

/// Go `DDLTableVersion`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DdlTableVersion(pub i64);

impl DdlTableVersion {
    /// Original version.
    pub const INIT: Self = Self(0);
    /// Concurrent-DDL tables.
    pub const BASE: Self = Self(1);
    /// Metadata-lock tables.
    pub const MDL: Self = Self(2);
    /// Distributed reorganization tables.
    pub const BACKFILL: Self = Self(3);
    /// DDL notifier table.
    pub const DDL_NOTIFIER: Self = Self(4);
}

/// Go `GetAllNameToIDAndTheMustLoadedTableInfo`'s paired result.
pub type NameToIdAndMustLoadedTableInfo = (BTreeMap<Vec<u8>, i64>, Vec<TableInfo>);

/// The metadata transaction: the KV access Go's structure uses, plus the two
/// `kv.Transaction` members `meta.NewMutator` and its callers reach.
pub trait MetaTransaction: RawTransaction<Error = MetaError> {
    /// Go `kv.Transaction.StartTS`.
    fn start_ts(&self) -> u64;

    /// Applies `PriorityHigh` and `DiskFullOpt_AllowedOnAlmostFull`, the two
    /// transaction mutations performed by Go `NewMutator`.
    fn configure_meta_mutator(&mut self);
}

impl<T: MetaTransaction + ?Sized> MetaTransaction for &mut T {
    fn start_ts(&self) -> u64 {
        (**self).start_ts()
    }

    fn configure_meta_mutator(&mut self) {
        (**self).configure_meta_mutator();
    }
}

/// Go `meta.NewMutator`'s `structure.NewStructure(txn, txn, mMetaPrefix)`.
fn meta_structure<T: RawTransaction>(transaction: &mut T) -> TxStructure<'_, T> {
    TxStructure::new(transaction, META_PREFIX)
}

/// Snapshot capabilities used by Go `IterAllTables`.
pub trait MetaSnapshot: MetaTransaction + Send {
    /// Applies Go's internal metadata request-source options. A storage
    /// adapter may use this to tag requests; the in-memory source probe has no
    /// transport and therefore implements it as a no-op.
    fn mark_internal_meta_request(&mut self);
}

/// The `kv.Transaction` Go `meta.NewMutator(txn)` takes. Its reads run under
/// Go structure's `context.TODO()`, so without the caller's span.
pub struct KvTransaction<'a>(&'a mut dyn tidb_kv::kv_storage::Transaction);

impl<'a> KvTransaction<'a> {
    /// The transaction a [`Mutator`] reads and writes through.
    pub fn new(txn: &'a mut dyn tidb_kv::kv_storage::Transaction) -> Self {
        Self(txn)
    }
}

impl MetaTransaction for KvTransaction<'_> {
    fn start_ts(&self) -> u64 {
        self.0.start_ts()
    }

    fn configure_meta_mutator(&mut self) {
        self.0.set_write_level(tidb_kv::TxnWriteLevel::META_MUTATOR);
    }
}

impl RawTransaction for KvTransaction<'_> {
    type Error = MetaError;

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _untraced = tidb_tracing::with_thread_span(None);
        self.0.get(key, &tidb_gocontext::Context::background()).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.0.set(key, value).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.0.delete(key.to_vec()).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn iterate_range(&mut self, start: &[u8], end: &[u8], visit: &mut RawRangeVisitor<'_, MetaError>) -> Result<()> {
        let _untraced = tidb_tracing::with_thread_span(None);
        let pairs = self
            .0
            .scan(start, end, None, &tidb_gocontext::Context::background())
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        for (key, value) in pairs {
            visit(&key, &value)?;
        }
        Ok(())
    }
}

/// The `kv.Snapshot` Go `meta.NewReader(snapshot)` takes.
pub struct SnapshotReader(pub(crate) Arc<dyn ClusterSnapshot>);

/// client-go's `defaultScanBatchSize`.
const DEFAULT_SCAN_BATCH_SIZE: usize = 256;

/// Go `structure.ErrWriteOnSnapshot`.
fn err_write_on_snapshot() -> MetaError {
    MetaError::Structure(tidb_structure::StructureError::WriteOnSnapshot)
}

impl MetaTransaction for SnapshotReader {
    fn start_ts(&self) -> u64 {
        self.0.start_ts()
    }

    /// A snapshot has no transaction options.
    fn configure_meta_mutator(&mut self) {}
}

impl MetaSnapshot for SnapshotReader {
    fn mark_internal_meta_request(&mut self) {
        self.0.set_request_source(&tidb_kv::RequestSource {
            internal: true,
            source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_META),
            ..tidb_kv::RequestSource::default()
        });
    }
}

impl RawTransaction for SnapshotReader {
    type Error = MetaError;

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _untraced = tidb_tracing::with_thread_span(None);
        self.0.get(&Key::from(key.to_vec())).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn set(&mut self, _key: Vec<u8>, _value: Vec<u8>) -> Result<()> {
        Err(err_write_on_snapshot())
    }

    fn delete(&mut self, _key: &[u8]) -> Result<()> {
        Err(err_write_on_snapshot())
    }

    /// A batch at a time, as client-go's scanner reads.
    fn iterate_range(&mut self, start: &[u8], end: &[u8], visit: &mut RawRangeVisitor<'_, MetaError>) -> Result<()> {
        let _untraced = tidb_tracing::with_thread_span(None);
        let (mut start, end) = (Key::from(start.to_vec()), Key::from(end.to_vec()));
        loop {
            let batch = self
                .0
                .scan(&start, &end, Some(DEFAULT_SCAN_BATCH_SIZE))
                .map_err(|error| MetaError::Storage(error.to_string()))?;
            for (key, value) in &batch {
                visit(key.as_ref(), value.as_ref())?;
            }
            match batch.last() {
                Some((last, _)) if batch.len() == DEFAULT_SCAN_BATCH_SIZE => {
                    let mut next = last.to_vec();
                    next.push(0);
                    start = Key::from(next);
                }
                _ => return Ok(()),
            }
        }
    }
}

/// Go `meta.NewReader(snapshot)`: its reads are internal metadata requests.
#[must_use]
pub fn new_reader(snapshot: Arc<dyn ClusterSnapshot>) -> Mutator<SnapshotReader> {
    Mutator::new_reader(SnapshotReader(snapshot))
}

/// A `kv.Transaction` a statement holds as its store, for [`Mutator`]: reads
/// see its buffered writes, and writes join them.
pub struct StoreTransaction<'a> {
    store: &'a dyn TableStorage,
}

impl<'a> StoreTransaction<'a> {
    /// The transaction `store` reads and writes through.
    #[must_use]
    pub fn new(store: &'a dyn TableStorage) -> Self {
        Self { store }
    }
}

impl MetaTransaction for StoreTransaction<'_> {
    fn start_ts(&self) -> u64 {
        self.store.start_ts()
    }

    /// The store's transaction took its priority and disk-full options when
    /// it began.
    fn configure_meta_mutator(&mut self) {}
}

impl RawTransaction for StoreTransaction<'_> {
    type Error = MetaError;

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.store.get(&Key::from(key.to_vec())) {
            Ok(value) => Ok(Some(value)),
            Err(StorageError::NotFound) => Ok(None),
            Err(error) => Err(MetaError::Storage(error.to_string())),
        }
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.store.set(Key::from(key), value).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.store.delete(Key::from(key.to_vec())).map_err(|error| MetaError::Storage(error.to_string()))
    }

    fn iterate_range(&mut self, start: &[u8], end: &[u8], visit: &mut RawRangeVisitor<'_, MetaError>) -> Result<()> {
        let failed = |error: StorageError| MetaError::Storage(error.to_string());
        let (start, end) = (Key::from(start.to_vec()), Key::from(end.to_vec()));
        let mut entries = self.store.iter(Some(&start), Some(&end)).map_err(failed)?;
        while entries.valid() {
            visit(entries.key().as_bytes(), entries.value())?;
            entries.next().map_err(failed)?;
        }
        Ok(())
    }
}

/// A deterministic raw transaction for source-derived unit tests.
#[derive(Clone, Debug, Default)]
pub struct MemoryTransaction {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    start_ts: u64,
    configured_for_meta: bool,
    iteration_error: Option<String>,
    reverse_next_error: Option<(usize, String)>,
    get_error: Option<(usize, String)>,
    get_calls: usize,
    set_error: Option<(usize, String)>,
    set_calls: usize,
    delete_error: Option<(usize, String)>,
    delete_calls: usize,
    scan_error: Option<(usize, String)>,
    scan_calls: usize,
    internal_meta_marks: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl MemoryTransaction {
    /// Creates a source transaction with the supplied Go `StartTS`.
    #[must_use]
    pub fn at_start_ts(start_ts: u64) -> Self {
        Self {
            start_ts,
            ..Self::default()
        }
    }

    /// Returns the raw encoded contents for byte-level assertions.
    #[must_use]
    pub fn entries(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.data
    }

    /// Stores raw bytes as another writer would, bypassing the Go `kv.Txn`
    /// non-empty value check that [`RawTransaction::set`] enforces. Tests use
    /// this to model legacy or corrupt stored state.
    pub fn seed(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, value);
    }

    /// Whether Go `NewMutator`'s transaction settings were applied.
    #[must_use]
    pub fn configured_for_meta(&self) -> bool {
        self.configured_for_meta
    }

    /// Injects a range-iteration failure into this test transaction.
    #[must_use]
    pub fn with_iteration_error(mut self, message: impl Into<String>) -> Self {
        self.iteration_error = Some(message.into());
        self
    }

    /// Injects a `ReverseHashIterator.Next` failure at the current zero-based
    /// reverse position. The failed advance leaves the iterator in place.
    #[must_use]
    pub fn with_reverse_next_error(mut self, position: usize, message: impl Into<String>) -> Self {
        self.reverse_next_error = Some((position, message.into()));
        self
    }

    /// Injects a persistent raw point-read error at a zero-based call.
    #[must_use]
    pub fn with_get_error(mut self, call: usize, message: impl Into<String>) -> Self {
        self.get_error = Some((call, message.into()));
        self.get_calls = 0;
        self
    }

    /// Injects a persistent raw write error at a zero-based call.
    #[must_use]
    pub fn with_set_error(mut self, call: usize, message: impl Into<String>) -> Self {
        self.set_error = Some((call, message.into()));
        self.set_calls = 0;
        self
    }

    /// Injects a persistent raw delete error at a zero-based call.
    #[must_use]
    pub fn with_delete_error(mut self, call: usize, message: impl Into<String>) -> Self {
        self.delete_error = Some((call, message.into()));
        self.delete_calls = 0;
        self
    }

    /// Records each Go `RequestSourceInternal`/`InternalTxnMeta` snapshot mark.
    #[must_use]
    pub fn with_internal_meta_mark_counter(
        mut self,
        counter: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        self.internal_meta_marks = Some(counter);
        self
    }
}

impl MetaTransaction for MemoryTransaction {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn configure_meta_mutator(&mut self) {
        self.configured_for_meta = true;
    }
}

impl RawTransaction for MemoryTransaction {
    type Error = MetaError;

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some((call, message)) = &self.get_error {
            if *call == self.get_calls {
                return Err(MetaError::Storage(message.clone()));
            }
        }
        self.get_calls += 1;
        Ok(self.data.get(key).cloned())
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        if let Some((call, message)) = &self.set_error {
            if *call == self.set_calls {
                return Err(MetaError::Storage(message.clone()));
            }
        }
        self.set_calls += 1;
        // Go's transaction buffer rejects empty values (kv.ErrCannotSetNilValue).
        if value.is_empty() {
            return Err(MetaError::CannotSetNilValue);
        }
        self.data.insert(key, value);
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        if let Some((call, message)) = &self.delete_error {
            if *call == self.delete_calls {
                return Err(MetaError::Storage(message.clone()));
            }
        }
        self.delete_calls += 1;
        self.data.remove(key);
        Ok(())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if let Some((call, message)) = &self.scan_error {
            if *call == self.scan_calls {
                return Err(MetaError::Storage(message.clone()));
            }
        }
        self.scan_calls += 1;
        Ok(self
            .data
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }

    fn reverse_scan_prefix(
        &mut self,
        prefix: &[u8],
        upper_inclusive: Option<&[u8]>,
    ) -> Result<Box<dyn RawKvIterator<Error = MetaError>>> {
        if let Some(message) = &self.iteration_error {
            return Err(MetaError::Storage(message.clone()));
        }
        Ok(owned_reverse_iterator(
            self.scan_prefix(prefix)?,
            upper_inclusive,
            self.reverse_next_error
                .clone()
                .map(|(position, message)| (position, MetaError::Storage(message))),
        ))
    }

    fn iterate_range(
        &mut self,
        start: &[u8],
        end: &[u8],
        visit: &mut RawRangeVisitor<'_, MetaError>,
    ) -> Result<()> {
        if let Some(message) = &self.iteration_error {
            return Err(MetaError::Storage(message.clone()));
        }
        for (key, value) in self.data.range(start.to_vec()..end.to_vec()) {
            visit(key, value)?;
        }
        Ok(())
    }
}

impl MetaSnapshot for MemoryTransaction {
    fn mark_internal_meta_request(&mut self) {
        if let Some(counter) = &self.internal_meta_marks {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }
}


/// The `model.Job.Encode`/`Decode` boundary consumed by `meta.go`.
///
/// The complete DDL job representation belongs to `pkg/meta/model/job.go`;
/// keeping that codec behind this trait lets the metadata transaction preserve
/// exact call order and stored bytes without inventing a second job model.
pub trait DdlJobCodec: Sized {
    /// Job ID used as the big-endian history field.
    fn id(&self) -> i64;

    /// Go `Job.Encode(updateRawArgs)`.
    fn encode(&mut self, update_raw_args: bool) -> Result<Vec<u8>>;

    /// Go `Job.Decode`.
    fn decode(encoded: &[u8]) -> Result<Self>;
}

impl DdlJobCodec for tidb_model::Job {
    fn id(&self) -> i64 {
        self.id
    }

    fn encode(&mut self, update_raw_args: bool) -> Result<Vec<u8>> {
        tidb_model::Job::encode(self, update_raw_args)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))
    }

    fn decode(encoded: &[u8]) -> Result<Self> {
        let mut job = tidb_model::Job::default();
        job.decode(encoded)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        Ok(job)
    }
}

/// Go `LastJobIterator`.
pub trait LastJobIterator<J> {
    /// Go `GetLastJobs`.
    fn get_last_jobs(&mut self, count: i32, jobs: &mut Vec<J>) -> Result<()>;
}

/// Reverse DDL-history iterator returned by Go's three iterator constructors.
pub struct HistoryDdlJobIterator<J> {
    iterator: Box<dyn RawKvIterator<Error = MetaError>>,
    schema_names: BTreeSet<String>,
    table_names: BTreeSet<String>,
    marker: std::marker::PhantomData<J>,
}

impl<J: DdlJobCodec> HistoryDdlJobIterator<J> {
    /// Go `HLastJobIterator.GetLastJobs`.
    pub fn get_last_jobs(&mut self, count: i32, jobs: &mut Vec<J>) -> Result<()> {
        if count <= 0 {
            jobs.clear();
            return Ok(());
        }
        // Go checks length, not capacity, before deciding whether to allocate
        // a replacement slice.
        if jobs.len() < count as usize {
            *jobs = Vec::with_capacity(count as usize);
        } else {
            jobs.clear();
        }
        while self.iterator.valid() && jobs.len() < count as usize {
            let matches =
                match is_job_match(self.iterator.value(), &self.schema_names, &self.table_names) {
                    Ok(matches) => matches,
                    Err(error) => {
                        jobs.clear();
                        return Err(error);
                    }
                };
            if !matches {
                if let Err(error) = self.iterator.next() {
                    jobs.clear();
                    return Err(error);
                }
                continue;
            }
            let job = match J::decode(self.iterator.value()) {
                Ok(job) => job,
                Err(error) => {
                    jobs.clear();
                    return Err(error);
                }
            };
            jobs.push(job);
            if let Err(error) = self.iterator.next() {
                jobs.clear();
                return Err(error);
            }
        }
        Ok(())
    }
}

impl<J: DdlJobCodec> LastJobIterator<J> for HistoryDdlJobIterator<J> {
    fn get_last_jobs(&mut self, count: i32, jobs: &mut Vec<J>) -> Result<()> {
        HistoryDdlJobIterator::get_last_jobs(self, count, jobs)
    }
}

/// Go `model.AutoIDGroup`.
pub use tidb_model::AutoIdGroup;

/// Go `model.TableNameInfo` returned by the fast table-list path.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableNameInfo {
    /// Table ID.
    pub id: i64,
    /// Case-insensitive table name.
    pub name: CiString,
}

/// One Go `MustLoadFilterAttr` rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MustLoadFilterAttr<'a> {
    /// Exact serialized marker.
    pub attr: &'a [u8],
    /// Load when the marker is absent instead of present.
    pub load_if_missing: bool,
}

/// Source-default markers, in the exact order used by Go.
pub const TABLE_INFO_MUST_LOAD_FILTERS: &[MustLoadFilterAttr<'static>] = &[
    MustLoadFilterAttr {
        attr: br#""partition":null"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""Lock":null"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""tiflash_replica":null"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""temp_table_type":0"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""policy_ref_info":null"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""ttl_info":null"#,
        load_if_missing: true,
    },
    MustLoadFilterAttr {
        attr: br#""affinity":{"#,
        load_if_missing: false,
    },
];

/// Go exported `NameExtractRegexp`.
pub const NAME_EXTRACT_REGEXP: &str = r#""O":"([^"\\]*(?:\\.[^"\\]*)*)","#;
/// Go `tableNameInfoFields`.
pub const TABLE_NAME_INFO_FIELDS: &[&str] = &["id", "name"];
/// Go `jobExtractFields`.
pub const JOB_EXTRACT_FIELDS: &[&str] = &["schema_name", "table_name"];
/// Go `checkForeignKeyAttributesNil`.
pub const FOREIGN_KEY_ATTRIBUTES_NIL: &[u8] = br#""fk_info":null"#;
/// Go `checkForeignKeyAttributesZero`.
pub const FOREIGN_KEY_ATTRIBUTES_ZERO: &[u8] = br#""fk_info":[]"#;

/// Go protobuf `resource_manager.Consumption` as seen by `encoding/json`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct Consumption {
    /// Read request units.
    #[serde(rename = "r_r_u", default, skip_serializing_if = "is_zero_f64")]
    pub rru: f64,
    /// Write request units.
    #[serde(rename = "w_r_u", default, skip_serializing_if = "is_zero_f64")]
    pub wru: f64,
    /// Read bytes.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub read_bytes: f64,
    /// Written bytes.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub write_bytes: f64,
    /// Total CPU milliseconds.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub total_cpu_time_ms: f64,
    /// SQL-layer CPU milliseconds.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub sql_layer_cpu_time_ms: f64,
    /// KV read RPC count.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub kv_read_rpc_count: f64,
    /// KV write RPC count.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub kv_write_rpc_count: f64,
    /// Cross-AZ bytes read.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub read_cross_az_traffic_bytes: u64,
    /// Cross-AZ bytes written.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub write_cross_az_traffic_bytes: u64,
    /// Experimental TiKV RU v2.
    #[serde(rename = "tikv_r_u_v2", default, skip_serializing_if = "is_zero_f64")]
    pub tikv_ru_v2: f64,
    /// Experimental TiDB RU v2.
    #[serde(rename = "tidb_r_u_v2", default, skip_serializing_if = "is_zero_f64")]
    pub tidb_ru_v2: f64,
    /// Experimental TiFlash RU v2 (TiFlash RRU + WRU).
    #[serde(rename = "tiflash_r_u_v2", default, skip_serializing_if = "is_zero_f64")]
    pub tiflash_ru_v2: f64,
}

/// Go `GroupRUStats`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct GroupRuStats {
    /// Resource-group ID.
    pub id: i64,
    /// Resource-group name.
    pub name: String,
    /// Optional protobuf consumption record.
    pub ru_consumption: Option<Consumption>,
}

/// Go `DailyRUStats`.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct DailyRuStats {
    /// End of the aggregation period.
    #[serde(
        rename = "date",
        serialize_with = "tidb_go_time_layout::go_time_json::serialize",
        deserialize_with = "tidb_go_time_layout::go_time_json::deserialize"
    )]
    /// Go marshals a `time.Time` with its own offset, which `!=` later
    /// compares, so the offset is kept.
    pub end_time: DateTime<FixedOffset>,
    /// `None` preserves a nil Go slice (`null`) separately from an empty slice.
    pub stats: Option<Vec<GroupRuStats>>,
}

/// Go `RUStats`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct RuStats {
    /// Latest daily record.
    pub latest: Option<DailyRuStats>,
    /// Previous daily record.
    pub previous: Option<DailyRuStats>,
}

/// Go `meta.Mutator`, sharing one transaction across clonable handles.
pub struct Mutator<T> {
    transaction: Arc<Mutex<T>>,
    start_ts: u64,
}

/// Go `meta.Option`, an option applied to a newly constructed mutator.
pub type MutatorOption<T> = Box<dyn FnMut(&mut Mutator<T>)>;

impl<T> Clone for Mutator<T> {
    fn clone(&self) -> Self {
        Self {
            transaction: Arc::clone(&self.transaction),
            start_ts: self.start_ts,
        }
    }
}

impl<T> Mutator<T> {
    fn from_raw(transaction: T, start_ts: u64) -> Self {
        Self {
            transaction: Arc::new(Mutex::new(transaction)),
            start_ts,
        }
    }
}

impl<T: MetaSnapshot> Mutator<T> {
    /// Go `NewReader`: marks a snapshot as an internal metadata request
    /// without applying the transaction-only mutator configuration.
    pub fn new_reader(mut snapshot: T) -> Self {
        snapshot.mark_internal_meta_request();
        let start_ts = snapshot.start_ts();
        Self::from_raw(snapshot, start_ts)
    }
}

impl<T: MetaTransaction> Mutator<T> {
    /// Go `NewMutator` without options.
    pub fn new(transaction: T) -> Self {
        let mut options: [MutatorOption<T>; 0] = [];
        Self::new_with_options(transaction, &mut options)
    }

    /// Go `NewMutator(txn, options...)`, including transaction configuration
    /// and source-order option execution.
    pub fn new_with_options(mut transaction: T, options: &mut [MutatorOption<T>]) -> Self {
        transaction.configure_meta_mutator();
        let start_ts = transaction.start_ts();
        let mut meta = Self::from_raw(transaction, start_ts);
        for option in options {
            option(&mut meta);
        }
        meta
    }

    /// Go `Mutator.StartTS`.
    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn lock(&self) -> Result<MutexGuard<'_, T>> {
        self.transaction
            .lock()
            .map_err(|_| MetaError::Storage("metadata transaction lock poisoned".to_owned()))
    }

    /// The value of `field` in the meta hash `hash`.
    fn hash_entry<R>(&self, hash: &[u8], field: &[u8], decode: impl FnOnce(&[u8]) -> Result<R>) -> Result<Option<R>> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_get(hash, field)?.map(|stored| decode(&stored)).transpose()
    }

    /// Every value of the meta hash `hash`, in encoded field order.
    fn hash_entries<R>(&self, hash: &[u8], decode: impl Fn(&[u8]) -> Result<R>) -> Result<Vec<R>> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_get_all(hash)?.iter().map(|pair| decode(&pair.value)).collect()
    }

    /// Applies a read-only assertion directly to the raw transaction.
    pub fn inspect<R>(&self, inspect: impl FnOnce(&T) -> R) -> Result<R> {
        self.lock().map(|transaction| inspect(&transaction))
    }

    /// Go `Mutator.GenGlobalID`.
    pub fn gen_global_id(&self) -> Result<i64> {
        let _guard = GLOBAL_ID_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut transaction = self.lock()?;
        let new_id = meta_structure(&mut *transaction).inc(key::NEXT_GLOBAL_ID, 1)?;
        check_global_id(new_id)?;
        Ok(new_id)
    }

    /// Go `Mutator.AdvanceGlobalIDs`; returns the old global ID.
    pub fn advance_global_ids(&self, count: i32) -> Result<i64> {
        let _guard = GLOBAL_ID_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut transaction = self.lock()?;
        let new_id =
            meta_structure(&mut *transaction).inc(key::NEXT_GLOBAL_ID, i64::from(count))?;
        check_global_id(new_id)?;
        Ok(new_id.wrapping_sub(i64::from(count)))
    }

    /// Go `Mutator.GenGlobalIDs`.
    pub fn gen_global_ids(&self, count: i32) -> Result<Vec<i64>> {
        let _guard = GLOBAL_ID_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut transaction = self.lock()?;
        let new_id =
            meta_structure(&mut *transaction).inc(key::NEXT_GLOBAL_ID, i64::from(count))?;
        check_global_id(new_id)?;
        let old_id = new_id.wrapping_sub(i64::from(count));
        // Go's transaction object is not a poisonable mutex and its package
        // ID mutex is released by defer. Do not carry the transaction guard
        // through the deliberate negative-capacity panic below.
        drop(transaction);
        // Go increments first, then panics while allocating a slice with a
        // negative capacity. Keep that observable partial mutation order.
        assert!(count >= 0, "negative GenGlobalIDs count");
        Ok((1..=i64::from(count))
            .map(|offset| old_id.wrapping_add(offset))
            .collect())
    }

    /// Go `Mutator.GlobalIDKey`.
    pub fn global_id_key(&self) -> Vec<u8> {
        key::next_global_id_kv_key()
    }

    /// Go `Mutator.GetGlobalID`.
    pub fn global_id(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::NEXT_GLOBAL_ID)
    }

    /// Go `Mutator.GenPlacementPolicyID`.
    pub fn gen_placement_policy_id(&self) -> Result<i64> {
        let _guard = POLICY_ID_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).inc(key::POLICY_GLOBAL_ID, 1)
    }

    /// Go `Mutator.GenMaskingPolicyID`.
    pub fn gen_masking_policy_id(&self) -> Result<i64> {
        let _guard = MASKING_POLICY_ID_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).inc(key::MASKING_POLICY_GLOBAL_ID, 1)
    }

    /// Go `Mutator.GetPolicyID`.
    pub fn get_policy_id(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::POLICY_GLOBAL_ID)
    }

    /// Go `Mutator.GetMaskingPolicyID`.
    pub fn get_masking_policy_id(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::MASKING_POLICY_GLOBAL_ID)
    }

    /// Go `Mutator.GetSchemaVersion`.
    pub fn get_schema_version(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::SCHEMA_VERSION)
    }

    /// Go `Mutator.GenSchemaVersion`.
    pub fn gen_schema_version(&self) -> Result<i64> {
        self.gen_schema_versions(1)
    }

    /// Go `Mutator.GenSchemaVersions`.
    pub fn gen_schema_versions(&self, count: i64) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).inc(key::SCHEMA_VERSION, count)
    }

    /// Go `Mutator.GetSchemaVersionWithNonEmptyDiff`.
    pub fn get_schema_version_with_non_empty_diff(&self) -> Result<i64> {
        let version = self.get_schema_version()?;
        if version > 0 && self.schema_diff(version)?.is_none() {
            return Ok(version - 1);
        }
        Ok(version)
    }

    /// Go `Mutator.EncodeSchemaDiffKey`.
    pub fn encode_schema_diff_key(&self, schema_version: i64) -> Vec<u8> {
        key::schema_diff_kv_key(schema_version)
    }

    /// Go `Mutator.CreateDatabase`.
    pub fn create_database(&self, database: &DBInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::db_key(database.id);
        if structure.h_get(key::DBS, &field)?.is_some() {
            return Err(MetaError::DatabaseExists);
        }
        structure.h_set(key::DBS, &field, &value::serialize_db_info(database)?)
    }

    /// Go `GetLegacySystemDBID`: the `mysql` database a Classic bootstrap
    /// created, ignoring the reserved NextGen ID; 0 when there is none.
    /// Classic creates mysql early, so checking the first ten database IDs
    /// also covers a partial bootstrap without loading every database.
    pub fn get_legacy_system_db_id(&self) -> Result<i64> {
        for id in 1..=10 {
            if let Some(database) = self.database(id)? {
                if database.name.lowercase() == "mysql" {
                    return Ok(database.id);
                }
            }
        }
        Ok(0)
    }

    /// Go `Mutator.IsLegacyNextGen`: on the next-gen kernel, whether the
    /// keyspace bootstrapped with the Classic layout (no `mysql` at its
    /// reserved id); always false on the classic kernel.
    pub fn is_legacy_next_gen(&self) -> Result<bool> {
        if !tidb_config_kerneltype::is_next_gen() {
            return Ok(false);
        }
        Ok(!self.is_database_exist(tidb_metadef::system::SYSTEM_DATABASE_ID)?)
    }

    /// Go `Mutator.IsDatabaseExist`.
    pub fn is_database_exist(&self, database_id: i64) -> Result<bool> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .h_get(key::DBS, &key::db_key(database_id))
            .map(|stored| stored.is_some())
    }

    /// Go `Mutator.UpdateDatabase`.
    pub fn update_database(&self, database: &DBInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::db_key(database.id);
        if structure.h_get(key::DBS, &field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        structure.h_set(key::DBS, &field, &value::serialize_db_info(database)?)
    }

    /// Go `Mutator.GetDatabase`.
    pub fn database(&self, database_id: i64) -> Result<Option<DBInfo>> {
        self.hash_entry(key::DBS, &key::db_key(database_id), value::parse_db_info)
    }

    /// Go `Mutator.ListDatabases`, preserving encoded field order.
    pub fn databases(&self) -> Result<Vec<DBInfo>> {
        self.hash_entries(key::DBS, value::parse_db_info)
    }

    /// Go `Mutator.IterDatabases`, stopping at the first callback error.
    pub fn iter_databases(&self, mut visit: impl FnMut(&DBInfo) -> Result<()>) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_get_iter(key::DBS, &mut |pair| {
            let database = value::parse_db_info(&pair.value)?;
            visit(&database)
        })
    }

    /// Go `Mutator.CreateMySQLDatabaseIfNotExists`.
    pub fn create_mysql_database_if_not_exists(&self) -> Result<i64> {
        // A keyspace bootstrapped by Classic retains its mysql database ID
        // after switching to a NextGen binary (8ee91eaa0f6).
        let existing = self.get_system_db_id()?;
        if existing != 0 {
            return Ok(existing);
        }
        if tidb_config_kerneltype::is_next_gen() {
            let id = tidb_metadef::system::SYSTEM_DATABASE_ID;
            self.create_sys_database_by_id_if_not_exists("mysql", id)?;
            return Ok(id);
        }
        let id = self.gen_global_id()?;
        self.create_sys_database_by_id("mysql", id)?;
        Ok(id)
    }

    /// Go `Mutator.CreateSysDatabaseByIDIfNotExists`.
    pub fn create_sys_database_by_id_if_not_exists(&self, name: &str, id: i64) -> Result<()> {
        if self.is_database_exist(id)? {
            return Ok(());
        }
        self.create_sys_database_by_id(name, id)
    }

    /// Go `Mutator.CreateSysDatabaseByID`.
    pub fn create_sys_database_by_id(&self, name: &str, id: i64) -> Result<()> {
        self.create_database(&DBInfo {
            id,
            name: CiString::new(name),
            charset: tidb_mysql::UTF8MB4Charset.to_owned(),
            collate: tidb_mysql::UTF8MB4DefaultCollation.to_owned(),
            state: SchemaState::PUBLIC,
            ..Default::default()
        })
    }

    /// Go `Mutator.GetSystemDBID`: on NextGen the reserved-ID `mysql`, else
    /// the legacy one a Classic bootstrap left.
    pub fn get_system_db_id(&self) -> Result<i64> {
        if tidb_config_kerneltype::is_next_gen() {
            if let Some(database) = self.database(tidb_metadef::system::SYSTEM_DATABASE_ID)? {
                if database.name.lowercase() == "mysql" {
                    return Ok(database.id);
                }
            }
            return self.get_legacy_system_db_id();
        }
        Ok(self
            .databases()?
            .into_iter()
            .find(|database| database.name.lowercase() == "mysql")
            .map_or(0, |database| database.id))
    }

    /// Go `Mutator.CreatePolicy`.
    pub fn create_policy(&self, policy: &PolicyInfo) -> Result<()> {
        if policy.id == 0 {
            return Err(MetaError::InvalidObjectId("policy"));
        }
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::policy_key(policy.id);
        if structure.h_get(key::POLICIES, &field)?.is_some() {
            return Err(MetaError::PolicyExists);
        }
        structure.h_set(
            key::POLICIES,
            &field,
            &value::serialize_policy_info(policy)?,
        )
    }

    /// Go `Mutator.UpdatePolicy`.
    pub fn update_policy(&self, policy: &PolicyInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::policy_key(policy.id);
        if structure.h_get(key::POLICIES, &field)?.is_none() {
            return Err(MetaError::PolicyNotExists);
        }
        structure.h_set(
            key::POLICIES,
            &field,
            &value::serialize_policy_info(policy)?,
        )
    }

    /// Go `Mutator.GetPolicy`.
    pub fn get_policy(&self, policy_id: i64) -> Result<PolicyInfo> {
        self.hash_entry(key::POLICIES, &key::policy_key(policy_id), value::parse_policy_info)?
            .ok_or(MetaError::PolicyIdNotExists(policy_id))
    }

    /// Go `Mutator.ListPolicies` in encoded field order.
    pub fn policies(&self) -> Result<Vec<PolicyInfo>> {
        self.hash_entries(key::POLICIES, value::parse_policy_info)
    }

    /// Go `Mutator.DropPolicy`.
    pub fn drop_policy(&self, policy_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::policy_key(policy_id);
        structure.h_clear(&field)?;
        structure.h_del(key::POLICIES, &[&field])
    }

    /// Go `Mutator.CreateMaskingPolicy`.
    pub fn create_masking_policy(&self, policy: &MaskingPolicyInfo) -> Result<()> {
        if policy.id == 0 {
            return Err(MetaError::InvalidObjectId("masking policy"));
        }
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::masking_policy_key(policy.id);
        if structure.h_get(key::MASKING_POLICIES, &field)?.is_some() {
            return Err(MetaError::MaskingPolicyIdExists(policy.id));
        }
        let encoded = tidb_model::serde_helpers::to_go_json(policy)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        structure.h_set(
            key::MASKING_POLICIES,
            &field,
            &value::attach_magic_byte(&encoded),
        )
    }

    /// Go `Mutator.UpdateMaskingPolicy`.
    pub fn update_masking_policy(&self, policy: &MaskingPolicyInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::masking_policy_key(policy.id);
        if structure.h_get(key::MASKING_POLICIES, &field)?.is_none() {
            return Err(MetaError::MaskingPolicyIdNotExists(policy.id));
        }
        let encoded = tidb_model::serde_helpers::to_go_json(policy)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        structure.h_set(
            key::MASKING_POLICIES,
            &field,
            &value::attach_magic_byte(&encoded),
        )
    }

    /// Go `Mutator.GetMaskingPolicy`.
    pub fn get_masking_policy(&self, policy_id: i64) -> Result<MaskingPolicyInfo> {
        self.hash_entry(key::MASKING_POLICIES, &key::masking_policy_key(policy_id), value::decode_object)?
            .ok_or(MetaError::MaskingPolicyIdNotExists(policy_id))
    }

    /// Go `Mutator.ListMaskingPolicies` in encoded field order.
    pub fn list_masking_policies(&self) -> Result<Vec<MaskingPolicyInfo>> {
        self.hash_entries(key::MASKING_POLICIES, value::decode_object)
    }

    /// Go `Mutator.DropMaskingPolicy`.
    pub fn drop_masking_policy(&self, policy_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::masking_policy_key(policy_id);
        structure.h_clear(&field)?;
        structure.h_del(key::MASKING_POLICIES, &[&field])
    }

    /// Go `Mutator.AddResourceGroup`.
    pub fn add_resource_group(&self, group: &ResourceGroupInfo) -> Result<()> {
        if group.id == 0 {
            return Err(MetaError::InvalidObjectId("group"));
        }
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::resource_group_key(group.id);
        if structure.h_get(key::RESOURCE_GROUPS, &field)?.is_some() {
            return Err(MetaError::ResourceGroupExists);
        }
        structure.h_set(
            key::RESOURCE_GROUPS,
            &field,
            &value::attach_magic_byte(&crate::value::to_json(group)?),
        )
    }

    /// Go `Mutator.UpdateResourceGroup`; ID 1 bypasses the existence check
    /// because Go's default group may not be persisted yet.
    pub fn update_resource_group(&self, group: &ResourceGroupInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let field = key::resource_group_key(group.id);
        if group.id != DEFAULT_RESOURCE_GROUP_ID
            && structure.h_get(key::RESOURCE_GROUPS, &field)?.is_none()
        {
            return Err(MetaError::ResourceGroupNotExists);
        }
        structure.h_set(
            key::RESOURCE_GROUPS,
            &field,
            &value::attach_magic_byte(&crate::value::to_json(group)?),
        )
    }

    /// Go `Mutator.DropResourceGroup`.
    pub fn drop_resource_group(&self, group_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .h_del(key::RESOURCE_GROUPS, &[&key::resource_group_key(group_id)])
    }

    /// Go `Mutator.GetResourceGroup`.
    pub fn get_resource_group(&self, group_id: i64) -> Result<Arc<ResourceGroupInfo>> {
        match self.hash_entry(key::RESOURCE_GROUPS, &key::resource_group_key(group_id), value::decode_object)? {
            Some(group) => Ok(Arc::new(group)),
            None if group_id == DEFAULT_RESOURCE_GROUP_ID => Ok(default_group_meta_4_test()),
            None => Err(MetaError::ResourceGroupIdNotExists(group_id)),
        }
    }

    /// Go `Mutator.ListResourceGroups`, adding the implicit default exactly
    /// when no stored group has lower-case name `default`.
    pub fn resource_groups(&self) -> Result<Vec<Arc<ResourceGroupInfo>>> {
        let mut groups: Vec<Arc<ResourceGroupInfo>> =
            self.hash_entries(key::RESOURCE_GROUPS, |stored| value::decode_object(stored).map(Arc::new))?;
        if !groups
            .iter()
            .any(|group| group.name.lowercase() == "default")
        {
            groups.push(default_group_meta_4_test());
        }
        Ok(groups)
    }

    /// Go `Mutator.setAffinityTableGroup`.
    fn set_affinity_table_group(&self, group: &AffinityTableGroupInfo) -> Result<()> {
        let data = tidb_model::serde_helpers::to_go_json(group)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_set(
            key::AFFINITY_TABLE_GROUPS,
            &key::affinity_table_group_key(group.id),
            &value::attach_magic_byte(&data),
        )
    }

    /// Go `Mutator.CreateAffinityTableGroup`.
    pub fn create_affinity_table_group(&self, group: &AffinityTableGroupInfo) -> Result<()> {
        if group.id == 0 {
            return Err(MetaError::InvalidObjectId("group"));
        }
        if self.affinity_table_group(group.id)?.is_some() {
            return Err(MetaError::AffinityTableGroupIdExists(group.id));
        }
        self.set_affinity_table_group(group)
    }

    /// Go `Mutator.UpdateAffinityTableGroup`.
    pub fn update_affinity_table_group(&self, group: &AffinityTableGroupInfo) -> Result<()> {
        if self.affinity_table_group(group.id)?.is_none() {
            return Err(MetaError::AffinityTableGroupIdNotExists(group.id));
        }
        self.set_affinity_table_group(group)
    }

    /// Go `Mutator.DropAffinityTableGroup`.
    pub fn drop_affinity_table_group(&self, group_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .h_del(key::AFFINITY_TABLE_GROUPS, &[&key::affinity_table_group_key(group_id)])
    }

    /// Go `Mutator.GetAffinityTableGroup`, with `decodeAffinityTableGroup`:
    /// `None` when the group doesn't exist.
    pub fn affinity_table_group(&self, group_id: i64) -> Result<Option<AffinityTableGroupInfo>> {
        self.hash_entry(key::AFFINITY_TABLE_GROUPS, &key::affinity_table_group_key(group_id), value::decode_object)
    }

    /// Go `Mutator.ListAffinityTableGroups`.
    pub fn list_affinity_table_groups(&self) -> Result<Vec<AffinityTableGroupInfo>> {
        self.hash_entries(key::AFFINITY_TABLE_GROUPS, value::decode_object)
    }

    /// Go `Mutator.CreateTableOrView`.
    pub fn create_table_or_view(&self, database_id: i64, table: &TableInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        let table_field = key::table_key(table.id);
        if structure.h_get(&database_field, &table_field)?.is_some() {
            return Err(MetaError::TableExists);
        }
        structure.h_set(
            &database_field,
            &table_field,
            &value::serialize_table_info(table)?,
        )
    }

    /// Go `Mutator.GenAutoTableIDKeyValue`.
    pub fn gen_auto_table_id_key_value(
        &self,
        database_id: i64,
        table_id: i64,
        auto_id: i64,
    ) -> (Vec<u8>, Vec<u8>) {
        (
            key::auto_table_id_kv_key(database_id, table_id),
            value::encode_int_value(auto_id),
        )
    }

    /// Go `Mutator.GetAutoIDAccessors`.
    pub fn auto_ids(&self, database_id: i64, table_id: i64) -> AutoIdAccessors<T> {
        AutoIdAccessors {
            meta: self.clone(),
            database_id,
            table_id,
        }
    }

    /// Go `Mutator.CreateTableAndSetAutoID` with source mutation order.
    pub fn create_table_and_set_auto_id(
        &self,
        database_id: i64,
        table: &TableInfo,
        auto_ids: AutoIdGroup,
    ) -> Result<()> {
        self.create_table_or_view(database_id, table)?;
        self.auto_ids(database_id, table.id)
            .row_id()
            .increment(auto_ids.row_id)?;
        if table.auto_random_bits > 0 {
            self.auto_ids(database_id, table.id)
                .random_id()
                .increment(auto_ids.random_id)?;
        }
        if table.sep_auto_inc() && table.get_auto_increment_col_info().is_some() {
            self.auto_ids(database_id, table.id)
                .increment_id(tidb_model::table_info::TABLE_INFO_VERSION5)
                .increment(auto_ids.increment_id)?;
        }
        Ok(())
    }

    /// Go `Mutator.CreateSequenceAndSetSeqValue`.
    pub fn create_sequence_and_set_seq_value(
        &self,
        database_id: i64,
        table: &TableInfo,
        sequence_value: i64,
    ) -> Result<()> {
        self.create_table_or_view(database_id, table)?;
        self.auto_ids(database_id, table.id)
            .sequence_value()
            .increment(sequence_value)?;
        Ok(())
    }

    /// Go `Mutator.RestartSequenceValue`.
    pub fn restart_sequence_value(
        &self,
        database_id: i64,
        table: &TableInfo,
        sequence_value: i64,
    ) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        if structure
            .h_get(&database_field, &key::table_key(table.id))?
            .is_none()
        {
            return Err(MetaError::TableNotExists);
        }
        structure.h_set(
            &database_field,
            &key::sequence_key(table.id),
            &value::encode_int_value(sequence_value),
        )
    }

    /// Go `Mutator.GetTable`.
    pub fn table(&self, database_id: i64, table_id: i64) -> Result<Option<TableInfo>> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        structure
            .h_get(&database_field, &key::table_key(table_id))?
            .map(|stored| value::parse_table_info(&stored, database_id))
            .transpose()
    }

    /// Go `Mutator.CheckTableExists`.
    pub fn check_table_exists(&self, database_id: i64, table_id: i64) -> Result<bool> {
        self.table(database_id, table_id)
            .map(|table| table.is_some())
    }

    /// Go `Mutator.UpdateTable`; Go mutates the caller's revision before
    /// serializing, so the Rust caller passes a mutable table too.
    pub fn update_table(&self, database_id: i64, table: &mut TableInfo) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        let table_field = key::table_key(table.id);
        if structure.h_get(&database_field, &table_field)?.is_none() {
            return Err(MetaError::TableNotExists);
        }
        table.revision = table.revision.wrapping_add(1);
        structure.h_set(
            &database_field,
            &table_field,
            &value::serialize_table_info(table)?,
        )
    }

    /// An adapter over `list_tables`: Go `Mutator.ListTables`, filtering non-table fields from the database
    /// hash and preserving encoded field order.
    pub fn tables(&self, database_id: i64) -> Result<Vec<TableInfo>> {
        self.list_tables(database_id, || false)
    }

    /// Go `Mutator.ListTables`, with an explicit context-cancellation probe.
    pub fn list_tables(
        &self,
        database_id: i64,
        mut cancelled: impl FnMut() -> bool,
    ) -> Result<Vec<TableInfo>> {
        let pairs = self.get_metas_by_dbid(database_id)?;
        let mut tables = Vec::with_capacity(pairs.len() / 2);
        for pair in pairs {
            if !pair.field.starts_with(key::TABLE_PREFIX.as_bytes()) {
                continue;
            }
            if cancelled() {
                return Err(MetaError::Cancelled);
            }
            tables.push(value::parse_table_info(&pair.value, database_id)?);
        }
        Ok(tables)
    }

    /// Go `Mutator.IterTables`, stopping at the first callback error.
    pub fn iter_tables(
        &self,
        database_id: i64,
        mut visit: impl FnMut(&TableInfo) -> Result<()>,
    ) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        structure.h_get_iter(&database_field, &mut |pair| {
            if !pair.field.starts_with(key::TABLE_PREFIX.as_bytes()) {
                return Ok(());
            }
            let table = value::parse_table_info(&pair.value, database_id)?;
            visit(&table)
        })
    }

    /// Go `Mutator.GetMetasByDBID`.
    pub fn get_metas_by_dbid(&self, database_id: i64) -> Result<Vec<HashPair>> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        structure.h_get_all(&database_field)
    }

    /// Go `Mutator.ListSimpleTables`.
    pub fn list_simple_tables(&self, database_id: i64) -> Result<Vec<TableNameInfo>> {
        self.get_metas_by_dbid(database_id)?
            .into_iter()
            .filter(|pair| pair.field.starts_with(key::TABLE_PREFIX.as_bytes()))
            .map(|pair| fast_unmarshal_table_name_info(&pair.value))
            .collect()
    }

    /// Go `GetTableInfoWithAttributes`.
    pub fn get_table_info_with_attributes(
        &self,
        database_id: i64,
        filters: &[MustLoadFilterAttr<'_>],
    ) -> Result<Vec<TableInfo>> {
        self.get_metas_by_dbid(database_id)?
            .into_iter()
            .filter(|pair| pair.field.starts_with(b"Table"))
            .filter(|pair| table_info_must_load_with_filters(&pair.value, false, filters))
            .map(|pair| value::parse_table_info(&pair.value, database_id))
            .collect()
    }

    /// Go `Mutator.GetAllNameToIDAndTheMustLoadedTableInfo`.
    pub fn get_all_name_to_id_and_the_must_loaded_table_info(
        &self,
        database_id: i64,
    ) -> Result<NameToIdAndMustLoadedTableInfo> {
        let id_regex = regex::bytes::Regex::new(r#""id":(\d+)"#)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        let name_regex = regex::bytes::Regex::new(NAME_EXTRACT_REGEXP)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        let mut names = BTreeMap::new();
        let mut must_load = Vec::new();
        for pair in self.get_metas_by_dbid(database_id)? {
            if !pair.field.starts_with(b"Table") {
                continue;
            }
            // Go indexes captures without checking their length; malformed
            // stored table JSON therefore panics at this fast path.
            let id_capture = id_regex.captures(&pair.value).unwrap();
            let name_capture = name_regex.captures(&pair.value).unwrap();
            let id = value::parse_int_value(&id_capture[1])?;
            names.insert(unescape_name_bytes(&name_capture[1]), id);
            if is_table_info_must_load(&pair.value) {
                must_load.push(value::parse_table_info(&pair.value, database_id)?);
            }
        }
        Ok((names, must_load))
    }

    /// Go `Mutator.DropTableOrView`.
    pub fn drop_table_or_view(&self, database_id: i64, table_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        if structure.h_get(key::DBS, &database_field)?.is_none() {
            return Err(MetaError::DatabaseNotExists);
        }
        let table_field = key::table_key(table_id);
        if structure.h_get(&database_field, &table_field)?.is_none() {
            return Err(MetaError::TableNotExists);
        }
        structure.h_del(&database_field, &[&table_field])
    }

    /// Go `Mutator.DropSequence`.
    pub fn drop_sequence(&self, database_id: i64, table_id: i64) -> Result<()> {
        self.drop_table_or_view(database_id, table_id)?;
        self.auto_ids(database_id, table_id).delete()?;
        self.auto_ids(database_id, table_id)
            .sequence_value()
            .delete()
    }

    /// Go `Mutator.DropDatabase`; Go deliberately does not require existence.
    pub fn drop_database(&self, database_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        let mut structure = meta_structure(&mut *transaction);
        let database_field = key::db_key(database_id);
        structure.h_clear(&database_field)?;
        structure.h_del(key::DBS, &[&database_field])
    }

    /// Go `Mutator.SetBDRRole`.
    pub fn set_bdr_role(&self, role: &[u8]) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(key::BDR_ROLE, role)
    }

    /// Go `Mutator.GetBDRRole` as raw Go-string bytes.
    pub fn bdr_role(&self) -> Result<Vec<u8>> {
        let mut transaction = self.lock()?;
        Ok(meta_structure(&mut *transaction)
            .get(key::BDR_ROLE)?
            .unwrap_or_default())
    }

    /// Go `Mutator.ClearBDRRole`.
    pub fn clear_bdr_role(&self) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).clear(key::BDR_ROLE)
    }

    /// Go `Mutator.SetDDLTableVersion`.
    pub fn set_ddl_table_version(&self, version: DdlTableVersion) -> Result<()> {
        self.set_table_version(key::DDL_TABLE_VERSION, version.0)
    }

    /// Go `Mutator.SetNextGenBootTableVersion`.
    pub fn set_next_gen_boot_table_version(&self, version: NextGenBootTableVersion) -> Result<()> {
        self.set_table_version(key::BOOT_TABLE_VERSION, version.0)
    }

    fn set_table_version(&self, logical_key: &[u8], version: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(logical_key, &value::encode_int_value(version))
    }

    /// Go `Mutator.GetDDLTableVersion`.
    pub fn get_ddl_table_version(&self) -> Result<DdlTableVersion> {
        self.table_version(key::DDL_TABLE_VERSION)
            .map(DdlTableVersion)
    }

    /// Go `Mutator.GetNextGenBootTableVersion`.
    pub fn get_next_gen_boot_table_version(&self) -> Result<NextGenBootTableVersion> {
        self.table_version(key::BOOT_TABLE_VERSION)
            .map(NextGenBootTableVersion)
    }

    fn table_version(&self, logical_key: &[u8]) -> Result<i64> {
        let mut transaction = self.lock()?;
        let stored = meta_structure(&mut *transaction)
            .get(logical_key)?
            .unwrap_or_default();
        if stored.is_empty() {
            return Ok(0);
        }
        value::parse_int_value(&stored)
    }

    /// Go `Mutator.SetMetadataLock`.
    pub fn set_metadata_lock(&self, enabled: bool) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .set(key::METADATA_LOCK, if enabled { b"1" } else { b"0" })
    }

    /// Go `Mutator.GetMetadataLock`; `None` is Go's `isNull=true` result.
    pub fn get_metadata_lock(&self) -> Result<Option<bool>> {
        let mut transaction = self.lock()?;
        let stored = meta_structure(&mut *transaction)
            .get(key::METADATA_LOCK)?
            .unwrap_or_default();
        if stored.is_empty() {
            return Ok(None);
        }
        Ok(Some(stored == b"1"))
    }

    /// Go `Mutator.SetSchemaCacheSize`.
    pub fn set_schema_cache_size(&self, size: u64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .set(key::SCHEMA_CACHE_SIZE, size.to_string().as_bytes())
    }

    /// Go `Mutator.GetSchemaCacheSize`; `None` is Go's `isNull=true` result.
    pub fn schema_cache_size(&self) -> Result<Option<u64>> {
        let mut transaction = self.lock()?;
        let stored = meta_structure(&mut *transaction)
            .get(key::SCHEMA_CACHE_SIZE)?
            .unwrap_or_default();
        if stored.is_empty() {
            return Ok(None);
        }
        std::str::from_utf8(&stored)
            .map_err(|_| MetaError::InvalidUnsignedIntValue)?
            .parse()
            .map(Some)
            .map_err(|_| MetaError::InvalidUnsignedIntValue)
    }

    /// Go `Mutator.SetIngestMaxBatchSplitRanges`.
    pub fn set_ingest_max_batch_split_ranges(&self, setting: i64) -> Result<()> {
        self.set_decimal_setting(key::INGEST_MAX_BATCH_SPLIT_RANGES, setting)
    }

    /// Go `Mutator.GetIngestMaxBatchSplitRanges`.
    pub fn get_ingest_max_batch_split_ranges(&self) -> Result<Option<i64>> {
        self.decimal_setting(key::INGEST_MAX_BATCH_SPLIT_RANGES)
    }

    /// Go `Mutator.SetIngestMaxInflight`.
    pub fn set_ingest_max_inflight(&self, setting: i64) -> Result<()> {
        self.set_decimal_setting(key::INGEST_MAX_INFLIGHT, setting)
    }

    /// Go `Mutator.GetIngestMaxInflight`.
    pub fn get_ingest_max_inflight(&self) -> Result<Option<i64>> {
        self.decimal_setting(key::INGEST_MAX_INFLIGHT)
    }

    fn set_decimal_setting(&self, logical_key: &[u8], setting: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(logical_key, &value::encode_int_value(setting))
    }

    fn decimal_setting(&self, logical_key: &[u8]) -> Result<Option<i64>> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .get(logical_key)?
            .map(|stored| value::parse_int_value(&stored))
            .transpose()
    }

    /// Go `Mutator.SetIngestMaxSplitRangesPerSec`.
    pub fn set_ingest_max_split_ranges_per_sec(&self, setting: f64) -> Result<()> {
        self.set_float_setting(key::INGEST_MAX_SPLIT_RANGES_PER_SEC, setting)
    }

    /// Go `Mutator.GetIngestMaxSplitRangesPerSec`.
    pub fn get_ingest_max_split_ranges_per_sec(&self) -> Result<Option<f64>> {
        self.float_setting(key::INGEST_MAX_SPLIT_RANGES_PER_SEC)
    }

    /// Go `Mutator.SetIngestMaxPerSec`.
    pub fn set_ingest_max_per_sec(&self, setting: f64) -> Result<()> {
        self.set_float_setting(key::INGEST_MAX_PER_SEC, setting)
    }

    /// Go `Mutator.GetIngestMaxPerSec`.
    pub fn get_ingest_max_per_sec(&self) -> Result<Option<f64>> {
        self.float_setting(key::INGEST_MAX_PER_SEC)
    }

    fn set_float_setting(&self, logical_key: &[u8], setting: f64) -> Result<()> {
        let stored = tidb_go_strconv::format_float(setting, b'f', 2, 64);
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(logical_key, stored.as_bytes())
    }

    fn float_setting(&self, logical_key: &[u8]) -> Result<Option<f64>> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .get(logical_key)?
            .map(|stored| {
                std::str::from_utf8(&stored)
                    .map_err(|_| MetaError::InvalidFloatValue)?
                    .parse()
                    .map_err(|_| MetaError::InvalidFloatValue)
            })
            .transpose()
    }

    /// Go `Mutator.SetDXFScheduleTuneFactors`.
    pub fn set_dxf_schedule_tune_factors(
        &self,
        keyspace: &str,
        factors: &TtlTuneFactors,
    ) -> Result<()> {
        let encoded = tidb_model::serde_helpers::to_go_json(factors)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_set(
            key::DXF_SCHEDULE_TUNE,
            keyspace.as_bytes(),
            &encoded,
        )
    }

    /// Go `Mutator.GetDXFScheduleTuneFactors`.
    pub fn get_dxf_schedule_tune_factors(&self, keyspace: &str) -> Result<Option<TtlTuneFactors>> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .h_get(key::DXF_SCHEDULE_TUNE, keyspace.as_bytes())?
            .map(|encoded| {
                serde_json::from_slice(&encoded)
                    .map_err(|error| MetaError::InvalidJson(error.to_string()))
            })
            .transpose()
    }

    /// Go `Mutator.GetRUStats`.
    pub fn get_ru_stats(&self) -> Result<Option<RuStats>> {
        let mut transaction = self.lock()?;
        let Some(encoded) = meta_structure(&mut *transaction).get(key::REQUEST_UNIT_STATS)?
        else {
            return Ok(None);
        };
        serde_json::from_slice::<Option<RuStats>>(&encoded)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))
    }

    /// Go `Mutator.SetRUStats`; `None` stores JSON `null` exactly as Go does
    /// for a nil `*RUStats`.
    pub fn set_ru_stats(&self, stats: Option<&RuStats>) -> Result<()> {
        let encoded = tidb_model::serde_helpers::to_go_json(&stats)
            .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(key::REQUEST_UNIT_STATS, &encoded)
    }

    /// Go `Mutator.GetLegacyECDSASessionTokenDisabled`: whether legacy ECDSA
    /// session tokens have been permanently disabled. A missing key preserves
    /// upgrade compatibility.
    pub fn get_legacy_ecdsa_session_token_disabled(&self) -> Result<bool> {
        let mut transaction = self.lock()?;
        Ok(meta_structure(&mut *transaction).get_int64(key::LEGACY_ECDSA_SESSION_TOKEN_DISABLED)? == 1)
    }

    /// Go `Mutator.SetLegacyECDSASessionTokenDisabled`: permanently disables
    /// legacy ECDSA session tokens. The transition is one-way and repeated
    /// writes are safe.
    pub fn set_legacy_ecdsa_session_token_disabled(&self) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(key::LEGACY_ECDSA_SESSION_TOKEN_DISABLED, b"1")
    }

    /// Go `Mutator.GetBootstrapVersion`.
    pub fn get_bootstrap_version(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::BOOTSTRAP)
    }

    /// Go `Mutator.FinishBootstrap`.
    pub fn finish_bootstrap(&self, version: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).set(key::BOOTSTRAP, &value::encode_int_value(version))
    }

    /// Go `Mutator.GetStarterBootstrapVersion`.
    pub fn get_starter_bootstrap_version(&self) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).get_int64(key::STARTER_BOOTSTRAP)
    }

    /// Go `Mutator.FinishStarterBootstrap`.
    pub fn finish_starter_bootstrap(&self, version: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .set(key::STARTER_BOOTSTRAP, &value::encode_int_value(version))
    }

    /// Go `Mutator.GetSchemaDiff`.
    pub fn schema_diff(&self, schema_version: i64) -> Result<Option<SchemaDiff>> {
        let mut transaction = self.lock()?;
        let start_time = std::time::Instant::now();
        let stored = meta_structure(&mut *transaction).get(&key::schema_diff_key(schema_version));
        tidb_metrics::meta::observe_operation(&tidb_metrics::meta::META_OPERATION_DURATION, tidb_metrics::meta::GET_SCHEMA_DIFF, &stored, start_time);
        value::get_schema_diff(&stored?.unwrap_or_default())
    }

    /// Go `Mutator.SetSchemaDiff`.
    pub fn set_schema_diff(&self, diff: &SchemaDiff) -> Result<()> {
        let mut transaction = self.lock()?;
        let data = value::serialize_schema_diff(diff)?;
        let start_time = std::time::Instant::now();
        let result = meta_structure(&mut *transaction).set(&key::schema_diff_key(diff.version), &data);
        tidb_metrics::meta::observe_operation(&tidb_metrics::meta::META_OPERATION_DURATION, tidb_metrics::meta::SET_SCHEMA_DIFF, &result, start_time);
        result
    }

    /// Go test-only `DDLJobHistoryKey`.
    pub fn ddl_job_history_key(&self, job_id: i64) -> Vec<u8> {
        key::ddl_job_history_kv_key(job_id)
    }

    /// Go `Mutator.addHistoryDDLJob` / `AddHistoryDDLJob`.
    pub fn add_history_ddl_job<J: DdlJobCodec>(
        &self,
        job: &mut J,
        update_raw_args: bool,
    ) -> Result<()> {
        let encoded = job.encode(update_raw_args)?;
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_set(
            key::DDL_JOB_HISTORY,
            &key::job_id_key(job.id()),
            &encoded,
        )
    }

    /// Go `Mutator.getHistoryDDLJob` / `GetHistoryDDLJob`.
    pub fn get_history_ddl_job<J: DdlJobCodec>(&self, job_id: i64) -> Result<Option<J>> {
        let mut transaction = self.lock()?;
        let start_time = std::time::Instant::now();
        let job = meta_structure(&mut *transaction)
            .h_get(key::DDL_JOB_HISTORY, &key::job_id_key(job_id))
            .and_then(|encoded| encoded.map(|encoded| J::decode(&encoded)).transpose());
        tidb_metrics::meta::observe_operation(&tidb_metrics::meta::META_OPERATION_DURATION, tidb_metrics::meta::GET_HISTORY_DDL_JOB, &job, start_time);
        job
    }

    /// Go `Mutator.GetHistoryDDLCount`.
    pub fn get_history_ddl_count(&self) -> Result<u64> {
        let mut transaction = self.lock()?;
        let count = meta_structure(&mut *transaction)
            .h_get_all(key::DDL_JOB_HISTORY)?
            .len();
        u64::try_from(count).map_err(|_| MetaError::Storage("history count overflow".to_owned()))
    }

    /// Go `Mutator.GetLastHistoryDDLJobsIterator`.
    pub fn get_last_history_ddl_jobs_iterator<J: DdlJobCodec>(&self) -> Result<HistoryDdlJobIterator<J>> {
        self.history_ddl_jobs_from_field(None, BTreeSet::new(), BTreeSet::new())
    }

    /// Go `Mutator.GetLastHistoryDDLJobsIteratorWithFilter` (5f929142dfb): a
    /// positive `min_job_id` bounds the reverse scan
    /// (`NewHashReverseIterWithLowerBound`), so older history is never read.
    pub fn get_last_history_ddl_jobs_iterator_with_filter<J: DdlJobCodec>(
        &self,
        schema_names: BTreeSet<String>,
        table_names: BTreeSet<String>,
        min_job_id: i64,
    ) -> Result<HistoryDdlJobIterator<J>> {
        if min_job_id <= 0 {
            return self.history_ddl_jobs_from_field(None, schema_names, table_names);
        }
        let mut transaction = self.lock()?;
        let prefix = encode_meta_key_prefix(key::DDL_JOB_HISTORY);
        let lower = encode_meta_key(key::DDL_JOB_HISTORY, &key::job_id_key(min_job_id));
        let iterator = transaction.reverse_scan_prefix_with_lower_bound(&prefix, Some(&lower))?;
        Ok(HistoryDdlJobIterator {
            iterator,
            schema_names,
            table_names,
            marker: std::marker::PhantomData,
        })
    }

    /// Go `Mutator.GetHistoryDDLJobsIterator`, inclusive of `start_job_id`.
    pub fn get_history_ddl_jobs_iterator<J: DdlJobCodec>(
        &self,
        start_job_id: i64,
    ) -> Result<HistoryDdlJobIterator<J>> {
        self.history_ddl_jobs_from_field(
            Some(key::job_id_key(start_job_id)),
            BTreeSet::new(),
            BTreeSet::new(),
        )
    }

    fn history_ddl_jobs_from_field<J: DdlJobCodec>(
        &self,
        start_field: Option<[u8; 8]>,
        schema_names: BTreeSet<String>,
        table_names: BTreeSet<String>,
    ) -> Result<HistoryDdlJobIterator<J>> {
        let mut transaction = self.lock()?;
        let prefix = encode_meta_key_prefix(key::DDL_JOB_HISTORY);
        let upper = start_field
            .as_ref()
            .map(|field| encode_meta_key(key::DDL_JOB_HISTORY, field));
        let iterator = transaction.reverse_scan_prefix(&prefix, upper.as_deref())?;
        Ok(HistoryDdlJobIterator {
            iterator,
            schema_names,
            table_names,
            marker: std::marker::PhantomData,
        })
    }

    /// Increments one row-ID allocator field. This is the source operation
    /// reached through Go `GetAutoIDAccessors(...).RowID().Inc(...)`.
    pub fn increment_row_id(&self, database_id: i64, table_id: i64, step: i64) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_inc(
            &key::db_key(database_id),
            &key::auto_table_id_key(table_id),
            step,
        )
    }

    /// Reads one row-ID allocator field; missing fields are zero.
    pub fn row_id(&self, database_id: i64, table_id: i64) -> Result<i64> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction)
            .h_get_int64(&key::db_key(database_id), &key::auto_table_id_key(table_id))
    }

    /// Deletes one row-ID allocator field.
    pub fn delete_row_id(&self, database_id: i64, table_id: i64) -> Result<()> {
        let mut transaction = self.lock()?;
        meta_structure(&mut *transaction).h_del(
            &key::db_key(database_id),
            &[&key::auto_table_id_key(table_id)],
        )
    }
}

/// Go `autoIDAccessors`, returned by `Mutator.GetAutoIDAccessors`.
pub struct AutoIdAccessors<T> {
    meta: Mutator<T>,
    database_id: i64,
    table_id: i64,
}

impl<T: MetaTransaction> AutoIdAccessors<T> {
    /// Reads row, separate increment, and random IDs in Go's order.
    pub fn get(&self) -> Result<AutoIdGroup> {
        Ok(AutoIdGroup {
            row_id: self.row_id().get()?,
            increment_id: self
                .increment_id(tidb_model::table_info::TABLE_INFO_VERSION5)
                .get()?,
            random_id: self.random_id().get()?,
        })
    }

    /// Writes row, separate increment, and random IDs in Go's order.
    pub fn put(&self, values: AutoIdGroup) -> Result<()> {
        self.row_id().put(values.row_id)?;
        self.increment_id(tidb_model::table_info::TABLE_INFO_VERSION5)
            .put(values.increment_id)?;
        self.random_id().put(values.random_id)
    }

    /// Deletes row, separate increment, and random IDs in Go's order.
    pub fn delete(&self) -> Result<()> {
        self.row_id().delete()?;
        self.increment_id(tidb_model::table_info::TABLE_INFO_VERSION5)
            .delete()?;
        self.random_id().delete()
    }

    /// Go `RowID`.
    pub fn row_id(&self) -> AutoIdAccessor<T> {
        self.accessor(AutoIdKind::Row)
    }

    /// Go `IncrementID`; table versions before 5 share the row-ID field.
    pub fn increment_id(&self, table_version: u16) -> AutoIdAccessor<T> {
        if table_version < tidb_model::table_info::TABLE_INFO_VERSION5 {
            self.row_id()
        } else {
            self.accessor(AutoIdKind::Increment)
        }
    }

    /// Go `RandomID`.
    pub fn random_id(&self) -> AutoIdAccessor<T> {
        self.accessor(AutoIdKind::Random)
    }

    /// Go `SequenceValue`.
    pub fn sequence_value(&self) -> AutoIdAccessor<T> {
        self.accessor(AutoIdKind::SequenceValue)
    }

    /// Go `SequenceCycle`.
    pub fn sequence_cycle(&self) -> AutoIdAccessor<T> {
        self.accessor(AutoIdKind::SequenceCycle)
    }

    fn accessor(&self, kind: AutoIdKind) -> AutoIdAccessor<T> {
        AutoIdAccessor {
            meta: self.meta.clone(),
            database_id: self.database_id,
            table_id: self.table_id,
            kind,
        }
    }
}

#[derive(Clone, Copy)]
enum AutoIdKind {
    Row,
    Increment,
    Random,
    SequenceValue,
    SequenceCycle,
}

/// One Go `autoIDAccessor` selected from [`AutoIdAccessors`].
pub struct AutoIdAccessor<T> {
    meta: Mutator<T>,
    database_id: i64,
    table_id: i64,
    kind: AutoIdKind,
}

impl<T: MetaTransaction> AutoIdAccessor<T> {
    fn field(&self) -> Vec<u8> {
        match self.kind {
            AutoIdKind::Row => key::auto_table_id_key(self.table_id),
            AutoIdKind::Increment => key::auto_increment_id_key(self.table_id),
            AutoIdKind::Random => key::auto_random_table_id_key(self.table_id),
            AutoIdKind::SequenceValue => key::sequence_key(self.table_id),
            AutoIdKind::SequenceCycle => key::sequence_cycle_key(self.table_id),
        }
    }

    /// Go `AutoIDAccessor.Get`.
    pub fn get(&self) -> Result<i64> {
        let mut transaction = self.meta.lock()?;
        meta_structure(&mut *transaction)
            .h_get_int64(&key::db_key(self.database_id), &self.field())
    }

    /// Go `AutoIDAccessor.Put`.
    pub fn put(&self, value: i64) -> Result<()> {
        let mut transaction = self.meta.lock()?;
        meta_structure(&mut *transaction).h_set(
            &key::db_key(self.database_id),
            &self.field(),
            &value::encode_int_value(value),
        )
    }

    /// Go `AutoIDAccessor.Inc`. Database and table existence are deliberately
    /// not checked because rename races make those checks invalid in Go.
    pub fn increment(&self, step: i64) -> Result<i64> {
        let mut transaction = self.meta.lock()?;
        meta_structure(&mut *transaction).h_inc(
            &key::db_key(self.database_id),
            &self.field(),
            step,
        )
    }

    /// Go `AutoIDAccessor.CopyTo`; zero is deliberately not copied.
    pub fn copy_to(&self, database_id: i64, table_id: i64) -> Result<()> {
        let current = self.get()?;
        if current == 0 {
            return Ok(());
        }
        let field = match self.kind {
            AutoIdKind::Row => key::auto_table_id_key(table_id),
            AutoIdKind::Increment => key::auto_increment_id_key(table_id),
            AutoIdKind::Random => key::auto_random_table_id_key(table_id),
            AutoIdKind::SequenceValue => key::sequence_key(table_id),
            AutoIdKind::SequenceCycle => key::sequence_cycle_key(table_id),
        };
        let mut transaction = self.meta.lock()?;
        meta_structure(&mut *transaction).h_set(
            &key::db_key(database_id),
            &field,
            &value::encode_int_value(current),
        )
    }

    /// Go `AutoIDAccessor.Del`.
    pub fn delete(&self) -> Result<()> {
        let mut transaction = self.meta.lock()?;
        meta_structure(&mut *transaction).h_del(&key::db_key(self.database_id), &[&self.field()])
    }
}

include!("transaction_rules.rs");
