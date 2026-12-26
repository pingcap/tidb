// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/infoschema/infoschema_v2.go`. Versioned indexes retain identities;
//! SIEVE alone retains ordinary table objects. Every miss uses the reader TS.
use crate::{cluster_catalog::ClusterCatalogError, sieve::Sieve, TableEntry};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_ast::CiString;
use tidb_hack::GoToLower;
use tidb_model::db::DBInfo;
use tidb_model::table::ReferredFKInfo;
use tidb_model::table_info::TableInfo;
use tidb_model::GoShared;

/// Go `tableItem`.
#[derive(Clone, Debug)]
pub struct TableItem {
    /// Go `dbName`.
    pub db_name: CiString,
    /// Go `dbID`.
    pub db_id: i64,
    /// Go `tableName`.
    pub table_name: CiString,
    /// Go `tableID`.
    pub table_id: i64,
    /// Go `schemaVersion`.
    pub schema_version: i64,
}
/// Go `tableCacheKey`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TableCacheKey {
    /// Go `tableID`.
    pub table_id: i64,
    /// Go `schemaVersion`.
    pub schema_version: i64,
}

/// Go `table.Table` and `Meta()`, including views/sequences whose Rust entry
/// has a separate representation. Both are dropped by cache eviction.
#[derive(Clone, Debug)]
pub struct CachedTable {
    /// Go `Info`.
    pub info: GoShared<TableInfo>,
    /// Go `table.Table`.
    pub table: Arc<TableEntry>,
    /// The entry's charged size in the cache.
    pub size: u64,
}

/// Go's requirement.Store().GetSnapshot(ts), meta reader, and table factory.
/// Implementations must read at exactly `ts`, with Go's 3000ms meta timeout.
pub trait TableLoader: Send + Sync {
    /// Go `infoschemaV2.loadTableInfo`'s GetTable and tableFromMeta.
    fn load_table(
        &self,
        db_id: i64,
        table_id: i64,
        ts: u64,
    ) -> Result<CachedTable, ClusterCatalogError>;
    /// Go `infoschemaV2.SchemaTableInfos`'s ListTables (does not refill).
    fn list_tables(
        &self,
        db_id: i64,
        ts: u64,
    ) -> Result<Vec<GoShared<TableInfo>>, ClusterCatalogError>;
}

// Tombstones retain their identity payload, as Go tableItem does, so GC can
// remove the matching by-ID entry even after a drop or full-load reset.
#[derive(Clone, Debug)]
struct Versions<K, V>(BTreeMap<(K, i64), VersionRecord<V>>);
#[derive(Clone, Debug)]
struct VersionRecord<V> {
    value: Option<V>,
    tomb: bool,
}
/// A `by_name` index key, `((schema, table), version)`, as the borrowed
/// form a lookup builds without copying the names.
trait NameVersionKey {
    fn parts(&self) -> (&str, &str, i64);
}
impl NameVersionKey for ((String, String), i64) {
    fn parts(&self) -> (&str, &str, i64) {
        (&self.0 .0, &self.0 .1, self.1)
    }
}
struct NameVersionRef<'a>(&'a str, &'a str, i64);
impl NameVersionKey for NameVersionRef<'_> {
    fn parts(&self) -> (&str, &str, i64) {
        (self.0, self.1, self.2)
    }
}
impl<'a> std::borrow::Borrow<dyn NameVersionKey + 'a> for ((String, String), i64) {
    fn borrow(&self) -> &(dyn NameVersionKey + 'a) {
        self
    }
}
// The owned key's order: the tuple's, field by field.
impl PartialEq for dyn NameVersionKey + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for dyn NameVersionKey + '_ {}
impl PartialOrd for dyn NameVersionKey + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for dyn NameVersionKey + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.parts().cmp(&other.parts())
    }
}
impl<V: Clone> Versions<(String, String), V> {
    /// [`Self::get`] by borrowed, already-lowercased names.
    fn get_by_name(&self, schema: &str, table: &str, version: i64) -> Option<V> {
        let bound = NameVersionRef(schema, table, version);
        let ((found, _), value) = self
            .0
            .range::<dyn NameVersionKey, _>((
                std::ops::Bound::Unbounded,
                std::ops::Bound::Included(&bound as &dyn NameVersionKey),
            ))
            .next_back()?;
        (found.0 == schema && found.1 == table && !value.tomb)
            .then(|| value.value.clone())
            .flatten()
    }
}
impl<K: Ord + Clone, V: Clone> Default for Versions<K, V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}
impl<K: Ord + Clone, V: Clone> Versions<K, V> {
    fn set(&mut self, key: K, version: i64, value: Option<V>) {
        let tomb = value.is_none();
        self.0.insert((key, version), VersionRecord { value, tomb });
    }
    fn get(&self, key: &K, version: i64) -> Option<V> {
        let ((found, _), value) = self.0.range(..=(key.clone(), version)).next_back()?;
        (found == key && !value.tomb)
            .then(|| value.value.clone())
            .flatten()
    }
    fn visible(&self, version: i64) -> Vec<(K, V)> {
        let mut last = None;
        self.0
            .iter()
            .rev()
            .filter_map(|((key, ver), value)| {
                if *ver > version || last.as_ref() == Some(key) {
                    return None;
                }
                last = Some(key.clone());
                (!value.tomb)
                    .then(|| {
                        value
                            .value
                            .as_ref()
                            .map(|value| (key.clone(), value.clone()))
                    })
                    .flatten()
            })
            .collect()
    }
    /// Go reset*BeforeFullLoad: tomb every known identity at the new version.
    fn reset(&mut self, version: i64) {
        let keys: std::collections::BTreeSet<_> =
            self.0.keys().map(|(key, _)| key.clone()).collect();
        for key in keys {
            self.set(key, version, None);
        }
    }
    /// Go `gcVisitOldItems`: walking each key's records newest first, a
    /// record older than `cut` whose newer neighbour of the same key is also
    /// older than `cut` is collected. That keeps every key's pivot (its
    /// newest record below `cut`), which readers in `[cut, next change)`
    /// still need, unless the pivot is a tombstone with nothing older left.
    /// Collected keys reach `on_batch` `batch_size` at a time; it returns
    /// whether to go on.
    fn gc_visit_old_keys(
        &self,
        cut: i64,
        batch_size: usize,
        on_batch: impl FnMut(Vec<(K, i64)>) -> bool,
    ) {
        struct Batcher<K, F> {
            dels: Vec<(K, i64)>,
            batch_size: usize,
            on_batch: F,
            tomb_pivot: Option<(K, i64)>,
        }
        impl<K, F: FnMut(Vec<(K, i64)>) -> bool> Batcher<K, F> {
            fn append_del(&mut self, key: (K, i64)) -> bool {
                self.dels.push(key);
                self.dels.len() < self.batch_size || (self.on_batch)(std::mem::take(&mut self.dels))
            }
            fn flush_tomb_pivot(&mut self) -> bool {
                match self.tomb_pivot.take() {
                    Some(pivot) => self.append_del(pivot),
                    None => true,
                }
            }
        }
        let mut batcher = Batcher { dels: Vec::new(), batch_size, on_batch, tomb_pivot: None };
        let mut prev: Option<(&K, i64)> = None;
        for ((key, ver), record) in self.0.iter().rev() {
            let in_same_group = prev.is_some_and(|(prev_key, _)| prev_key == key);
            if !in_same_group && !batcher.flush_tomb_pivot() {
                return;
            }
            if *ver < cut {
                if in_same_group && prev.is_some_and(|(_, prev_ver)| prev_ver < cut) {
                    if !batcher.append_del((key.clone(), *ver)) {
                        return;
                    }
                } else if record.tomb {
                    batcher.tomb_pivot = Some((key.clone(), *ver));
                }
            }
            prev = Some((key, *ver));
        }
        if batcher.flush_tomb_pivot() && !batcher.dels.is_empty() {
            (batcher.on_batch)(batcher.dels);
        }
    }
    /// Go `gcDrainBTree`: removes the records [`Self::gc_visit_old_keys`]
    /// collects -- one batch, or every batch when `drain_all` -- and returns
    /// them. One write lock covers the scan and the removal, so no live
    /// record can replace a collected key in between.
    fn gc_drain(&mut self, cut: i64, batch_size: usize, drain_all: bool) -> Vec<((K, i64), VersionRecord<V>)> {
        let mut keys = Vec::new();
        self.gc_visit_old_keys(cut, batch_size, |batch| {
            keys.extend(batch);
            drain_all
        });
        keys.into_iter()
            .filter_map(|key| self.0.remove(&key).map(|record| (key, record)))
            .collect()
    }
}

/// Go `gcBatchSize`.
const GC_BATCH_SIZE: usize = 1024;

impl<K: Ord + Clone> Versions<K, TableItem> {
    fn tomb(&mut self, key: K, version: i64) {
        let value = self
            .0
            .range(..=(key.clone(), version))
            .next_back()
            .filter(|((found, _), _)| *found == key)
            .and_then(|(_, old)| old.value.clone());
        self.0
            .insert((key, version), VersionRecord { value, tomb: true });
    }
    fn reset_items(&mut self, version: i64) {
        let keys: std::collections::BTreeSet<_> =
            self.0.keys().map(|(key, _)| key.clone()).collect();
        for key in keys {
            self.tomb(key, version);
        }
    }
}

#[derive(Debug, Default)]
struct Indexes {
    by_name: Versions<(String, String), TableItem>,
    by_id: Versions<i64, TableItem>,
    schema_map: Versions<String, GoShared<DBInfo>>,
    schema_id2name: Versions<i64, String>,
    pid2tid: Versions<i64, i64>,
    // Go infoSchema.globalTemporaryTableIDs, retained across V2 images.
    global_temporary_tables: Versions<i64, TableItem>,
    table_info_resident: Versions<(String, i64), GoShared<TableInfo>>,
    referred_foreign_keys: Versions<(String, String), Vec<ReferredFKInfo>>,
    specials: HashMap<String, (GoShared<DBInfo>, HashMap<String, Arc<CachedTable>>)>,
}

/// Go `Data`: shared by current and historical InfoSchemaV2 images.
#[derive(Debug)]
pub struct Data {
    /// Read by every statement's table lookups, written by schema changes.
    indexes: tidb_goruntime::sync::ShardedRwLock<Indexes>,
    /// Go `tableCache`.
    pub table_cache: Sieve<TableCacheKey, Arc<CachedTable>>,
    /// Go `recentMinTS`: the minimum ts of the recent used infoschema
    pub recent_min_ts: AtomicU64,
    /// Go `Data.recentMinTSLowerLimit`: readers at or below it (older than
    /// `tidb_gc_max_wait_time`) no longer hold the GC safe point back.
    pub recent_min_ts_lower_limit: AtomicU64,
    // Go singleflight.Group: concurrent callers share a result, including
    // no-refill requests and errors. Finished calls are removed immediately.
    loads: Mutex<HashMap<(i64, i64, i64), Arc<LoadCall>>>,
}
#[derive(Debug, Default)]
struct LoadCall {
    result: Mutex<Option<Result<Arc<CachedTable>, ClusterCatalogError>>>,
    ready: tidb_goruntime::sync::Condvar,
}
impl Default for Data {
    fn default() -> Self {
        Self::new()
    }
}
impl Data {
    /// Go `NewData` (initial capacity 1GiB; Builder sets the configured size).
    pub fn new() -> Self {
        let table_cache = Sieve::new(1024 * 1024 * 1024);
        table_cache.set_status_hook(Arc::new(crate::sieve::MetricsHook::new()));
        Self {
            indexes: tidb_goruntime::sync::ShardedRwLock::new(Indexes::default()),
            table_cache,
            recent_min_ts: AtomicU64::new(0),
            recent_min_ts_lower_limit: AtomicU64::new(0),
            loads: Mutex::new(HashMap::new()),
        }
    }
    pub(crate) fn table_item_version(&self, id: i64, version: i64) -> Option<i64> {
        self.indexes
            .read()
            .unwrap()
            .by_id
            .get(&id, version)
            .map(|item| item.schema_version)
    }
    /// Go `Data.CacheCapacity`.
    pub fn cache_capacity(&self) -> u64 {
        self.table_cache.capacity()
    }
    /// Go `Data.SetCacheCapacity`.
    pub fn set_cache_capacity(&self, capacity: u64) {
        self.table_cache.set_capacity_and_wait_evict(capacity);
    }
    /// Go `Data.addDB`: Deprecated.Tables must not retain evictable tables.
    pub fn add_db(&self, version: i64, mut db: DBInfo) {
        db.deprecated_tables = Default::default();
        let name = db.name.lowercase().to_owned();
        let mut idx = self.indexes.write().unwrap();
        idx.schema_id2name.set(db.id, version, Some(name.clone()));
        idx.schema_map.set(name, version, Some(GoShared::new(db)));
    }
    /// Go `Data.deleteDB`.
    pub fn delete_db(&self, db: &DBInfo, version: i64) {
        let mut idx = self.indexes.write().unwrap();
        idx.schema_map
            .set(db.name.lowercase().into(), version, None);
        idx.schema_id2name.set(db.id, version, None);
    }
    /// Go `Data.addSpecialDB`.
    pub fn add_special_db(&self, db: GoShared<DBInfo>, tables: HashMap<String, Arc<CachedTable>>) {
        let name = db.read().name.lowercase().to_owned();
        self.indexes
            .write()
            .unwrap()
            .specials
            .entry(name)
            .or_insert((db, tables));
    }
    /// Whether `add_special_db` has already registered `name` (lowercased).
    pub(crate) fn has_special_db(&self, name: &str) -> bool {
        self.indexes.read().unwrap().specials.contains_key(name)
    }
    /// Go `Data.addTableItem` for ordinary names during a V2 full load.
    pub fn add_table_item(&self, item: TableItem) {
        let mut idx = self.indexes.write().unwrap();
        idx.by_name.set(
            (
                item.db_name.lowercase().into(),
                item.table_name.lowercase().into(),
            ),
            item.schema_version,
            Some(item.clone()),
        );
        idx.by_id
            .set(item.table_id, item.schema_version, Some(item));
    }
    /// Go `Data.add`, including partition and resident special-attribute indexes.
    pub fn add(&self, item: TableItem, table: CachedTable) {
        self.add_table_info(item.clone(), table.info.clone());
        self.table_cache.set(
            TableCacheKey {
                table_id: item.table_id,
                schema_version: item.schema_version,
            },
            Arc::new(table.clone()),
            table.size,
        );
    }
    /// Go `Builder.InitWithDBInfos` V2: populate identity and resident indexes
    /// without retaining ordinary TableInfo or constructing table.Table.
    pub fn add_table_info(&self, item: TableItem, info: GoShared<TableInfo>) {
        let mut idx = self.indexes.write().unwrap();
        let ver = item.schema_version;
        idx.by_name.set(
            (
                item.db_name.lowercase().into(),
                item.table_name.lowercase().into(),
            ),
            ver,
            Some(item.clone()),
        );
        idx.by_id.set(item.table_id, ver, Some(item.clone()));
        let ti = info.read();
        if ti.temp_table_type == tidb_model::TempTableType::GLOBAL {
            idx.global_temporary_tables
                .set(item.table_id, ver, Some(item.clone()));
        }
        if let Some(pi) = ti.get_partition_info() {
            for id in pi.read().definitions.map_visible(|d| d.id) {
                idx.pid2tid.set(id, ver, Some(item.table_id));
            }
        }
        if has_special_attributes(&ti) {
            idx.table_info_resident.set(
                (item.db_name.lowercase().into(), item.table_id),
                ver,
                Some(info.clone()),
            );
        }
        drop(ti);
        drop(idx);
        self.add_referred_foreign_keys(&item.db_name, &info.read(), ver);
    }
    /// Go `Data.remove` and `Builder.applyDropTableV2` partition tombstones.
    pub fn remove(&self, item: &TableItem, version: i64) {
        let mut idx = self.indexes.write().unwrap();
        idx.by_name.tomb(
            (
                item.db_name.lowercase().into(),
                item.table_name.lowercase().into(),
            ),
            version,
        );
        idx.by_id.tomb(item.table_id, version);
        idx.global_temporary_tables
            .set(item.table_id, version, None);
        // Go `hasTableInfoResident`: only a table with a resident record
        // gets its tombstone, so ordinary tables leave no history there.
        let resident = (item.db_name.lowercase().to_owned(), item.table_id);
        if idx.table_info_resident.get(&resident, version).is_some() {
            idx.table_info_resident.set(resident, version, None);
        }
        for (pid, tid) in idx.pid2tid.visible(version) {
            if tid == item.table_id {
                idx.pid2tid.set(pid, version, None);
            }
        }
        drop(idx);
        self.table_cache.remove(&TableCacheKey {
            table_id: item.table_id,
            schema_version: version,
        });
    }
    /// Go `Data.getTableReferredForeignKeys`.
    pub fn get_table_referred_foreign_keys(
        &self,
        schema: &str,
        table: &str,
        version: i64,
    ) -> Vec<ReferredFKInfo> {
        self.indexes
            .read()
            .unwrap()
            .referred_foreign_keys
            .get(&(schema.into(), table.into()), version)
            .unwrap_or_default()
    }
    /// Go `Data.addReferredForeignKeys`.
    pub fn add_referred_foreign_keys(&self, schema: &CiString, table: &TableInfo, version: i64) {
        let mut idx = self.indexes.write().unwrap();
        for fk in table.foreign_keys.iter_deref() {
            let fk = fk.read();
            if fk.version < tidb_model::table::FK_VERSION1 {
                continue;
            }
            let key = (
                fk.ref_schema.lowercase().to_owned(),
                fk.ref_table.lowercase().to_owned(),
            );
            let mut refs = idx
                .referred_foreign_keys
                .get(&key, version)
                .unwrap_or_default();
            if refs
                .iter()
                .any(|r| same_reference(r, schema, &table.name, &fk.name))
            {
                continue;
            }
            refs.push(ReferredFKInfo {
                child_schema: schema.clone(),
                child_table: table.name.clone(),
                child_fk_name: fk.name.clone(),
                cols: fk.ref_cols.map_visible(Clone::clone).into(),
            });
            refs.sort_by(|a, b| {
                (
                    a.child_schema.lowercase(),
                    a.child_table.lowercase(),
                    a.child_fk_name.lowercase(),
                )
                    .cmp(&(
                        b.child_schema.lowercase(),
                        b.child_table.lowercase(),
                        b.child_fk_name.lowercase(),
                    ))
            });
            idx.referred_foreign_keys.set(key, version, Some(refs));
        }
    }
    /// Go `Data.deleteReferredForeignKeys`.
    pub fn delete_referred_foreign_keys(&self, schema: &CiString, table: &TableInfo, version: i64) {
        let mut idx = self.indexes.write().unwrap();
        for fk in table.foreign_keys.iter_deref() {
            let fk = fk.read();
            if fk.version < tidb_model::table::FK_VERSION1 {
                continue;
            }
            let key = (
                fk.ref_schema.lowercase().to_owned(),
                fk.ref_table.lowercase().to_owned(),
            );
            let mut refs = idx
                .referred_foreign_keys
                .get(&key, version)
                .unwrap_or_default();
            let before = refs.len();
            refs.retain(|r| !same_reference(r, schema, &table.name, &fk.name));
            if before != refs.len() {
                idx.referred_foreign_keys
                    .set(key, version, (!refs.is_empty()).then_some(refs));
            }
        }
    }
    /// Go `Data.resetBeforeFullLoad`.
    pub fn reset_before_full_load(&self, version: i64) {
        let mut idx = self.indexes.write().unwrap();
        idx.by_name.reset_items(version);
        idx.by_id.reset_items(version);
        idx.schema_map.reset(version);
        idx.schema_id2name.reset(version);
        idx.global_temporary_tables.reset(version);
        idx.pid2tid.reset(version);
        idx.table_info_resident.reset(version);
        idx.referred_foreign_keys.reset(version);
    }
    /// Go `Data.gcOldFKVersion`: one batch of old referred foreign keys.
    pub fn gc_old_fk_version(&self, version: i64) -> usize {
        let mut idx = self.indexes.write().unwrap();
        idx.referred_foreign_keys.gc_drain(version, GC_BATCH_SIZE, false).len()
    }
    /// Go `Data.GCOldVersion`: removes up to one batch of every index's
    /// records older than `version`; returns the count and the by-name size.
    pub fn gc_old_version(&self, version: i64) -> (usize, usize) {
        self.gc_old_version_inner(version, false)
    }
    /// Go `Data.gcOldVersionAll`: [`Self::gc_old_version`] drained to the
    /// end, as the background compaction runs it.
    pub fn gc_old_version_all(&self, version: i64) -> (usize, usize) {
        self.gc_old_version_inner(version, true)
    }
    /// Go `Data.gcOldVersion`.
    fn gc_old_version_inner(&self, version: i64, drain_all: bool) -> (usize, usize) {
        let mut idx = self.indexes.write().unwrap();
        let mut deleted = idx.by_name.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        let by_id = idx.by_id.gc_drain(version, GC_BATCH_SIZE, drain_all);
        deleted += by_id.len();
        deleted += idx.table_info_resident.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        deleted += idx.pid2tid.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        deleted += idx.schema_map.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        deleted += idx.schema_id2name.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        deleted += idx.referred_foreign_keys.gc_drain(version, GC_BATCH_SIZE, drain_all).len();
        // This index represents Go base infoSchema.globalTemporaryTableIDs.
        // Retain only history still reachable by a cached schema, just as the
        // Go base maps are released with their InfoSchema images.
        idx.global_temporary_tables.gc_drain(version, usize::MAX, true);
        let total = idx.by_name.0.len();
        drop(idx);
        // Go's by-ID batch callback: a collected live item's table leaves
        // the table cache with it.
        for ((table_id, schema_version), record) in by_id {
            if !record.tomb {
                self.table_cache.remove(&TableCacheKey { table_id, schema_version });
            }
        }
        (deleted, total)
    }
}

fn same_reference(r: &ReferredFKInfo, schema: &CiString, table: &CiString, fk: &CiString) -> bool {
    r.child_schema.lowercase() == schema.lowercase()
        && r.child_table.lowercase() == table.lowercase()
        && r.child_fk_name.lowercase() == fk.lowercase()
}
/// Go `infoschemacontext.HasSpecialAttributes`.
pub fn has_special_attributes(t: &TableInfo) -> bool {
    t.ttl_info.is_some()
        || t.tiflash_replica.is_some()
        || t.placement_policy_ref.is_some()
        || t.get_partition_info().is_some()
        || t.lock.is_some()
        || t.affinity.is_some()
}
/// Go `IsSpecialDB`.
pub fn is_special_db(name: &str) -> bool {
    matches!(
        name,
        "information_schema" | "performance_schema" | "metrics_schema"
    )
}

/// Go `infoschemaV2`: one schema version and read timestamp over shared Data.
#[derive(Clone)]
pub struct InfoSchemaV2 {
    /// Go `Data`: the versions' shared tables.
    pub data: Arc<Data>,
    /// Go `schemaMetaVersion`.
    pub schema_meta_version: i64,
    /// Go `ts`.
    pub ts: u64,
    /// Go `r` and `factory`: rebuilds an evicted table.
    pub loader: Arc<dyn TableLoader>,
}
impl std::fmt::Debug for InfoSchemaV2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InfoSchemaV2")
            .field("version", &self.schema_meta_version)
            .field("ts", &self.ts)
            .finish_non_exhaustive()
    }
}
impl InfoSchemaV2 {
    /// Go `NewInfoSchemaV2`.
    pub fn new(data: Arc<Data>, loader: Arc<dyn TableLoader>, version: i64, ts: u64) -> Self {
        Self {
            data,
            loader,
            schema_meta_version: version,
            ts,
        }
    }
    /// Go `infoschemaV2.CloneAndUpdateTS`.
    pub fn clone_and_update_ts(&self, ts: u64) -> Self {
        Self { ts, ..self.clone() }
    }
    /// Go `infoschemaV2.keepAlive`.
    pub fn keep_alive(&self) {
        if self.ts == 0 || self.ts <= self.data.recent_min_ts_lower_limit.load(Ordering::Acquire) {
            return;
        }
        if self.data.recent_min_ts.load(Ordering::Relaxed) > self.ts {
            self.data.recent_min_ts.fetch_min(self.ts, Ordering::AcqRel);
        }
    }
    /// Go `infoschemaV2.TableByName`'s resident identity lookup.
    pub fn table_item_by_name(&self, schema: &str, table: &str) -> Option<TableItem> {
        self.data.indexes.read().unwrap().by_name.get_by_name(
            &tidb_hack::go_to_lower_cow(schema),
            &tidb_hack::go_to_lower_cow(table),
            self.schema_meta_version,
        )
    }
    /// [`Self::table_cached`] for a lookup by name, which Go's
    /// `TableByName` times when the cache answers it.
    pub(crate) fn table_cached_by_name(&self, key: &TableCacheKey) -> bool {
        let start = std::time::Instant::now();
        let hit = self.table_cached(key);
        if hit {
            observe_table_by_name(start, TableLookup::Hit);
        }
        hit
    }
    /// Whether the table cache holds `key`, as a lookup: Go's
    /// `TableByName` hit (it marks the entry and counts the hit).
    pub(crate) fn table_cached(&self, key: &TableCacheKey) -> bool {
        self.data.table_cache.get(key).is_some()
    }
    /// Go `infoschemaV2.TableItemByID`.
    pub fn table_item_by_id(&self, id: i64) -> Option<TableItem> {
        if id <= 0 {
            return None;
        }
        self.keep_alive();
        self.data
            .indexes
            .read()
            .unwrap()
            .by_id
            .get(&id, self.schema_meta_version)
    }
    /// Go `infoschemaV2.IterateAllTableItems`.
    pub fn iterate_all_table_items(&self, mut visit: impl FnMut(TableItem) -> bool) {
        self.keep_alive();
        let items = self
            .data
            .indexes
            .read()
            .unwrap()
            .by_name
            .visible(self.schema_meta_version);
        for (_, item) in items {
            if !visit(item) {
                break;
            }
        }
    }
    /// Go `infoschemaV2.TableByName`; None uses Go's default refill=true.
    pub fn table_by_name(
        &self,
        schema: &str,
        table: &str,
        refill: Option<bool>,
    ) -> Result<Arc<CachedTable>, ClusterCatalogError> {
        let key = (tidb_hack::go_to_lower_cow(schema), tidb_hack::go_to_lower_cow(table));
        if is_special_db(&key.0) {
            return self
                .data
                .indexes
                .read()
                .unwrap()
                .specials
                .get(&*key.0)
                .and_then(|(_, tables)| tables.get(&*key.1))
                .cloned()
                .ok_or_else(|| not_exists(schema, table));
        }
        self.keep_alive();
        let start = std::time::Instant::now();
        let item = self
            .data
            .indexes
            .read()
            .unwrap()
            .by_name
            .get_by_name(&key.0, &key.1, self.schema_meta_version)
            .ok_or_else(|| not_exists(schema, table))?;
        let (table, lookup) = self.lookup_item(&item, refill.unwrap_or(true))?;
        observe_table_by_name(start, lookup);
        Ok(table)
    }
    /// Go `infoschemaV2.TableByID`; None uses Go's default refill=false.
    pub fn table_by_id(&self, id: i64, refill: Option<bool>) -> Option<Arc<CachedTable>> {
        if id <= 0 {
            return None;
        }
        self.keep_alive();
        let item = self.table_item_by_id(id)?;
        if is_special_db(item.db_name.lowercase()) {
            return self
                .data
                .indexes
                .read()
                .unwrap()
                .specials
                .get(item.db_name.lowercase())
                .and_then(|(_, tables)| tables.get(item.table_name.lowercase()))
                .cloned();
        }
        self.table_for_item(&item, refill.unwrap_or(false)).ok()
    }
    /// The table an item names, by its id (Go `TableByID` reads by id, so
    /// an old and a new table sharing a name stay distinct).
    pub(crate) fn table_for_item(
        &self,
        item: &TableItem,
        refill: bool,
    ) -> Result<Arc<CachedTable>, ClusterCatalogError> {
        self.lookup_item(item, refill).map(|(table, _)| table)
    }
    fn lookup_item(
        &self,
        item: &TableItem,
        refill: bool,
    ) -> Result<(Arc<CachedTable>, TableLookup), ClusterCatalogError> {
        if is_special_db(item.db_name.lowercase()) {
            return self
                .data
                .indexes
                .read()
                .unwrap()
                .specials
                .get(item.db_name.lowercase())
                .and_then(|(_, tables)| tables.get(item.table_name.lowercase()))
                .cloned()
                .map(|table| (table, TableLookup::Special))
                .ok_or_else(|| not_exists(item.db_name.original(), item.table_name.original()));
        }
        let key = TableCacheKey {
            table_id: item.table_id,
            schema_version: item.schema_version,
        };
        if let Some(table) = self.data.table_cache.get(&key) {
            return Ok((table, TableLookup::Hit));
        }
        let table = self.load_table_info(item.table_id, item.db_id)?;
        if refill {
            self.data.table_cache.set(key, table.clone(), table.size);
        }
        Ok((table, TableLookup::Miss))
    }
    /// Go `infoschemaV2.loadTableInfo`, including singleflight and flashback retry.
    pub fn load_table_info(
        &self,
        table_id: i64,
        db_id: i64,
    ) -> Result<Arc<CachedTable>, ClusterCatalogError> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError")
            .is_some()
        {
            return Err(ClusterCatalogError::Snapshot(
                "mockLoadTableInfoError".into(),
            ));
        }
        let key = (db_id, table_id, self.schema_meta_version);
        let (call, owner) = {
            let mut loads = self.data.loads.lock().unwrap();
            if let Some(call) = loads.get(&key) {
                (call.clone(), false)
            } else {
                let call = Arc::new(LoadCall::default());
                loads.insert(key, call.clone());
                (call, true)
            }
        };
        if owner {
            let result = loop {
                match self.loader.load_table(db_id, table_id, self.ts) {
                    Err(e) if e.to_string().contains("in flashback progress") => {
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200))
                    }
                    result => break result.map(Arc::new),
                }
            };
            *call.result.lock().unwrap() = Some(result.clone());
            self.data.loads.lock().unwrap().remove(&key);
            call.ready.notify_all();
            result
        } else {
            let mut result = call.result.lock().unwrap();
            while result.is_none() {
                result = call.ready.wait(result).unwrap();
            }
            result.clone().unwrap()
        }
    }
    /// Go `infoschemaV2.TableIsCached`.
    pub fn table_is_cached(&self, id: i64) -> bool {
        self.table_item_by_id(id).is_some_and(|item| {
            is_special_db(item.db_name.lowercase())
                || self
                    .data
                    .table_cache
                    .get(&TableCacheKey {
                        table_id: id,
                        schema_version: item.schema_version,
                    })
                    .is_some()
        })
    }
    /// Go `infoschemaV2.EvictTable`.
    pub fn evict_table(&self, schema: &str, table: &str) {
        if let Some(item) = self.data.indexes.read().unwrap().by_name.get(
            &(schema.go_to_lower(), table.go_to_lower()),
            self.schema_meta_version,
        ) {
            self.data.table_cache.remove(&TableCacheKey {
                table_id: item.table_id,
                schema_version: self.schema_meta_version,
            });
            self.data.table_cache.remove(&TableCacheKey {
                table_id: item.table_id,
                schema_version: item.schema_version,
            });
        }
    }
    /// Go `infoschemaV2.SchemaByName`.
    pub fn schema_by_name(&self, schema: &str) -> Option<GoShared<DBInfo>> {
        let idx = self.data.indexes.read().unwrap();
        let name = schema.go_to_lower();
        if let Some((db, _)) = idx.specials.get(&name) {
            return Some(db.clone());
        }
        self.keep_alive();
        idx.schema_map.get(&name, self.schema_meta_version)
    }
    /// Go `infoschemaV2.SchemaByID`.
    pub fn schema_by_id(&self, id: i64) -> Option<GoShared<DBInfo>> {
        let idx = self.data.indexes.read().unwrap();
        if let Some((db, _)) = idx.specials.values().find(|(db, _)| db.read().id == id) {
            return Some(db.clone());
        }
        self.keep_alive();
        let name = idx.schema_id2name.get(&id, self.schema_meta_version)?;
        idx.schema_map.get(&name, self.schema_meta_version)
    }
    /// Go `infoschemaV2.AllSchemas`.
    pub fn all_schemas(&self) -> Vec<GoShared<DBInfo>> {
        self.keep_alive();
        let idx = self.data.indexes.read().unwrap();
        idx.schema_map
            .visible(self.schema_meta_version)
            .into_iter()
            .map(|(_, db)| db)
            .chain(idx.specials.values().map(|(db, _)| db.clone()))
            .collect()
    }
    /// Go `infoschemaV2.SchemaTableInfos`.
    pub fn schema_table_infos(
        &self,
        schema: &str,
    ) -> Result<Vec<GoShared<TableInfo>>, ClusterCatalogError> {
        let name = schema.go_to_lower();
        if is_special_db(&name) {
            return Ok(self
                .data
                .indexes
                .read()
                .unwrap()
                .specials
                .get(&name)
                .map(|(_, tables)| tables.values().map(|t| t.info.clone()).collect())
                .unwrap_or_default());
        }
        self.keep_alive();
        let Some(db) = self.schema_by_name(schema) else {
            return Ok(Vec::new());
        };
        loop {
            match self.loader.list_tables(db.read().id, self.ts) {
                Err(e) if e.to_string().contains("in flashback progress") => {
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200))
                }
                result => return result,
            }
        }
    }
    /// Go `infoschemaV2.SchemaSimpleTableInfos`: resident names, no table loads.
    pub fn schema_simple_table_infos(&self, schema: &str) -> Vec<TableItem> {
        let mut result = Vec::new();
        self.iterate_all_table_items(|item| {
            if item.db_name.lowercase() == schema.go_to_lower() {
                result.push(item);
            }
            true
        });
        result
    }
    /// Go `infoSchema.globalTemporaryTableIDs` at this reader's version.
    pub fn global_temporary_table_names(&self) -> Vec<(String, String)> {
        self.data
            .indexes
            .read()
            .unwrap()
            .global_temporary_tables
            .visible(self.schema_meta_version)
            .into_iter()
            .map(|(_, item)| {
                (
                    item.db_name.lowercase().to_owned(),
                    item.table_name.lowercase().to_owned(),
                )
            })
            .collect()
    }
    /// Go `infoschemaV2.TableIDByPartitionID`.
    pub fn table_id_by_partition_id(&self, id: i64) -> Option<i64> {
        // Go `searchPartitionItemByPartitionID`.
        self.keep_alive();
        self.data
            .indexes
            .read()
            .unwrap()
            .pid2tid
            .get(&id, self.schema_meta_version)
    }
    /// Go `infoschemaV2.TableItemByPartitionID`.
    pub fn table_item_by_partition_id(&self, id: i64) -> Option<TableItem> {
        self.table_item_by_id(self.table_id_by_partition_id(id)?)
    }
    /// Go `infoschemaV2.GetTableReferredForeignKeys`.
    pub fn get_table_referred_foreign_keys(
        &self,
        schema: &str,
        table: &str,
    ) -> Vec<ReferredFKInfo> {
        self.keep_alive();
        self.data
            .get_table_referred_foreign_keys(schema, table, self.schema_meta_version)
    }
    /// Go `infoschemaV2.ListTablesWithSpecialAttribute`.
    pub fn list_tables_with_special_attribute(
        &self,
        filter: impl Fn(&TableInfo) -> bool,
    ) -> Vec<(String, Vec<GoShared<TableInfo>>)> {
        self.keep_alive();
        let mut result: Vec<(String, Vec<GoShared<TableInfo>>)> = Vec::new();
        for ((db, _), table) in self
            .data
            .indexes
            .read()
            .unwrap()
            .table_info_resident
            .visible(self.schema_meta_version)
        {
            if !filter(&table.read()) {
                continue;
            }
            if result.last().is_none_or(|(name, _)| *name != db) {
                result.push((db, Vec::new()));
            }
            result.last_mut().unwrap().1.push(table);
        }
        result
    }
}
fn not_exists(schema: &str, table: &str) -> ClusterCatalogError {
    ClusterCatalogError::Sql(tidb_terror::MysqlError::from_terror(
        &crate::infoschema_errors::ERR_TABLE_NOT_EXISTS
            .fast_gen_by_args(&[schema.to_owned().into(), table.to_owned().into()]),
    ))
}

#[cfg(test)]
mod tests;

/// How the V2 table cache answered a lookup.
#[derive(Clone, Copy)]
enum TableLookup {
    /// A table of a special schema, which the cache does not hold.
    Special,
    Hit,
    Miss,
}

/// Go `TableByName`'s duration, in nanoseconds.
fn observe_table_by_name(start: std::time::Instant, lookup: TableLookup) {
    use tidb_metrics::domain::{TABLE_BY_NAME_HIT_DURATION, TABLE_BY_NAME_MISS_DURATION};
    let duration = match lookup {
        TableLookup::Special => return,
        TableLookup::Hit => &TABLE_BY_NAME_HIT_DURATION,
        TableLookup::Miss => &TABLE_BY_NAME_MISS_DURATION,
    };
    duration.observe(start.elapsed().as_nanos() as f64);
}


/// Borrowed Rust catalog consumers retain tables for the lifetime of their
/// reader, as Go callers retain table.Table pointers. The clones of one
/// reader share its pins (see [`PinSet`]); the shared Data cache never owns
/// these reader pins.
pub(crate) struct ReaderPins {
    /// Made by the first pin, so a reader that pins nothing allocates nothing.
    shared: std::sync::OnceLock<Arc<PinSet>>,
    /// The pins (by index, one bit for each a set can hold) this reader has
    /// revalidated: like Go's `TableByName` per statement, a reader checks a
    /// shared pin against the table cache at its first use of it, then serves
    /// it from the pin.
    validated: [std::sync::atomic::AtomicU64; SHARED_PINS / 64],
}

/// The tables a V2 image's readers have looked up, shared by the clones of
/// one catalog image (a statement reads through its own clone): each is
/// looked up and pinned once, not once per statement. A reader's first use of
/// a pin is the V2 table cache's lookup, as Go's per-statement `TableByName`
/// is: a table the cache dropped goes through Go's load again. A set that has pinned `SHARED_PINS` tables is
/// not handed to later clones, so what it keeps alive stays bounded.
#[derive(Debug, Default)]
struct PinSet {
    entries: BorrowCache<crate::CatalogTableKey, Arc<Pinned>>,
    /// The pins looked up by table ID ([`ReaderPins::get_entry_by_id`]).
    by_id: BorrowCache<i64, (crate::CatalogTableKey, Arc<Pinned>)>,
    pinned: std::sync::atomic::AtomicUsize,
}

#[derive(Debug)]
struct Pinned {
    table: Arc<CachedTable>,
    /// Pin order, its bit in [`ReaderPins::validated`].
    index: usize,
    /// The table's V2 cache key; none for the special schemas, which V2
    /// holds outside its cache.
    cache_key: Option<TableCacheKey>,
}

const SHARED_PINS: usize = 256;

impl Default for ReaderPins {
    fn default() -> Self {
        Self { shared: std::sync::OnceLock::new(), validated: Default::default() }
    }
}
impl std::fmt::Debug for ReaderPins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderPins").finish_non_exhaustive()
    }
}
impl Clone for ReaderPins {
    fn clone(&self) -> Self {
        match self.shared.get() {
            Some(set) if set.pinned.load(std::sync::atomic::Ordering::Relaxed) < SHARED_PINS => Self {
                shared: std::sync::OnceLock::from(Arc::clone(set)),
                validated: Default::default(),
            },
            _ => Self::default(),
        }
    }
}
impl ReaderPins {
    /// An image's pins, made with the image: its statements' clones share
    /// them from the start.
    pub fn new(_: &InfoSchemaV2) -> Self {
        Self {
            shared: std::sync::OnceLock::from(Arc::<PinSet>::default()),
            validated: Default::default(),
        }
    }
    /// A pinned table, revalidated against the V2 table cache (see
    /// [`PinSet`]).
    fn revalidate<'a>(
        &self,
        is: &InfoSchemaV2,
        database: &str,
        table: &str,
        refill: bool,
        by_name: bool,
        (key, pinned): (&'a crate::CatalogTableKey, &'a Arc<Pinned>),
    ) -> Result<Option<(&'a crate::CatalogTableKey, &'a Arc<CachedTable>)>, ClusterCatalogError> {
        if self.is_validated(pinned.index) {
            return Ok(Some((key, &pinned.table)));
        }
        if let Some(cache_key) = &pinned.cache_key {
            let start = std::time::Instant::now();
            let mut lookup = TableLookup::Hit;
            if !is.table_cached(cache_key) {
                if let Some(item) = is.table_item_by_name(database, table) {
                    (_, lookup) = is.lookup_item(&item, refill)?;
                }
            }
            if by_name {
                observe_table_by_name(start, lookup);
            }
        }
        self.mark_validated(pinned.index);
        Ok(Some((key, &pinned.table)))
    }

    /// Whether this reader revalidated pin `index` (none past a set's
    /// `SHARED_PINS`, which a clone does not share).
    fn is_validated(&self, index: usize) -> bool {
        self.validated
            .get(index / 64)
            .is_some_and(|word| word.load(std::sync::atomic::Ordering::Relaxed) & (1 << (index % 64)) != 0)
    }

    fn mark_validated(&self, index: usize) {
        if let Some(word) = self.validated.get(index / 64) {
            word.fetch_or(1 << (index % 64), std::sync::atomic::Ordering::Relaxed);
        }
    }
    fn pin<'a>(
        &'a self,
        is: &InfoSchemaV2,
        item: &TableItem,
        key: crate::CatalogTableKey,
        refill: bool,
    ) -> Result<(&'a crate::CatalogTableKey, &'a Arc<CachedTable>), ClusterCatalogError> {
        let start = std::time::Instant::now();
        let (table, lookup) = is.lookup_item(item, refill)?;
        observe_table_by_name(start, lookup);
        let cache_key = (!is_special_db(item.db_name.lowercase())).then(|| TableCacheKey {
            table_id: item.table_id,
            schema_version: item.schema_version,
        });
        let set = self.shared.get_or_init(Arc::default);
        let index = set.pinned.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (key, pinned) = set.entries.insert(key, Arc::new(Pinned { table, cache_key, index }));
        // This reader just loaded it (or found it pinned by a racing one).
        self.mark_validated(pinned.index);
        Ok((key, &pinned.table))
    }
    pub fn get_entry<'a>(
        &'a self,
        is: &InfoSchemaV2,
        key: &crate::CatalogTableKey,
        refill: bool,
    ) -> Result<Option<(&'a crate::CatalogTableKey, &'a Arc<CachedTable>)>, ClusterCatalogError>
    {
        is.keep_alive();
        if let Some(entry) = self.shared.get().and_then(|set| set.entries.get(key)) {
            return self.revalidate(is, &key.database, &key.table, refill, true, entry);
        }
        let Some(item) = is.table_item_by_name(&key.database, &key.table) else {
            return Ok(None);
        };
        self.pin(is, &item, key.clone(), refill).map(Some)
    }
    pub fn get_entry_by_strs<'a>(
        &'a self,
        is: &InfoSchemaV2,
        database: &str,
        table: &str,
        refill: bool,
    ) -> Result<Option<(&'a crate::CatalogTableKey, &'a Arc<CachedTable>)>, ClusterCatalogError>
    {
        is.keep_alive();
        if let Some(entry) = self.shared.get().and_then(|set| set.entries.get_by_strs(database, table)) {
            return self.revalidate(is, database, table, refill, true, entry);
        }
        let Some(item) = is.table_item_by_name(database, table) else {
            return Ok(None);
        };
        let key = crate::CatalogTableKey { database: database.to_owned(), table: table.to_owned() };
        self.pin(is, &item, key, refill).map(Some)
    }
    /// The table `id` names, once [`Self::remember_id`] filed it: the V2
    /// indexes answer an ID with two tree walks and a name lookup, each
    /// under their lock, and every reader executor asks.
    pub fn get_entry_by_id<'a>(
        &'a self,
        is: &InfoSchemaV2,
        id: i64,
    ) -> Result<Option<(&'a crate::CatalogTableKey, &'a Arc<CachedTable>)>, ClusterCatalogError>
    {
        let Some((_, (key, pinned))) = self.shared.get().and_then(|set| set.by_id.get(&id)) else {
            return Ok(None);
        };
        is.keep_alive();
        self.revalidate(is, &key.database, &key.table, false, false, (key, pinned))
    }
    /// Files the pin of `key` under its table ID. A partition's ID is not
    /// filed, and only a set still handed to clones is worth filing in: what
    /// an image keeps stays bounded.
    pub fn remember_id(&self, id: i64, key: &crate::CatalogTableKey) {
        let Some(set) = self.shared.get() else {
            return;
        };
        if let Some((key, pinned)) = set.entries.get(key).filter(|(_, pinned)| pinned.index < SHARED_PINS) {
            set.by_id.insert(id, (key.clone(), Arc::clone(pinned)));
        }
    }
    pub fn get<'a>(
        &'a self,
        is: &InfoSchemaV2,
        key: &crate::CatalogTableKey,
    ) -> Result<Option<&'a Arc<CachedTable>>, ClusterCatalogError> {
        self.get_entry(is, key, true)
            .map(|entry| entry.map(|(_, table)| table))
    }
    pub fn get_by_strs<'a>(
        &'a self,
        is: &InfoSchemaV2,
        database: &str,
        table: &str,
    ) -> Result<Option<&'a Arc<CachedTable>>, ClusterCatalogError> {
        self.get_entry_by_strs(is, database, table, true)
            .map(|entry| entry.map(|(_, table)| table))
    }
}

/// Stable, append-only storage for Rust borrowed catalog APIs. It owns only
/// objects accessed by this reader. OnceLock keeps published addresses stable
/// without unsafe lifetime extension; random hash order avoids sorted-name chains.
#[derive(Debug)]
pub(crate) struct BorrowCache<K, T> {
    /// One tree per value of the hash's top bits: a lookup walks one of
    /// them, six levels (cold cache lines) shallower than a single tree.
    roots: [std::sync::OnceLock<Box<BorrowNode<K, T>>>; BORROW_ROOTS],
    /// Randomly seeded, as the catalog's own maps (foldhash): every name
    /// lookup of every statement hashes here, and SipHash cost 0.06% of CPU
    /// at 256 threads on the testbed.
    hash: foldhash::quality::RandomState,
}
#[derive(Debug)]
struct BorrowNode<K, T> {
    hash: u64,
    key: K,
    value: T,
    left: std::sync::OnceLock<Box<BorrowNode<K, T>>>,
    right: std::sync::OnceLock<Box<BorrowNode<K, T>>>,
}
/// [`BorrowCache`]'s trees, selected by the hash's top six bits.
const BORROW_ROOTS: usize = 64;

impl<K, T> Default for BorrowCache<K, T> {
    fn default() -> Self {
        Self {
            roots: std::array::from_fn(|_| std::sync::OnceLock::new()),
            hash: Default::default(),
        }
    }
}
impl<K: std::hash::Hash + Ord, T> BorrowCache<K, T> {
    fn root(&self, hash: u64) -> &std::sync::OnceLock<Box<BorrowNode<K, T>>> {
        &self.roots[(hash >> (64 - BORROW_ROOTS.trailing_zeros())) as usize]
    }
    /// The entry whose key hashes to `hash` and is `compare`'s equal.
    #[inline]
    fn find(&self, hash: u64, compare: impl Fn(&K) -> std::cmp::Ordering) -> Option<(&K, &T)> {
        let mut cell = self.root(hash);
        loop {
            let node = cell.get()?;
            match hash.cmp(&node.hash).then_with(|| compare(&node.key)) {
                std::cmp::Ordering::Equal => return Some((&node.key, &node.value)),
                std::cmp::Ordering::Less => cell = &node.left,
                std::cmp::Ordering::Greater => cell = &node.right,
            }
        }
    }
    #[inline]
    pub fn get(&self, key: &K) -> Option<(&K, &T)> {
        use std::hash::BuildHasher;
        self.find(self.hash.hash_one(key), |node| key.cmp(node))
    }
    pub fn insert(&self, key: K, value: T) -> (&K, &T) {
        use std::hash::BuildHasher;
        let hash = self.hash.hash_one(&key);
        let mut cell = self.root(hash);
        while let Some(node) = cell.get() {
            match hash.cmp(&node.hash).then_with(|| key.cmp(&node.key)) {
                std::cmp::Ordering::Equal => return (&node.key, &node.value),
                std::cmp::Ordering::Less => cell = &node.left,
                std::cmp::Ordering::Greater => cell = &node.right,
            }
        }
        self.insert_at(cell, hash, key, value)
    }
    /// [`Self::insert`] at the empty cell its walk ended in, which another
    /// thread may fill first: the walk then goes on below that node.
    fn insert_at<'a>(
        &'a self,
        mut cell: &'a std::sync::OnceLock<Box<BorrowNode<K, T>>>,
        hash: u64,
        key: K,
        value: T,
    ) -> (&'a K, &'a T) {
        let mut new = Some(Box::new(BorrowNode {
            hash,
            key,
            value,
            left: Default::default(),
            right: Default::default(),
        }));
        loop {
            let node = cell.get_or_init(|| new.take().expect("a node is placed once"));
            let Some(unplaced) = &new else {
                return (&node.key, &node.value);
            };
            match hash.cmp(&node.hash).then_with(|| unplaced.key.cmp(&node.key)) {
                std::cmp::Ordering::Equal => return (&node.key, &node.value),
                std::cmp::Ordering::Less => cell = &node.left,
                std::cmp::Ordering::Greater => cell = &node.right,
            }
        }
    }
}
impl<T> BorrowCache<crate::CatalogTableKey, T> {
    pub fn get_by_strs(&self, database: &str, table: &str) -> Option<(&crate::CatalogTableKey, &T)> {
        use std::hash::BuildHasher;
        // The hash and the order `CatalogTableKey` derives from its fields.
        self.find(self.hash.hash_one((database, table)), |key| {
            (database, table).cmp(&(key.database.as_str(), key.table.as_str()))
        })
    }
}

#[cfg(test)]
mod borrow_cache_tests {
    use crate::CatalogTableKey;

    fn key(database: &str, table: &str) -> CatalogTableKey {
        CatalogTableKey { database: database.to_owned(), table: table.to_owned() }
    }

    /// Every inserted name is found at the address its first insert
    /// published, from any thread, and an absent one is not.
    #[test]
    fn names_are_found_where_first_inserted() {
        let cache = super::BorrowCache::<CatalogTableKey, usize>::default();
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let cache = &cache;
                scope.spawn(move || {
                    for i in 0..500 {
                        let (_, value) = cache.insert(key("db", &format!("t{i}")), i * 10 + worker);
                        assert_eq!(*value / 10, i);
                    }
                });
            }
        });
        for i in 0..500 {
            let (found, value) = cache.get_by_strs("db", &format!("t{i}")).expect("inserted");
            assert_eq!(found, &key("db", &format!("t{i}")));
            assert_eq!(*value / 10, i);
            let again = cache.insert(key("db", &format!("t{i}")), usize::MAX).1;
            assert!(std::ptr::eq(again, value), "a second insert returns the first value");
        }
        assert!(cache.get_by_strs("db", "t500").is_none());
        assert!(cache.get_by_strs("other", "t1").is_none());
    }
}

mod size;
/// Go `entry.Size` / `internal.Sizeof`: retained native metadata allocations.
pub fn table_cache_entry_size(info: &TableInfo, table: &TableEntry) -> u64 {
    size::table_size(info, table)
}

/// Go `Builder.InitWithOldInfoSchema`'s old metadata while applying diffs.
/// This transient owner is dropped before the new V2 image is published.
#[derive(Clone, Debug)]
pub(crate) struct BuilderOrigin {
    pub source: InfoSchemaV2,
    pub databases: HashMap<i64, GoShared<DBInfo>>,
    pub tables: HashMap<(i64, i64), (CiString, GoShared<TableInfo>)>,
}

impl BuilderOrigin {
    /// Go `Builder.ApplyDiff`'s V2 index mutations for one staged metadata image.
    pub fn apply_image(&mut self, data: &Data, version: i64, databases: Vec<GoShared<DBInfo>>) {
        let current: HashMap<_, _> = databases
            .into_iter()
            .map(|db| {
                let id = db.read().id;
                (id, db)
            })
            .collect();
        let mut tables = HashMap::new();
        for (&id, db) in &current {
            for table in db.read().deprecated_tables.iter_deref() {
                let table_id = table.read().id;
                tables.insert((id, table_id), (db.read().name.clone(), table));
            }
        }
        for (id, db) in &self.databases {
            if !current.contains_key(id) {
                data.delete_db(&db.read(), version);
            }
        }
        for (&(db_id, table_id), (name, old)) in &self.tables {
            if !tables
                .get(&(db_id, table_id))
                .is_some_and(|(new_name, new)| name == new_name && old.ptr_eq(new))
            {
                let info = old.read();
                data.remove(
                    &TableItem {
                        db_name: name.clone(),
                        db_id,
                        table_name: info.name.clone(),
                        table_id,
                        schema_version: version,
                    },
                    version,
                );
                data.delete_referred_foreign_keys(name, &info, version);
            }
        }
        for (&id, db) in &current {
            if !self.databases.get(&id).is_some_and(|old| old.ptr_eq(db)) {
                data.add_db(version, db.read().clone());
            }
        }
        for (&(db_id, table_id), (name, new)) in &tables {
            if !self
                .tables
                .get(&(db_id, table_id))
                .is_some_and(|(old_name, old)| name == old_name && old.ptr_eq(new))
            {
                let info = new.read();
                data.add_table_info(
                    TableItem {
                        db_name: name.clone(),
                        db_id,
                        table_name: info.name.clone(),
                        table_id,
                        schema_version: version,
                    },
                    new.clone(),
                );
            }
        }
        self.databases = current;
        self.tables = tables;
    }
}

#[cfg(test)]
mod reader_pin_validation_tests {
    use super::{ReaderPins, SHARED_PINS};

    /// Every pin a shared set can hold has a validation bit: a reader with
    /// more than 64 pins revalidated one at its first use only (the mask
    /// covered the first 64, so a later pin went to the node-wide table
    /// cache on every lookup).
    #[test]
    fn a_reader_remembers_every_pin_it_revalidated() {
        let reader = ReaderPins::default();
        for index in [0, 63, 64, 80, SHARED_PINS - 1] {
            assert!(!reader.is_validated(index));
            reader.mark_validated(index);
            assert!(reader.is_validated(index), "pin {index}");
        }
        assert!(!reader.is_validated(81));
        reader.mark_validated(SHARED_PINS);
        assert!(!reader.is_validated(SHARED_PINS), "past a set's pins there is no bit");
    }
}
