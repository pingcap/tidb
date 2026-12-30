// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The production catalog load: one real transaction, one PD timestamp, one
//! consistent view of the cluster's schema.

use std::time::Duration;

use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::storage::StorageError;
use tidb_kv::kv_storage::{Storage, Transaction};
use tidb_kv::Key;

use crate::catalog_reload::ReloadedCatalog;
use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaPairs, MetaSnapshot, PagedMetaSnapshot};
use tidb_infoschema::SessionExtendedInfoSchema;


/// A transaction's read failure as a catalog load reports it: a storage
/// error Go's `ToTiDBErr` gives a SQL identity (`ErrTxnAbortedByGC`, an
/// exhausted backoff) keeps it, the rest stay diagnostics.
fn coordinator_catalog_error(error: tidb_kv::Error) -> ClusterCatalogError {
    match tidb_terror::root_cause(&*error).downcast_ref::<tidb_terror::TerrorError>() {
        Some(terror) => ClusterCatalogError::Sql(tidb_terror::MysqlError::from_terror(terror)),
        None => ClusterCatalogError::Snapshot(error.to_string()),
    }
}

/// [`coordinator_catalog_error`] for a read through the executor's
/// [`ClusterSnapshot`] seam, whose typed failures are already SQL errors.
fn storage_catalog_error(error: StorageError) -> ClusterCatalogError {
    match error {
        StorageError::Sql(error) => ClusterCatalogError::Sql(error),
        other => ClusterCatalogError::Snapshot(other.to_string()),
    }
}

/// One live transaction seen as a meta-key snapshot.
///
/// Holding the transaction for the whole load is the point: every key the
/// loader reads is served at the same `start_ts`.
pub struct TransactionMetaSnapshot<'transaction> {
    transaction: &'transaction mut dyn Transaction,
    /// One read request's deadline. Go bounds each storage request, not the
    /// statement issuing them: every cop task takes
    /// `TiKVClient.CoprReqTimeout` (default 120s,
    /// `pkg/store/copr/coprocessor.go:1791`) and client-go stamps its own
    /// read timeout on every kv RPC -- thousands of requests in one ANALYZE
    /// or catalog load race thousands of clocks, never one. So this is a
    /// *template*, stamped fresh per `get`/`scan_prefix`; holding one context
    /// for the whole load made the total budget equal to a single request's,
    /// and a catalog-plus-full-scan read of a real cluster blew it before its
    /// first page came back.
    timeout: Duration,
}

impl<'transaction> TransactionMetaSnapshot<'transaction> {
    /// Binds one transaction and the per-request deadline every read stamps.
    pub fn new(transaction: &'transaction mut dyn Transaction, timeout: Duration) -> Self {
        Self {
            transaction,
            timeout,
        }
    }
}

impl MetaSnapshot for TransactionMetaSnapshot<'_> {
    /// Go `Loader.LoadWithTS(startTS)`: the timestamp used by the schema load.
    fn start_ts(&self) -> u64 {
        self.transaction.start_ts()
    }

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        let call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0;
        self.transaction
            .get(key, &call)
            .map_err(coordinator_catalog_error)
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        // Go `structure`'s `[prefix, prefix.PrefixNext())`.
        let end = Vec::from(tidb_kv::Key::from(prefix.to_vec()).prefix_next());
        let call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0;
        self.transaction
            .scan(prefix, &end, None, &call)
            .map_err(coordinator_catalog_error)
    }

    fn scan_range(&mut self, start: &[u8], end: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        let call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0;
        self.transaction
            .scan(start, end, None, &call)
            .map_err(coordinator_catalog_error)
    }
}

impl PagedMetaSnapshot for TransactionMetaSnapshot<'_> {
    fn scan_page(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> Result<MetaPairs, ClusterCatalogError> {
        let call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), self.timeout).0;
        self.transaction
            .scan(start, end, Some(limit), &call)
            .map_err(coordinator_catalog_error)
    }
}

/// One open transaction's read handle seen as a meta-key snapshot.
///
/// [`TransactionMetaSnapshot`] borrows the transaction itself, which is right
/// for a load that owns its transaction outright. An index change cannot do
/// that: it has to read the catalog AND walk the table's rows through the
/// executor's own [`ClusterSnapshot`] seam, and both must be served at the one
/// timestamp whose write set they end up in. This adapter is what makes the
/// two the same read: a transaction hands out as many
/// [`ClusterSnapshot`] handles as are needed, all on the one transaction, and
/// this turns one of them back into the loader's interface.
pub struct SnapshotMetaSnapshot {
    snapshot: std::sync::Arc<dyn ClusterSnapshot>,
    /// The node's auto-ID service client.
    auto_ids: Option<std::sync::Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>,
    /// The node's latest schema image (see
    /// [`MetaSnapshot::latest_info_schema`]).
    latest: Option<std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>>,
}

impl SnapshotMetaSnapshot {
    /// Returns the same snapshot after reading metadata, so rows share its timestamp.
    pub fn into_snapshot(self) -> std::sync::Arc<dyn ClusterSnapshot> {
        self.snapshot
    }

    /// Binds one read handle.
    #[must_use]
    pub fn new(snapshot: std::sync::Arc<dyn ClusterSnapshot>) -> Self {
        Self {
            snapshot,
            auto_ids: None,
            latest: None,
        }
    }

    /// Lets a DDL executor statement read the node's latest schema image when
    /// it is at this snapshot's version.
    #[must_use]
    pub fn with_latest_info_schema(mut self, latest: std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>) -> Self {
        self.latest = Some(latest);
        self
    }

    /// Lets a job reach the auto-ID service (see
    /// [`MetaSnapshot::auto_id_client`]).
    #[must_use]
    pub fn with_auto_ids_opt(
        mut self,
        auto_ids: Option<&std::sync::Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>,
    ) -> Self {
        self.auto_ids = auto_ids.cloned();
        self
    }
}

impl MetaSnapshot for SnapshotMetaSnapshot {
    /// Go `Loader.LoadWithTS(startTS)`: the timestamp used by the schema load.
    fn start_ts(&self) -> u64 {
        self.snapshot.start_ts()
    }

    fn latest_info_schema(&self) -> Option<&std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>> {
        self.latest.as_ref()
    }

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        self.snapshot
            .get(&Key::from_bytes(key.to_vec()))
            .map_err(storage_catalog_error)
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        // Go `structure`'s `[prefix, prefix.PrefixNext())`.
        let end = Vec::from(tidb_kv::Key::from(prefix.to_vec()).prefix_next());
        self.snapshot
            .scan(
                &Key::from_bytes(prefix.to_vec()),
                &Key::from_bytes(end),
                None,
            )
            .map_err(storage_catalog_error)
    }

    fn scan_range(&mut self, start: &[u8], end: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        self.snapshot
            .scan(
                &Key::from_bytes(start.to_vec()),
                &Key::from_bytes(end.to_vec()),
                None,
            )
            .map_err(storage_catalog_error)
    }

    fn auto_id_client(&self) -> Option<&std::sync::Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>> {
        self.auto_ids.as_ref()
    }
}

impl PagedMetaSnapshot for SnapshotMetaSnapshot {
    fn scan_page(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> Result<MetaPairs, ClusterCatalogError> {
        self.snapshot
            .scan(
                &Key::from_bytes(start.to_vec()),
                &Key::from_bytes(end.to_vec()),
                Some(limit),
            )
            .map_err(storage_catalog_error)
    }
}

/// Loads the whole cluster catalog from one fresh snapshot.
pub fn load_catalog_from_cluster(store: &dyn Storage) -> Result<SessionExtendedInfoSchema, ClusterCatalogError> {
    load_catalog_at_for_mode(store, false, &|_| false).map(|(catalog, _)| catalog)
}

/// [`load_catalog_from_cluster`] together with the PD timestamp the load read
/// at: Go's `version` in the domain's startup `Syncer.Reload`
/// (`issyncer/syncer.go:420-427`), which grants the schema validator its
/// first lease (`schemaValidator.Update(version, ...)`, `:494`) before the
/// node serves any statement.
pub fn load_catalog_from_cluster_at(
    store: &dyn Storage,
) -> Result<(SessionExtendedInfoSchema, u64), ClusterCatalogError> {
    load_catalog_with_filter_at(store, &|_| false)
}

/// [`load_catalog_from_cluster_at`] without the schemas that
/// `skip_load_schema` (Go `Filter.SkipLoadSchema`) answers true for.
pub fn load_catalog_with_filter_at(
    store: &dyn Storage,
    skip_load_schema: &dyn Fn(&tidb_model::db::DBInfo) -> bool,
) -> Result<(SessionExtendedInfoSchema, u64), ClusterCatalogError> {
    let use_v2 = tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::Acquire) > 0;
    load_catalog_at_for_mode(store, use_v2, skip_load_schema)
}

/// Go Loader.shouldUseV2: domain startup may prepare a lazy image; raw
/// metadata consumers without a table factory require the complete image.
fn load_catalog_at_for_mode(
    store: &dyn Storage,
    use_v2: bool,
    skip_load_schema: &dyn Fn(&tidb_model::db::DBInfo) -> bool,
) -> Result<(SessionExtendedInfoSchema, u64), ClusterCatalogError> {
    reload_with_ts(store, &|snapshot| {
        let lease_grant_ts = snapshot.start_ts();
        let mut catalog = {
            let _total = tidb_metrics::domain::LOAD_SCHEMA_DURATION_TOTAL.start_timer();
            crate::catalog_reload::load_info_schema_with_filter(snapshot, use_v2, skip_load_schema)?
        };
        if catalog.schema_meta_version() > 0 {
            catalog.set_schema_commit_ts(tidb_meta::transaction::get_schema_diff_commit_ts(store, catalog.schema_meta_version(), lease_grant_ts).unwrap_or(0));
        }
        Ok((catalog, lease_grant_ts))
    })
}

/// The snapshot Go `Loader.LoadWithTS(startTS)` reads the metadata of:
/// `store.GetSnapshot(startTS)` under `kv.TiKVClientReadTimeout`, whose reads
/// `meta.NewReader` makes internal metadata requests.
#[must_use]
pub fn loader_snapshot(store: &dyn Storage, start_ts: u64) -> SnapshotMetaSnapshot {
    let snapshot = store.get_snapshot(start_ts);
    // "Using the KV timeout read feature to address the issue of potential
    // DDL lease expiration when the meta region leader is slow."
    snapshot.set_snapshot_read_options(tidb_kv::SnapshotReadOptions { read_timeout_ms: 3000, ..Default::default() });
    snapshot.set_request_source(&tidb_kv::RequestSource {
        internal: true,
        source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_META),
        ..tidb_kv::RequestSource::default()
    });
    SnapshotMetaSnapshot::new(snapshot)
}

/// Go `Syncer.Reload`'s two `LoadWithTS` calls: `load` at the current
/// version, and while FLASHBACK CLUSTER holds the regions, again at the
/// latest timestamp before the flashback; counted in `LoadSchemaCounter`.
fn reload_with_ts<T>(
    store: &dyn Storage,
    load: &dyn Fn(&mut SnapshotMetaSnapshot) -> Result<T, ClusterCatalogError>,
) -> Result<T, ClusterCatalogError> {
    let version = store.current_version().map_err(coordinator_catalog_error)?;
    let mut loaded = load(&mut loader_snapshot(store, version));
    if let Err(error) = &loaded {
        let version = get_flashback_start_ts_from_error_msg(error);
        if version != 0 {
            loaded = load(&mut loader_snapshot(store, version - 1));
        }
    }
    let counted = if loaded.is_ok() { "succ" } else { "failed" };
    tidb_metrics::domain::LOAD_SCHEMA_COUNTER.with_label_values(&[counted]).inc();
    loaded
}

/// Go `getFlashbackStartTSFromErrorMsg`: 0 when the error is another one.
fn get_flashback_start_ts_from_error_msg(error: &ClusterCatalogError) -> u64 {
    let message = error.to_string();
    let mut slices = message.split("is in flashback progress, FlashbackStartTS is ");
    match (slices.next(), slices.next(), slices.next()) {
        (Some(_), Some(version), None) => version.parse().unwrap_or(0),
        _ => 0,
    }
}

/// Brings one loaded catalog up to date from one fresh snapshot.
///
/// One PD timestamp per pass, exactly like the startup load: the version, the
/// diffs, and any object a diff points at are all read at that one timestamp,
/// so a pass never publishes a blend of two schema versions.
pub fn reload(
    store: &dyn Storage,
    current: &SessionExtendedInfoSchema,
    cache: &crate::catalog_watch::InfoCache,
) -> Result<ReloadedCatalogAt, ClusterCatalogError> {
    reload_with_ts(store, &|snapshot| {
        let lease_grant_ts = snapshot.start_ts();
        // Go `getTimestampForSchemaVersionWithNonEmptyDiff`: the commit TS of
        // the version's schema diff, set before the image is built.
        let reloaded = cache.reload_with_ts_at(snapshot, current, &|version| {
            tidb_meta::transaction::get_schema_diff_commit_ts(store, version, lease_grant_ts).unwrap_or(0)
        })?;
        Ok(ReloadedCatalogAt {
            lease_grant_ts,
            reloaded,
        })
    })
}

/// One reload pass's result together with the timestamp it was read at.
#[derive(Clone, Debug)]
pub struct ReloadedCatalogAt {
    /// The PD timestamp the pass read at: Go's `version` in
    /// `Syncer.Reload` (`issyncer/syncer.go:420-425`), which is also the
    /// schema validator's lease grant (`schemaValidator.Update(version, ...)`,
    /// `:494`).
    pub lease_grant_ts: u64,
    /// What the pass did.
    pub reloaded: ReloadedCatalog,
}

/// What Go's `Syncer.Reload` does with a load's result
/// (`issyncer/syncer.go:436-495`): a full load resets the validator ("full
/// load and reset schema validator"); every pass, hit or not, renews the
/// lease at the timestamp the pass read at
/// (`schemaValidator.Update(version, oldSchemaVersion, newVersion, changes)`),
/// recording the diffs' changed tables when the version moved. Go's cache
/// hit reports `oldSchemaVersion` as 0 (`loader.go:196`), and so does an
/// unchanged pass here.
///
/// The new schema is published to `cache` BEFORE the validator learns its
/// version, as Go's loader inserts it into the info cache before `Reload`
/// updates the validator. The other way round, a session reading `cache` in
/// between holds a schema the validator already calls old, and its DDL
/// answers 8028.
pub fn note_reload(
    cache: &crate::catalog_watch::InfoCache,
    validator: &tidb_infoschema_isvalidator::SchemaValidator,
    current_version: i64,
    at: ReloadedCatalogAt,
) -> crate::catalog_watch::CatalogReloadPass {
    use tidb_infoschema_isvalidator::Validator as _;
    let ReloadedCatalogAt {
        lease_grant_ts,
        reloaded,
    } = at;
    match reloaded {
        ReloadedCatalog::Unchanged { version } => {
            validator.update(lease_grant_ts, 0, version, None);
            cache.refresh_snapshot_ts(lease_grant_ts);
            crate::catalog_watch::CatalogReloadPass::Unchanged
        }
        ReloadedCatalog::Cached { catalog } => {
            // Go LoadWithTS returns cacheHit=true, oldVersion=0, changes=nil.
            let version = catalog.schema_meta_version();
            cache.upsert(catalog);
            validator.update(lease_grant_ts, 0, version, None);
            crate::catalog_watch::CatalogReloadPass::Diffs(version)
        }
        ReloadedCatalog::Diffs {
            catalog,
            changes,
            previous_version,
            ..
        } => {
            let version = catalog.schema_meta_version();
            cache.upsert(catalog);
            validator.update(lease_grant_ts, previous_version, version, Some(&changes));
            cache.post_reload(previous_version, version, &changes);
            crate::catalog_watch::CatalogReloadPass::Diffs(version)
        }
        ReloadedCatalog::Full { catalog, reason } => {
            // Go `issyncer.Syncer.Reload`'s line for a full load.
            tidb_logutil::bg_logger().info("full load and reset schema validator", &[]);
            // Not log content: rust/scripts/run-realtikv-ddl.sh reads this
            // JSON line from stderr.
            eprintln!(
                "{{\"event\":\"catalog_full_reload\",\"schema_version\":{},\"reason\":\"{reason}\"}}",
                catalog.schema_meta_version()
            );
            let version = catalog.schema_meta_version();
            cache.upsert(catalog);
            validator.reset();
            validator.update(lease_grant_ts, current_version, version, None);
            crate::catalog_watch::CatalogReloadPass::Full(version)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLASHBACK_START_TS: u64 = 100;

    /// A store under FLASHBACK CLUSTER: reads at `FLASHBACK_START_TS` and
    /// later meet client-go's region error, earlier ones find no schema.
    struct FlashbackStore;

    impl Storage for FlashbackStore {
        fn begin(&self) -> Result<Box<dyn Transaction>, tidb_kv::Error> {
            unreachable!()
        }
        fn current_version(&self) -> Result<u64, tidb_kv::Error> {
            Ok(FLASHBACK_START_TS + 20)
        }
        fn get_snapshot(&self, ver: u64) -> std::sync::Arc<dyn ClusterSnapshot> {
            std::sync::Arc::new(FlashbackSnapshot(ver))
        }
    }

    #[derive(Debug)]
    struct FlashbackSnapshot(u64);

    impl FlashbackSnapshot {
        fn read<T: Default>(&self) -> Result<T, StorageError> {
            if self.0 >= FLASHBACK_START_TS {
                return Err(StorageError::Backend(format!(
                    "region 4 is in flashback progress, FlashbackStartTS is {FLASHBACK_START_TS}"
                )));
            }
            Ok(T::default())
        }
    }

    impl ClusterSnapshot for FlashbackSnapshot {
        fn get(&self, _: &Key) -> Result<Option<Vec<u8>>, StorageError> {
            self.read()
        }
        fn scan(&self, _: &Key, _: &Key, _: Option<usize>) -> Result<MetaPairs, StorageError> {
            self.read()
        }
        fn start_ts(&self) -> u64 {
            self.0
        }
    }

    /// Go `Syncer.Reload`: a load refused because the cluster is in flashback
    /// loads again at the timestamp before the flashback.
    #[test]
    fn a_load_during_flashback_reads_before_it() {
        let (catalog, at) = load_catalog_from_cluster_at(&FlashbackStore).unwrap();
        assert_eq!(at, FLASHBACK_START_TS - 1);
        let cache = crate::catalog_watch::InfoCache::new(catalog.clone());
        let reloaded = reload(&FlashbackStore, &catalog, &cache).unwrap();
        assert_eq!(reloaded.lease_grant_ts, FLASHBACK_START_TS - 1);

        for (message, version) in [
            ("region 4 is in flashback progress, FlashbackStartTS is 100", 100),
            ("region 4 is in flashback progress, FlashbackStartTS is 100 now", 0),
            ("region 4 is not prepared for the flashback", 0),
        ] {
            let error = ClusterCatalogError::Snapshot(message.to_owned());
            assert_eq!(get_flashback_start_ts_from_error_msg(&error), version, "{message}");
        }
    }

    /// Go `Syncer.Reload`: the loader inserts the new schema into the info
    /// cache before `schemaValidator.Update` learns of it, so no session can
    /// read a schema the validator already calls old.
    #[test]
    fn a_reload_publishes_the_schema_before_the_validator_learns_it() {
        use std::sync::Arc;
        use tidb_infoschema_isvalidator::Validator as _;
        let catalog_at = |version| {
            SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), version)
        };
        let validator = Arc::new(tidb_infoschema_isvalidator::SchemaValidator::new(
            std::time::Duration::from_secs(45),
        ));
        validator.update(1 << 40, 0, 1, None);
        let cache = crate::catalog_watch::InfoCache::new(catalog_at(1));
        let at_publish = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (seen, observed) = (Arc::clone(&at_publish), Arc::clone(&validator));
        cache.install_publish_hook(Box::new(move |schema| {
            let (_, answer) = observed.check(1 << 40, 1, None, true);
            seen.lock().unwrap().push((schema.schema_meta_version(), format!("{answer:?}")));
        }));
        let pass = note_reload(
            &cache,
            &validator,
            1,
            ReloadedCatalogAt {
                lease_grant_ts: 1 << 40,
                reloaded: ReloadedCatalog::Diffs {
                    catalog: catalog_at(2),
                    changes: Default::default(),
                    previous_version: 1,
                    applied: 1,
                },
            },
        );
        assert!(matches!(pass, crate::catalog_watch::CatalogReloadPass::Diffs(2)));
        assert_eq!(cache.get_latest().schema_meta_version(), 2);
        // When sessions first see version 2, version 1 is still good.
        assert_eq!(*at_publish.lock().unwrap(), [(2, "Succ".to_owned())]);
        assert_eq!(format!("{:?}", validator.check(1 << 40, 1, None, true).1), "Fail");
    }

    /// Go `GetSnapshotInfoSchema` reads the meta at the snapshot through the
    /// store driver, whose `ToTiDBErr` turns client-go's `ErrTxnAbortedByGC`
    /// into `ErrTxnAbortedByGC` (9006); the catalog load must hand that error
    /// on unwrapped rather than as a 1105 diagnostic.
    #[test]
    fn a_gc_aborted_meta_read_keeps_its_sql_identity() {
        // client-go `CheckVisibility`'s `ErrTxnAbortedByGC`, through `ToTiDBErr`.
        let cache = tikv_client::tikv::TxnSafePointCache::new(450, std::time::Instant::now());
        let aborted = cache.check_visibility(449).unwrap_err();
        let expected = aborted.to_string();
        let ClusterCatalogError::Sql(error) =
            coordinator_catalog_error(tidb_store_driver_error::driver_error::into_tidb_err(Box::new(aborted)))
        else {
            panic!("a GC-aborted meta read lost its SQL identity")
        };
        assert_eq!(
            (error.code, error.message.as_str()),
            (9006, expected.as_str())
        );
        assert_eq!(error.state, *b"HY000");

        let statement_error = tidb_terror::MysqlError::sql_error(9006, expected);
        assert_eq!(
            storage_catalog_error(StorageError::Sql(statement_error.clone())),
            ClusterCatalogError::Sql(statement_error)
        );
        // Go passes a storage error up as it is: its text is its own.
        assert_eq!(
            storage_catalog_error(StorageError::Backend("boom".to_owned())),
            ClusterCatalogError::Snapshot("boom".to_owned())
        );
    }
}
