//! How this node keeps following the cluster it reads: the reload threads that
//! re-read the schema and the statistics, and the etcd watches that make a
//! peer's change arrive in a round trip instead of an interval.
//!
//! Mirrors Go's `domain.Domain` reload loop plus `Syncer.SyncLoop`
//! (`pkg/ddl/syncer`): the ticker is the *guarantee* and the watch is only an
//! optimisation, so every failure here is a warning and never a startup
//! error -- refusing to start because etcd was unreachable would trade an
//! availability property for a latency one.

use super::*;
use tidb_infoschema_issyncer::real_tikv_catalog::note_reload;
use tidb_infoschema_isvalidator::{SchemaValidator, Validator as _};

/// Connects the node's one etcd client (Go `domain.NewDomain`'s
/// `etcdClient`, from `store.EtcdAddrs()`), on the store's I/O runtime `io`.
///
/// A failure here is a warning, never a startup error: Go's domain runs with
/// `etcdCli == nil` too, its announcements only make peers reload *sooner*,
/// and it carries on when a PUT fails (`pkg/ddl/job_worker.go` logs "update
/// latest schema version failed" and continues outside MDL). The consumers
/// that cannot run without etcd refuse on their own.
pub fn connect_etcd_client(
    config: &NodeConfig,
    etcd_addrs: &[String],
    io: &tidb_pd_client::IoRuntime,
) -> Option<Arc<EtcdClient>> {
    match EtcdClient::connect_with_security(
        etcd_addrs.iter().map(String::as_str),
        PRODUCTION_CONTROL_PLANE_TIMEOUT,
        Arc::new(config.cluster_security.clone()),
        io.clone(),
    ) {
        Ok(client) => Some(Arc::new(client)),
        Err(error) => {
            emit_warning("schema_version_notifier_unavailable", &error.to_string());
            None
        }
    }
}

/// Starts the watch on the key TiDB announces account changes under, so this
/// node's privilege reloader runs within a round trip of a Go TiDB's `GRANT`
/// instead of waiting out its interval.
///
/// This is the same division as the global-version watch in
/// [`tidb_domain_core::schema_sync`]: the watch is an optimisation,
/// the reloader's own tick is the guarantee, and a node whose etcd is
/// unreachable simply loses the promptness.
pub fn spawn_privilege_watch(
    etcd: Option<&EtcdClient>,
    reloader: Option<&ReloadLoop<PrivilegeEvent>>,
    server_id: std::sync::Arc<dyn Fn() -> u64 + Send + Sync>,
) -> Option<EtcdWatcher> {
    let waker = reloader?.waker();
    match etcd?.watch_key(PRIVILEGE_UPDATE_KEY, 0, move |event| {
        // Not log content (Go logs no watch receipt):
        // rust/scripts/run-realtikv-convergence.sh reads this JSON line.
        eprintln!(
            "{{\"event\":\"privilege_watch_fired\",\"mod_revision\":{},\"value\":{}}}",
            event.mod_revision,
            json_string(&String::from_utf8_lossy(&event.value))
        );
        // Go `decodePrivilegeEvent`, skipping this server's own events.
        let later = tidb_domain_core::cluster_privileges::decode_privilege_event(
            [event.value.as_slice()],
            server_id(),
        );
        // Go `batchReadMoreData`.
        waker.nudge_with(|pending| pending.merge(later));
    }) {
        Ok(watcher) => Some(watcher),
        Err(error) => {
            emit_warning("privilege_watch_unavailable", &error.to_string());
            None
        }
    }
}

/// Starts the watch on the key TiDB announces `SET GLOBAL` changes under, so
/// this node's sysvar reloader runs within a round trip of a Go TiDB's
/// `SET GLOBAL` instead of waiting out its interval.
///
/// Mirrors [`spawn_privilege_watch`] exactly, on the sysvar key.
pub fn spawn_sysvar_watch(
    etcd: Option<&EtcdClient>,
    reloader: Option<&ReloadLoop>,
) -> Option<EtcdWatcher> {
    let waker = reloader?.waker();
    match etcd?.watch_key(SYSVAR_UPDATE_KEY, 0, move |_event| {
        // Go `LoadSysVarCacheLoop`, woken by the watch.
        tidb_logutil::bg_logger()
            .debug("Rebuilding sysvar cache from etcd watch event.", &[]);
        waker.nudge();
    }) {
        Ok(watcher) => Some(watcher),
        Err(error) => {
            emit_warning("sysvar_watch_unavailable", &error.to_string());
            None
        }
    }
}

// Not log content: a degraded state Go does not have (its etcd connect
// failure stops startup; its watches cannot fail to start), kept on stderr.
fn emit_warning(event: &str, detail: &str) {
    eprintln!(
        "{{\"event\":\"{event}\",\"level\":\"warning\",\"error\":{}}}",
        json_string(detail)
    );
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"unprintable\"".to_owned())
}

/// Every table's `(table_id, column_types)` a loaded catalog holds -- exactly
/// the argument [`load_stats_snapshot_and_loader`] needs to boot-load
/// statistics for every table this node serves.
fn stats_targets(catalog: &SessionExtendedInfoSchema) -> Result<Vec<tidb_stats_handle_syncload::real_tikv_stats::StatsTarget>, String> {
    let mut targets = Vec::new();
    for database in catalog.stored_schemas() {
        for table in catalog.schema_table_infos(database.read().name.original()).map_err(|e| e.to_string())? {
            targets.extend(tidb_stats_handle_syncload::real_tikv_stats::StatsTarget::for_table(&table.read()));
        }
    }
    Ok(targets)
}

/// Resolves the reload target set from the catalog currently published by the
/// schema follower. Go's statistics handle does the equivalent on every
/// cache update: a DDL must not leave a newly added table, or a changed column
/// type, outside later `mysql.stats_*` reads.
pub(crate) fn current_stats_targets(catalog: &InfoCache) -> Result<Vec<tidb_stats_handle_syncload::real_tikv_stats::StatsTarget>, String> {
    let current = catalog.get_latest();
    stats_targets(&current)
}

/// [`current_stats_targets`] reused while the published catalog is at the
/// same schema version: the targets are a function of the schema, so a
/// reload pass between DDLs reads no table metadata. Go's
/// `StatsCacheImpl.Update` reads only the in-memory infoschema too.
///
/// Keyed by the versions, not the image's address: an infoschema V2 reader
/// gets its own image (its own table pins) on every
/// [`InfoCache::get_latest`], so an address key missed on every pass and
/// re-read every table's metadata each statistics lease.
#[derive(Default)]
pub(crate) struct StatsTargetsMemo {
    version: Option<(u64, i64)>,
    targets: Arc<Vec<tidb_stats_handle_syncload::real_tikv_stats::StatsTarget>>,
}

impl StatsTargetsMemo {
    pub(crate) fn get(
        &mut self,
        catalog: &InfoCache,
    ) -> Result<Arc<Vec<tidb_stats_handle_syncload::real_tikv_stats::StatsTarget>>, String> {
        self.get_for(&catalog.get_latest())
    }

    /// [`Self::get`] for the catalog image `current`.
    fn get_for(
        &mut self,
        current: &SessionExtendedInfoSchema,
    ) -> Result<Arc<Vec<tidb_stats_handle_syncload::real_tikv_stats::StatsTarget>>, String> {
        let version = (current.schema_version(), current.schema_meta_version());
        if self.version != Some(version) {
            self.targets = Arc::new(stats_targets(current)?);
            self.version = Some(version);
        }
        Ok(Arc::clone(&self.targets))
    }
}

/// Go starts `loadStatsWorker` for a zero lease using its three-second
/// fallback, but returns from `UpdateTableStatsLoop` before starting
/// `asyncLoadHistogram`. Only a positive lease owns that second ticker.
fn async_stats_load_interval(stats_lease: tidb_domain_core::node_config::StatsLease) -> Option<Duration> {
    match stats_lease {
        tidb_domain_core::node_config::StatsLease::Positive(interval) => Some(interval),
        tidb_domain_core::node_config::StatsLease::Disabled | tidb_domain_core::node_config::StatsLease::Zero => None,
    }
}

/// Boot-loads the statistics startup shape selected by Go's performance
/// configuration and starts following the cluster's `mysql.stats_*`.
///
/// `lite-init-stats` selects metadata-only `InitStatsLite`; otherwise
/// `InitStats` fully loads indexes and leaves columns evicted. `skip-init-stats`
/// skips only the immediate pass, so the ordinary periodic updater remains
/// able to populate the cache. Reloads use Go `StatsCacheImpl.Update`.
///
/// Uses Go's independent `Performance.StatsLease`: negative disables all
/// loading, zero gives only the ordinary loader its three-second fallback,
/// and a positive value is the exact tick for both ordinary and asynchronous
/// loading. Stats have no schema-watch nudge; Go's own refresh is tick-only
/// too.
pub fn new_node_stats() -> Result<Arc<SharedStats>, ReloadError> {
    SharedStats::new(Default::default())
        .map(Arc::new)
        .map_err(|error| ReloadError::Spawn("loadStatsWorker", std::io::Error::other(error)))
}

/// Go `UpdateTableStatsLoop` and its `asyncLoadHistogram`, started once the
/// domain's sessions exist: the cache refresh is `StatsCacheImpl.Update` on
/// them.
pub fn spawn_node_stats(
    shared: Arc<SharedStats>,
    catalog: Arc<InfoCache>,
    stats_lease: tidb_domain_core::node_config::StatsLease,
    session_pool: Arc<tidb_domain_core::sys_session::DomainSysSessionPool>,
    load_workers: Arc<tidb_stats_handle_syncload::sync_load::StatisticsLoadWorkers>,
) -> Result<(ReloadLoop, AsyncStatsLoader), ReloadError> {
    let Some(reload_interval) = stats_lease.reload_interval() else {
        let loader = AsyncStatsLoader::disabled();
        // Nothing loads the statistics, so nothing waits for them. Go's
        // server never opens its port under a negative lease.
        loader.initialization().finish();
        return Ok((ReloadLoop::disabled("loadStatsWorker"), loader));
    };
    // The read closure needs its own handle to compare against what is
    // published; the caller keeps the original for queries.
    let published = Arc::clone(&shared);
    let config = tidb_config::config_tree::config::get_global_config();
    let performance = &config.performance;
    let initial_mode = if performance.lite_init_stats {
        InitialStatsLoad::Lite
    } else {
        InitialStatsLoad::IndexFull
    };
    let mut first_pass = true;
    let skip_initial = performance.skip_init_stats;
    // Go `startStatsLoading`: the SQL integration-test runner keeps only the
    // initial load (`initStats`), no periodic refresh.
    let skip_periodic_refresh = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/domain/skipPeriodicStatsRefresh")
        .is_some_and(|value| value.as_bool() == Some(true));
    let (async_loader, async_init) = if let Some(async_interval) =
        async_stats_load_interval(stats_lease)
    {
        let async_shared = Arc::clone(&shared);
        let async_catalog = Arc::clone(&catalog);
        let async_pool = Arc::clone(&session_pool);
        let (loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            async_interval,
            Box::new({
                let mut memo = StatsTargetsMemo::default();
                move || {
                let targets = match memo.get(&async_catalog) {
                    Ok(targets) => targets,
                    Err(error) => {
                        tidb_stats_handle_logutil::stats_err_verbose_sample_logger().warn("Load histograms failed", &[crate::domain::zap_error(error)]);
                        return;
                    }
                };
                if let Err(error) = tidb_stats_handle_syncload::real_tikv_stats::load_needed_histograms(
                    &tidb_domain_core::sys_session::StatsPool {
                        session_pool: Some(&async_pool),
                    },
                    &targets,
                    &async_shared,
                    &load_workers,
                ) {
                    // Go `Domain.asyncLoadHistogram`.
                    tidb_stats_handle_logutil::stats_err_verbose_sample_logger()
                        .warn("Load histograms failed", &[crate::domain::zap_error(error)]);
                }
            }}),
        )?;
        (loader, init)
    } else {
        let loader = AsyncStatsLoader::disabled();
        let init = loader.initialization();
        (loader, init)
    };
    let update_catalog = Arc::clone(&catalog);
    let update_pool = Arc::clone(&session_pool);
    let reloader = tidb_stats_handle_syncload::stats_watch::load_stats_worker(
        Arc::clone(&shared),
        reload_interval,
        Box::new({
        let mut memo = StatsTargetsMemo::default();
        move || {
            let shared = &published;
            let targets = memo.get(&update_catalog)?;
            if first_pass {
                first_pass = false;
                // Go `Domain.initStats`' log lines.
                let stats_logger = tidb_stats_handle_logutil::stats_logger();
                let result = if skip_initial {
                    stats_logger.info(
                        "Skipping initial stats due to skip-grant-table being set",
                        &[],
                    );
                    Ok(StatsReloadReadResult::Unchanged)
                } else {
                    let started = std::time::Instant::now();
                    let init_fields = |started: std::time::Instant| {
                        vec![
                            tidb_log::Field::new(
                                "isLiteInitStats",
                                tidb_log::Value::Bool(matches!(
                                    initial_mode,
                                    InitialStatsLoad::Lite
                                )),
                            ),
                            tidb_log::Field::duration("duration", started.elapsed()),
                        ]
                    };
                    // Go `Domain.initStats` -> `Handle.InitStats(Lite)` on the
                    // statistics handle's sessions.
                    match tidb_stats_handle::bootstrap::init_stats(
                        Arc::new(tidb_domain_core::sys_session::OwnedStatsPool(Arc::clone(
                            &update_pool,
                        ))),
                        &targets,
                        &[],
                        initial_mode,
                    ) {
                        Ok(snapshot) => {
                            stats_logger.info("Init stats succeed", &init_fields(started));
                            Ok(StatsReloadReadResult::Publish(snapshot))
                        }
                        Err(error) => {
                            let mut fields = init_fields(started);
                            fields.push(crate::domain::zap_error(&error));
                            stats_logger.error("Init stats failed", &fields);
                            Err(error.to_string())
                        }
                    }
                };
                if skip_periodic_refresh {
                    stats_logger.info("periodic stats refresh disabled for SQL integration tests", &[]);
                }
                return result;
            }
            if skip_periodic_refresh {
                return Ok(StatsReloadReadResult::Unchanged);
            }
            match tidb_stats_handle_syncload::real_tikv_stats::update_stats_cache(
                &tidb_domain_core::sys_session::StatsPool {
                    session_pool: Some(&update_pool),
                },
                &targets,
                shared,
                stats_lease.slow_save_interval(),
                Vec::new(),
            ) {
                Ok(true) => Ok(StatsReloadReadResult::Updated),
                Ok(false) => Ok(StatsReloadReadResult::Unchanged),
                Err(error) => Err(error.to_string()),
            }
        }}),
        Some(async_init),
    )?;
    Ok((reloader, async_loader))
}

/// Publishes the startup catalog and starts following the cluster's schema.
///
/// Go's domain reloads at `schemaLease / 2` so a node is never more than one
/// lease behind; the same halving is applied here to the configured lease.
///
/// A failed pass is not fatal and does not stop the thread: the previously
/// published catalog stays in force and the next tick tries again, which is
/// what Go's reload loop does with a failed `Reload`.
///
/// `startup_lease_grant_ts` is the timestamp `startup` was read at
/// ([`tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster_at`]).
pub fn spawn_catalog_reloader<S>(
    startup: SessionExtendedInfoSchema,
    startup_lease_grant_ts: u64,
    transaction_opener: TikvStorage<S>,
    schema_lease: Duration,
    row_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
) -> Result<(Arc<InfoCache>, Syncer, Arc<SchemaValidator>), ReloadError>
where
    S: StoreClient,
{
    if schema_lease.is_zero() {
        return Err(ReloadError::ZeroInterval("SyncLoop"));
    }
    // Go `isvalidator.New(do.schemaLease)` (`domain.go:612`): one validator
    // per node, its lease the schema lease.
    let validator = Arc::new(SchemaValidator::new(schema_lease));
    // Go `Domain.Init` runs `isSyncer.Reload()` (`domain.go:779`) before the
    // reload loop starts and before any session exists. That startup load is
    // a full one, so `Reload` resets the validator and renews its lease at
    // the load's own timestamp (`issyncer/syncer.go:455-458`, `:494`). Left
    // unrenewed until the loop's first tick, `schemaLease / 2` later, every
    // commit in that window was `ResultUnknown` until its retries ran out:
    // 8027 on the first COMMIT after boot.
    validator.reset();
    validator.update(
        startup_lease_grant_ts,
        0,
        startup.schema_meta_version(),
        None,
    );
    let catalog = Arc::new(InfoCache::new(startup));
    catalog.set_row_ids(row_ids);
    let loader = Arc::clone(&catalog);
    catalog.install_gc_store(Arc::new(transaction_opener.clone()));
    let pass_validator = Arc::clone(&validator);
    let reloader = Syncer::spawn(
        Arc::clone(&catalog),
        schema_lease / 2,
        Box::new(move |current| {
            match reload(
                &transaction_opener,
                PRODUCTION_CONTROL_PLANE_TIMEOUT,
                current,
                &loader,
            ) {
                Ok(at) => Ok(note_reload(
                    &loader,
                    &pass_validator,
                    current.schema_meta_version(),
                    at,
                )),
                Err(error) => Err(error.to_string()),
            }
        }),
    )?;
    Ok((catalog, reloader, validator))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_model::column::ColumnInfo;
    use tidb_model::db::DBInfo;
    use tidb_model::table_info::TableInfo;

    fn catalog(table_id: i64, column_id: i64) -> SessionExtendedInfoSchema {
        let column = ColumnInfo::new(
            column_id,
            "value",
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        SessionExtendedInfoSchema::init_with_db_infos(
            vec![tidb_model::GoShared::new(DBInfo {
                deprecated_tables: vec![TableInfo {
                    id: table_id,
                    columns: vec![column].into(),
                    ..TableInfo::default()
                }]
                .into(),
                ..DBInfo::default()
            })],
            Vec::new(),
            Vec::new(),
            table_id,
        )
    }

    #[test]
    fn statistics_reload_targets_follow_the_current_catalog() {
        let shared = InfoCache::new(catalog(11, 101));
        assert_eq!(
            current_stats_targets(&shared).unwrap()
                .into_iter()
                .map(|target| {
                    (
                        target.physical_id,
                        target.column_types.into_keys().collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![(11, vec![101])]
        );

        // A DDL publication must affect the next stats pass. The old path
        // captured the first target vector and would have kept reading table
        // 11 with its old type map forever.
        shared.upsert(catalog(22, 202));
        assert_eq!(
            current_stats_targets(&shared).unwrap()
                .into_iter()
                .map(|target| {
                    (
                        target.physical_id,
                        target.column_types.into_keys().collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![(22, vec![202])]
        );
    }

    /// A reload pass reuses the targets while the published image is the
    /// same one, and a DDL publication still reaches the next pass (the
    /// memo must not keep the first image's targets).
    #[test]
    fn statistics_reload_targets_memo_follows_the_published_image() {
        let shared = InfoCache::new(catalog(11, 101));
        let mut memo = StatsTargetsMemo::default();
        let first = memo.get(&shared).unwrap();
        assert!(Arc::ptr_eq(&first, &memo.get(&shared).unwrap()));
        assert_eq!(first.iter().map(|target| target.physical_id).collect::<Vec<_>>(), [11]);

        shared.upsert(catalog(22, 202));
        let next = memo.get(&shared).unwrap();
        assert!(!Arc::ptr_eq(&first, &next));
        assert_eq!(
            next.iter()
                .map(|target| (target.physical_id, target.column_types.keys().copied().collect::<Vec<_>>()))
                .collect::<Vec<_>>(),
            [(22, vec![202])]
        );
    }

    /// An infoschema V2 reader gets its own image of the same schema on
    /// every `get_latest`; the memo still reuses the targets until the
    /// schema version moves (an address key re-read every table each lease).
    #[test]
    fn statistics_reload_targets_memo_reuses_targets_across_images_of_one_version() {
        let schema = catalog(11, 101);
        let mut memo = StatsTargetsMemo::default();
        // Two images alive at once, at two addresses (as two readers hold).
        let (one, other) = (Box::new(schema.clone()), Box::new(schema.clone()));
        let first = memo.get_for(&one).unwrap();
        let again = memo.get_for(&other).unwrap();
        assert!(Arc::ptr_eq(&first, &again), "a second image of the same version re-read the targets");
        let next = memo.get_for(&catalog(22, 202)).unwrap();
        assert_eq!(next.iter().map(|target| target.physical_id).collect::<Vec<_>>(), [22]);
    }

    #[test]
    fn asynchronous_statistics_loading_requires_a_positive_lease() {
        assert_eq!(
            async_stats_load_interval(tidb_domain_core::node_config::StatsLease::Disabled),
            None
        );
        assert_eq!(
            async_stats_load_interval(tidb_domain_core::node_config::StatsLease::Zero),
            None
        );
        assert_eq!(
            async_stats_load_interval(tidb_domain_core::node_config::StatsLease::Positive(
                Duration::from_secs(7)
            )),
            Some(Duration::from_secs(7))
        );
    }
}
