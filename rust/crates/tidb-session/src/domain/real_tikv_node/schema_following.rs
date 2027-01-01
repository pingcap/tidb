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
/// `etcdClient`, from `store.EtcdAddrs()`).
///
/// A failure here is a warning, never a startup error: Go's domain runs with
/// `etcdCli == nil` too, its announcements only make peers reload *sooner*,
/// and it carries on when a PUT fails (`pkg/ddl/job_worker.go` logs "update
/// latest schema version failed" and continues outside MDL). The consumers
/// that cannot run without etcd refuse on their own.
pub fn connect_etcd_client(config: &NodeConfig, etcd_addrs: &[String]) -> Option<Arc<EtcdClient>> {
    match EtcdClient::connect_with_security(
        etcd_addrs.iter().map(String::as_str),
        PRODUCTION_CONTROL_PLANE_TIMEOUT,
        Arc::new(config.cluster_security.clone()),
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
            tidb_goruntime::go_json_literal(&event.value)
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
        tidb_goruntime::go_json_literal(detail.as_bytes())
    );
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

/// An empty statistics cache for this node.
pub fn new_node_stats() -> Result<Arc<Cache>, ReloadError> {
    Cache::new()
        .map(Arc::new)
        .map_err(|error| ReloadError::Spawn("loadStatsWorker", std::io::Error::other(error)))
}

/// Go `Domain.startStatsLoading` and `asyncLoadHistogram`, started once the
/// domain's sessions exist: loads the statistics of the tables of `catalog`
/// into `cache` and follows the cluster's `mysql.stats_*` on `session_pool`.
///
/// `stats_lease` is Go's `Performance.StatsLease`: negative loads nothing,
/// zero gives only the ordinary loader, its three-second tick, and a positive
/// value is the tick of both loaders.
pub fn spawn_node_stats(
    cache: Arc<Cache>,
    catalog: Arc<InfoCache>,
    stats_lease: tidb_domain_core::node_config::StatsLease,
    session_pool: Arc<tidb_domain_core::sys_session::DomainSysSessionPool>,
) -> Result<(ReloadLoop, AsyncStatsLoader), ReloadError> {
    // Go `LoadStatsDiagnostic` calls `startStatsLoading` whatever the lease:
    // a negative one still gets the initial load.
    let initial_load_only = stats_lease.reload_interval().is_none() && tidb_config_diagnosticmode::enabled();
    let Some(reload_interval) =
        stats_lease.reload_interval().or(initial_load_only.then_some(Duration::from_secs(60 * 60)))
    else {
        let loader = AsyncStatsLoader::disabled();
        // Nothing loads the statistics, so nothing waits for them. Go's
        // server never opens its port under a negative lease.
        loader.initialization().finish();
        return Ok((ReloadLoop::disabled("loadStatsWorker"), loader));
    };
    let pool = tidb_domain_core::sys_session::OwnedStatsPool(session_pool);
    let (async_loader, initialized) = if let Some(async_interval) = async_stats_load_interval(stats_lease) {
        let (cache, catalog, pool) = (Arc::clone(&cache), Arc::clone(&catalog), pool.clone());
        AsyncStatsLoader::spawn_waiting_for_init(
            async_interval,
            Box::new(move || {
                if let Err(error) = tidb_stats_handle_syncload::real_tikv_stats::load_needed_histograms(
                    &pool,
                    &catalog.get_latest(),
                    &cache,
                ) {
                    // Go `Domain.asyncLoadHistogram`.
                    tidb_stats_handle_logutil::stats_err_verbose_sample_logger()
                        .warn("Load histograms failed", &[crate::domain::zap_error(error)]);
                }
            }),
        )?
    } else {
        let loader = AsyncStatsLoader::disabled();
        let initialized = loader.initialization();
        (loader, initialized)
    };
    // Go `startStatsLoading`: the SQL integration-test runner keeps only the
    // initial load, no periodic refresh.
    let skip_periodic_refresh = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/domain/skipPeriodicStatsRefresh")
        .is_some_and(|value| value.as_bool() == Some(true));
    let load = {
        let (cache, catalog, pool) = (Arc::clone(&cache), Arc::clone(&catalog), pool.clone());
        move || {
            init_stats(&cache, &catalog, pool);
            if skip_periodic_refresh {
                tidb_stats_handle_logutil::stats_logger()
                    .info("periodic stats refresh disabled for SQL integration tests", &[]);
            }
        }
    };
    let update = move || {
        if skip_periodic_refresh || initial_load_only {
            return Ok(());
        }
        cache
            .update(
                &tidb_gocontext::Context::background(),
                &pool,
                stats_lease.slow_save_interval(),
                &catalog.get_latest(),
                Vec::new(),
            )
            .map_err(|error| error.to_string())
    };
    let reloader = tidb_stats_handle_syncload::stats_watch::load_stats_worker(
        reload_interval,
        Box::new(load),
        Box::new(update),
        initialized,
    )?;
    Ok((reloader, async_loader))
}

/// Go `Domain.initStats`: `InitStatsLite` under `lite-init-stats`, else
/// `InitStats`; nothing under `skip-init-stats`, whose cache the periodic
/// update fills.
fn init_stats(cache: &Cache, catalog: &InfoCache, pool: tidb_domain_core::sys_session::OwnedStatsPool) {
    let config = tidb_config::config_tree::config::get_global_config();
    let performance = &config.performance;
    let logger = tidb_stats_handle_logutil::stats_logger();
    if performance.skip_init_stats {
        logger.info("Skipping initial stats due to skip-grant-table being set", &[]);
        return;
    }
    let lite = performance.lite_init_stats;
    let mode = if lite { InitialStatsLoad::Lite } else { InitialStatsLoad::IndexFull };
    let started = std::time::Instant::now();
    let loaded = tidb_stats_handle::bootstrap::init_stats(Arc::new(pool), &catalog.get_latest(), cache, &[], mode);
    let mut fields = vec![
        tidb_log::Field::bool("isLiteInitStats", lite),
        tidb_log::Field::duration("duration", started.elapsed()),
    ];
    match loaded {
        Ok(()) => logger.info("Init stats succeed", &fields),
        Err(error) => {
            fields.push(crate::domain::zap_error(&error));
            logger.error("Init stats failed", &fields);
        }
    }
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
                current,
                &loader,
            ) {
                Ok(at) => Ok(note_reload(
                    &transaction_opener,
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
