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

//! Go `session.bootstrap` over a store: the system tables, the DDL jobs of
//! `doDDLWorks`, then `doDMLWorks`.
//!
//! Shared by cluster startup and `--store unistore` boot. Go commits the
//! DDL jobs before `doDMLWorks`, so a bootstrap interrupted between those
//! phases resumes through the statements' IF NOT EXISTS checks.

use std::time::Duration;

use crate::mysql_bootstrap::BootstrapLayout;
use tidb_ddl::pre_split::BootstrapSplits;
use tidb_store_driver_txn::transaction::{StoreClient, TikvStorage};

thread_local! {
    static LAYOUT_OVERRIDE: std::cell::Cell<Option<BootstrapLayout>> =
        const { std::cell::Cell::new(None) };
}

/// Makes the bootstraps this thread publishes use `layout` instead of the
/// build's kernel layout, so one test binary can exercise both kernels'
/// layouts. Production never calls it.
#[doc(hidden)]
pub fn override_layout_on_this_thread(layout: Option<BootstrapLayout>) {
    LAYOUT_OVERRIDE.with(|cell| cell.set(layout));
}

/// Whether this thread bootstraps an overridden layout, which no shared
/// bootstrapped image holds.
pub(crate) fn layout_overridden_on_this_thread() -> bool {
    LAYOUT_OVERRIDE.with(std::cell::Cell::get).is_some()
}

/// The layout this build's kernel bootstraps.
fn layout() -> BootstrapLayout {
    LAYOUT_OVERRIDE
        .with(std::cell::Cell::get)
        .or_else(layout_from_test_environment)
        .unwrap_or_else(BootstrapLayout::of_kernel)
}

/// Debug builds only: `TIDB_RS_TEST_BOOTSTRAP_LAYOUT=nextgen|classic` runs a
/// whole test binary over the other kernel's layout.
fn layout_from_test_environment() -> Option<BootstrapLayout> {
    if !cfg!(debug_assertions) {
        return None;
    }
    match std::env::var("TIDB_RS_TEST_BOOTSTRAP_LAYOUT").ok()?.as_str() {
        "nextgen" => Some(BootstrapLayout::NextGen),
        "classic" => Some(BootstrapLayout::Classic),
        _ => None,
    }
}

/// Go `BootstrapSession`'s bootstrap of a fresh store, on a bootstrap domain
/// of its own: the system tables and settings that come before the domain,
/// then `bootstrap(s)`'s `doDDLWorks` and `doDMLWorks`. Returns the region
/// splits its tables owe ([`tidb_ddl::pre_split::split_bootstrap_tables`]):
/// the store's opener has no region store for the jobs to split with.
///
/// # Errors
///
/// A step's error; the next bootstrap of the store resumes.
pub fn publish_bootstrap<S: StoreClient>(
    opener: &TikvStorage<S>,
    timeout: Duration,
) -> Result<BootstrapSplits, String> {
    publish_bootstrap_for_keyspace(opener, timeout, &tidb_vardef::snapshot::process())
}

/// Embedded bootstrap with the same setting ownership as the serving domain.
pub(crate) fn publish_bootstrap_for_keyspace<S: StoreClient>(
    opener: &TikvStorage<S>,
    timeout: Duration,
    vardef: &tidb_vardef::VardefSnapshot,
) -> Result<BootstrapSplits, String> {
    let mut splits = init_system_tables(opener, timeout)?;
    crate::mysql_bootstrap::init_tidb_schema_cache_size(opener, timeout, vardef)?;
    let store = crate::bootstrap::TxnUpgradeStore::new(opener, timeout);
    crate::upgrade_run::init_mdl_for_bootstrap(&store, tidb_ddl::StartMode::Bootstrap)?;
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::for_bootstrap(opener.clone(), timeout)?;
    let domain = pool.store_domain().ok_or_else(|| "the bootstrap pool has no domain".to_owned())?;
    do_ddl_works(&domain)?;
    crate::domain::cluster_session_node::do_dml_works(&domain, &store, &tidb_ddl_serverstate::MemSyncer::new())?;
    splits.table_ids = created_table_ids(&domain)?;
    Ok(splits)
}

/// Go `doDDLWorks` under this build's layout, on `domain`'s DDL
/// ([`crate::mysql_bootstrap::do_ddl_works`]).
///
/// # Errors
///
/// A statement's error.
pub fn do_ddl_works(domain: &tidb_domain_core::domain::Domain) -> Result<(), String> {
    crate::mysql_bootstrap::do_ddl_works(domain, layout()).map_err(|error| error.to_string())
}

/// The `mysql.*` tables `doDDLWorks` created with `CREATE TABLE` jobs, in the
/// order of those jobs.
fn created_table_ids(domain: &tidb_domain_core::domain::Domain) -> Result<Vec<i64>, String> {
    if layout() == BootstrapLayout::NextGen {
        return Ok(Vec::new());
    }
    let catalog = domain.catalog_snapshot();
    crate::mysql_bootstrap::classic_bootstrap_tables()
        .map(|table| {
            catalog
                .table_info_by_name(tidb_mysql::consts::SystemDB, table.name)
                .map(|(_, info)| info.read().id)
                .ok_or_else(|| format!("mysql.{} was not created", table.name))
        })
        .collect()
}

/// Go `bootstrapSessionImpl`'s `bootstrapSchemas` (next-gen) and
/// `InitDDLTables` under this build's layout, before the bootstrap domain
/// starts. Returns the id batches whose regions they owe a split.
pub fn init_system_tables<S: StoreClient>(
    opener: &TikvStorage<S>,
    timeout: Duration,
) -> Result<BootstrapSplits, String> {
    let layout = layout();
    let mut global_batches = Vec::new();
    if layout == BootstrapLayout::NextGen {
        global_batches.extend(crate::mysql_bootstrap::bootstrap_next_gen_schemas(opener, timeout)?);
    }
    global_batches.extend(crate::mysql_bootstrap::init_ddl_tables(opener, timeout, layout)?);
    Ok(BootstrapSplits {
        global_batches,
        table_ids: Vec::new(),
    })
}

/// Go `runBootstrapSQLFile`: this process bootstrapped the store, so
/// `BootstrapSession` runs the `initialize-sql-file`.
static RUN_BOOTSTRAP_SQL_FILE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Go `runBootstrapSQLFile`.
pub(crate) fn run_bootstrap_sql_file() -> bool {
    RUN_BOOTSTRAP_SQL_FILE.load(std::sync::atomic::Ordering::Acquire)
}

/// Go `session.bootstrap`'s end once the owner finished the bootstrap:
/// `runBootstrapSQLFile = true` and the line it logs.
pub fn log_bootstrap_successful(started: std::time::Instant) {
    RUN_BOOTSTRAP_SQL_FILE.store(true, std::sync::atomic::Ordering::Release);
    tidb_logutil::bg_logger().info(
        "bootstrap successful",
        &[tidb_log::Field::duration("take time", started.elapsed())],
    );
}

#[cfg(test)]
mod tests {
    use super::BootstrapLayout;

    /// Go `TestBootstrap` (`pkg/session/bootstrap_test.go`) and the
    /// `TestCreateTables` refresh-failure callback: bootstrap runs the same
    /// delivery loop as user DDL, survives a transient GetJobByID failure,
    /// and leaves the root account and global variables queryable by SQL.
    #[test]
    fn test_bootstrap() {
        // Go `cmd/tidb-server.setGlobalVars` normalizes this legacy config
        // before BootstrapSession; tests/integrationtest/config.toml uses it.
        let restore_config = tidb_config::config_tree::config::restore_func();
        tidb_config::config_tree::config::update_global(|config| config.lease = "0".to_owned());
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
        use std::time::Duration;
        use tidb_ddl_build::session_pool::DdlSessionPool;
        let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&refreshes);
        let _refresh = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/mockGetJobByIDFail", move |arg| {
                if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                    *arg.downcast_mut::<Option<tidb_ddl_systable::SystemTableManagerError>>().unwrap() =
                        Some(tidb_ddl_systable::SystemTableManagerError::Sql("mock get job by ID failed".to_owned()));
                }
            },
        );
        super::publish_bootstrap(&opener, Duration::from_secs(20)).unwrap();
        assert!(refreshes.load(Ordering::SeqCst) >= 2, "bootstrap must use deliveryJob and retry GetJobByID");
        let pool = crate::ddl_session_pool::NodeDdlSessionPool::for_store(
            opener, Duration::from_secs(20), Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
            true, Duration::from_millis(500),
        ).unwrap();
        let se = pool.open_sql_session().unwrap();
        let root = tidb_ddl_build::session_pool::execute(&se, "select Host, User from mysql.user", "test", &[]).unwrap();
        assert_eq!(root.len(), 1);
        assert_eq!(root[0][0].go_bytes(), b"%");
        assert_eq!(root[0][1].go_bytes(), b"root");
        assert!(tidb_ddl_build::session_pool::execute(&se, "select variable_name from mysql.global_variables", "test", &[]).unwrap().len() > 1);
        assert!(tidb_ddl_build::session_pool::execute(&se, "select job_id from mysql.tidb_ddl_job", "test", &[]).unwrap().is_empty());
        restore_config();
    }

    /// Go `TestBootstrapWithError`: DDL completed but the session died
    /// before doDMLWorks; the next session resumes and seeds the tables.
    #[test]
    fn test_bootstrap_with_error() {
        use std::{sync::Arc, time::Duration};
        use tidb_ddl_build::session_pool::DdlSessionPool;
        let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        let timeout = Duration::from_secs(20);
        // Stop after the DDL jobs, as Go's test stops after doDDLWorks.
        super::init_system_tables(&opener, timeout).unwrap();
        {
            let pool = crate::ddl_session_pool::NodeDdlSessionPool::for_bootstrap(opener.clone(), timeout).unwrap();
            super::do_ddl_works(&pool.store_domain().unwrap()).unwrap();
        }
        super::publish_bootstrap(&opener, timeout).unwrap();
        let pool = crate::ddl_session_pool::NodeDdlSessionPool::for_store(
            opener, timeout, Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
            true, Duration::from_millis(500),
        ).unwrap();
        let se = pool.open_sql_session().unwrap();
        let rows = tidb_ddl_build::session_pool::execute(&se, "select Host, User from mysql.user", "test", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].go_bytes(), b"%");
        assert_eq!(rows[0][1].go_bytes(), b"root");
    }

    /// Go `InitDDLTables` and `bootstrapNextGenSchemas` skip what an earlier
    /// run made; they cut one batch per version group they create.
    #[test]
    fn init_system_tables_runs_once() {
        for (layout, schema_batches) in [(BootstrapLayout::Classic, 0), (BootstrapLayout::NextGen, 5)] {
            super::override_layout_on_this_thread(Some(layout));
            let timeout = std::time::Duration::from_secs(20);
            let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
            let splits = super::init_system_tables(&opener, timeout).unwrap();
            assert_eq!(
                splits.global_batches.len(),
                schema_batches + tidb_metadef::DDL_TABLE_VERSION_TABLES.len()
            );
            assert!(super::init_system_tables(&opener, timeout).unwrap().global_batches.is_empty());
        }
        super::override_layout_on_this_thread(None);
    }

    /// Go `TestSchemaCacheSizeVar` (`pkg/session/tidb_test.go`), and a
    /// restart takes the stored size.
    #[test]
    fn test_schema_cache_size_var() {
        use std::sync::atomic::Ordering;
        let timeout = std::time::Duration::from_secs(20);
        let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        let stored = |set: Option<u64>| {
            let mut storage = tidb_store_driver_txn::meta_txn::MetaTxnStorage::new(&opener, timeout);
            let mut size = None;
            tidb_kv::run_in_new_txn(&tidb_kv::RunInNewTxnContext::default(), &mut storage, true, |transaction| {
                let mutator = tidb_meta::transaction::Mutator::new(&mut *transaction);
                if let Some(size) = set {
                    mutator.set_schema_cache_size(size)?;
                }
                size = mutator.schema_cache_size()?;
                Ok(())
            })
            .unwrap();
            size
        };
        let default = tidb_vardef::defaults::DEF_TIDB_SCHEMA_CACHE_SIZE as u64;
        assert_eq!(stored(None), None);
        crate::mysql_bootstrap::init_tidb_schema_cache_size(&opener, timeout, &tidb_vardef::snapshot::process()).unwrap();
        assert_eq!(stored(None), Some(default));
        assert_eq!(tidb_vardef::SCHEMA_CACHE_SIZE.load(Ordering::Acquire), default);

        stored(Some(0));
        crate::mysql_bootstrap::init_tidb_schema_cache_size(&opener, timeout, &tidb_vardef::snapshot::process()).unwrap();
        assert_eq!(tidb_vardef::SCHEMA_CACHE_SIZE.load(Ordering::Acquire), 0);
        tidb_vardef::SCHEMA_CACHE_SIZE.store(default, Ordering::Release);
    }
}
