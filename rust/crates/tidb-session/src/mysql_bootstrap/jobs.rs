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

//! The Classic kernel's bootstrap: Go `bootstrapSessionImpl` without
//! `bootstrapSchemas` (`kerneltype.IsClassic()`).
//!
//! Go creates the `mysql` database with an ordinary id (`InitDDLTables`,
//! `Mutator.CreateMySQLDatabaseIfNotExists`: the first `GenGlobalID`), writes
//! the DDL-owned tables straight into meta at their reserved ids, and then
//! runs `doDDLWorks` as ordinary DDL: `CREATE DATABASE sys`, one `CREATE
//! TABLE` per `mysql.*` table, the two views, `CREATE DATABASE test` and
//! `ALTER RESOURCE GROUP default`. Each statement is a DDL job, so each draws
//! its object id and then its job id from `NextGlobalID`, publishes its own
//! schema version and diff, and ends as a `mysql.tidb_ddl_history` row.
//!
//! Production executes this statement sequence through the ordinary DDL
//! session pool, committing each job as Go does. Deterministic artifact tests
//! use the same sequence with snapshot planners and inspect the net writes.

use std::collections::{BTreeMap, BTreeSet};

use tidb_ast::CiString;
use tidb_kv::transaction::{BufferMutation, BufferMutationOp};
use tidb_meta::{key, value};
use tidb_model::db::DBInfo;
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_model::JobVersion;

use super::{
    build_bootstrap_table, build_bootstrap_view, encode_error, get_schema_cache_size,
    schema_cache_size_kv_key, BootstrapEnvironment, BootstrapError, BootstrapLayout,
    BootstrapSplits, BootstrapWrite, BOOTSTRAP_VIEWS, SYSTEM_DB, SYSTEM_DB_CHARSET,
    SYSTEM_DB_COLLATION, SYS_DB,
};
use tidb_ddl::cluster_ddl::add_index::AddIndexSubmission;
use tidb_ddl::cluster_ddl::{
    plan_persisted_ddl_job_step, PersistedDdlJobPlan, ResourceGroupUpdate,
};
use tidb_ddl_jobsubmit::plan_assign_global_ids;
use tidb_infoschema::cluster_catalog::{
    load_info_schema, ClusterCatalogError, MetaPairs, MetaSnapshot,
};
use tidb_metadef::system::SYSTEM_DATABASE_ID;
use tidb_metadef::{BOOTSTRAP_TABLES, DDL_TABLE_VERSION_TABLES, NEXT_GEN_ONLY_BOOTSTRAP_TABLES};

/// The writes a planner has made on top of a snapshot, readable through the
/// snapshot interface, so one job's planners see the previous job's commit.
struct Overlay<'a, S: MetaSnapshot> {
    base: &'a mut S,
    /// `None` is a deletion.
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// While set, a catalog scan sees only these table keys: every other
    /// table meta key is withheld from scans (not from point reads), so a job
    /// planner that loads the whole catalog parses the few tables it needs
    /// instead of everything the bootstrap has created so far. See
    /// [`Overlay::withhold_tables_but`].
    visible_tables: Option<BTreeSet<Vec<u8>>>,
}

impl<'a, S: MetaSnapshot> Overlay<'a, S> {
    fn new(base: &'a mut S) -> Self {
        Self {
            base,
            writes: BTreeMap::new(),
            visible_tables: None,
        }
    }

    /// Withholds every table meta key written after this call from catalog
    /// scans. The bootstrap's DDL jobs create tables that share nothing with
    /// each other (no foreign key, no name, no view body names another), so a
    /// job plans the same write set whether or not it sees its predecessors;
    /// the catalog load every planner step makes is what costs, and it grows
    /// with each table. `hide_created_tables_changes_nothing` pins the claim.
    fn withhold_tables_but(&mut self, visible: BTreeSet<Vec<u8>>) {
        self.visible_tables = Some(visible);
    }

    /// Ends [`Self::withhold_tables_but`].
    fn show_all(&mut self) {
        self.visible_tables = None;
    }

    fn table_keys(&self) -> BTreeSet<Vec<u8>> {
        self.writes
            .iter()
            .filter(|(raw_key, stored)| stored.is_some() && is_table_meta_key(raw_key))
            .map(|(raw_key, _)| raw_key.clone())
            .collect()
    }

    fn withheld(&self, raw_key: &[u8]) -> bool {
        self.visible_tables
            .as_ref()
            .is_some_and(|visible| is_table_meta_key(raw_key) && !visible.contains(raw_key))
    }

    fn apply(&mut self, mutations: &[BufferMutation]) {
        for mutation in mutations {
            match mutation.kind() {
                BufferMutationOp::Set => {
                    self.writes
                        .insert(mutation.key().to_vec(), Some(mutation.value().to_vec()));
                }
                BufferMutationOp::Delete => {
                    self.writes.insert(mutation.key().to_vec(), None);
                }
                BufferMutationOp::Lock => {}
            }
        }
    }

    /// The net write set: the last write of every key, minus the deletions of
    /// keys the base never held.
    fn net_mutations(&mut self) -> Result<Vec<BufferMutation>, BootstrapError> {
        let mut net = Vec::with_capacity(self.writes.len());
        for (raw_key, stored) in &self.writes {
            match stored {
                Some(stored) => net.push(BufferMutation::set(raw_key.clone(), stored.clone())?),
                None => {
                    if self.base.get(raw_key)?.is_some() {
                        net.push(BufferMutation::delete(raw_key.clone())?);
                    }
                }
            }
        }
        Ok(net)
    }
}

impl<S: MetaSnapshot> MetaSnapshot for Overlay<'_, S> {
    fn get(&mut self, raw_key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        match self.writes.get(raw_key) {
            Some(stored) => Ok(stored.clone()),
            None => self.base.get(raw_key),
        }
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> =
            self.base.scan_prefix(prefix)?.into_iter().collect();
        for (raw_key, stored) in self.writes.range(prefix.to_vec()..) {
            if !raw_key.starts_with(prefix) {
                break;
            }
            if self.withheld(raw_key) {
                continue;
            }
            match stored {
                Some(stored) => {
                    merged.insert(raw_key.clone(), stored.clone());
                }
                None => {
                    merged.remove(raw_key);
                }
            }
        }
        Ok(merged.into_iter().collect())
    }
}

/// A `DB:<id>` hash field `Table:<id>`: one table's stored `TableInfo`.
fn is_table_meta_key(raw_key: &[u8]) -> bool {
    tidb_tablecodec::table_key::decode_meta_key(raw_key)
        .is_ok_and(|(hash, field)| hash.starts_with(b"DB:") && field.starts_with(b"Table:"))
}

/// Go's TSO, as far as this planner needs one: every submission and every
/// worker transaction gets a later timestamp than the one before it.
struct Clock(u64, std::sync::Arc<std::sync::atomic::AtomicU64>);

impl Clock {
    fn tick(&mut self) -> u64 {
        self.0 += 1;
        self.0
    }

    /// Go `jobScheduler.seqAllocator` of the bootstrapping owner: the
    /// bootstrap's jobs finish 1, 2, 3, ...
    fn seq_allocator(&self) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        std::sync::Arc::clone(&self.1)
    }
}

/// What one bootstrap DDL statement leaves for the caller.
#[derive(Default)]
struct JobOutcome {
    /// The last schema diff the job published, if it published one.
    diff: Option<tidb_model::schema_diff::SchemaDiff>,
    /// The resource-manager write the job made before its version.
    resource_group_update: Option<ResourceGroupUpdate>,
}

/// Go's bootstrap session: no SQL mode (so a TEXT column's `''` default is a
/// warning, not an error), `tidb_enable_clustered_index` pinned to INT_ONLY
/// "to be compatible with old TiDB versions" (`BootstrapSession`), and the
/// statement text the job carries is the statement as written. Go's
/// `mustExecute` runs it through `ExecuteInternal`, so it is restricted SQL
/// (`InRestrictedSQL`), which maintenance-mode admission lets through.
fn bootstrap_context(sql: &str) -> tidb_sessionctx::StmtContext {
    tidb_ddl_build::table_info_build::default_ddl_statement_context()
        .with_strict(false)
        .with_ddl_sql_mode(0)
        .with_clustered_index_def_mode(tidb_vardef::modes::ClusteredIndexDefMode::INT_ONLY)
        .with_ddl_query(sql)
        .configure(|ctx| {
            let _ = ctx.with_mview_maintenance(false, true);
        })
}

/// Runs one statement as the DDL job Go's executor submits and the owner
/// steps to history, against the overlay.
fn run_ddl_job<S: MetaSnapshot>(
    overlay: &mut Overlay<'_, S>,
    clock: &mut Clock,
    sql: &str,
    view: Option<&TableInfo>,
) -> Result<JobOutcome, BootstrapError> {
    let job_error = |detail: String| BootstrapError::Job {
        statement: sql.lines().next().unwrap_or(sql).trim().to_owned(),
        detail,
    };
    let context: tidb_ddl::cluster_ddl::DdlContext = std::sync::Arc::new(bootstrap_context(sql));
    let tidb_ast::Stmt::Ddl(statement) = parse_statement(sql)? else {
        return Err(job_error("bootstrap statement is not DDL".to_owned()));
    };
    let start_ts = clock.tick();
    // Go `doDDLWorks`: the same typed executor builders as ordinary SQL.
    let submission = match &*statement {
        tidb_ast::DdlStmt::CreateDatabase {
            name,
            if_not_exists,
            options,
        } => {
            let (charset, collate) = tidb_ddl::cluster_ddl::database_charset_collation(&options)
                .map_err(|error| job_error(error.to_string()))?;
            tidb_ddl::cluster_ddl::create_schema::create_schema_with_info(
                overlay,
                tidb_ddl::cluster_ddl::create_schema::build_db_info(
                    &name, &charset, &collate, None,
                ),
                if *if_not_exists {
                    tidb_ddl::OnExist::Ignore
                } else {
                    tidb_ddl::OnExist::Error
                },
                context.as_ref(),
                start_ts,
                false,
            )
        }
        tidb_ast::DdlStmt::CreateTable(create) => {
            let (schema, name) =
                tidb_ddl::cluster_ddl::split_name(&create.name, SYSTEM_DB, "table")
                    .map_err(|error| job_error(error.to_string()))?;
            let build = tidb_ddl::cluster_ddl::CreateTableBuild::new(&create, &schema, &context)
                .map_err(|error| job_error(error.to_string()))?;
            tidb_ddl::cluster_ddl::create_table::create_table_job(
                overlay,
                &schema,
                &name,
                create.if_not_exists,
                &build,
                context.as_ref(),
                &|| Ok(0),
                start_ts,
                false,
            )
        }
        tidb_ast::DdlStmt::CreateView(create) => {
            let (schema, name) = tidb_ddl::cluster_ddl::split_name(&create.name, SYSTEM_DB, "view")
                .map_err(|error| job_error(error.to_string()))?;
            tidb_ddl::cluster_ddl::create_object::create_view(
                overlay,
                &schema,
                &name,
                create.or_replace,
                view.expect("bootstrap view metadata"),
                context.as_ref(),
                &|| Ok(0),
                start_ts,
                false,
            )
        }
        _ => return Err(job_error("unexpected bootstrap DDL".to_owned())),
    }
    .map_err(|error| job_error(error.to_string()))?;
    let Some(AddIndexSubmission::Job(mut spec, _)) = submission else {
        return Err(job_error("the statement queued no DDL job".to_owned()));
    };
    spec.job.version = JobVersion::V2;
    let row_ids = std::sync::Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default());
    let sessions =
        crate::ddl_session_pool::recorded::RecordedDdlSession::new(overlay, row_ids.clone())
            .map_err(|error| job_error(error.to_string()))?;
    let mut mutations = plan_assign_global_ids(overlay, std::slice::from_mut(&mut spec))
        .map_err(|error| job_error(error.to_string()))?;
    sessions
        .insert_jobs(clock.0, std::slice::from_mut(&mut spec))
        .map_err(|error| job_error(error.to_string()))?;
    sessions
        .append_mutations(&mut mutations)
        .map_err(|error| job_error(error.to_string()))?;
    overlay.apply(&mutations);
    let job_id = spec.job.id;
    drop(sessions);

    let mut outcome = JobOutcome::default();
    loop {
        let sessions =
            crate::ddl_session_pool::recorded::RecordedDdlSession::new(overlay, row_ids.clone())
                .map_err(|error| job_error(error.to_string()))?;
        let mut schema_state = sessions
            .schema_state(job_id, true)
            .map_err(|error| job_error(error.to_string()))?;
        schema_state.worker.seq_allocator = clock.seq_allocator();
        let plan =
            plan_persisted_ddl_job_step(overlay, job_id, clock.tick(), schema_state, &|| {
                tidb_vardef::defaults::DEF_TIDB_DDL_ERROR_COUNT_LIMIT
            })
            .map_err(|error| job_error(error.to_string()))?;
        let PersistedDdlJobPlan::Step(step) = plan else {
            return Err(job_error(
                "the job needs a worker the bootstrap does not run".to_owned(),
            ));
        };
        if let Some(error) = &step.run_error {
            return Err(job_error(error.to_string()));
        }
        let mut write = step.write;
        sessions
            .append_writes(&mut write)
            .map_err(|error| job_error(error.to_string()))?;
        // The side effects the owner makes beside the commit have no object
        // in the bootstrap: system tables carry no placement, label rule or
        // affinity group, and the bootstrap's statements create no index.
        if !write.label_rules.is_empty() || !write.placement_bundles.is_empty() {
            return Err(job_error(
                "the job carries a side effect the bootstrap cannot publish".to_owned(),
            ));
        }
        overlay.apply(&write.mutations);
        if write.schema_version != 0 {
            outcome.diff = Some(write.diff);
        }
        if write.resource_group_update.is_some() {
            outcome.resource_group_update = write.resource_group_update;
        }
        if step.terminal {
            return Ok(outcome);
        }
    }
}

/// [`run_ddl_job`], keeping the newest diff and resource-manager write.
fn run<S: MetaSnapshot>(
    overlay: &mut Overlay<'_, S>,
    clock: &mut Clock,
    last: &mut JobOutcome,
    sql: &str,
    view: Option<&TableInfo>,
) -> Result<(), BootstrapError> {
    let outcome = run_ddl_job(overlay, clock, sql, view)?;
    if outcome.diff.is_some() {
        last.diff = outcome.diff;
    }
    if outcome.resource_group_update.is_some() {
        last.resource_group_update = outcome.resource_group_update;
    }
    Ok(())
}

/// Go `mustExecute`: parse the bootstrap SQL without another statement IR.
fn parse_statement(sql: &str) -> Result<tidb_ast::Stmt, BootstrapError> {
    tidb_parser::parse(sql).map_err(|error| BootstrapError::Job {
        statement: sql.lines().next().unwrap_or(sql).trim().to_owned(),
        detail: format!("does not parse: {error:?}"),
    })
}

/// Refuses a keyspace that already carries the `mysql` database, found by
/// name: under the classic layout no id is reserved for it.
fn refuse_if_present<S: MetaSnapshot>(snapshot: &mut S) -> Result<(), BootstrapError> {
    for (raw_key, stored) in snapshot.scan_prefix(&key::databases_kv_prefix())? {
        let (_, field) = tidb_tablecodec::table_key::decode_meta_key(&raw_key)
            .map_err(|error| BootstrapError::Encode(format!("DBs hash key: {error}")))?;
        if !key::has_prefix(key::DB_PREFIX, &field) {
            continue;
        }
        let database = value::parse_db_info(&stored)
            .map_err(|error| BootstrapError::Encode(format!("DBInfo: {error}")))?;
        if database.name.lowercase() == SYSTEM_DB {
            return Err(BootstrapError::AlreadyPresent {
                object: format!("the `{SYSTEM_DB}` database"),
            });
        }
    }
    Ok(())
}

/// Plans the bootstrap in `layout`.
pub(super) fn plan<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
    layout: BootstrapLayout,
) -> Result<BootstrapWrite, BootstrapError> {
    plan_with(snapshot, start_ts, environment, layout, true)
}

/// Go `bootstrap` / `doDDLWorks`: commit `InitDDLTables` (when an earlier
/// step has not), then execute each statement through `domain`'s DDL when
/// given (Go `bootstrap(s)` on the bootstrap domain's session, whose DDL
/// owner runs each job), else through a bootstrap domain of the DDL session
/// pool's own, which is returned so the caller can run `doDMLWorks` on its
/// domain (Go `bootstrap(s)`: `doDDLWorks(s)`, then `doDMLWorks(s)`); with
/// `domain`, the caller runs it on that domain's bootstrap session. The
/// returned write holds only the schema-cache initialization, never active
/// job rows or seed rows.
pub(crate) fn execute_on<S: tidb_store_driver_txn::transaction::StoreClient>(
    opener: &tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener<S>,
    timeout: std::time::Duration,
    environment: &BootstrapEnvironment,
    layout: BootstrapLayout,
    domain: Option<&tidb_domain_core::domain::Domain>,
) -> Result<
    (
        BootstrapWrite,
        Option<std::sync::Arc<crate::ddl_session_pool::NodeDdlSessionPool>>,
    ),
    BootstrapError,
> {
    use std::sync::Arc;
    use tidb_domain_core::cluster_transactions::{ClusterTransactions, RealClusterTransactions};
    use tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot;
    let error = |error: String| BootstrapError::Encode(error);
    let transactions = RealClusterTransactions::new(opener.clone(), timeout);
    let snapshot = || {
        let start_ts = transactions.fresh_timestamp().map_err(error)?;
        let view = transactions.open_snapshot_at(start_ts, "").map_err(error)?;
        Ok::<_, BootstrapError>((start_ts, SnapshotMetaSnapshot::new(view)))
    };
    let (start_ts, mut current) = snapshot()?;
    let mut pool: Option<Arc<crate::ddl_session_pool::NodeDdlSessionPool>> = None;
    let mut started = false;
    let write = plan_with_executor(
        &mut current,
        start_ts,
        environment,
        layout,
        false,
        true,
        &mut |overlay, _, last, sql, view| {
            if !started {
                let mut txn = opener.begin().map_err(|e| error(e.to_string()))?;
                txn.stage_mutations(overlay.net_mutations()?)
                    .map_err(|e| error(e.to_string()))?;
                txn.commit(
                    &tidb_gocontext::Context::with_timeout(
                        &tidb_gocontext::Context::background(),
                        timeout,
                    )
                    .0,
                )
                .map_err(|e| {
                    error(
                        tidb_store_driver_txn::cluster_table_storage::commit_sql_error(&*e).message,
                    )
                })?;
                overlay.writes.clear();
                if domain.is_none() {
                    pool = Some(
                        crate::ddl_session_pool::NodeDdlSessionPool::for_bootstrap(
                            opener.clone(),
                            timeout,
                        )
                        .map_err(error)?,
                    );
                }
                started = true;
            }
            let statement = parse_statement(sql)?;
            let context = std::sync::Arc::new(bootstrap_context(sql));
            match domain {
                Some(domain) => crate::ddl_session_pool::execute_bootstrap_ddl(
                    domain, &statement, view, context,
                ),
                None => pool
                    .as_ref()
                    .expect("the bootstrap pool started")
                    .execute_bootstrap(&statement, view, context),
            }
            .map_err(|detail| BootstrapError::Job {
                statement: sql.lines().next().unwrap_or(sql).trim().to_owned(),
                detail,
            })?;
            *overlay.base = snapshot()?.1;
            let version = overlay
                .get(&key::schema_version_kv_key())?
                .as_deref()
                .map(value::parse_int_value)
                .transpose()
                .map_err(|e| error(e.to_string()))?
                .unwrap_or_default();
            last.diff = overlay
                .get(&key::schema_diff_kv_key(version))?
                .as_deref()
                .map(value::get_schema_diff)
                .transpose()
                .map_err(|e| error(e.to_string()))?
                .flatten();
            Ok(())
        },
    )?;
    Ok((write, pool))
}

/// A `TableInfo` written into meta, as `createAndSplitTables` does.
fn write_table<S: MetaSnapshot>(
    overlay: &mut Overlay<'_, S>,
    database_id: i64,
    info: &TableInfo,
) -> Result<(), BootstrapError> {
    overlay.apply(&[BufferMutation::set(
        key::table_kv_key(database_id, info.id),
        value::serialize_table_info(info).map_err(encode_error)?,
    )?]);
    Ok(())
}

fn write_database<S: MetaSnapshot>(
    overlay: &mut Overlay<'_, S>,
    id: i64,
    name: &str,
) -> Result<(), BootstrapError> {
    let database = DBInfo {
        id,
        name: CiString::new(name),
        charset: SYSTEM_DB_CHARSET.to_owned(),
        collate: SYSTEM_DB_COLLATION.to_owned(),
        state: SchemaState::PUBLIC,
        ..DBInfo::default()
    };
    overlay.apply(&[BufferMutation::set(
        key::database_kv_key(id),
        value::serialize_db_info(&database).map_err(encode_error)?,
    )?]);
    Ok(())
}

/// [`plan`], choosing whether each job's planners see the tables the earlier
/// jobs created (`false`) or only the DDL-owned ones (`true`; classic layout
/// only, whose 53 table jobs are what the withholding saves).
fn plan_with<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
    layout: BootstrapLayout,
    withhold_created_tables: bool,
) -> Result<BootstrapWrite, BootstrapError> {
    plan_with_executor(
        snapshot,
        start_ts,
        environment,
        layout,
        withhold_created_tables,
        false,
        &mut run,
    )
}

/// Go `doDDLWorks`: the ordered statements shared by bootstrap publication
/// and deterministic artifact fixtures. Only the fixture executor stages jobs.
fn plan_with_executor<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
    layout: BootstrapLayout,
    withhold_created_tables: bool,
    resume: bool,
    run: &mut impl FnMut(
        &mut Overlay<'_, S>,
        &mut Clock,
        &mut JobOutcome,
        &str,
        Option<&TableInfo>,
    ) -> Result<(), BootstrapError>,
) -> Result<BootstrapWrite, BootstrapError> {
    let classic = layout == BootstrapLayout::Classic;
    let existing_database = if resume {
        let catalog = load_info_schema(snapshot)?;
        catalog
            .schema_by_name(SYSTEM_DB)
            .map(|database| database.read().id)
    } else {
        refuse_if_present(snapshot)?;
        None
    };
    let mut overlay = Overlay::new(snapshot);
    let mut clock = Clock(start_ts, Default::default());

    // Go `bootstrap`'s first step, `InitMDLVariableForBootstrap`.
    overlay.apply(&[BufferMutation::set(
        key::metadata_lock_kv_key(),
        b"1".to_vec(),
    )?]);

    // `bootstrapSchemas` (next-gen) and `InitDDLTables`: the `mysql` database
    // is `SystemDatabaseID` under the next-gen kernel and the next global id
    // under the classic one.
    let database_id = if let Some(database_id) = existing_database {
        database_id
    } else if classic {
        let current = match overlay.get(&key::next_global_id_kv_key())? {
            Some(stored) => value::parse_int_value(&stored)
                .map_err(|error| BootstrapError::Encode(format!("NextGlobalID: {error}")))?,
            // Go's `Inc` treats a missing key as zero.
            None => 0,
        };
        overlay.apply(&[BufferMutation::set(
            key::next_global_id_kv_key(),
            value::encode_int_value(current + 1),
        )?]);
        current + 1
    } else {
        SYSTEM_DATABASE_ID
    };
    if existing_database.is_none() {
        write_database(&mut overlay, database_id, SYSTEM_DB)?;
    }

    let mut created_tables = Vec::new();
    let mut global_batches = Vec::new();
    // A resumed bootstrap over a store whose `bootstrapSchemas` already ran
    // (`super::bootstrap_schemas`, before the bootstrap domain) finds `sys`.
    let schemas_bootstrapped = resume
        && overlay
            .get(&key::database_kv_key(tidb_metadef::system::SYS_DATABASE_ID))?
            .is_some();
    if !classic && !schemas_bootstrapped {
        // `bootstrapSchemas`: `sys` and every `mysql.*` table at its reserved
        // id, cut in one split, built under the metabuild default
        // (`tidb_enable_clustered_index` ON: `mysql.user`, `mysql.tidb`,
        // `mysql.global_variables` and most others have a common handle).
        write_database(&mut overlay, tidb_metadef::system::SYS_DATABASE_ID, SYS_DB)?;
        let mut batch = Vec::new();
        for table in BOOTSTRAP_TABLES.iter() {
            let info = build_bootstrap_table(table, start_ts)?;
            write_table(&mut overlay, database_id, &info)?;
            batch.push(info.id);
            created_tables.push(info);
        }
        global_batches.push(batch);
    }

    // The DDL-owned tables keep their reserved ids under both kernels and
    // are written straight into meta, without a job or a schema version.
    for version in DDL_TABLE_VERSION_TABLES
        .iter()
        .filter(|version| environment.ddl_table_version < version.version)
    {
        let mut group = Vec::with_capacity(version.tables.len());
        for table in version.tables {
            // Go `InitDDLTables` builds under the metabuild default
            // (`tidb_enable_clustered_index` ON).
            let info = build_bootstrap_table(table, start_ts)?;
            write_table(&mut overlay, database_id, &info)?;
            group.push(info.id);
            created_tables.push(info);
        }
        global_batches.push(group);
    }
    let ddl_table_version = DDL_TABLE_VERSION_TABLES
        .last()
        .map_or(environment.ddl_table_version, |version| {
            environment.ddl_table_version.max(version.version)
        });
    if ddl_table_version > environment.ddl_table_version {
        overlay.apply(&[BufferMutation::set(
            key::ddl_table_version_kv_key(),
            value::encode_int_value(ddl_table_version),
        )?]);
    }

    // Go `doDDLWorks`.
    if classic && withhold_created_tables {
        let visible = overlay.table_keys();
        overlay.withhold_tables_but(visible);
    }
    let mut last = JobOutcome::default();
    let mut table_names = Vec::new();
    if classic {
        // `systemDatabases`: `mysql` exists, so its `IF NOT EXISTS` queues no
        // job; `sys` does. Then one `CREATE TABLE` per `mysql.*` table.
        let create_sys = format!("CREATE DATABASE IF NOT EXISTS `{SYS_DB}`");
        run(&mut overlay, &mut clock, &mut last, &create_sys, None)?;
        // Go classic `doDDLWorks`: every `versionedBootstrapSchemas` group
        // but the `nextGenOnly` ones.
        for table in BOOTSTRAP_TABLES
            .iter()
            .filter(|table| !NEXT_GEN_ONLY_BOOTSTRAP_TABLES.contains(&table.name))
        {
            run(&mut overlay, &mut clock, &mut last, table.create_sql, None)?;
            table_names.push(table.name);
        }
    }
    // The views Go creates after `insertBuiltinBindInfoRow`, whose DML is
    // seeded with the other rows below.
    for view in BOOTSTRAP_VIEWS {
        let info = build_bootstrap_view(view, 0, 0);
        run(
            &mut overlay,
            &mut clock,
            &mut last,
            view.create_sql,
            Some(&info),
        )?;
    }
    let create_test = "CREATE DATABASE IF NOT EXISTS test";
    run(&mut overlay, &mut clock, &mut last, create_test, None)?;
    let diff = last
        .diff
        .ok_or_else(|| BootstrapError::Encode("the bootstrap published no schema".to_owned()))?;
    // Go master (32438d055a8) no longer alters the default group's
    // background task types, so no bootstrap job writes the resource manager.
    let resource_group_update = last.resource_group_update;

    // The tables the jobs created, as the catalog now holds them.
    overlay.show_all();
    let mut table_ids = Vec::with_capacity(table_names.len());
    if classic {
        let stored = tidb_infoschema::cluster_catalog::list_tables(&mut overlay, database_id)?;
        for name in &table_names {
            let info = stored
                .iter()
                .find(|table| table.name.lowercase() == *name)
                .ok_or_else(|| BootstrapError::Encode(format!("mysql.{name} was not created")))?;
            table_ids.push(info.id);
            created_tables.push(info.clone());
        }
    }

    // A resumed bootstrap seeds the tables the store holds, whichever step
    // created them (`InitDDLTables` and `bootstrapSchemas` may have run
    // before it).
    if resume {
        created_tables = tidb_infoschema::cluster_catalog::list_tables(&mut overlay, database_id)?;
    }

    // Go `doDMLWorks` runs as statements after the jobs
    // ([`crate::bootstrap::do_dml_works`]); the plan writes no rows.
    // Go `InitTiDBSchemaCacheSize`.
    if get_schema_cache_size(&mut overlay)?.is_none() {
        let schema_cache_size = u64::try_from(tidb_vardef::defaults::DEF_TIDB_SCHEMA_CACHE_SIZE)
            .expect("the source schema-cache default is non-negative");
        overlay.apply(&[BufferMutation::set(
            schema_cache_size_kv_key(),
            schema_cache_size.to_string().as_bytes(),
        )?]);
    }

    let schema_version = diff.version;
    let mutations = overlay.net_mutations()?;
    Ok(BootstrapWrite {
        splits: BootstrapSplits {
            global_batches,
            table_ids,
        },
        mutations,
        schema_version,
        diff,
        created_tables,
        resource_group_update,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Time, TimeType};

    #[derive(Default)]
    struct MetaStore;

    impl MetaSnapshot for MetaStore {
        fn get(&mut self, _: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
            Ok(None)
        }

        fn scan_prefix(&mut self, _: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
            Ok(Vec::new())
        }
    }

    fn environment() -> BootstrapEnvironment {
        BootstrapEnvironment {
            system_tz: "UTC".to_owned(),
            new_collation_enabled: true,
            cluster_id: 1,
            current_timestamp: Time::from_date_checked(
                2026,
                10,
                21,
                0,
                0,
                0,
                0,
                TimeType::Timestamp,
                0,
            )
            .unwrap(),
            ddl_table_version: 0,
        }
    }

    /// Withholding the created tables from each job's catalog scans is an
    /// optimisation, not a behaviour: both ways plan the same bytes.
    #[test]
    fn hide_created_tables_changes_nothing() {
        let start_ts = 467_996_279_696_261_139;
        let hidden = plan_with(
            &mut MetaStore,
            start_ts,
            &environment(),
            BootstrapLayout::Classic,
            true,
        )
        .unwrap();
        let shown = plan_with(
            &mut MetaStore,
            start_ts,
            &environment(),
            BootstrapLayout::Classic,
            false,
        )
        .unwrap();
        // A history row carries the process-wide history sequence number, which
        // the second plan continues from: compare those rows by count only.
        let history_prefix = tidb_tablecodec::table_key::gen_table_prefix(
            tidb_metadef::system::TI_DBDDLHISTORY_TABLE_ID,
        );
        let is_history = |raw_key: &[u8]| {
            raw_key.starts_with(&history_prefix)
                || tidb_tablecodec::table_key::decode_meta_key(raw_key)
                    .is_ok_and(|(hash, _)| hash == b"DDLJobHistory")
        };
        let bytes = |write: &BootstrapWrite| {
            write
                .mutations
                .iter()
                .filter(|mutation| !is_history(mutation.key()))
                .map(|mutation| {
                    (
                        mutation.key().to_vec(),
                        format!("{:?}", mutation.kind()),
                        mutation.value().to_vec(),
                    )
                })
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(hidden.mutations.len(), shown.mutations.len());
        assert!(bytes(&hidden) == bytes(&shown));
    }
}
