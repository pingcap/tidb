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

//! Writing the `mysql` schema a TiDB cluster boots on: Go
//! `pkg/session/bootstrap.go`'s `bootstrapSessionImpl` (`bootstrapSchemas`,
//! `InitDDLTables`), `doDDLWorks` and `doDMLWorks`, as ONE transaction's worth
//! of meta and row mutations.
//!
//! The layout follows the kernel type, as in Go ([`BootstrapLayout`]):
//!
//! * **Classic.** `mysql` takes the first global id, the DDL-owned tables sit
//!   at their reserved ids, and every other object is made by an ordinary DDL
//!   job: `sys`, the 53 `mysql.*` tables, the two views, `test` and the
//!   resource-group change. Ids, schema versions (one per job) and
//!   `tidb_ddl_history` rows are the DDL engine's own.
//! * **Next-gen.** `mysql`, `sys` and every `mysql.*` table sit at the
//!   reserved ids of [`tidb_metadef`], written straight into meta without a
//!   schema version; only the views, `test` and the resource-group change are
//!   DDL jobs.
//!
//! Both are planned by [`jobs`], which runs those jobs through the persisted
//! job planners against an overlay of the bootstrap's own writes. Two
//! deliberate differences from Go remain, stated rather than hidden:
//!
//! * **One transaction.** Go commits each job on its own; this node is the
//!   only writer, so the whole bootstrap and its seed rows land in one
//!   transaction. The committed bytes are the same.
//! * **New row format.** Go's bootstrap DML runs before
//!   `tidb_row_format_version` takes effect, so a real cluster's seed rows are
//!   in the OLD (v1) format. This writes v2, which every reader — Go's own and
//!   [`tidb_syssession::mysql_system_tables`] — already handles, because there is no
//!   reason to reproduce an accident of Go's startup ordering.
//!
//! **Idempotence is refusal, not merge.** If the `mysql` database is already
//! present (found by name: no id is reserved for it under the classic kernel),
//! [`plan_mysql_bootstrap`] fails and writes nothing: deciding what to do with
//! a half-bootstrapped or already-bootstrapped cluster is Go's
//! `checkBootstrapped`'s job ([`crate::bootstrap::check_bootstrapped`]).

use std::fmt;

use tidb_ast::{CiString, DdlStmt, Stmt};
use tidb_meta::{key, value};
use tidb_metadef::BootstrapTable;
use tidb_model::schema_diff::SchemaDiff;
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_kv::transaction::{BufferMutation, MutationSetError};

use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaSnapshot};
use tidb_ddl::pre_split::BootstrapSplits;
use tidb_syssession::advisory_locks::SystemTableLookupError;
use tidb_syssession::mysql_system_tables::SYSTEM_DB;
use tidb_ddl_build::table_info_build::{build_table_info_from_ast, DdlAdmissionError};

pub(crate) mod jobs;
mod rows;
#[cfg(test)]
pub(crate) use rows::bootstrapped_global_variables;
pub(crate) use rows::global_variables;

pub use rows::BootstrapEnvironment;

/// Go `mysql.DefaultCharset` / the collation TiDB's own `mysql` schema carries.
const SYSTEM_DB_CHARSET: &str = "utf8mb4";
/// The collation paired with [`SYSTEM_DB_CHARSET`].
const SYSTEM_DB_COLLATION: &str = "utf8mb4_bin";

/// Go `bootstrappedVar`.
pub const BOOTSTRAPPED_VAR: &str = "bootstrapped";
/// Go `tidbServerVersionVar`.
pub const TIDB_SERVER_VERSION_VAR: &str = "tidb_server_version";
/// Go `tidbSystemTZ`.
pub const SYSTEM_TZ_VAR: &str = "system_tz";
/// Go `TidbNewCollationEnabled`.
pub const NEW_COLLATION_ENABLED_VAR: &str = "new_collation_enabled";
/// Go `tidbDDLTableVersion`.
pub const DDL_TABLE_VERSION_VAR: &str = "ddl_table_version";

/// Go `tidbClusterID`.
pub const CLUSTER_ID_VAR: &str = "cluster_id";
/// Go `varTrue`.
pub const VAR_TRUE: &str = "True";
/// Go `varFalse`.
pub const VAR_FALSE: &str = "False";

/// Why a bootstrap cannot be planned.
#[derive(Clone, Debug)]
pub enum BootstrapError {
    /// The snapshot read itself failed.
    Snapshot(ClusterCatalogError),
    /// A bootstrap object is already present, so this is not a fresh cluster.
    AlreadyPresent {
        /// What was found, named precisely.
        object: String,
    },
    /// A `mysql.*` `CREATE TABLE` did not lower.
    Admission {
        /// The table whose statement was refused.
        table: &'static str,
        /// The refusal.
        error: DdlAdmissionError,
    },
    /// A catalog object or seed row could not be encoded.
    Encode(String),
    /// The mutation set was rejected before it could be published.
    Mutations(MutationSetError),
    /// A bootstrap DDL statement could not run as a DDL job.
    Job {
        /// The statement's first line.
        statement: String,
        /// Why the job planners refused it.
        detail: String,
    },
}

impl fmt::Display for BootstrapError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Snapshot(error) => write!(formatter, "{error}"),
            Self::AlreadyPresent { object } => write!(
                formatter,
                "this cluster already carries {object}, so it is not a fresh keyspace to bootstrap"
            ),
            Self::Admission { table, error } => {
                write!(formatter, "mysql.{table} could not be built: {error}")
            }
            Self::Encode(detail) => write!(formatter, "bootstrap encode failed: {detail}"),
            Self::Mutations(error) => write!(formatter, "bootstrap mutations: {error}"),
            Self::Job { statement, detail } => {
                write!(formatter, "bootstrap statement `{statement}`: {detail}")
            }
        }
    }
}

impl std::error::Error for BootstrapError {}

impl From<ClusterCatalogError> for BootstrapError {
    fn from(error: ClusterCatalogError) -> Self {
        Self::Snapshot(error)
    }
}

impl From<SystemTableLookupError> for BootstrapError {
    fn from(error: SystemTableLookupError) -> Self {
        match error {
            SystemTableLookupError::Snapshot(error) => Self::Snapshot(error),
            SystemTableLookupError::Encode(detail) => Self::Encode(detail),
        }
    }
}

impl From<MutationSetError> for BootstrapError {
    fn from(error: MutationSetError) -> Self {
        Self::Mutations(error)
    }
}


/// Everything one bootstrap publishes, in a deterministic order.
#[derive(Clone, Debug)]
pub struct BootstrapWrite {
    /// The region splits owed once the mutations commit.
    pub splits: BootstrapSplits,
    /// Every meta-key and row mutation.
    pub mutations: Vec<BufferMutation>,
    /// The schema version this bootstrap produces.
    pub schema_version: i64,
    /// The diff stored under `Diff:<schema_version>`.
    pub diff: SchemaDiff,
    /// The `mysql.*` tables created, in the order they were written.
    pub created_tables: Vec<TableInfo>,
    /// The resource-manager write of `doDDLWorks`' `ALTER RESOURCE GROUP
    /// default BACKGROUND=(TASK_TYPES='stats')` (`onAlterResourceGroup`'s
    /// `infosync.ModifyResourceGroup`), which the committing caller makes
    /// before the meta record it pairs with is published.
    pub resource_group_update: tidb_ddl::cluster_ddl::ResourceGroupUpdate,
}

/// Plans the whole `mysql` schema, its seed rows, and the bootstrap marker.
///
/// Everything is read at the one snapshot and published in the one transaction
/// that owns it, so a bootstrap either lands whole or not at all. The
/// `SchemaVersionKey` write makes a competing writer — this node's or a real
/// TiDB's — a definite write conflict rather than an interleaved half-cluster.
pub fn plan_mysql_bootstrap<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
) -> Result<BootstrapWrite, BootstrapError> {
    plan_mysql_bootstrap_with_layout(
        snapshot,
        start_ts,
        environment,
        BootstrapLayout::of_kernel(),
    )
}

/// Which layout a bootstrap gives the `mysql` schema: Go chooses it from the
/// kernel type the binary was built for (`kerneltype.IsNextGen()`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapLayout {
    /// Go `bootstrapSessionImpl` without `bootstrapSchemas`: `mysql` and the
    /// tables its DDL jobs create take ordinary global ids, every statement is
    /// a job with its own schema version and history row.
    Classic,
    /// Go's `bootstrapSchemas`: `mysql` and its tables at the reserved ids of
    /// `tidb_metadef`, written directly into meta.
    NextGen,
}

impl BootstrapLayout {
    /// The layout of this binary's kernel type.
    #[must_use]
    pub const fn of_kernel() -> Self {
        if tidb_config_kerneltype::is_next_gen() {
            Self::NextGen
        } else {
            Self::Classic
        }
    }
}

/// [`plan_mysql_bootstrap`] under an explicit layout.
pub fn plan_mysql_bootstrap_with_layout<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
    layout: BootstrapLayout,
) -> Result<BootstrapWrite, BootstrapError> {
    match layout {
        BootstrapLayout::Classic | BootstrapLayout::NextGen => {
            jobs::plan(snapshot, start_ts, environment, layout)
        }
    }
}

/// The `default` group `doDDLWorks`' `ALTER RESOURCE GROUP default
/// BACKGROUND=(TASK_TYPES='stats')` (`kv.InternalTxnStats`) leaves behind.
///
/// Go `executor.AlterResourceGroup` reads the group from the info schema --
/// meta's unpersisted `defaultRGroupMeta` on a fresh store -- and
/// `buildResourceGroup` gives it a fresh `Background` whose `JobTypes` are
/// `["stats"]`, then `Adjust`s; `onAlterResourceGroup` keeps the stored
/// group's ID, name and state and replaces only its settings. The proto is
/// `resourcegroup.NewGroupFromOptions` over those settings, which is what
/// the job sends through `infosync.ModifyResourceGroup`.
pub(crate) fn bootstrap_default_resource_group() -> Result<
    (
        tidb_model::ResourceGroupInfo,
        tidb_ddl::cluster_ddl::ResourceGroupUpdate,
    ),
    BootstrapError,
> {
    let mut group = tidb_model::ResourceGroupInfo::default_group();
    let settings = group
        .settings
        .get_or_insert_with(|| Box::new(tidb_model::ResourceGroupSettings::new()));
    settings.background = Some(tidb_model::ResourceGroupShared::new(
        tidb_model::ResourceGroupBackgroundSettings {
            job_types: Some(vec![tidb_kv::INTERNAL_TXN_STATS.to_owned()]),
            resource_util_limit: 0,
        },
    ));
    settings.adjust();
    let proto = tidb_ddl_resourcegroup::new_group_from_options(
        group.name.lowercase(),
        group.settings.as_deref(),
    )
    .map_err(encode_error)?;
    Ok((
        group,
        tidb_ddl::cluster_ddl::ResourceGroupUpdate::Modify(Box::new(proto)),
    ))
}

/// Plans the whole `mysql` schema — the named entry point for a caller that
/// just wants a fresh keyspace bootstrapped.
///
/// This is [`plan_mysql_bootstrap`] under the name the bootstrap contract is
/// stated in; it plans the mutations but does not commit them, because only the
/// caller owns the transaction they belong to.
pub fn bootstrap_mysql_schema<S: MetaSnapshot>(
    snapshot: &mut S,
    start_ts: u64,
    environment: &BootstrapEnvironment,
) -> Result<BootstrapWrite, BootstrapError> {
    plan_mysql_bootstrap(snapshot, start_ts, environment)
}

/// Reads Go `Mutator.GetDDLTableVersion` at this snapshot.
///
/// A keyspace no TiDB has touched has no such key, and Go's own reader treats
/// that absence as `InitDDLTableVersion` — zero.
pub fn get_ddl_table_version<S: MetaSnapshot>(snapshot: &mut S) -> Result<i64, BootstrapError> {
    match snapshot.get(&key::ddl_table_version_kv_key())? {
        Some(stored) => value::parse_int_value(&stored)
            .map_err(|error| BootstrapError::Encode(format!("DDLTableVersion: {error}"))),
        None => Ok(0),
    }
}

/// Reads Go `Mutator.GetSchemaCacheSize` at this snapshot.
///
/// `None` is Go's `isNull=true` result when a keyspace bootstrap has not yet
/// initialized it.
pub fn get_schema_cache_size<S: MetaSnapshot>(
    snapshot: &mut S,
) -> Result<Option<u64>, BootstrapError> {
    match snapshot.get(&schema_cache_size_kv_key())? {
        Some(stored) => std::str::from_utf8(&stored)
            .map_err(|error| BootstrapError::Encode(format!("SchemaCacheSize: {error}")))?
            .parse::<u64>()
            .map(Some)
            .map_err(|error| BootstrapError::Encode(format!("SchemaCacheSize: {error}"))),
        None => Ok(None),
    }
}

fn schema_cache_size_kv_key() -> Vec<u8> {
    tidb_structure::encode_string_data_key(tidb_tablecodec::table_key::META_PREFIX, key::SCHEMA_CACHE_SIZE)
}

/// Go `kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)` for a retried meta
/// transaction.
fn ddl_txn_context() -> tidb_kv::RunInNewTxnContext {
    tidb_kv::RunInNewTxnContext {
        request_source: Some(tidb_kv::RequestSource {
            internal: true,
            source_type: tidb_kv::INTERNAL_TXN_DDL.to_owned(),
            explicit_source_type: String::new(),
        }),
    }
}

/// Go `createAndSplitTables`' meta half: writes `tables` (built at update TS
/// zero) into `database_id` at the transaction's start TS. The caller cuts
/// their regions once the transaction commits.
fn create_tables<T: tidb_meta::transaction::MetaTransaction>(
    mutator: &tidb_meta::transaction::Mutator<T>,
    database_id: i64,
    tables: &[TableInfo],
) -> Result<Vec<i64>, tidb_meta::MetaError> {
    let mut ids = Vec::with_capacity(tables.len());
    for table in tables {
        let mut info = table.clone();
        info.update_ts = mutator.start_ts();
        mutator.create_table_or_view(database_id, &info)?;
        ids.push(info.id);
    }
    Ok(ids)
}

/// Go `checkBootstrapSchemaDeployment` (8ee91eaa0f6): validates the system
/// schema layout and reports whether a Classic bootstrap already completed.
pub(crate) fn check_bootstrap_schema_deployment<T: tidb_meta::transaction::MetaTransaction>(
    m: &tidb_meta::transaction::Mutator<T>,
) -> Result<bool, String> {
    let system_db = m
        .database(tidb_metadef::system::SYSTEM_DATABASE_ID)
        .map_err(|error| error.to_string())?;
    let bootstrap_ver = m.get_bootstrap_version().map_err(|error| error.to_string())?;
    let classic_mysql_db_id = m.get_legacy_system_db_id().map_err(|error| error.to_string())?;

    if system_db.is_none() && bootstrap_ver > 0 && !tidb_config_deploymode::is_starter() {
        return Err(format!(
            "the cluster is already bootstrapped with a non-NextGen binary; please start with starter deployment mode (deploy-mode=\"starter\"); bootstrap version is {bootstrap_ver}, configured deploy-mode is {:?}",
            tidb_config_deploymode::get().to_string()
        ));
    }
    if let Some(system_db) = system_db.as_ref().filter(|_| classic_mysql_db_id != 0) {
        return Err(format!(
            "both reserved-ID and legacy-ID mysql databases exist: reserved ID {}, legacy ID {classic_mysql_db_id}; resolve the mixed system schema layout before starting NextGen TiDB",
            system_db.id
        ));
    }
    if classic_mysql_db_id != 0 && bootstrap_ver == 0 {
        return Err(format!(
            "interrupted Classic bootstrap detected: mysql database has legacy ID {classic_mysql_db_id} but bootstrap version is 0; complete Classic bootstrap before starting NextGen TiDB"
        ));
    }
    Ok(system_db.is_none() && bootstrap_ver > 0)
}

/// Go `bootstrapNextGenSchemas` (`pkg/session/bootstrap.go`), which
/// `bootstrapSessionImpl` runs on the next-gen kernel before `InitDDLTables`
/// and before any domain starts: `mysql` and `sys` at their reserved ids and
/// each `versionedBootstrapSchemas` group of `mysql.*` tables the store's
/// `NextGenBootTableVersion` lacks, in one retried transaction. Returns the
/// id batches `createAndSplitTables` cuts, one per group it created.
///
/// # Errors
///
/// A table does not build, or the transaction failed.
pub fn bootstrap_next_gen_schemas<S: tidb_store_driver_txn::transaction::StoreClient>(
    opener: &tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener<S>,
    timeout: std::time::Duration,
) -> Result<Vec<Vec<i64>>, String> {
    use tidb_meta::transaction::NextGenBootTableVersion;
    // Go `versionedBootstrapSchemas`: each group at its
    // `NextGenBootTableVersion`, `sys` with the base group.
    let build = |version: i64| {
        tidb_metadef::BOOTSTRAP_TABLES
            .iter()
            .filter(|table| next_gen_boot_table_version(table) == version)
            .map(|table| build_bootstrap_table(table, 0))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())
    };
    let versions = [
        (NextGenBootTableVersion::BASE.0, true, build(NextGenBootTableVersion::BASE.0)?),
        (NextGenBootTableVersion::MASKING_POLICY.0, false, build(NextGenBootTableVersion::MASKING_POLICY.0)?),
        (
            NextGenBootTableVersion::STORAGE_CLASS_TRANSITION.0,
            false,
            build(NextGenBootTableVersion::STORAGE_CLASS_TRANSITION.0)?,
        ),
        (NextGenBootTableVersion::MATERIALIZED_VIEW.0, false, build(NextGenBootTableVersion::MATERIALIZED_VIEW.0)?),
        (
            NextGenBootTableVersion::MATERIALIZED_VIEW_REFRESH_SOURCE.0,
            false,
            build(NextGenBootTableVersion::MATERIALIZED_VIEW_REFRESH_SOURCE.0)?,
        ),
    ];
    let mut batches = Vec::new();
    let mut storage = tidb_store_driver_txn::meta_txn::MetaTxnStorage::new(opener, timeout);
    tidb_kv::run_in_new_txn(&ddl_txn_context(), &mut storage, true, |transaction| {
        batches.clear();
        let mutator = tidb_meta::transaction::Mutator::new(&mut *transaction);
        let classic_bootstrapped = check_bootstrap_schema_deployment(&mutator)
            .map_err(|error| <tidb_store_driver_txn::meta_txn::MetaTxnError as tidb_kv::NewTxnError>::new_error(&error))?;
        if classic_bootstrapped {
            tidb_logutil::bg_logger().info(
                "skip NextGen schema bootstrap for a cluster already bootstrapped with a non-NextGen binary",
                &[],
            );
            return Ok(());
        }
        let current = mutator.next_gen_boot_table_version()?.0;
        let mut largest = current;
        for (version, with_sys, tables) in &versions {
            if current >= *version {
                continue;
            }
            tidb_logutil::bg_logger().info(
                "bootstrap tables",
                &[
                    tidb_log::Field::new("currVer", tidb_log::Value::I64(current)),
                    tidb_log::Field::new("targetVer", tidb_log::Value::I64(*version)),
                ],
            );
            mutator.create_sys_database_by_id_if_not_exists(
                SYSTEM_DB,
                tidb_metadef::system::SYSTEM_DATABASE_ID,
            )?;
            batches.push(create_tables(
                &mutator,
                tidb_metadef::system::SYSTEM_DATABASE_ID,
                tables,
            )?);
            if *with_sys {
                mutator.create_sys_database_by_id_if_not_exists(
                    SYS_DB,
                    tidb_metadef::system::SYS_DATABASE_ID,
                )?;
            }
            largest = largest.max(*version);
        }
        if largest > current {
            mutator.set_next_gen_boot_table_version(NextGenBootTableVersion(largest))?;
        }
        Ok(())
    })
    .map_err(|error| error.to_string())?;
    Ok(batches)
}

/// Go `createAndSplitTablesIfNotExists`' meta half: `tables` that `database_id`
/// does not hold yet, at freshly allocated global IDs. A retry must skip the
/// tables an earlier attempt created, as no version records them. Returns the
/// IDs whose regions the caller cuts.
pub(crate) fn create_tables_if_not_exists<T: tidb_meta::transaction::MetaTransaction>(
    mutator: &tidb_meta::transaction::Mutator<T>,
    database_id: i64,
    tables: &[TableInfo],
) -> Result<Vec<i64>, tidb_meta::MetaError> {
    let existing = mutator.tables(database_id)?;
    let mut missing: Vec<TableInfo> = tables
        .iter()
        .filter(|table| !existing.iter().any(|held| held.name.lowercase() == table.name.lowercase()))
        .cloned()
        .collect();
    if missing.is_empty() {
        return Ok(Vec::new());
    }
    let ids = mutator.gen_global_ids(i32::try_from(missing.len()).unwrap_or(i32::MAX))?;
    for (table, id) in missing.iter_mut().zip(ids) {
        table.id = id;
    }
    create_tables(mutator, database_id, &missing)
}

/// Go `version280`, which creates `mysql.tidb_masking_policy`.
const VERSION280: i64 = 280;

/// Go `initBootstrapDependentTables` (531e40cd259): under the upgrade lock,
/// the system tables Classic and legacy NextGen upgrade DDL may consult
/// before reaching their ordinary creation step -- `mysql.tidb_masking_policy`
/// for an upgrade from below version 280 (after it the table may have been
/// renamed). Returns the id batches whose regions it owes a split.
///
/// # Errors
///
/// The table does not build, or the transaction failed.
pub fn init_bootstrap_dependent_tables<S: tidb_store_driver_txn::transaction::StoreClient>(
    opener: &tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener<S>,
    timeout: std::time::Duration,
    ver: i64,
) -> Result<Vec<Vec<i64>>, String> {
    if !needs_bootstrap_dependent_tables(ver) {
        return Ok(Vec::new());
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/session/mockInitBootstrapDependentTablesError").is_some() {
        return Err("mock init bootstrap dependent tables error".to_owned());
    }
    let tables = masking_policy_tables()?;
    let mut batches = Vec::new();
    let mut storage = tidb_store_driver_txn::meta_txn::MetaTxnStorage::new(opener, timeout);
    tidb_kv::run_in_new_txn(&ddl_txn_context(), &mut storage, true, |transaction| {
        batches.clear();
        let mutator = tidb_meta::transaction::Mutator::new(&mut *transaction);
        if tidb_config_kerneltype::is_next_gen() && !mutator.is_legacy_next_gen()? {
            return Ok(());
        }
        let database_id = mutator.create_mysql_database_if_not_exists()?;
        let ids = create_tables_if_not_exists(&mutator, database_id, &tables)?;
        if !ids.is_empty() {
            batches.push(ids);
        }
        Ok(())
    })
    .map_err(|error| error.to_string())?;
    Ok(batches)
}

/// Go `initBootstrapDependentTables`' version gate: fresh bootstrap and
/// native NextGen create the table elsewhere.
fn needs_bootstrap_dependent_tables(ver: i64) -> bool {
    ver > 0 && ver < VERSION280 && crate::upgrade_def::CURRENT_BOOTSTRAP_VERSION >= VERSION280
}

/// Go `systemTablesOfMaskingPolicyNextGenVersion`.
fn masking_policy_tables() -> Result<Vec<TableInfo>, String> {
    use tidb_meta::transaction::NextGenBootTableVersion;
    tidb_metadef::BOOTSTRAP_TABLES
        .iter()
        .filter(|table| next_gen_boot_table_version(table) == NextGenBootTableVersion::MASKING_POLICY.0)
        .map(|table| build_bootstrap_table(table, 0))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

/// Go `InitDDLTables` (`pkg/session/session.go`), which every node runs
/// before the bootstrap domain starts: the `mysql` database
/// (`CreateMySQLDatabaseIfNotExists`) and each `ddlTableVersionTables` group
/// the store's `DDLTableVersion` lacks, written straight into meta in one
/// retried transaction. The DDL needs these tables before it runs any job.
/// Returns the id batches `createAndSplitTables` cuts, one per group it
/// created.
///
/// # Errors
///
/// A table does not build, or the transaction failed.
pub fn init_ddl_tables<S: tidb_store_driver_txn::transaction::StoreClient>(
    opener: &tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener<S>,
    timeout: std::time::Duration,
    layout: BootstrapLayout,
) -> Result<Vec<Vec<i64>>, String> {
    use tidb_meta::transaction::DdlTableVersion;
    let versions = tidb_metadef::DDL_TABLE_VERSION_TABLES
        .iter()
        .map(|version| {
            // Go `InitDDLTables` builds under the metabuild default
            // (`tidb_enable_clustered_index` ON).
            version
                .tables
                .iter()
                .map(|table| build_bootstrap_table(table, 0))
                .collect::<Result<Vec<_>, _>>()
                .map(|tables| (version.version, tables))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let mut batches = Vec::new();
    let mut storage = tidb_store_driver_txn::meta_txn::MetaTxnStorage::new(opener, timeout);
    tidb_kv::run_in_new_txn(&ddl_txn_context(), &mut storage, true, |transaction| {
        batches.clear();
        let mutator = tidb_meta::transaction::Mutator::new(&mut *transaction);
        let current = mutator.ddl_table_version()?.0;
        // Go `Mutator.CreateMySQLDatabaseIfNotExists`, under this layout.
        let database_id = match layout {
            BootstrapLayout::NextGen => {
                let id = tidb_metadef::system::SYSTEM_DATABASE_ID;
                mutator.create_sys_database_by_id_if_not_exists(SYSTEM_DB, id)?;
                id
            }
            BootstrapLayout::Classic => match mutator.system_database_id()? {
                0 => {
                    let id = mutator.gen_global_id()?;
                    mutator.create_sys_database_by_id(SYSTEM_DB, id)?;
                    id
                }
                id => id,
            },
        };
        let mut largest = current;
        for (version, tables) in &versions {
            if current >= *version {
                continue;
            }
            tidb_logutil::bg_logger().info(
                "init DDL tables",
                &[
                    tidb_log::Field::new("currVer", tidb_log::Value::I64(current)),
                    tidb_log::Field::new("targetVer", tidb_log::Value::I64(*version)),
                ],
            );
            largest = largest.max(*version);
            batches.push(create_tables(&mutator, database_id, tables)?);
        }
        if largest > current {
            mutator.set_ddl_table_version(DdlTableVersion(largest))?;
        }
        Ok(())
    })
    .map_err(|error| error.to_string())?;
    Ok(batches)
}

/// The Go `versionedBootstrapSchemas` group `table` belongs to, as its
/// `NextGenBootTableVersion`: `systemTablesOfMaskingPolicyNextGenVersion`,
/// `...StorageClassTransition...`, `...MaterializedView...`,
/// `...MaterializedViewRefreshSource...`, else the base group.
fn next_gen_boot_table_version(table: &BootstrapTable) -> i64 {
    use tidb_meta::transaction::NextGenBootTableVersion as V;
    use tidb_metadef::system::*;
    match table.id {
        TI_DBMASKING_POLICY_TABLE_ID => V::MASKING_POLICY.0,
        TI_DBSTORAGE_CLASS_TRANSITION_HISTORY_TABLE_ID => V::STORAGE_CLASS_TRANSITION.0,
        TI_DBMVIEW_REFRESH_INFO_TABLE_ID
        | TI_DBMLOG_PURGE_INFO_TABLE_ID
        | TI_DBMVIEW_REFRESH_HIST_TABLE_ID
        | TI_DBMVIEW_REFRESH_ALERT_TABLE_ID
        | TI_DBMLOG_PURGE_HIST_TABLE_ID => V::MATERIALIZED_VIEW.0,
        TI_DBMVIEW_FAST_REFRESH_SOURCE_INFO_TABLE_ID => V::MATERIALIZED_VIEW_REFRESH_SOURCE.0,
        _ => V::BASE.0,
    }
}

/// One view Go's bootstrap session creates with `CREATE OR REPLACE VIEW`
/// (`doDDLWorks`: `metadef.CreateTiDBMDLView`, then
/// `metadef.CreateSchemaUnusedIndexesView`). A view stores no column types --
/// Go's `buildViewInfo` leaves every `ColumnInfo.FieldType` zero and the
/// planner derives them when the view is used -- so this is the whole
/// `TableInfo` the oracle holds, captured with its restored SELECT text.
struct BootstrapView {
    /// The database the view lives in, by name.
    schema: &'static str,
    /// The statement Go executes, which is the job's query text.
    create_sql: &'static str,
    name: &'static str,
    columns: &'static [&'static str],
    /// `ViewInfo.Security`: 1 is `SQL SECURITY INVOKER`.
    security: i64,
    select_stmt: &'static str,
}

const BOOTSTRAP_VIEWS: &[BootstrapView] = &[
    BootstrapView {
        schema: SYSTEM_DB,
        create_sql: tidb_metadef::system_tables_def::CREATE_TI_DBMDLVIEW,
        name: "tidb_mdl_view",
        columns: &[
            "job_id",
            "db_name",
            "table_name",
            "query",
            "session_id",
            "start_time",
            "SQL_DIGESTS",
        ],
        security: 1,
        select_stmt: r#"(SELECT `tidb_mdl_info`.`job_id` AS `job_id`,JSON_UNQUOTE(JSON_EXTRACT(CAST(CAST(`job_meta` AS CHAR) AS JSON), _UTF8MB4'$.schema_name')) AS `db_name`,JSON_UNQUOTE(JSON_EXTRACT(CAST(CAST(`job_meta` AS CHAR) AS JSON), _UTF8MB4'$.table_name')) AS `table_name`,JSON_UNQUOTE(JSON_EXTRACT(CAST(CAST(`job_meta` AS CHAR) AS JSON), _UTF8MB4'$.query')) AS `query`,`session_id` AS `session_id`,`cluster_tidb_trx`.`start_time` AS `start_time`,TIDB_DECODE_SQL_DIGESTS(`all_sql_digests`, 4096) AS `SQL_DIGESTS` FROM ((`mysql`.`tidb_ddl_job`) JOIN `mysql`.`tidb_mdl_info`) JOIN `information_schema`.`cluster_tidb_trx` WHERE `tidb_ddl_job`.`job_id`=`tidb_mdl_info`.`job_id` AND CONCAT(_UTF8MB4',', `tidb_mdl_info`.`table_ids`, _UTF8MB4',') REGEXP CONCAT(_UTF8MB4',(', REPLACE(`cluster_tidb_trx`.`related_table_ids`, _UTF8MB4',', _UTF8MB4'|'), _UTF8MB4'),')!=0)"#,
    },
    BootstrapView {
        schema: SYS_DB,
        create_sql: tidb_metadef::system_tables_def::CREATE_SCHEMA_UNUSED_INDEXES_VIEW,
        name: "schema_unused_indexes",
        columns: &["object_schema", "object_name", "index_name"],
        security: 0,
        select_stmt: r#"SELECT `table_schema` AS `object_schema`,`table_name` AS `object_name`,`index_name` AS `index_name` FROM `information_schema`.`cluster_tidb_index_usage` WHERE `table_schema` NOT IN (_UTF8MB4'sys',_UTF8MB4'mysql',_UTF8MB4'INFORMATION_SCHEMA',_UTF8MB4'PERFORMANCE_SCHEMA') AND `index_name`!=_UTF8MB4'PRIMARY' GROUP BY `table_schema`,`table_name`,`index_name` HAVING SUM(`information_schema`.`CLUSTER_TIDB_INDEX_USAGE`.`LAST_ACCESS_TIME`) IS NULL"#,
    },
];

/// How many views the fresh bootstrap creates beside its tables; each is named
/// in the bootstrap's one schema diff.
pub const BOOTSTRAP_VIEW_COUNT: usize = BOOTSTRAP_VIEWS.len();

/// Go `bootstrapSchemas`' `sys` database (`SysDatabaseID`), which holds the
/// views above.
const SYS_DB: &str = "sys";

fn build_bootstrap_view(
    view: &BootstrapView,
    table_id: i64,
    start_ts: u64,
) -> TableInfo {
    use tidb_model::table::ViewInfo;
    let columns = view
        .columns
        .iter()
        .enumerate()
        .map(|(offset, name)| tidb_model::ColumnInfo {
            id: i64::try_from(offset).expect("a column offset fits in i64") + 1,
            name: CiString::new(*name),
            offset: i64::try_from(offset).expect("a column offset fits in i64"),
            state: SchemaState::PUBLIC,
            ..tidb_model::ColumnInfo::default()
        })
        .collect::<Vec<_>>();
    TableInfo {
        id: table_id,
        name: CiString::new(view.name),
        charset: SYSTEM_DB_CHARSET.to_owned(),
        collate: SYSTEM_DB_COLLATION.to_owned(),
        max_column_id: i64::try_from(view.columns.len()).expect("a column count fits in i64"),
        columns: columns.into(),
        state: SchemaState::PUBLIC,
        version: tidb_model::table_info::TABLE_INFO_VERSION5,
        update_ts: start_ts,
        view: Some(tidb_model::GoShared::new(ViewInfo {
            algorithm: tidb_ast::ViewAlgorithm(0),
            definer: Some(Box::new(tidb_parser::auth::UserIdentity {
                current_user: true,
                ..tidb_parser::auth::UserIdentity::default()
            })),
            security: tidb_ast::ViewSecurity(view.security),
            select_stmt: view.select_stmt.to_owned(),
            check_option: tidb_ast::ViewCheckOption(1),
            ..ViewInfo::default()
        })),
        ..TableInfo::default()
    }
}

/// Builds one `mysql.*` table at its reserved ID.
fn build_bootstrap_table(
    table: &BootstrapTable,
    start_ts: u64,
) -> Result<TableInfo, BootstrapError> {
    // Go `createAndSplitTables` ranges over copies of the tables.
    let mut table = *table;
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/session/mockCreateSystemTableSQL", &mut table);
    let table = &table;
    let admission = |error| BootstrapError::Admission {
        table: table.name,
        error,
    };
    let parsed = tidb_parser::parse(table.create_sql).map_err(|error| {
        admission(DdlAdmissionError::plain(
            format!("its CREATE TABLE does not parse: {error:?}"),
        ))
    })?;
    let Stmt::Ddl(ddl) = &parsed else {
        return Err(admission(DdlAdmissionError::plain(
            "its statement is not a DDL",
        )));
    };
    let DdlStmt::CreateTable(create) = ddl.as_ref() else {
        return Err(admission(DdlAdmissionError::plain(
            "its statement is not a CREATE TABLE",
        )));
    };
    // Go `createAndSplitTables`: "bootstrap session set sessionctx.Initing =
    // true, and uses None SQL mode, we also use it here" --
    // `metabuild.NewContext(WithExprCtx(<ModeNone static context>))`, which
    // is `NewNonStrictContext` spelled inline: every other option at its
    // `NewContext` default (clustered index ON).
    let mb_ctx = tidb_metabuild::Context::new_non_strict_context();
    let mut info = build_table_info_from_ast(
        create,
        SYSTEM_DB_CHARSET,
        SYSTEM_DB_COLLATION,
        &mb_ctx,
        tidb_vardef::ENABLE_CHECK_CONSTRAINT.load(std::sync::atomic::Ordering::SeqCst),
    )
    .map_err(admission)?;
    info.id = table.id;
    info.update_ts = start_ts;
    check_system_table_constraint(&info).map_err(|detail| admission(DdlAdmissionError::plain(detail)))?;
    Ok(info)
}

/// Go `checkSystemTableConstraint` (`pkg/session/bootstrap.go`).
fn check_system_table_constraint(info: &TableInfo) -> Result<(), &'static str> {
    if info.partition.is_some() {
        return Err("system table should not be partitioned table");
    }
    if info.sep_auto_inc() {
        // AUTO_ID_CACHE=1 is implemented through GRPC service and requires owner
        // election, system tables should not depend on that.
        return Err("system table should not use AUTO_ID_CACHE=1");
    }
    Ok(())
}

fn encode_error(error: impl fmt::Display) -> BootstrapError {
    BootstrapError::Encode(error.to_string())
}

#[cfg(test)]
mod source_tests {
    use std::collections::BTreeMap;

    use tidb_datatype::{Time, TimeType};

    use super::*;
    use tidb_infoschema::cluster_catalog::MetaPairs;

    #[derive(Default)]
    struct Snapshot {
        pairs: BTreeMap<Vec<u8>, Vec<u8>>,
    }

    impl MetaSnapshot for Snapshot {
        fn get(&mut self, raw_key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
            Ok(self.pairs.get(raw_key).cloned())
        }

        fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
            Ok(self
                .pairs
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect())
        }
    }

    /// Go `TestBootstrapSchemasDeploymentCheck` (8ee91eaa0f6) under this
    /// build's deploy mode: the layouts NextGen schema bootstrap accepts,
    /// skips (a finished Classic bootstrap) or refuses.
    #[test]
    fn bootstrap_schemas_deployment_check() {
        use tidb_meta::transaction::{MemoryTransaction, Mutator};
        let reserved = tidb_metadef::system::SYSTEM_DATABASE_ID;
        let current = crate::upgrade_def::CURRENT_BOOTSTRAP_VERSION;
        for (name, db_id, legacy_db_id, version, err_msg) in [
            ("fresh", 0, 0, 0, ""),
            ("interrupted nextgen bootstrap", reserved, 0, 0, ""),
            ("bootstrapped nextgen", reserved, 0, current, ""),
            ("interrupted classic bootstrap", 1, 0, 0, "interrupted Classic bootstrap"),
            ("interrupted classic bootstrap at scan boundary", 10, 0, 0, "interrupted Classic bootstrap"),
            ("bootstrapped classic", 1, 0, current, ""),
            ("positive bootstrap version without mysql", 0, 0, current, ""),
            ("mixed schemas before bootstrap", reserved, 1, 0, "both reserved-ID and legacy-ID mysql databases"),
            ("mixed schemas after bootstrap at scan boundary", reserved, 10, current, "both reserved-ID and legacy-ID mysql databases"),
        ] {
            let m = Mutator::new(MemoryTransaction::default());
            // An unrelated early database must not be mistaken for mysql.
            m.create_sys_database_by_id("other", 2).unwrap();
            if db_id != 0 {
                m.create_sys_database_by_id("mysql", db_id).unwrap();
            }
            if legacy_db_id != 0 {
                m.create_sys_database_by_id("mysql", legacy_db_id).unwrap();
            }
            m.finish_bootstrap(version).unwrap();
            let err_msg = if db_id != reserved && version > 0 && !tidb_config_deploymode::is_starter() {
                r#"the cluster is already bootstrapped with a non-NextGen binary; please start with starter deployment mode (deploy-mode="starter")"#
            } else {
                err_msg
            };
            match check_bootstrap_schema_deployment(&m) {
                Ok(classic_bootstrapped) => {
                    assert!(err_msg.is_empty(), "{name}: expected {err_msg}");
                    assert_eq!(classic_bootstrapped, db_id != reserved && version > 0, "{name}");
                }
                Err(error) => assert!(!err_msg.is_empty() && error.contains(err_msg), "{name}: {error}"),
            }
        }
    }

    /// Go `initBootstrapDependentTables` (531e40cd259): only an upgrade from
    /// below version 280 creates `mysql.tidb_masking_policy` early, at a
    /// fresh global ID, and a retry skips the table it already created.
    #[test]
    fn bootstrap_dependent_tables() {
        use tidb_meta::transaction::{MemoryTransaction, Mutator};
        assert!(!needs_bootstrap_dependent_tables(0));
        assert!(needs_bootstrap_dependent_tables(1));
        assert!(needs_bootstrap_dependent_tables(VERSION280 - 1));
        assert!(!needs_bootstrap_dependent_tables(VERSION280));

        let tables = masking_policy_tables().unwrap();
        assert_eq!(tables.iter().map(|table| table.name.lowercase()).collect::<Vec<_>>(), ["tidb_masking_policy"]);
        let m = Mutator::new(MemoryTransaction::default());
        let database_id = m.create_mysql_database_if_not_exists().unwrap();
        let ids = create_tables_if_not_exists(&m, database_id, &tables).unwrap();
        assert_eq!(ids.len(), 1);
        assert!(!tidb_metadef::system::is_reserved_id(ids[0]), "{ids:?}");
        assert_eq!(m.tables(database_id).unwrap().iter().map(|table| table.id).collect::<Vec<_>>(), ids);
        assert!(create_tables_if_not_exists(&m, database_id, &tables).unwrap().is_empty());
        assert_eq!(m.tables(database_id).unwrap().len(), 1);
    }

    /// Go `TestVersionedBootstrapSchemas` (`pkg/session/bootstrap_test.go`),
    /// its kernel-independent half: each `versionedBootstrapSchemas` group
    /// keeps its tables, the storage-class group is the NextGen-only one,
    /// versions increase and table ids are unique reserved ids.
    #[test]
    fn test_versioned_bootstrap_schemas() {
        use tidb_meta::transaction::NextGenBootTableVersion as V;
        use tidb_metadef::{NEXT_GEN_ONLY_BOOTSTRAP_TABLES, RESERVED_GLOBAL_ID_LOWER_BOUND, RESERVED_GLOBAL_ID_UPPER_BOUND};
        let group = |version: i64| {
            tidb_metadef::BOOTSTRAP_TABLES
                .iter()
                .filter(|table| next_gen_boot_table_version(table) == version)
                .map(|table| table.name)
                .collect::<Vec<_>>()
        };
        // make sure that later change won't affect existing version schemas.
        assert_eq!(group(V::BASE.0).len(), 52);
        assert_eq!(group(V::MASKING_POLICY.0), ["tidb_masking_policy"]);
        assert_eq!(group(V::STORAGE_CLASS_TRANSITION.0), ["tidb_storage_class_transition_history"]);
        assert_eq!(NEXT_GEN_ONLY_BOOTSTRAP_TABLES, group(V::STORAGE_CLASS_TRANSITION.0).as_slice());
        assert_eq!(
            group(V::MATERIALIZED_VIEW.0),
            [
                "tidb_mview_refresh_info",
                "tidb_mlog_purge_info",
                "tidb_mview_refresh_hist",
                "tidb_mview_refresh_alert",
                "tidb_mlog_purge_hist",
            ]
        );
        assert_eq!(group(V::MATERIALIZED_VIEW_REFRESH_SOURCE.0), ["tidb_mview_fast_refresh_source_info"]);

        let versions = [
            V::BASE.0,
            V::MASKING_POLICY.0,
            V::STORAGE_CLASS_TRANSITION.0,
            V::MATERIALIZED_VIEW.0,
            V::MATERIALIZED_VIEW_REFRESH_SOURCE.0,
        ];
        assert!(versions.windows(2).all(|pair| pair[0] < pair[1]), "{versions:?}");
        let mut all_table_ids: Vec<i64> = tidb_metadef::BOOTSTRAP_TABLES.iter().map(|table| table.id).collect();
        for id in &all_table_ids {
            assert!(*id > RESERVED_GLOBAL_ID_LOWER_BOUND && *id <= RESERVED_GLOBAL_ID_UPPER_BOUND, "{id}");
        }
        all_table_ids.sort_unstable();
        assert!(all_table_ids.windows(2).all(|pair| pair[0] < pair[1]), "duplicate table ids");
    }

    // Go pkg/session/tidb_test.go::TestSchemaCacheSizeVar.
    #[test]
    fn test_schema_cache_size_var() {
        let mut snapshot = Snapshot::default();
        assert_eq!(get_schema_cache_size(&mut snapshot).unwrap(), None);

        let environment = BootstrapEnvironment {
            system_tz: "Asia/Shanghai".to_owned(),
            new_collation_enabled: true,
            cluster_id: 1,
            current_timestamp: Time::from_date_checked(
                2026,
                8,
                10,
                0,
                0,
                0,
                0,
                TimeType::Timestamp,
                0,
            )
            .unwrap(),
            ddl_table_version: 0,
        };
        let write = plan_mysql_bootstrap(&mut snapshot, 1, &environment).unwrap();
        let raw_key = schema_cache_size_kv_key();
        let matching = write
            .mutations
            .iter()
            .filter(|mutation| mutation.key() == raw_key);
        let stored = matching
            .map(|mutation| mutation.value().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(stored, vec![b"536870912".to_vec()]);

        snapshot.pairs.insert(raw_key, stored[0].clone());
        assert_eq!(
            get_schema_cache_size(&mut snapshot).unwrap(),
            Some(536_870_912)
        );
    }

    /// Go `bootstrap` persists `InitMDLVariableForBootstrap`'s metadata-lock
    /// flag and `doDDLWorks`' `ALTER RESOURCE GROUP default
    /// BACKGROUND=(TASK_TYPES='stats')`: the meta record its
    /// `onAlterResourceGroup` stores and the group it sends to the resource
    /// manager. The JSON is Go's `json.Marshal` of that group.
    #[test]
    fn bootstrap_persists_default_group_background_and_metadata_lock() {
        const GO_DEFAULT_GROUP: &str = r#"{"ru_per_sec":2147483647,"priority":8,"cpu_limit":"","io_read_bandwidth":"","io_write_bandwidth":"","burst_limit":-1,"runaway":null,"background":{"job_types":["stats"],"utilization_limit":0},"id":1,"name":{"O":"default","L":"default"},"state":5}"#;
        let mut snapshot = Snapshot::default();
        let environment = BootstrapEnvironment {
            system_tz: "UTC".to_owned(),
            new_collation_enabled: true,
            cluster_id: 1,
            current_timestamp: Time::from_date_checked(
                2026,
                10,
                20,
                0,
                0,
                0,
                0,
                TimeType::Timestamp,
                0,
            )
            .unwrap(),
            ddl_table_version: 0,
        };
        let write = plan_mysql_bootstrap(&mut snapshot, 1, &environment).unwrap();
        let stored = |raw_key: Vec<u8>| {
            write
                .mutations
                .iter()
                .filter(|mutation| mutation.key() == raw_key)
                .map(|mutation| mutation.value().to_vec())
                .collect::<Vec<_>>()
        };

        assert_eq!(stored(key::metadata_lock_kv_key()), vec![b"1".to_vec()]);
        assert_eq!(
            stored(key::resource_group_kv_key(1)),
            vec![value::attach_magic_byte(GO_DEFAULT_GROUP.as_bytes())]
        );
        let tidb_ddl::cluster_ddl::ResourceGroupUpdate::Modify(proto) = &write.resource_group_update
        else {
            panic!("the bootstrap modifies the resource manager's default group");
        };
        assert_eq!(proto.name, "default");
        assert_eq!(proto.priority, 8);
        assert_eq!(
            proto
                .background_settings
                .as_ref()
                .map(|background| background.job_types.clone()),
            Some(vec!["stats".to_owned()])
        );
        let fill_rate = proto
            .r_u_settings
            .as_ref()
            .and_then(|settings| settings.r_u.as_ref())
            .and_then(|bucket| bucket.settings.as_ref())
            .map(|settings| (settings.fill_rate, settings.burst_limit));
        assert_eq!(fill_rate, Some((2_147_483_647, -1)));
    }
}
