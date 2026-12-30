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

//! Bringing a loaded catalog up to the cluster's current schema version.
//!
//! Go source of truth: `pkg/infoschema/issyncer/loader.go`
//! (`LoadWithTS` / `tryLoadSchemaDiffs`) and `pkg/infoschema/builder.go`
//! (`ApplyDiff`). A DDL writes `Diff:<version>` describing exactly what one
//! schema version changed, so a reader holding version `v` reaches version `w`
//! by replaying `Diff:v+1 .. Diff:w` rather than re-reading every database and
//! table.
//!
//! Three rules keep this honest, all of them Go's:
//!
//! * The version and every diff and every object are read from ONE snapshot,
//!   so the result is a single schema version and never a blend of two.
//! * A diff that names an object the loaded catalog or the snapshot does not
//!   have (or already has) never produces a partial guess. It falls back to a
//!   full load at the same snapshot, which is always correct, merely more
//!   expensive -- where Go's applier would return the error its loader turns
//!   into a full load.
//! * The version to reach is the newest one whose diff is actually stored
//!   (Go `GetSchemaVersionWithNonEmptyDiff`): a version whose diff has not
//!   been written yet is not observable as a schema, so it is not adopted.

use std::fmt;

use tidb_log::{Field, Value};
use tidb_model::action_type::ActionType;
use tidb_model::schema_diff::SchemaDiff;
use tidb_model::schema_state::SchemaState;
use tidb_model::{GoShared, GoSharedPointerSlice};

use tidb_infoschema::cluster_catalog::{
    list_tables, normalize_diff_loaded_table_info, with_meta_reader,
    ClusterCatalogError, MetaSnapshot,
};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_infoschema_isvalidator::RelatedSchemaChange;

/// Go `issyncer.LoadSchemaDiffVersionGapThreshold`: past this many versions a
/// full load is cheaper (and less failure-prone) than replaying every diff.
pub const LOAD_SCHEMA_DIFF_VERSION_GAP_THRESHOLD: i64 = 100;

/// Why the diff path gave up and a full load was performed instead.
///
/// Kept as data rather than a log line so the reload thread can report it and
/// tests can assert on the exact cause.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FullReloadReason {
    /// Go shouldUseV2 changed the schema builder implementation.
    ImplementationChanged,
    /// The stored version is older than the loaded one, so there are no diffs
    /// forward to replay (a flashback, or reading an older snapshot).
    VersionWentBackwards {
        /// The loaded catalog's version.
        from: i64,
        /// The version the snapshot reports.
        to: i64,
    },
    /// Too many versions elapsed; Go stops replaying at the same threshold.
    TooManyDiffs {
        /// The loaded catalog's version.
        from: i64,
        /// The version the snapshot reports.
        to: i64,
    },
    /// The diff demands the whole schema map be rebuilt.
    RegenerateSchemaMap {
        /// The version whose diff demanded it.
        version: i64,
    },
    /// The diff would create an object the loaded catalog already has
    /// (Go `ErrDatabaseExists` from `applyRecoverSchema`), so replaying it
    /// would duplicate state.
    ConflictingObject {
        /// The version whose diff could not be applied.
        version: i64,
        /// Exact description of what already existed.
        detail: String,
    },
    /// The diff referenced an object the loaded catalog or the snapshot does
    /// not have, so replaying it would invent or lose state.
    MissingObject {
        /// The version whose diff could not be applied.
        version: i64,
        /// Exact description of what was missing.
        detail: String,
    },
    /// Go `tryLoadSchemaDiffs` returned an error ("failed to load schema
    /// diff"), which the loader answers with a full load.
    DiffLoadFailed {
        /// The error.
        detail: String,
    },
}

impl fmt::Display for FullReloadReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ImplementationChanged => {
                formatter.write_str("schema cache implementation changed")
            }
            Self::VersionWentBackwards { from, to } => write!(
                formatter,
                "stored schema version {to} is older than the loaded version {from}"
            ),
            Self::TooManyDiffs { from, to } => write!(
                formatter,
                "schema version moved {} steps, from {from} to {to}",
                to - from
            ),
            Self::RegenerateSchemaMap { version } => write!(
                formatter,
                "schema version {version} carries a regenerate-schema-map diff"
            ),
            Self::ConflictingObject { version, detail } => {
                write!(formatter, "schema version {version} recreates {detail}")
            }
            Self::MissingObject { version, detail } => {
                write!(formatter, "schema version {version} references {detail}")
            }
            Self::DiffLoadFailed { detail } => write!(formatter, "failed to load schema diff: {detail}"),
        }
    }
}

/// What one reload pass did.
#[derive(Clone, Debug)]
pub enum ReloadedCatalog {
    /// Go Loader cache hit: reuse an already built version without applying diffs.
    Cached {
        /// The image the shared loader already built for this version.
        catalog: SessionExtendedInfoSchema,
    },
    /// The cluster is still at the loaded version; nothing was read further
    /// and the caller keeps the catalog it already has.
    Unchanged {
        /// The version both sides agree on.
        version: i64,
    },
    /// The loaded catalog was advanced by replaying diffs.
    Diffs {
        /// Go Loader's currentSchemaVersion, the cached image these diffs extend.
        previous_version: i64,
        /// The new catalog.
        catalog: SessionExtendedInfoSchema,
        /// How many non-empty diffs were applied.
        applied: usize,
        /// The physical tables the diffs changed and the action that changed
        /// each (Go `tryLoadSchemaDiffs`'s `RelatedSchemaChange`,
        /// `loader.go:378-401`), for the schema validator.
        changes: RelatedSchemaChange,
    },
    /// The whole catalog was re-read at this snapshot.
    Full {
        /// The new catalog.
        catalog: SessionExtendedInfoSchema,
        /// Why the diff path was not taken.
        reason: FullReloadReason,
    },
}

impl ReloadedCatalog {
    /// The catalog to publish, `None` when nothing changed.
    #[must_use]
    pub const fn catalog(&self) -> Option<&SessionExtendedInfoSchema> {
        match self {
            Self::Unchanged { .. } => None,
            Self::Cached { catalog } | Self::Diffs { catalog, .. } | Self::Full { catalog, .. } => {
                Some(catalog)
            }
        }
    }

    /// The schema version in force after this pass.
    #[must_use]
    pub fn version(&self) -> i64 {
        match self {
            Self::Unchanged { version } => *version,
            Self::Cached { catalog } | Self::Diffs { catalog, .. } | Self::Full { catalog, .. } => {
                catalog.schema_meta_version()
            }
        }
    }
}

/// An adapter over `Mutator::get_schema_version_with_non_empty_diff` on a
/// snapshot: reads the newest schema version whose diff is actually stored.
///
/// The version counter is bumped
/// by one transaction and the diff written by another, so a reader can observe
/// a version whose diff does not exist yet. Adopting that version would let a
/// later read of the same version see more, which is the inconsistency the
/// step-back avoids.
pub fn get_schema_version_with_non_empty_diff<S: MetaSnapshot>(
    snapshot: &mut S,
) -> Result<i64, ClusterCatalogError> {
    with_meta_reader(snapshot, |meta| meta.get_schema_version_with_non_empty_diff())
}

/// Go `m.GetSchemaDiff(version)`.
fn read_schema_diff<S: MetaSnapshot>(
    snapshot: &mut S,
    version: i64,
) -> Result<Option<SchemaDiff>, ClusterCatalogError> {
    with_meta_reader(snapshot, |meta| meta.schema_diff(version))
}

/// Brings `current` up to the snapshot's schema version.
///
/// Everything this reads — the version, the diffs, and any table or database
/// definition a diff points at — comes from the one `snapshot`, so the answer
/// is one schema version rather than a mixture.
pub fn reload_cluster_catalog<S: MetaSnapshot>(
    snapshot: &mut S,
    current: &SessionExtendedInfoSchema,
    row_ids: Option<&dyn tidb_table::table_from_meta::TableAutoIds>,
) -> Result<ReloadedCatalog, ClusterCatalogError> {
    reload_catalog(snapshot, current, row_ids, None)
}

/// Go `Loader.LoadWithTS` after `NewLoaderForCrossKS`.
/// `legacy_next_gen` is the loader's `legacyNextGen`, read from the first
/// loaded snapshot.
pub fn reload_cross_ks_catalog<S: MetaSnapshot>(
    snapshot: &mut S,
    current: &SessionExtendedInfoSchema,
    legacy_next_gen: &std::sync::OnceLock<bool>,
) -> Result<ReloadedCatalog, ClusterCatalogError> {
    reload_catalog(snapshot, current, None, Some(legacy_next_gen))
}

fn reload_catalog<S: MetaSnapshot>(snapshot: &mut S, current: &SessionExtendedInfoSchema, row_ids: Option<&dyn tidb_table::table_from_meta::TableAutoIds>, legacy_next_gen: Option<&std::sync::OnceLock<bool>>) -> Result<ReloadedCatalog, ClusterCatalogError> {
    let cross_ks = legacy_next_gen.is_some();
    let is_legacy_next_gen = match legacy_next_gen {
        Some(cell) => crate::cross_ks::init_legacy_next_gen(snapshot, cell)?,
        None => false,
    };
    let needed = get_schema_version_with_non_empty_diff(snapshot)?;
    let loaded = current.schema_meta_version();
    if needed == loaded {
        return Ok(ReloadedCatalog::Unchanged { version: needed });
    }

    let reason = if needed < loaded {
        FullReloadReason::VersionWentBackwards {
            from: loaded,
            to: needed,
        }
    } else if needed - loaded >= LOAD_SCHEMA_DIFF_VERSION_GAP_THRESHOLD {
        FullReloadReason::TooManyDiffs {
            from: loaded,
            to: needed,
        }
    } else {
        let start = std::time::Instant::now();
        match try_load_schema_diffs(snapshot, current, loaded, needed, row_ids, cross_ks, is_legacy_next_gen) {
            Ok(applied) => {
                let elapsed = start.elapsed();
                tidb_metrics::domain::LOAD_SCHEMA_DURATION_LOAD_DIFF.observe(elapsed.as_secs_f64());
                if let ReloadedCatalog::Diffs { catalog, changes, .. } = &applied {
                    tidb_logutil::bg_logger().info(
                        "diff load InfoSchema success",
                        &[
                            Field::new("isV2", Value::Bool(catalog.is_v2())),
                            Field::new("currVer", Value::I64(loaded)),
                            Field::new("neededVer", Value::I64(needed)),
                            Field::new("gotVer", Value::I64(catalog.schema_meta_version())),
                            Field::new("elapsed time", Value::Duration(elapsed.as_nanos() as i64)),
                            Field::string("phyTblIDs", format!("{:?}", changes.phy_tbl_ids)),
                            Field::string("actionTypes", format!("{:?}", changes.action_types)),
                        ],
                    );
                }
                return Ok(applied);
            }
            Err(reason) => {
                // Go: "We can fall back to full load, don't need to return
                // the error."
                tidb_logutil::bg_logger()
                    .error("failed to load schema diff", &[Field::string("error", reason.to_string())]);
                reason
            }
        }
    };

    // Go `loadInfoSchema`: "add failpoint to simulate long-running schema
    // loading scenario".
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/issyncer/mock-load-schema-long-time").is_some_and(|val| val.bool()) {
        tidb_log::error("sleep before doing a full load", &[]);
        tidb_goruntime::proc::sleep(std::time::Duration::from_secs(15));
    }
    if let Some(row_ids) = row_ids {
        row_ids.rebuild_all_allocators();
    }
    let start = std::time::Instant::now();
    let mut catalog = if cross_ks {
        crate::cross_ks::load_info_schema(snapshot)?
    } else {
        load_info_schema_for_mode(snapshot, current.is_v2())?
    };
    // The diff whose absence set `needed` back one version is still absent at
    // this snapshot, so the full load's own version reading is stepped back
    // the same way rather than trusting the raw counter.
    catalog.set_schema_meta_version(needed);
    tidb_logutil::bg_logger().info(
        "full load InfoSchema success",
        &[
            Field::new("isV2", Value::Bool(catalog.is_v2())),
            Field::new("currentSchemaVersion", Value::I64(loaded)),
            Field::new("neededSchemaVersion", Value::I64(needed)),
            Field::new("elapsed time", Value::Duration(start.elapsed().as_nanos() as i64)),
        ],
    );
    Ok(ReloadedCatalog::Full { catalog, reason })
}

/// Go `Loader.tryLoadSchemaDiffs`: replays `loaded+1 ..= needed`, or names
/// what blocked it.
///
/// The catalog is only cloned once, and a refusal discards the partially
/// advanced copy: the caller never sees a half-applied catalog.
fn try_load_schema_diffs<S: MetaSnapshot>(
    snapshot: &mut S,
    current: &SessionExtendedInfoSchema,
    loaded: i64,
    needed: i64,
    row_ids: Option<&dyn tidb_table::table_from_meta::TableAutoIds>,
    cross_ks: bool,
    is_legacy_next_gen: bool,
) -> Result<ReloadedCatalog, FullReloadReason> {
    // Go `InitWithOldInfoSchema`: the diffs apply to a copy over the
    // current version's `DBInfo` pointers.
    let mut diffs = Vec::new();
    let mut table_ids = std::collections::HashSet::new();
    let mut dropped_schemas = std::collections::HashSet::new();
    for version in loaded + 1..=needed {
        let diff = read_schema_diff(snapshot, version)?;
        if let Some(diff) = &diff {
            if diff.regenerate_schema_map { return Err(FullReloadReason::RegenerateSchemaMap { version }); }
            table_ids.extend([diff.table_id, diff.old_table_id]);
            for affected in diff.affected_options.iter_handles().flatten() {
                let affected = affected.read();
                table_ids.extend([affected.table_id, affected.old_table_id]);
            }
            if diff.action_type == ActionType::ACTION_DROP_SCHEMA { dropped_schemas.insert(diff.schema_id); }
        }
        diffs.push((version, diff));
    }
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/issyncer/MockTryLoadDiffError") {
        let first = diffs.iter().find_map(|(_, diff)| diff.as_ref()).map(|diff| diff.action_type);
        let mocked = match val.string().as_str() {
            "exchangepartition" => Some(ActionType::ACTION_EXCHANGE_TABLE_PARTITION),
            "renametable" => Some(ActionType::ACTION_RENAME_TABLE),
            "dropdatabase" => Some(ActionType::ACTION_DROP_SCHEMA),
            _ => None,
        };
        if mocked.is_some() && first == mocked {
            return Err(FullReloadReason::DiffLoadFailed { detail: "mock error".to_owned() });
        }
    }
    let mut catalog = if cross_ks {
        SessionExtendedInfoSchema::init_with_db_infos_for_cross_ks(
            current.stored_schemas(),
            current.policies().cloned().collect(),
            current.resource_groups().cloned().collect(),
            current.schema_meta_version(),
        )
        .with_affinity_table_groups(current.all_affinity_table_groups().cloned().collect())
    } else {
        current.metadata_copy_for_diff(Some((&table_ids, &dropped_schemas)))?
    };
    catalog.set_schema_ts(snapshot.start_ts());
    let mut applied = 0usize;
    let mut changes = RelatedSchemaChange::default();
    for (version, diff) in diffs {
        let Some(diff) = diff else {
            // Go skips an empty diff: the version-bumping transaction committed
            // and the DDL's did not, so the version carries no change at all.
            tidb_logutil::bg_logger().info(
                "diff load InfoSchema get empty schema diff",
                &[Field::new("version", Value::I64(version))],
            );
            catalog.set_schema_meta_version(version);
            catalog.record_empty_schema_version(version);
            continue;
        };
        if crate::cross_ks::skip_loading_diff(snapshot, current, cross_ks, is_legacy_next_gen, &diff)? {
            catalog.set_schema_meta_version(version);
            continue;
        }
        if diff.regenerate_schema_map {
            return Err(FullReloadReason::RegenerateSchemaMap { version });
        }
        let ids = apply_diff(snapshot, &mut catalog, &diff)?;
        if let Some(row_ids) = row_ids {
            rebuild_changed_allocators(row_ids, &diff, &ids);
        }
        // Go `Builder.SetSchemaVersion(diff.Version)`; the stored diff's own
        // version field and its key agree, and the key is authoritative.
        catalog.set_schema_meta_version(version);
        catalog.record_v2_diff_image(version);
        applied += 1;
        if !can_skip_schema_checker_ddl(diff.action_type) {
            let action = u64::from(diff.action_type.0);
            changes
                .action_types
                .extend(std::iter::repeat_n(action, ids.len()));
            changes.phy_tbl_ids.extend(ids);
        }
    }
    let mut version = catalog.schema_meta_version();
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/infoschema/issyncer/afterLoadSchemaDiffs", &mut version);
    Ok(ReloadedCatalog::Diffs {
        previous_version: loaded,
        catalog,
        applied,
        changes,
    })
}

/// Go `canSkipSchemaCheckerDDL`: a TiFlash replica change never invalidates
/// a transaction.
fn can_skip_schema_checker_ddl(action: ActionType) -> bool {
    matches!(
        action,
        ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS | ActionType::ACTION_SET_TI_FLASH_REPLICA
    )
}

/// Go `getKeptAllocators`, seen from the allocators that are not kept: a
/// rebase or an AUTO_ID_CACHE change drops them, a multi-schema change's
/// sub-action included. `applyCreateTable` also recreates them for a
/// recovered table, whose diff names no old table to keep them from, and for
/// a repaired or exchanged one (`dropTableForUpdate`). Go `ReconcileAllocators`
/// then makes those the new table info lacks; here each is made on first use.
fn rebuild_changed_allocators(row_ids: &dyn tidb_table::table_from_meta::TableAutoIds, diff: &tidb_model::SchemaDiff, ids: &[i64]) {
    for action in std::iter::once(diff.action_type).chain(diff.sub_action_types.iter().copied()) {
        if matches!(
            action,
            ActionType::ACTION_REBASE_AUTO_ID
                | ActionType::ACTION_REBASE_AUTO_RANDOM_BASE
                | ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE
                | ActionType::ACTION_RECOVER_TABLE
                | ActionType::ACTION_REPAIR_TABLE
                | ActionType::ACTION_EXCHANGE_TABLE_PARTITION
        ) {
            row_ids.rebuild_allocators(diff.table_id, action);
        }
    }
    // An exchange raises both tables' stored counters.
    if diff.action_type == ActionType::ACTION_EXCHANGE_TABLE_PARTITION {
        for affected in diff.affected_options.iter_handles().flatten() {
            row_ids.rebuild_allocators(affected.read().table_id, diff.action_type);
        }
    }
    // Go `applyRecoverSchema` creates every recovered table without
    // allocators to keep.
    if diff.action_type == ActionType::ACTION_RECOVER_SCHEMA {
        for id in ids {
            row_ids.rebuild_allocators(*id, diff.action_type);
        }
    }
}

/// The physical table IDs a diff touched (Go `ApplyDiff`'s `[]int64`), or why
/// the loader must take the full load instead.
type AppliedDiff = Result<Vec<i64>, FullReloadReason>;

/// Go `LoadWithTS` over any `tryLoadSchemaDiffs` error: "We can fall back to
/// full load, don't need to return the error."
impl From<ClusterCatalogError> for FullReloadReason {
    fn from(error: ClusterCatalogError) -> Self {
        Self::DiffLoadFailed { detail: error.to_string() }
    }
}

/// Go `Builder.ApplyDiff`, case for case: applies one diff, or names why it
/// cannot be applied incrementally.
///
/// What this catalog does not keep, Go's appliers for it touch nothing else:
/// placement bundles, auto-ID allocators, `sortedTablesBuckets` and the
/// temporary-table set. A full load reads none of those either.
///
/// The IDs answered are the tables (and partitions) the diff dropped or
/// (re)created, which the schema validator records against the version so a
/// transaction planned before it can be refused at commit.
fn apply_diff<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    match diff.action_type {
        ActionType::ACTION_CREATE_SCHEMA => apply_create_schema(snapshot, catalog, diff),
        ActionType::ACTION_DROP_SCHEMA => Ok(apply_drop_schema(catalog, diff)),
        ActionType::ACTION_RECOVER_SCHEMA => {
            // Go `refreshMaskingPoliciesForTableIDs`.
            catalog.reset_masking_policy_cache();
            apply_recover_schema(snapshot, catalog, diff)
        }
        ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE => {
            // Go `applyModifySchemaCharsetAndCollate`.
            modify_schema(snapshot, catalog, diff, |loaded, fresh| {
                loaded.charset = fresh.charset;
                loaded.collate = fresh.collate;
            })
        }
        ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT => {
            // Go `applyModifySchemaDefaultPlacement`.
            modify_schema(snapshot, catalog, diff, |loaded, fresh| {
                loaded.placement_policy_ref = fresh.placement_policy_ref;
            })
        }
        ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY => {
            // Go `applyModifySchemaReadOnly`.
            modify_schema(snapshot, catalog, diff, |loaded, fresh| loaded.read_only = fresh.read_only)
        }
        ActionType::ACTION_CREATE_PLACEMENT_POLICY | ActionType::ACTION_ALTER_PLACEMENT_POLICY => {
            apply_create_policy(snapshot, catalog, diff)
        }
        ActionType::ACTION_DROP_PLACEMENT_POLICY => {
            catalog.delete_policy_by_id(diff.schema_id);
            Ok(Vec::new())
        }
        ActionType::ACTION_CREATE_RESOURCE_GROUP | ActionType::ACTION_ALTER_RESOURCE_GROUP => {
            let group = with_meta_reader(snapshot, |meta| meta.get_resource_group(diff.schema_id))?;
            catalog.set_resource_group((*group).clone());
            Ok(Vec::new())
        }
        ActionType::ACTION_DROP_RESOURCE_GROUP => {
            catalog.delete_resource_group_by_id(diff.schema_id);
            Ok(Vec::new())
        }
        ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP | ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP => {
            let group = with_meta_reader(snapshot, |meta| meta.affinity_table_group(diff.schema_id))?;
            catalog.apply_affinity_table_group(diff.schema_id, group);
            Ok(Vec::new())
        }
        ActionType::ACTION_CREATE_MASKING_POLICY
        | ActionType::ACTION_ALTER_MASKING_POLICY
        | ActionType::ACTION_DROP_MASKING_POLICY => {
            catalog.reset_masking_policy_cache();
            Ok(Vec::new())
        }
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION | ActionType::ACTION_TRUNCATE_TABLE => {
            apply_truncate_table_or_partition(snapshot, catalog, diff)
        }
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_TABLE_PARTITION
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => {
            apply_drop_table_or_partition(snapshot, catalog, diff)
        }
        ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => {
            apply_mview_refresh_out_of_place_cutover(snapshot, catalog, diff)
        }
        // Go `applyRecoverTable` and `applyReorganizePartition` follow the
        // update with bundle bookkeeping only: their `AffectedOpts` name
        // partitions, not tables to reload.
        ActionType::ACTION_RECOVER_TABLE
        | ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_REMOVE_PARTITIONING
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING => apply_table_update(snapshot, catalog, diff),
        ActionType::ACTION_CREATE_TABLES => apply_create_tables(snapshot, catalog, diff),
        ActionType::ACTION_EXCHANGE_TABLE_PARTITION => {
            apply_exchange_table_partition(snapshot, catalog, diff)
        }
        // A flashback whose diff demands the whole map be rebuilt carries
        // `RegenerateSchemaMap` and never reaches here. `-1` is the "every
        // table" ID the validator matches against any transaction.
        ActionType::ACTION_FLASHBACK_CLUSTER => Ok(vec![-1]),
        ActionType::ACTION_REFRESH_META => apply_refresh_meta(snapshot, catalog, diff),
        _ => apply_default_action(snapshot, catalog, diff),
    }
}

/// Go `applyCreateSchema`: the database read from the store, with no tables
/// yet.
fn apply_create_schema<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let info = read_database(snapshot, diff.schema_id)?
        .ok_or_else(|| missing(diff.version, format!("database {}", diff.schema_id)))?;
    catalog.drop_schema_by_id(info.id);
    catalog.create_schema_tables_for_db(GoShared::new(info));
    Ok(Vec::new())
}

/// Go `applyDropSchema`: absent is a no-op; every table of the database is
/// answered as dropped.
fn apply_drop_schema(catalog: &mut SessionExtendedInfoSchema, diff: &SchemaDiff) -> Vec<i64> {
    let mut ids = Vec::new();
    if let Some(database) = catalog.drop_schema_by_id(diff.schema_id) {
        for table in database.read().deprecated_tables.iter_deref() {
            append_affected_ids(&mut ids, &table.read());
        }
    }
    ids
}

/// Go `applyCreatePolicy` and `applyAlterPolicy`, which differ in their
/// bundles only: the policy the diff names replaces the one with that ID.
fn apply_create_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let policy = with_meta_reader(snapshot, |meta| match meta.get_policy(diff.schema_id) {
        Ok(policy) => Ok(Some(policy)),
        Err(tidb_meta::MetaError::PolicyIdNotExists(_)) => Ok(None),
        Err(error) => Err(error),
    })?
    .ok_or_else(|| missing(diff.version, format!("policy {}", diff.schema_id)))?;
    catalog.delete_policy_by_id(policy.id);
    catalog.set_policy(policy);
    Ok(Vec::new())
}

/// Go `applyTruncateTableOrPartition`: a truncated partition's old ID is
/// answered as changed, so DML on the table's other partitions goes on.
fn apply_truncate_table_or_partition<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let mut ids = apply_table_update(snapshot, catalog, diff)?;
    if diff.action_type == ActionType::ACTION_TRUNCATE_TABLE_PARTITION {
        for affected in diff.affected_options.iter_handles() {
            let affected = affected.expect("nil affected option in truncate-partition schema diff");
            ids.push(affected.read().old_table_id);
        }
    }
    Ok(ids)
}

/// Go `applyDropTableOrPartition`: a materialized view drop rewrote its
/// related tables in the same transaction, so each affected option with a
/// schema is reloaded (as a `ModifyTableComment` diff).
fn apply_drop_table_or_partition<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let mut ids = apply_table_update(snapshot, catalog, diff)?;
    if matches!(diff.action_type, ActionType::ACTION_DROP_TABLE | ActionType::ACTION_DROP_TABLE_PARTITION) {
        return Ok(ids);
    }
    for affected in diff.affected_options.iter_handles() {
        let affected = affected.expect("nil affected option in schema diff");
        let reload = affected_diff(diff, ActionType::ACTION_MODIFY_TABLE_COMMENT, &affected.read());
        if reload.schema_id != 0 || reload.old_schema_id != 0 {
            ids.extend(apply_table_update(snapshot, catalog, &reload)?);
        }
    }
    Ok(ids)
}

/// Go `applyCreateTables`: every created table is an `AffectedOption`, each
/// replayed as its own `CreateTable`.
fn apply_create_tables<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    apply_affected_opts(snapshot, catalog, Vec::new(), diff, ActionType::ACTION_CREATE_TABLE)
}

/// Go `applyDefaultAction`: the diff's own table, then every
/// `AffectedOption` replayed with the same action.
fn apply_default_action<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let ids = apply_table_update(snapshot, catalog, diff)?;
    apply_affected_opts(snapshot, catalog, ids, diff, diff.action_type)
}

/// Go `applyMViewRefreshOutOfPlaceCutover`: the old materialized view is
/// dropped, and the shadow table, which already exists under its own name, is
/// dropped and recreated with the metadata the cutover wrote.
fn apply_mview_refresh_out_of_place_cutover<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    if catalog.schema_by_id(diff.schema_id).is_none() {
        return Err(missing(diff.version, format!("unknown database {}", diff.schema_id)));
    }
    let (old_table_id, new_table_id) = (diff.old_table_id, diff.table_id);
    let mut ids = apply_drop_table(catalog, diff, diff.schema_id, old_table_id)?;
    if new_table_id != old_table_id {
        ids.extend(apply_drop_table(catalog, diff, diff.schema_id, new_table_id)?);
    }
    if table_id_is_valid(new_table_id) {
        ids.extend(apply_create_table(snapshot, catalog, diff, new_table_id)?);
    }
    apply_affected_opts(snapshot, catalog, ids, diff, diff.action_type)
}

/// Go `appendAffectedIDs`: the table's ID and, for a partitioned table, every
/// partition's.
fn append_affected_ids(affected: &mut Vec<i64>, table: &tidb_model::table_info::TableInfo) {
    affected.push(table.id);
    if let Some(partition) = table.get_partition_info() {
        let definitions = partition.read().definitions.snapshot();
        affected.extend(definitions.iter().map(|definition| definition.id));
    }
}

/// The diff of type `action` one `AffectedOption` of `diff` stands for.
fn affected_diff(diff: &SchemaDiff, action: ActionType, affected: &tidb_model::AffectedOption) -> SchemaDiff {
    SchemaDiff {
        version: diff.version,
        action_type: action,
        schema_id: affected.schema_id,
        table_id: affected.table_id,
        old_schema_id: affected.old_schema_id,
        old_table_id: affected.old_table_id,
        ..SchemaDiff::default()
    }
}

/// Go `Builder.applyAffectedOpts`: each option is replayed as its own diff of
/// type `action` through the whole dispatch, its IDs following `ids`. Go
/// dereferences each `*AffectedOption`, so a stored null element is corrupt
/// metadata and panics rather than being silently skipped.
fn apply_affected_opts<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    mut ids: Vec<i64>,
    diff: &SchemaDiff,
    action: ActionType,
) -> AppliedDiff {
    for affected in diff.affected_options.iter_handles() {
        let affected = affected.expect("nil affected option in schema diff");
        let affected_diff = affected_diff(diff, action, &affected.read());
        ids.extend(apply_diff(snapshot, catalog, &affected_diff)?);
    }
    Ok(ids)
}

/// Go `tableIDIsValid`.
const fn table_id_is_valid(table_id: i64) -> bool {
    table_id > 0
}

/// Go `Builder.getTableIDs` (`builder.go:480-528`): which table ID a diff
/// drops and which it (re)creates. `0` on either side means "none".
fn get_table_ids<S: MetaSnapshot>(
    snapshot: &mut S,
    diff: &SchemaDiff,
) -> Result<(i64, i64), ClusterCatalogError> {
    Ok(match diff.action_type {
        ActionType::ACTION_CREATE_SEQUENCE | ActionType::ACTION_RECOVER_TABLE => (0, diff.table_id),
        // A `CREATE TABLE` with foreign keys reaches public in two steps and
        // its second diff sets `OldTableID` (`schema_version.go:257-259`), so
        // the write-only copy is dropped before the public one is added.
        ActionType::ACTION_CREATE_TABLE
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW => (diff.old_table_id, diff.table_id),
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_VIEW
        | ActionType::ACTION_DROP_SEQUENCE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => {
            let old = diff.table_id;
            // BR's refreshMeta drops outright: no `ON DELETE CASCADE` to serve.
            if diff.is_refresh_meta {
                return Ok((old, 0));
            }
            // The table stays until its state reaches none, so a foreign
            // key's `ON DELETE/UPDATE CASCADE` can still find it (Go keeps
            // this for every table, not just those with foreign keys).
            let still_there = read_table(snapshot, diff.schema_id, old)?
                .is_some_and(|table| table.state != SchemaState::NONE);
            (old, if still_there { diff.table_id } else { 0 })
        }
        ActionType::ACTION_TRUNCATE_TABLE
        | ActionType::ACTION_CREATE_VIEW
        | ActionType::ACTION_EXCHANGE_TABLE_PARTITION
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING
        | ActionType::ACTION_REMOVE_PARTITIONING
        | ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => (diff.old_table_id, diff.table_id),
        _ => (diff.table_id, diff.table_id),
    })
}

/// Go `Builder.applyTableUpdate`: the diff's database must be loaded; the old
/// table, if any, is dropped and the new one, if any, is read from the store
/// and added. The IDs answered are the dropped table's then the created
/// table's, except for a truncated partition.
fn apply_table_update<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    if catalog.schema_by_id(diff.schema_id).is_none() {
        return Err(missing(diff.version, format!("unknown database {}", diff.schema_id)));
    }
    let (old_table_id, new_table_id) = get_table_ids(snapshot, diff)?;
    let mut ids = drop_table_for_update(catalog, new_table_id, old_table_id, diff)?;
    if table_id_is_valid(new_table_id) {
        let created = apply_create_table(snapshot, catalog, diff, new_table_id)?;
        if diff.action_type != ActionType::ACTION_TRUNCATE_TABLE_PARTITION {
            ids.extend(created);
        }
    }
    if tidb_infoschema::masking_policy::need_refresh_masking_policies_for_table_diff(diff) {
        catalog.reset_masking_policy_cache();
    }
    Ok(ids)
}

/// Go `dropTableForUpdate`: the old table leaves the OLD database when a
/// rename crossed databases. "Update tblIDs only when oldTableID != newTableID
/// because applyCreateTable() also updates tblIDs."
fn drop_table_for_update(
    catalog: &mut SessionExtendedInfoSchema,
    new_table_id: i64,
    old_table_id: i64,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let is_rename = matches!(diff.action_type, ActionType::ACTION_RENAME_TABLE | ActionType::ACTION_RENAME_TABLES);
    let drop_from = if is_rename { diff.old_schema_id } else { diff.schema_id };
    let dropped = apply_drop_table(catalog, diff, drop_from, old_table_id)?;
    Ok(if old_table_id == new_table_id { Vec::new() } else { dropped })
}

/// Go `Builder.applyRecoverSchema`: the database must not be loaded yet, and
/// comes back with its tables. A diff with `ReadTableFromMeta` has them
/// listed from the store instead of its `AffectedOpts`; every table that
/// comes back is answered as created.
fn apply_recover_schema<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let version = diff.version;
    if catalog.schema_by_id(diff.schema_id).is_some() {
        let detail = format!("database {} which is already loaded", diff.schema_id);
        return Err(FullReloadReason::ConflictingObject { version, detail });
    }
    let mut info = read_database(snapshot, diff.schema_id)?
        .ok_or_else(|| missing(version, format!("database {}", diff.schema_id)))?;
    if !diff.read_table_from_meta {
        catalog.create_schema_tables_for_db(GoShared::new(info));
        return apply_create_tables(snapshot, catalog, diff);
    }
    let tables = list_tables(snapshot, info.id)?;
    let mut ids = Vec::new();
    for table in &tables {
        append_affected_ids(&mut ids, table);
    }
    info.deprecated_tables = tables.into();
    catalog.create_schema_tables_for_db(GoShared::new(info));
    Ok(ids)
}

/// The body Go's `applyModifySchema…` functions share: the database read back
/// from the store lends the loaded one its changed fields. No table is
/// answered as changed.
fn modify_schema<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
    apply: impl FnOnce(&mut tidb_model::db::DBInfo, tidb_model::db::DBInfo),
) -> AppliedDiff {
    let db_id = diff.schema_id;
    let fresh = read_database(snapshot, db_id)?
        .ok_or_else(|| missing(diff.version, format!("database {db_id}")))?;
    if !catalog.edit_schema_by_id(db_id, |database| apply(database, fresh)) {
        return Err(missing(diff.version, format!("unknown database {db_id}")));
    }
    Ok(Vec::new())
}

/// Go `applyExchangeTablePartition` (`builder.go:322-395`): the non-partitioned
/// table and the partitioned table are each one `applyTableUpdate`, and the
/// partitioned table's IDs are answered first (`append(ptIDs, ntIDs...)`).
/// The auto-ID levelling it ends with (`updateAutoIDForExchangePartition`)
/// is a store write this reader does not make: it is the same idempotent
/// write every node performs, the DDL-running Go nodes included, and this
/// catalog keeps no allocator state for it to feed. A full load would not
/// make it either.
fn apply_exchange_table_partition<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let first_affected = |diff: &SchemaDiff| {
        diff.affected_options.iter_handles().next().map(|affected| {
            let affected = affected.expect("nil affected option in exchange-partition schema diff");
            let affected = affected.read();
            (
                affected.schema_id,
                affected.table_id,
                affected.old_schema_id,
            )
        })
    };
    // Not yet public: the diff names one table in place, and the partitioned
    // table only if the first option carries its database.
    if diff.old_table_id == diff.table_id && diff.old_schema_id == diff.schema_id {
        let nt_ids = apply_table_update(snapshot, catalog, diff)?;
        let Some((_, pt_id, pt_schema_id)) = first_affected(diff).filter(|affected| affected.2 != 0) else {
            return Ok(nt_ids);
        };
        let pt_diff = SchemaDiff {
            action_type: diff.action_type,
            version: diff.version,
            table_id: pt_id,
            schema_id: pt_schema_id,
            old_table_id: pt_id,
            old_schema_id: pt_schema_id,
            ..SchemaDiff::default()
        };
        let mut pt_ids = apply_table_update(snapshot, catalog, &pt_diff)?;
        pt_ids.extend(nt_ids);
        return Ok(pt_ids);
    }
    let nt_schema_id = diff.old_schema_id;
    let nt_id = diff.old_table_id;
    let mut pt_schema_id = diff.schema_id;
    let mut pt_id = diff.table_id;
    let part_id = diff.table_id;
    if let Some((affected_schema_id, affected_table_id, _)) = first_affected(diff) {
        pt_id = affected_table_id;
        if affected_schema_id != 0 {
            pt_schema_id = affected_schema_id;
        }
    }
    // The normal table first; it takes the partition's ID when the diff
    // carries the partitioned table's ID in its first option.
    let mut current = SchemaDiff {
        action_type: diff.action_type,
        version: diff.version,
        table_id: nt_id,
        schema_id: nt_schema_id,
        ..SchemaDiff::default()
    };
    if pt_id != part_id {
        current.table_id = part_id;
        current.old_table_id = nt_id;
        current.old_schema_id = nt_schema_id;
    }
    let nt_ids = apply_table_update(snapshot, catalog, &current)?;
    // Then the partitioned table, re-read whole.
    current.table_id = pt_id;
    current.schema_id = pt_schema_id;
    current.old_table_id = pt_id;
    current.old_schema_id = pt_schema_id;
    let mut pt_ids = apply_table_update(snapshot, catalog, &current)?;
    pt_ids.extend(nt_ids);
    Ok(pt_ids)
}

/// Go `equalPlacementPolicy` (`builder.go:122-130`).
fn equal_placement_policy(
    left: Option<&tidb_model::GoShared<tidb_model::placement::PolicyRefInfo>>,
    right: Option<&tidb_model::GoShared<tidb_model::placement::PolicyRefInfo>>,
) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            let (left, right) = (left.read(), right.read());
            left.id == right.id && left.name.lowercase() == right.name.lowercase()
        }
        _ => false,
    }
}

/// Go `applyRefreshMeta` (`builder.go:137-258`), BR's PITR path: each diff
/// names one database or one table, and the store decides whether it is
/// dropped, created or updated. A database operation answers no table.
fn apply_refresh_meta<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
) -> AppliedDiff {
    let (schema_id, table_id) = (diff.schema_id, diff.table_id);
    if table_id == 0 {
        let Some(fresh) = read_database(snapshot, schema_id)? else {
            // Gone from the store: drop it (absent is a no-op, as in Go).
            catalog.drop_schema_by_id(schema_id);
            return Ok(Vec::new());
        };
        let present = catalog.schema_by_id(schema_id).is_some();
        if present {
            catalog.edit_schema_by_id(schema_id, |loaded| {
                // Go (bf712cf67f6): `needsReadOnlyUpdate`.
                if loaded.read_only != fresh.read_only {
                    loaded.read_only = fresh.read_only;
                }
                if loaded.charset != fresh.charset || loaded.collate != fresh.collate {
                    loaded.charset = fresh.charset;
                    loaded.collate = fresh.collate;
                }
                if !equal_placement_policy(
                    loaded.placement_policy_ref.as_ref(),
                    fresh.placement_policy_ref.as_ref(),
                ) {
                    loaded.placement_policy_ref = fresh.placement_policy_ref;
                }
            });
        } else {
            catalog.create_schema_tables_for_db(GoShared::new(fresh));
        }
        return Ok(Vec::new());
    }
    // A table under a database this catalog does not have: the database is
    // gone, so its tables are too.
    if catalog.schema_by_id(schema_id).is_none() {
        return Ok(Vec::new());
    }
    let stored = read_table(snapshot, schema_id, table_id)?.is_some();
    let synthetic = SchemaDiff {
        version: diff.version,
        action_type: if stored {
            ActionType::ACTION_CREATE_TABLE
        } else {
            ActionType::ACTION_DROP_TABLE
        },
        schema_id,
        table_id,
        old_schema_id: schema_id,
        old_table_id: table_id,
        is_refresh_meta: true,
        ..SchemaDiff::default()
    };
    // Present: Go `applyDefaultAction` with `AffectedOpts` unset; absent: Go
    // `applyDropTableOrPartition`. Both are one `applyTableUpdate`.
    apply_table_update(snapshot, catalog, &synthetic)
}

const fn missing(version: i64, detail: String) -> FullReloadReason {
    FullReloadReason::MissingObject { version, detail }
}

/// Go `m.GetDatabase(dbID)`.
fn read_database<S: MetaSnapshot>(
    snapshot: &mut S,
    db_id: i64,
) -> Result<Option<tidb_model::db::DBInfo>, ClusterCatalogError> {
    with_meta_reader(snapshot, |meta| meta.database(db_id))
}

/// Go `m.GetTable(dbID, tableID)`; a database meta no longer stores holds no
/// table (Go's `ErrDBNotExists` sends the applier to the full load, as an
/// absent table does here).
fn read_table<S: MetaSnapshot>(
    snapshot: &mut S,
    db_id: i64,
    table_id: i64,
) -> Result<Option<tidb_model::table_info::TableInfo>, ClusterCatalogError> {
    with_meta_reader(snapshot, |meta| match meta.table(db_id, table_id) {
        Err(tidb_meta::MetaError::DatabaseNotExists) => Ok(None),
        read => read,
    })
}

/// Go `applyCreateTable`'s catalog effect: the table read from the store
/// replaces any loaded copy with the same ID in that database. Answers the
/// created table's affected IDs.
fn apply_create_table<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
    table_id: i64,
) -> AppliedDiff {
    let (version, db_id) = (diff.version, diff.schema_id);
    let db_info = catalog
        .schema_by_id(db_id)
        .ok_or_else(|| missing(version, format!("unknown database {db_id}")))?;
    let mut table = read_table(snapshot, db_id, table_id)?.ok_or_else(|| {
        missing(version, format!("table {table_id} in database {db_id}, which the snapshot does not store"))
    })?;
    if repair_fetch_create_table(&db_info, &table, diff.action_type) {
        return Ok(Vec::new());
    }
    normalize_diff_loaded_table_info(&mut table);
    if table.indices.iter_deref().all(|index| index.read().state == tidb_model::SchemaState::PUBLIC) {
        tidb_metrics::ddl_ingest_collector::ddl_reset_temp_index_write(table.id);
        if tidb_metrics::ddl::ddl_has_backfill_metrics()
            && table.columns.iter_deref().all(|column| column.read().state == tidb_model::SchemaState::PUBLIC)
        {
            tidb_metrics::ddl::ddl_clear_backfill_metrics(table.id);
            if let Some(partition) = &table.partition {
                for def in partition.read().definitions.snapshot().iter() {
                    tidb_metrics::ddl::ddl_clear_backfill_metrics(def.id);
                }
            }
        }
    }
    let mut ids = Vec::new();
    append_affected_ids(&mut ids, &table);
    catalog.edit_schema_by_id(db_id, |database| {
        let mut tables = database
            .deprecated_tables
            .iter_handles()
            .filter(|existing| existing.as_ref().is_none_or(|existing| existing.read().id != table.id))
            .collect::<Vec<_>>();
        tables.push(Some(GoShared::new(table)));
        database.deprecated_tables = GoSharedPointerSlice::from_handles(tables);
    });
    Ok(ids)
}

/// Go `Loader.LoadWithTS`'s full load. Its `fetchSchemasWithTables` hands a
/// table on the repair list to `RepairInfo` (`CheckAndFetchRepairedTable`)
/// and keeps it out of the schema until its repair job has made it public.
pub fn load_info_schema<S: MetaSnapshot + ?Sized>(
    snapshot: &mut S,
) -> Result<SessionExtendedInfoSchema, ClusterCatalogError> {
    load_info_schema_for_mode(snapshot, false)
}

/// Every schema, with the selected V1/V2 mode.
pub fn load_info_schema_for_mode<S: MetaSnapshot + ?Sized>(snapshot: &mut S, use_v2: bool) -> Result<SessionExtendedInfoSchema, ClusterCatalogError> {
    load_info_schema_with_filter(snapshot, use_v2, &|_| false)
}

/// Go `Loader.fetchAllSchemasWithTables` with the loader's filter: a schema
/// for which `skip_load_schema` (Go `Filter.SkipLoadSchema`) answers true is
/// left out.
pub fn load_info_schema_with_filter<S: MetaSnapshot + ?Sized>(
    snapshot: &mut S,
    use_v2: bool,
    skip_load_schema: &dyn Fn(&tidb_model::db::DBInfo) -> bool,
) -> Result<SessionExtendedInfoSchema, ClusterCatalogError> {
    use tidb_domainutil::REPAIR_INFO;
    let start = std::time::Instant::now();
    let loaded = tidb_infoschema::cluster_catalog::fetch_schemas_with_tables(snapshot, skip_load_schema, &mut |di, tbl| {
        !(REPAIR_INFO.in_repair_mode()
            && REPAIR_INFO.check_and_fetch_repaired_table(di, tbl)
            && tbl.read().state != tidb_model::schema_state::SchemaState::PUBLIC)
    }, use_v2)?;
    tidb_metrics::domain::LOAD_SCHEMA_DURATION_LOAD_ALL.observe(start.elapsed().as_secs_f64());
    Ok(loaded)
}

/// Go `applyCreateTable`'s failpoint `repairFetchCreateTable`: a repair test
/// loads its mock bad `TableInfo` into `RepairInfo` instead of the schema.
fn repair_fetch_create_table(
    db_info: &GoShared<tidb_model::db::DBInfo>,
    table: &tidb_model::table_info::TableInfo,
    tp: ActionType,
) -> bool {
    use tidb_domainutil::REPAIR_INFO;
    let enabled = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/repairFetchCreateTable").is_some_and(|val| val.bool());
    enabled
        && REPAIR_INFO.in_repair_mode()
        && tp != ActionType::ACTION_REPAIR_TABLE
        && REPAIR_INFO.check_and_fetch_repaired_table(db_info, &GoShared::new(table.clone()))
}


/// Go `applyDropTable`'s catalog effect; an invalid ID or an absent table is a
/// no-op that answers nothing, an absent database is Go's
/// `ErrDatabaseNotExists`.
fn apply_drop_table(
    catalog: &mut SessionExtendedInfoSchema,
    diff: &SchemaDiff,
    db_id: i64,
    table_id: i64,
) -> AppliedDiff {
    let mut ids = Vec::new();
    if !table_id_is_valid(table_id) {
        return Ok(ids);
    }
    let found = catalog.edit_schema_by_id(db_id, |database| {
        let mut tables = database.deprecated_tables.iter_handles().collect::<Vec<_>>();
        if let Some(index) = tables
            .iter()
            .position(|existing| existing.as_ref().is_some_and(|existing| existing.read().id == table_id))
        {
            let dropped = tables.remove(index).expect("matched a non-nil pointer");
            append_affected_ids(&mut ids, &dropped.read());
            database.deprecated_tables = GoSharedPointerSlice::from_handles(tables);
        }
    });
    if !found {
        return Err(missing(diff.version, format!("unknown database {db_id}")));
    }
    Ok(ids)
}
