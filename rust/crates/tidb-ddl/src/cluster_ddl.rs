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

//! Writing the catalog: `CREATE`/`DROP` for databases, tables and indexes,
//! planned as one set of meta-key mutations over one snapshot.
//!
//! Go source of truth for every published schema is the DDL worker's meta
//! mutation:
//!
//! * `pkg/meta/meta.go` `GenGlobalIDs` — `Inc(NextGlobalID, n)` returns the new
//!   maximum, and the allocated IDs are `old+1 ..= new`. The key holds the max
//!   USED id, so a fresh allocation is always `read + n`.
//! * `pkg/ddl/create_table.go` `createTable` — the new `TableInfo` is stamped
//!   `StatePublic` with `UpdateTS = metaMut.StartTS`, then `CreateTableOrView`
//!   writes it as the `Table:<id>` field of the `DB:<dbID>` hash.
//! * `pkg/ddl/schema_version.go` `updateSchemaVersion` — `GenSchemaVersion`
//!   (`Inc(SchemaVersionKey, 1)`) then `SetSchemaDiff` writes `Diff:<version>`
//!   describing exactly what that version changed.
//!
//! DDL actions follow Go's durable path: submission first inserts the full
//! job envelope in `mysql.tidb_ddl_job`, each owner transaction reloads that
//! envelope and publishes one state transition, and terminal handling moves
//! the job to both Go history stores.
//!
//! Go's executor methods (`crate::executor`) admit statements and call the
//! typed job builders here.

use tidb_ddl_build::plan_error::{unknown_ddl_job_error, DdlPlanError};
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_ddl_build::index::{add_index_column_flag, set_global_index_version};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use tidb_ast::CiString;
use tidb_ast::{
    AlterTableStmt, CreateIndexStmt, CreateTableStmt, DatabaseOption,
    IndexConstraintDefinition, IndexConstraintKind,
};
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_ddl_notifier::SchemaChangeEvent;
use tidb_mysql::errors::FormatArg;
use tidb_terror::TerrorError;
use tidb_hack::GoCaseCompare;
use tidb_meta::{key, value};
use tidb_metadef::system_tables_def::TIDB_DDL_NOTIFIER_TABLE_NAME;
use tidb_model::action_type::ActionType;
use tidb_model::db::DBInfo;
use tidb_model::index::{IndexColumn, IndexInfo};
use tidb_model::partition::{PartitionDefinition, PartitionInfo};
use tidb_model::schema_diff::{AffectedOption, SchemaDiff};
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_model::{get_job_ver_in_use, AddCheckConstraintArgs, CheckConstraintArgs, GoField, GoShared, GoSharedPointerSlice, HistoryInfo, Job, JobArgsValue, JobState, TraceInfo};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_kv::transaction::BufferMutation;

use crate::job_txn::{job_meta_error, JobMeta, JobTxn};
use tidb_infoschema::cluster_catalog::{load_info_schema, MetaSnapshot};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_context::WarningLevel;
use tidb_hack::GoToLower;
use tidb_ddl_build::column_types::resolve_charset_collation;

use tidb_ddl_build::table_info_build::DdlAdmissionError;



/// One column sub-action of a multi-action `ALTER TABLE`.
/// A vector, inverted (columnar) or full-text index as Go
/// `createColumnarIndex` receives it: the statement's name, key parts and
/// index option, checked against the stored table by the plan.
#[derive(Clone, Debug)]
pub struct ColumnarIndexSpec {
    /// Go `indexName`; empty is anonymous.
    pub index_name: String,
    /// Go `indexPartSpecifications`.
    pub parts: Vec<tidb_ast::IndexPart>,
    /// Go `indexOption`, its `Tp` as `checkIndexGrammar` leaves it.
    pub option: tidb_ast::IndexOption,
}

/// The session a DDL statement runs in (Go's `sessionctx.Context` as
/// `pkg/ddl` reads it), shared by the jobs the statement builds.
pub type DdlContext = std::sync::Arc<dyn DdlSessionContext>;

/// Go `executor.CreateSchema`: the pair the options name, the last one of a
/// kind winning, over `@@character_set_server` and `@@collation_server`. When
/// the collation is not of the charset, the one the statement did not name
/// gives way.
pub fn database_charset_collation(
    options: &[DatabaseOption],
    context: &dyn DdlSessionContext,
) -> Result<(String, String), DdlAdmissionError> {
    let vars = context.ddl_reorg_vars();
    let default_utf8mb4 = context.default_collation_for_utf8mb4();
    let mut charset = vars.server_charset.as_str();
    let mut collate = vars.server_collation.as_str();
    let mut explicit_charset = false;
    let mut explicit_collation = false;
    for option in options {
        match option {
            DatabaseOption::CharacterSet(value) => {
                charset = value;
                explicit_charset = true;
            }
            DatabaseOption::Collate(value) => {
                collate = value;
                explicit_collation = true;
            }
            // Resolved when the statement is planned.
            DatabaseOption::PlacementPolicy(_) => {}
            // Go's loop has no case for them.
            DatabaseOption::Encryption(_)
            | DatabaseOption::SetTiFlashReplica { .. }
            | DatabaseOption::ReadOnly(_) => {}
        }
    }
    // The parser keeps the charset as written; Go's gives its registered name.
    let canonical = tidb_charset::charset::charset_names(charset).map(|(name, _)| name);
    if let Ok(name) = &canonical {
        charset = name;
    }
    if !collate.is_empty() {
        let owner = tidb_ddl_build::column_types::get_collation_by_name(collate)
            .map_err(DdlAdmissionError::from_mysql_error)?
            .charset_name;
        if owner != charset {
            if explicit_collation && !explicit_charset {
                charset = "";
            }
            if !explicit_collation && explicit_charset {
                collate = "";
            }
        }
    }
    if !explicit_collation && explicit_charset {
        let default =
            tidb_ddl_build::column_types::get_default_collation_for_utf8mb4(charset, default_utf8mb4);
        if !default.is_empty() {
            collate = default;
        }
    }
    resolve_charset_collation(&[(charset, collate)], default_utf8mb4)
        .map_err(DdlAdmissionError::from_mysql_error)
}

/// Admits the `ALTER TABLE` spelling of an index change.
///
/// Go lowers these actions to add/drop-index jobs and folds multi-action ALTER
/// sub-jobs over one evolving table. Reusing the same lowered representation
/// keeps catalog changes and ordered backfills in one transaction.
/// Go `SetDirectPlacementOpt` (`ddl/placement_policy.go:530`): folds the
/// source-ordered options into one settings record, a later option of the
/// same kind overwriting an earlier one.
/// Go `updateExistPlacementPolicy`'s bundle rebuild
/// (`ddl/placement_policy.go:296-317`).
///
/// ONE bundle is built from the new settings and then cloned and re-pointed
/// per referencing object, which is what makes every object share the altered
/// policy's rules rather than a snapshot of them.
///
/// A TABLE's bundle covers its own id AND every partition id, because the
/// table's rules are what a partition naming no policy of its own falls under
/// -- that is the same reason Go does not copy an inherited policy down onto
/// a partition. A partition that DOES name the policy gets its own bundle at
/// the partition rule index, which overrides the table's for its range.
///
/// Go additionally resets the `global` and `meta` RANGE bundles when a range
/// names the policy. `ALTER RANGE` is not served here, so no range can name
/// one, and that arm has nothing to walk.
fn rebuilt_bundles_for_policy(
    catalog: &SessionExtendedInfoSchema,
    policy: &CiString,
    settings: &tidb_model::PlacementSettings,
) -> Result<Vec<tidb_placement::Bundle>, DdlPlanError> {
    let bundle = tidb_placement::new_bundle_from_options(Some(settings)).map_err(|error| {
        DdlPlanError::Admission(DdlAdmissionError::plain(
            error.to_string(),
        ))
    })?;
    let names = |reference: &Option<tidb_model::GoShared<tidb_model::PolicyRefInfo>>| {
        reference
            .as_ref()
            .is_some_and(|reference| reference.read().name.lowercase() == policy.lowercase())
    };
    let mut bundles = Vec::new();
    for (_, tables) in catalog.list_tables_with_special_attribute(placement_policy_attribute) {
        for table in tables {
            let table = table.read();
            let definitions = table
                .partition
                .as_ref()
                .map(|partition| partition.read().definitions.snapshot())
                .unwrap_or_default();
            if names(&table.placement_policy_ref) {
                let mut ids = vec![table.id];
                ids.extend(definitions.iter().map(|definition| definition.id));
                let mut copy = bundle.clone_bundle();
                copy.reset(tidb_placement::RULE_INDEX_TABLE, &ids);
                bundles.push(copy);
            }
            for definition in &definitions {
                if names(&definition.placement_policy_ref) {
                    let mut copy = bundle.clone_bundle();
                    copy.reset(tidb_placement::RULE_INDEX_PARTITION, &[definition.id]);
                    bundles.push(copy);
                }
            }
        }
    }
    Ok(bundles)
}

/// Go's `PolicyGetter` over the policies this statement already read.
///
/// Bundles resolve a reference BY ID, so the getter is keyed by id. The
/// policies are collected once from the same snapshot the statement plans
/// against, rather than re-read per lookup, so a bundle set cannot be built
/// half from one view of the catalog and half from another.
struct SnapshotPolicies {
    policies: Vec<tidb_model::PolicyInfo>,
}

impl tidb_placement::PolicyGetter for SnapshotPolicies {
    fn get_policy(
        &self,
        policy_id: i64,
    ) -> Result<tidb_model::PolicyInfo, tidb_placement::PlacementError> {
        // A reference is stamped from a policy that existed when the
        // statement resolved it, so a miss here means the catalog and the
        // reference disagree -- an internal inconsistency, not user error.
        self.policies
            .iter()
            .find(|policy| policy.id == policy_id)
            .cloned()
            .ok_or_else(|| {
                tidb_placement::PlacementError::wrap(
                    tidb_placement::PlacementErrorKind::InvalidBundleId,
                    format!("no placement policy with id {policy_id}"),
                )
            })
    }
}

/// Every stored policy, read from the statement's own snapshot.
fn load_policies<S: MetaSnapshot>(snapshot: &mut S) -> Result<SnapshotPolicies, DdlPlanError> {
    let mut policies = Vec::new();
    for (_, encoded) in snapshot.scan_prefix(&key::policies_kv_prefix())? {
        policies.push(
            value::parse_policy_info(&encoded)
                .map_err(|error| DdlPlanError::Encode(error.to_string()))?,
        );
    }
    Ok(SnapshotPolicies { policies })
}

/// Go `checkAndNormalizePlacementPolicy`: `default` removes the placement,
/// any other name must be a policy, whose id the reference takes.
///
/// Go reads policies out of the infoschema; this reads them from the same
/// snapshot the rest of the statement plans against, so a policy created by
/// a concurrent DDL is either visible to the whole statement or to none of
/// it.
fn check_and_normalize_placement_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    placement_policy_ref: Option<tidb_model::GoShared<tidb_model::PolicyRefInfo>>,
) -> Result<Option<tidb_model::GoShared<tidb_model::PolicyRefInfo>>, DdlPlanError> {
    let Some(placement_policy_ref) = placement_policy_ref else {
        return Ok(None);
    };
    let name = placement_policy_ref.read().name.clone();
    if name.lowercase() == "default" {
        // When policy name is 'default', it means to remove the placement settings.
        return Ok(None);
    }
    let Some(policy) = find_policy(snapshot, name.original())? else {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS
                .gen_with_stack_by_args(&[name.original().into()]),
        )));
    };
    // A fresh copy: the reference may be shared with the cached metadata of the
    // table that a CREATE TABLE ... LIKE copies.
    Ok(Some(tidb_model::GoShared::new(tidb_model::PolicyRefInfo { id: policy.id, name })))
}

/// The statement's `PLACEMENT POLICY = name` option as Go's
/// `&model.PolicyRefInfo{Name: ast.NewCIStr(name)}`.
fn policy_ref_named(name: &str) -> Option<tidb_model::GoShared<tidb_model::PolicyRefInfo>> {
    Some(tidb_model::GoShared::new(tidb_model::PolicyRefInfo {
        id: 0,
        name: CiString::new(name),
    }))
}

/// Go `removeTablePlacement`: whether there was any.
fn remove_table_placement(info: &mut TableInfo) -> bool {
    let mut removed = info.placement_policy_ref.take().is_some();
    if let Some(partition) = info.partition.as_ref() {
        let mut definitions = partition.read().definitions.clone();
        definitions.with_visible_mut(|definitions| {
            for definition in definitions {
                if definition.placement_policy_ref.take().is_some() {
                    removed = true;
                }
            }
        });
    }
    removed
}

fn find_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &str,
) -> Result<Option<tidb_model::PolicyInfo>, DdlPlanError> {
    let folded = CiString::new(name.to_owned());
    for (_, encoded) in snapshot.scan_prefix(&key::policies_kv_prefix())? {
        let policy = value::parse_policy_info(&encoded)
            .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
        if policy.name.lowercase() == folded.lowercase() {
            return Ok(Some(policy));
        }
    }
    Ok(None)
}

/// Go `infoschemacontext.PlacementPolicyAttribute`: the table or one of its
/// partitions names a placement policy.
fn placement_policy_attribute(table: &TableInfo) -> bool {
    table.placement_policy_ref.is_some()
        || table.partition.as_ref().is_some_and(|partition| {
            let partition = partition.read();
            partition.enable && partition_has_placement(&partition)
        })
}

fn partition_has_placement(partition: &PartitionInfo) -> bool {
    partition.definitions.with_visible(|definitions| {
        definitions
            .iter()
            .any(|definition| definition.placement_policy_ref.is_some())
    })
}

pub(crate) fn placement_settings_from_options(
    options: &[tidb_ast::PlacementOption],
) -> Result<tidb_model::PlacementSettings, DdlAdmissionError> {
    let mut settings = tidb_model::PlacementSettings::default();
    for option in options {
        match option {
            tidb_ast::PlacementOption::PrimaryRegion(v) => settings.primary_region = v.clone(),
            tidb_ast::PlacementOption::Regions(v) => settings.regions = v.clone(),
            tidb_ast::PlacementOption::Followers(v) => settings.followers = *v,
            tidb_ast::PlacementOption::Voters(v) => settings.voters = *v,
            tidb_ast::PlacementOption::Learners(v) => settings.learners = *v,
            tidb_ast::PlacementOption::Schedule(v) => settings.schedule = v.clone(),
            tidb_ast::PlacementOption::Constraints(v) => settings.constraints = v.clone(),
            tidb_ast::PlacementOption::LeaderConstraints(v) => {
                settings.leader_constraints = v.clone();
            }
            tidb_ast::PlacementOption::FollowerConstraints(v) => {
                settings.follower_constraints = v.clone();
            }
            tidb_ast::PlacementOption::VoterConstraints(v) => {
                settings.voter_constraints = v.clone();
            }
            tidb_ast::PlacementOption::LearnerConstraints(v) => {
                settings.learner_constraints = v.clone();
            }
            tidb_ast::PlacementOption::SurvivalPreferences(v) => {
                settings.survival_preferences = v.clone();
            }
            // Go's `SetDirectPlacementOpt` has no arm for `PLACEMENT POLICY =
            // name`: that spelling is a table option or `ALTER RANGE`, not a
            // setting of a policy itself, and its `default` refuses it.
            tidb_ast::PlacementOption::Policy(_) => {
                return Err(DdlAdmissionError::unsupported(
                    "PLACEMENT POLICY = <name> is not a setting of a policy itself",
                ));
            }
        }
    }
    Ok(settings)
}

/// Go `fillMultiSchemaInfo`'s default arm:
/// `dbterror.ErrRunMultiSchemaChanges.FastGenByArgs(job.Type.String())`.
fn go_unsupported_multi_schema_change(job: &str) -> DdlAdmissionError {
    DdlAdmissionError::from_terror(
        &tidb_dbterror::ERR_RUN_MULTI_SCHEMA_CHANGES
            .gen_with_stack_by_args(&[job.into()]),
    )
}

/// Go `ResolveAlterTableSpec`: drops the ignorable LOCK / ALGORITHM specs,
/// splits a grouped `ADD COLUMN (...)` (`resolveAlterTableAddColumns`: one
/// ADD COLUMN spec per column, then one ADD CONSTRAINT spec per table
/// constraint), and resolves the last ALGORITHM against every remaining
/// spec before any of them runs.
pub fn resolve_alter_table_spec(
    alter: &AlterTableStmt,
    context: &dyn DdlSessionContext,
) -> Result<AlterTableStmt, DdlAdmissionError> {
    use tidb_ast::{AlterTableAction, AlterTableAlgorithm};
    let mut algorithm = AlterTableAlgorithm::Default;
    let mut valid_specs = Vec::with_capacity(alter.actions.len());
    for action in &alter.actions {
        match action {
            AlterTableAction::Algorithm(specified) => algorithm = *specified,
            AlterTableAction::Lock(_) => {}
            AlterTableAction::AddColumns {
                if_not_exists,
                columns,
                constraints,
            } => {
                valid_specs.extend(columns.iter().map(|column| AlterTableAction::AddColumn {
                    if_not_exists: *if_not_exists,
                    column: column.clone(),
                    position: tidb_ast::ColumnPosition::Default,
                }));
                valid_specs.extend(constraints.iter().map(|constraint| match constraint {
                    tidb_ast::TableConstraint::Index(index) => {
                        AlterTableAction::AddIndexConstraint(index.clone())
                    }
                    tidb_ast::TableConstraint::Check(check) => {
                        AlterTableAction::AddCheck(check.clone())
                    }
                    tidb_ast::TableConstraint::ForeignKey(foreign_key) => {
                        AlterTableAction::AddForeignKey(foreign_key.clone())
                    }
                }));
            }
            other => valid_specs.push(other.clone()),
        }
    }
    for spec in &valid_specs {
        resolve_alter_algorithm(spec, algorithm, context)?;
    }
    let mut resolved = alter.clone();
    resolved.actions = valid_specs;
    Ok(resolved)
}

/// Go `ResolveAlterAlgorithm` + `getProperAlgorithm`: ADD CONSTRAINT runs
/// INPLACE, everything else INSTANT. A specified algorithm the spec cannot
/// run is an error when no supported one is at least as cheap, else the
/// 1846 lands as an error-level warning.
fn resolve_alter_algorithm(
    spec: &tidb_ast::AlterTableAction,
    specify: tidb_ast::AlterTableAlgorithm,
    context: &dyn DdlSessionContext,
) -> Result<(), DdlAdmissionError> {
    use tidb_ast::{AlterTableAction, AlterTableAlgorithm};
    fn name(algorithm: AlterTableAlgorithm) -> &'static str {
        match algorithm {
            AlterTableAlgorithm::Default => "DEFAULT",
            AlterTableAlgorithm::Copy => "COPY",
            AlterTableAlgorithm::Inplace => "INPLACE",
            AlterTableAlgorithm::Instant => "INSTANT",
        }
    }
    fn rank(algorithm: AlterTableAlgorithm) -> u8 {
        match algorithm {
            AlterTableAlgorithm::Default => 0,
            AlterTableAlgorithm::Copy => 1,
            AlterTableAlgorithm::Inplace => 2,
            AlterTableAlgorithm::Instant => 3,
        }
    }
    let supported = match spec {
        AlterTableAction::AddIndexConstraint(_)
        | AlterTableAction::AddForeignKey(_)
        | AlterTableAction::AddCheck(_) => AlterTableAlgorithm::Inplace,
        _ => AlterTableAlgorithm::Instant,
    };
    if specify == AlterTableAlgorithm::Default || specify == supported {
        return Ok(());
    }
    let message = format!(
        "ALGORITHM={specify} is not supported. Reason: Cannot alter table by {specify}. Try ALGORITHM={supported}.",
        specify = name(specify),
        supported = name(supported),
    );
    if rank(specify) > rank(supported) {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED.gen_with_stack(message),
        ));
    }
    context.append_sql_warn(tidb_context::SqlWarn::of(
        WarningLevel::Error,
        &tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED,
        message,
    ));
    Ok(())
}

/// Prepare one column job against its original table, shared by single and
/// bundled ALTER. The prepared column is never published during admission.
fn prepare_rename_column(
    stored: &TableInfo,
    table: &str,
    from: &str,
    to: &str,
) -> Result<Option<tidb_model::ColumnInfo>, DdlPlanError> {
    let wanted = from.go_to_lower();
    // Go `table.FindCol(tbl.VisibleCols(), oldColName.L)`.
    let Some(position) = stored.columns.iter_deref().position(|candidate| {
        let candidate = candidate.read();
        !candidate.hidden && candidate.name.lowercase() == wanted
    }) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(&[
                (from.to_owned()).into(),
                (table.to_owned()).into(),
            ]),
        ));
    };
    // Go asks `IsColumnRenameableWithCheckConstraint` before the
    // same-name early return and before the duplicate-name check.
    if let Some(constraint) = stored.constraints.iter_deref().find(|constraint| {
        tidb_ddl_build::check_constraint::uses_column(&constraint.read(), from)
    }) {
        let constraint = constraint.read();
        let error = tidb_ddl_build::check_constraint::err_cant_drop_col_with_check_constraint(
            constraint.name.original(),
            from,
        );
        return Err(DdlPlanError::from_mysql_error(error));
    }
    if wanted == to.go_to_lower() {
        return Ok(None);
    }
    let new_name = to.go_to_lower();
    if new_name == "_tidb_rowid" {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_WRONG_COLUMN_NAME,
            format!("Incorrect column name '{new_name}'"),
        ));
    }
    if stored
        .columns
        .iter_deref()
        .any(|candidate| candidate.read().name.lowercase() == new_name)
    {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
                .gen_with_stack_by_args(&[(to.to_owned()).into()]),
        ));
    }
    // Go `checkModifyColumnWithGeneratedColumnsConstraint`.
    if let Some(dependent) = stored.columns.iter_deref().find(|candidate| {
        let candidate = candidate.read();
        candidate.is_generated() && candidate.dependences.contains(&wanted)
    }) {
        return Err(if dependent.read().hidden {
            coded_refusal(
                &tidb_dbterror::ERR_DEPENDENT_BY_FUNCTIONAL_INDEX,
                format!(
                    "Column '{from}' has an expression index dependency and cannot be dropped \
                     or renamed"
                ),
            )
        } else {
            coded_refusal(
                &tidb_dbterror::ERR_DEPENDENT_BY_GENERATED_COLUMN,
                format!("Column '{from}' has a generated column dependency."),
            )
        });
    }
    check_drop_column_with_partition_constraint(stored, &wanted)?;
    let mut column = stored
        .columns
        .get(position)
        .expect("original column is present")
        .read()
        .clone_like_go();
    column.name = CiString::new(to.to_owned());
    Ok(Some(column))
}

/// Go `checkModifyColumnWithGeneratedColumnsConstraint`: the error a change
/// of `wanted` owes when a generated column (or an expression index's hidden
/// column) reads it, named as written.
fn check_modify_column_with_generated_columns_constraint(
    stored: &TableInfo,
    wanted: &str,
    written: &str,
) -> Option<(&'static TerrorError, String)> {
    let dependent = stored.columns.iter_deref().find(|candidate| {
        let candidate = candidate.read();
        candidate.is_generated() && candidate.dependences.contains(wanted)
    })?;
    let hidden = dependent.read().hidden;
    Some(if hidden {
        (
            &*tidb_dbterror::ERR_DEPENDENT_BY_FUNCTIONAL_INDEX,
            format!(
                "Column '{written}' has an expression index dependency and cannot be dropped or \
                 renamed"
            ),
        )
    } else {
        (
            &*tidb_dbterror::ERR_DEPENDENT_BY_GENERATED_COLUMN,
            format!("Column '{written}' has a generated column dependency."),
        )
    })
}

/// Go `isGeneratedRelatedColumn`: a change that may rewrite the data may not
/// touch a generated column or one a generated column reads.
fn is_generated_related_column(
    stored: &TableInfo,
    new: &tidb_model::ColumnInfo,
    old: &tidb_model::ColumnInfo,
) -> Result<(), DdlPlanError> {
    let unsupported = |reason: String| {
        coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_MODIFY_COLUMN,
            format!("Unsupported modify column: {reason}"),
        )
    };
    if new.is_generated() {
        return Err(unsupported("new column is generated".to_owned()));
    }
    if old.is_generated() {
        return Err(unsupported("old column is generated".to_owned()));
    }
    // Go `hasDependentByGeneratedColumn`, whose `dep` is `colName.L`.
    let name = old.name.lowercase();
    if stored
        .columns
        .iter_deref()
        .any(|candidate| candidate.read().dependences.contains(name))
    {
        return Err(unsupported(format!(
            "oldCol is a dependent column '{name}' for generated column"
        )));
    }
    Ok(())
}

/// Go `checkModifyGeneratedColumn` (`pkg/ddl/generated_column.go`): the five
/// rules a MODIFY / CHANGE of (or to) a generated column must pass.
fn check_modify_generated_column(
    stored: &TableInfo,
    schema: &str,
    position: usize,
    old: &tidb_model::ColumnInfo,
    new: &tidb_model::ColumnInfo,
    new_def: &tidb_ast::ColumnDef,
    requested_position: &tidb_ast::ColumnPosition,
    context: &dyn DdlSessionContext,
) -> Result<(), DdlPlanError> {
    let unsupported_on_generated = |what: &str| {
        coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
            format!("'{what}' is not supported for generated columns."),
        )
    };
    let bad_field = |column: &str| {
        coded_refusal(
            &tidb_dbterror::ERR_BAD_FIELD,
            format!("Unknown column '{column}' in 'generated column function'"),
        )
    };
    // Rule 1: the STORED status stays.
    if old.is_virtual_generated() != new.is_virtual_generated() {
        return Err(unsupported_on_generated("Changing the STORED status"));
    }

    // Rule 2: every generated column reads only columns that exist and
    // generated columns before it, with this column at its new place.
    let columns = stored
        .columns
        .iter_deref()
        .map(|column| column.read().clone_like_go())
        .collect::<Vec<_>>();
    let mut generation: BTreeMap<String, (usize, bool, Vec<String>)> = BTreeMap::new();
    for (offset, column) in columns.iter().enumerate() {
        if offset == position {
            // Go `findPositionRelativeColumn` over the table's columns.
            let at = match requested_position {
                tidb_ast::ColumnPosition::Default => offset,
                tidb_ast::ColumnPosition::First => 0,
                tidb_ast::ColumnPosition::After(anchor) => {
                    let anchor = anchor.last().map(|name| name.go_to_lower()).unwrap_or_default();
                    let Some(relative) = columns
                        .iter()
                        .find(|candidate| candidate.name.lowercase() == anchor)
                    else {
                        return Err(bad_field(&anchor));
                    };
                    usize::try_from(relative.offset).unwrap_or(0) + 1
                }
            };
            generation.insert(
                new.name.lowercase().to_owned(),
                (
                    at,
                    new.is_generated(),
                    new.dependences
                        .snapshot()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                ),
            );
        } else {
            generation.insert(
                column.name.lowercase().to_owned(),
                (
                    offset,
                    column.is_generated(),
                    column
                        .dependences
                        .snapshot()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                ),
            );
        }
    }
    // Go `verifyColumnGeneration`, for every column, changed or not.
    for (offset, column) in columns.iter().enumerate() {
        let name = if offset == position {
            new.name.lowercase()
        } else {
            column.name.lowercase()
        };
        let (at, generated, dependences) = &generation[name];
        if !generated {
            continue;
        }
        for dependency in dependences {
            let Some((dependency_at, dependency_generated, _)) = generation.get(dependency) else {
                return Err(bad_field(dependency));
            };
            if *dependency_generated && at <= dependency_at {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR,
                    "Generated column can refer only to generated columns defined prior to it."
                        .to_owned(),
                ));
            }
        }
    }

    if new.is_generated() {
        fn admission(error: impl Into<tidb_terror::MysqlError>) -> DdlPlanError {
            DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error.into()))
        }
        // Rule 3: Go `checkIllegalFn4Generated(newCol.Name.L, typeColumn, ...)`.
        if let Some(tidb_ast::ColumnOption::Generated { expression, .. }) = new_def
            .options
            .iter()
            .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        {
            tidb_ddl_build::expression_index::check_illegal_fn_4_generated(
                new.name.lowercase(),
                tidb_ddl_build::expression_index::GenType::Column,
                expression,
            )
            .map_err(admission)?;
        }
        // Rule 4: Go `findDependedColumnNames` with the qualifier check, and
        // `checkAutoIncrementRef` unless the session allows it.
        let (_, dependences) = tidb_ddl_build::generated_column::find_depended_column_names(
            schema,
            stored.name.lowercase(),
            new_def,
        )
        .map_err(admission)?;
        if !context.auto_increment_in_generated() {
            if let Some(auto_increment) = columns
                .iter()
                .find(|column| column.field_type.has_flag(FieldTypeFlags::AUTO_INCREMENT))
            {
                if dependences
                    .iter()
                    .any(|dependency| dependency == auto_increment.name.lowercase())
                {
                    return Err(coded_refusal(
                        &tidb_dbterror::ERR_GENERATED_COLUMN_REF_AUTO_INC,
                        format!(
                            "Generated column '{}' cannot refer to auto-increment column.",
                            new_def.name.go_to_lower()
                        ),
                    ));
                }
            }
        }
        // Rule 5: Go `checkIndexOrStored`.
        let indexed = stored.indices.iter_deref().any(|index| {
            index.read().columns.iter_deref().any(|part| {
                let part = part.read();
                part.name.lowercase() == old.name.lowercase()
                    || part.name.lowercase() == new.name.lowercase()
            })
        });
        let covered_by_index = || {
            coded_refusal(
                &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
                "Unsupported modification for generated columns covered by an index".to_owned(),
            )
        };
        if old.generated_expr_string == new.generated_expr_string {
            if !old.field_type.equal(&new.field_type) && indexed {
                return Err(covered_by_index());
            }
        } else if new.generated_stored {
            return Err(unsupported_on_generated("modifying a stored column"));
        } else if indexed {
            return Err(covered_by_index());
        }
        // Go `checkGeneratedColumnExprs` (2cceb0728ea), after rule 5.
        if let Some(tidb_ast::ColumnOption::Generated { expression, .. }) = new_def
            .options
            .iter()
            .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        {
            tidb_ddl_build::generated_column::check_generated_column_exprs(
                stored,
                &[expression],
                &context.session_zone(),
                context.like_default_escape(),
            )
            .map_err(|error| DdlPlanError::Admission(tidb_ddl_build::table_info_build::generated_column_admission_error(error)))?;
        }
    }
    Ok(())
}

/// Go `checkAndCreateNewColumn` and `CheckAfterPositionExists`. `None` when
/// the column exists and `if_not_exists` notes so.
#[allow(clippy::too_many_arguments)]
fn check_and_create_new_column(
    info: &TableInfo,
    ident: &tidb_model::Ident,
    column: &tidb_ast::ColumnDef,
    built_type: Option<&tidb_datatype::FieldType>,
    position: &tidb_ast::ColumnPosition,
    if_not_exists: bool,
    context: &dyn DdlSessionContext,
) -> Result<Option<tidb_model::ColumnInfo>, DdlPlanError> {
    let schema = ident.schema.original();
    check_unsupported_column_constraint(column, schema, ident.name.original())?;
    // Go `table.FindCol`: `strings.EqualFold(col.Name.O, name)`, so `s`
    // finds an existing `ſ` here although CREATE TABLE keys by `.L`.
    if info.columns.iter_deref().any(|candidate| {
        tidb_hack::GoCaseCompare::go_equal_fold(candidate.read().name.original(), &column.name)
    }) {
        let error = tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
            .gen_with_stack_by_args(&[column.name.clone().into()]);
        if if_not_exists {
            context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(None);
        }
        return Err(error.into());
    }
    tidb_ddl_build::check_too_long_identifier(&column.name)
        .map_err(DdlPlanError::from_mysql_error)?;
    // An admission refusal already carries Go's own error number (8200 for
    // `ErrUnsupportedDDLOperation`); wrapping it as an encode failure both
    // flattened that to the generic 1105 and prefixed the client's message
    // with "catalog encode failed", which names an internal step the
    // statement never reached.
    let appended = info.columns.len();
    let destination = locate_offset_to_move(appended, position, info)?;
    // Go `checkDependedColExist`: a generated column reads only visible
    // columns.
    let generated_namespace = info
        .columns
        .iter_deref()
        .map(|column| column.read().clone_like_go())
        .filter(|column| !column.hidden)
        .collect::<Vec<_>>();
    let added = tidb_ddl_build::table_info_build::build_added_column(
        schema,
        info.name.original(),
        column,
        built_type,
        &info.charset,
        &info.collate,
        &context.metabuild_context(),
        context.enable_check_constraint(),
        &generated_namespace,
    )
    .map_err(DdlPlanError::Admission)?;
    // Go `verifyColumnGenerationSingle`: a generated column it reads must
    // come before the new column's position.
    if added.is_generated()
        && info.columns.iter_deref().any(|existing| {
            let existing = existing.read();
            existing.is_generated()
                && usize::try_from(existing.offset).is_ok_and(|offset| offset >= destination)
                && added.dependences.contains(existing.name.lowercase())
        })
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR,
            "Generated column can refer only to generated columns defined prior to it.",
        ));
    }
    add_column::check_unsupported_charset_for_tiflash(info, &added)?;
    Ok(Some(added))
}

/// Go `LocateOffsetToMove` (`ddl/column.go:516`): where a column at
/// `current_offset` must end up for this position clause.
///
/// `AFTER` names a column that must EXIST and be public; Go answers
/// `ErrColumnNotExists` otherwise. The `current_offset <= c.Offset` arm is
/// Go's: a column already left of its anchor lands ON the anchor's offset,
/// because removing it first shifts the anchor down by one.
fn locate_offset_to_move(
    current_offset: usize,
    position: &tidb_ast::ColumnPosition,
    info: &TableInfo,
) -> Result<usize, DdlPlanError> {
    match position {
        tidb_ast::ColumnPosition::Default => Ok(current_offset),
        tidb_ast::ColumnPosition::First => Ok(0),
        tidb_ast::ColumnPosition::After(name) => {
            let wanted = name.last().map(|name| name.go_to_lower()).unwrap_or_default();
            let mut anchor = None;
            for column in info.columns.iter_deref() {
                let column = column.read();
                if column.name.lowercase() == wanted
                    && column.state == tidb_model::SchemaState::PUBLIC
                {
                    anchor = Some(column.offset);
                    break;
                }
            }
            let anchor = anchor.ok_or_else(|| {
                // Go `ast.ColumnName.String`: the lower-cased path.
                let name = name.iter().map(|name| name.go_to_lower()).collect::<Vec<_>>().join(".");
                // Go `infoschema.ErrColumnNotExists` (1054).
                DdlPlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                        .gen_with_stack_by_args(&[
                            name.into(),
                            (info.name.original().to_owned()).into(),
                        ]),
                )
            })?;
            let anchor = usize::try_from(anchor).unwrap_or(0);
            if current_offset <= anchor {
                Ok(anchor)
            } else {
                Ok(anchor + 1)
            }
        }
    }
}

/// A reorganization's failure as the job's error: its own Go identity when
/// it carried one, else [`checked_refusal`]'s code table.
pub(crate) fn reorg_failure(
    code: u16,
    message: &str,
    identity: Option<tidb_terror::TerrorIdentity>,
) -> DdlPlanError {
    match identity {
        Some(identity) => DdlPlanError::from(tidb_terror::TerrorError::synthesize(
            identity.class(),
            identity.code(),
            message.to_owned(),
        )),
        None => checked_refusal(code, message.to_owned()),
    }
}

/// The Go error one of the reorganization's own checks raises under `code`; any
/// other number stays a plain refusal.
fn checked_refusal(code: u16, message: impl Into<String>) -> DdlPlanError {
    use tidb_table::table_errors as table;
    use tidb_kv::kv_errors as kv;
    use tidb_datatype::types_errors as types;
    let proto: Option<&'static TerrorError> = match code {
        1062 => Some(&kv::ERR_KEY_EXISTS),
        1048 => Some(&table::ERR_COLUMN_CANT_NULL),
        1264 => Some(&types::ERR_WARN_DATA_OUT_OF_RANGE),
        1265 => Some(&types::ERR_TRUNCATED),
        1292 => Some(&types::ERR_TRUNCATED_WRONG_VAL),
        1366 => Some(&table::ERR_TRUNCATED_WRONG_VALUE_FOR_FIELD),
        1406 => Some(&types::ERR_DATA_TOO_LONG),
        1690 => Some(&types::ERR_OVERFLOW),
        1365 => Some(&tidb_expr::expression_errors::ERR_DIVISION_BY_ZERO),
        1451 => Some(&tidb_plannererrors::ERR_ROW_IS_REFERENCED2),
        1452 => Some(&tidb_dbterror::ERR_NO_REFERENCED_ROW2),
        3819 => Some(&tidb_dbterror::ERR_CHECK_CONSTRAINT_IS_VIOLATED),
        3903 => Some(&tidb_expr::expression_errors::ERR_INVALID_JSON_FOR_FUNC_INDEX),
        _ => None,
    };
    match proto {
        Some(proto) => coded_refusal(proto, message),
        None => DdlPlanError::from_mysql_error(tidb_terror::MysqlError::sql_error(code, message)),
    }
}

/// Go `checkUnsupportedColumnConstraint`: the column options ADD COLUMN
/// refuses, checked before the column's name.
fn check_unsupported_column_constraint(
    column: &tidb_ast::ColumnDef,
    schema: &str,
    table: &str,
) -> Result<(), DdlPlanError> {
    for option in &column.options {
        let constraint = match option {
            tidb_ast::ColumnOption::AutoIncrement => "AUTO_INCREMENT",
            tidb_ast::ColumnOption::InlineKey(key) => match key.kind {
                tidb_ast::InlineKeyKind::Primary { .. } => "PRIMARY KEY",
                tidb_ast::InlineKeyKind::Unique => "UNIQUE KEY",
            },
            tidb_ast::ColumnOption::AutoRandom(_) => {
                // `ErrInvalidAutoRandom.GenWithStackByArgs(AutoRandomAlterAddColumn)`.
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_INVALID_AUTO_RANDOM,
                    format!(
                        "Invalid auto random: unsupported add column '{}' constraint AUTO_RANDOM when altering '{schema}.{table}'",
                        column.name
                    ),
                ));
            }
            _ => continue,
        };
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMN,
            format!(
                "unsupported add column '{}' constraint {constraint} when altering '{schema}.{table}'",
                column.name
            ),
        ));
    }
    Ok(())
}

fn coded_refusal(proto: &'static TerrorError, message: impl Into<String>) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_terror(
        &proto.gen_with_stack(message.into()),
    ))
}

/// Go `checkIsDroppableColumn` (`pkg/ddl/executor.go`): one DROP COLUMN as
/// its submitter checks it against the table as it stands. `Ok(false)` is
/// IF EXISTS over a column that is not there, which Go skips with a 1091
/// note.
fn check_is_droppable_column(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    info: &TableInfo,
    column: &str,
    if_exists: bool,
    context: &dyn DdlSessionContext,
) -> Result<bool, DdlPlanError> {
    let col_name = column.go_to_lower();
    // Go `table.FindCol(t.VisibleCols(), colName.L)`: a hidden
    // expression-index column cannot be named.
    let Some(col) = info
        .columns
        .iter_deref()
        .map(|candidate| candidate.read().clone_like_go())
        .find(|candidate| !candidate.hidden && candidate.name.lowercase() == col_name)
    else {
        let error = tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.gen_with_stack_by_args(&[column.into()]);
        if if_exists {
            context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(false);
        }
        return Err(error.into());
    };
    is_droppable_column(info, column, info.columns.len())?;
    check_drop_column_with_partition_constraint(info, &col_name)?;
    crate::foreign_key_build::check_drop_column_with_foreign_key_constraint(
        catalog, schema, info, &col_name,
    )
    .map_err(DdlPlanError::Admission)?;
    check_drop_column_with_ttl_config(info, &col_name)?;
    // Go `ErrUnsupportedPKHandle`.
    if col.is_pk_handle_column(info) {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_PK_HANDLE,
            "Unsupported drop integer primary key",
        ));
    }
    // Go `ErrCantDropColWithAutoInc`.
    if col.get_flag() & u64::from(tidb_datatype::FieldTypeFlags::AUTO_INCREMENT) != 0
        && !context.allow_remove_auto_inc()
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_CANT_DROP_COL_WITH_AUTO_INC,
            "Unsupported can't remove column with auto_increment when \
             @@tidb_allow_remove_auto_inc disabled",
        ));
    }
    check_column_referenced_by_partial_condition(info, col.name.original())?;
    Ok(true)
}

/// Go `isDroppableColumn` (`pkg/ddl/column.go`).
///
/// `column_count` is Go's `len(tblInfo.Columns)` at the check, which inside a
/// multi-schema change counts columns other sub-jobs are still adding.
fn is_droppable_column(
    info: &TableInfo,
    column: &str,
    column_count: usize,
) -> Result<(), DdlPlanError> {
    let col_name = column.go_to_lower();
    // Go `hasDependentByGeneratedColumn`, whose `dep` is `colName.L`.
    if let Some(dependent) = info
        .columns
        .iter_deref()
        .find(|candidate| candidate.read().dependences.contains(&col_name))
    {
        return Err(if dependent.read().hidden {
            coded_refusal(
                &tidb_dbterror::ERR_DEPENDENT_BY_FUNCTIONAL_INDEX,
                format!(
                    "Column '{col_name}' has an expression index dependency and cannot be \
                     dropped or renamed"
                ),
            )
        } else {
            coded_refusal(
                &tidb_dbterror::ERR_DEPENDENT_BY_GENERATED_COLUMN,
                format!("Column '{col_name}' has a generated column dependency."),
            )
        });
    }
    if column_count == 1 {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_CANT_REMOVE_ALL_FIELDS,
            format!(
                "can't drop only column {column} in table {}",
                info.name.original()
            ),
        ));
    }
    // Go `isColumnCanDropWithIndex`: `ErrCantDropColWithIndex`.
    for index in info.indices.iter_deref() {
        let index = index.read();
        if !(index.primary || index.columns.len() > 1 || index.is_columnar_index()) {
            continue;
        }
        if index
            .columns
            .iter_deref()
            .any(|indexed| indexed.read().name.lowercase() == col_name)
        {
            let covered = if index.is_columnar_index() {
                "with Columnar Index covered now"
            } else {
                "with composite index covered or Primary Key covered now"
            };
            return Err(coded_refusal(
                &tidb_dbterror::ERR_CANT_DROP_COL_WITH_INDEX,
                format!("can't drop column {col_name} {covered}"),
            ));
        }
    }
    // Go `IsColumnDroppableWithCheckConstraint`: a CHECK that also names
    // another column cannot survive this DROP (3959). A single-column CHECK
    // is allowed; `table.LoadCheckConstraint` removes that now-invalid
    // metadata lazily when the post-DDL table is loaded.
    if let Some(constraint) = info.constraints.iter_deref().find(|constraint| {
        let constraint = constraint.read();
        constraint.constraint_cols.len() > 1
            && tidb_ddl_build::check_constraint::uses_column(&constraint, column)
    }) {
        let constraint = constraint.read();
        let error = tidb_ddl_build::check_constraint::err_cant_drop_col_with_check_constraint(
            constraint.name.original(),
            column,
        );
        return Err(DdlPlanError::from_mysql_error(error));
    }
    check_column_referenced_by_partial_condition(info, column)
}

/// Go `checkDropColumnWithPartitionConstraint` (`pkg/ddl/executor.go`): a
/// column the partitioning reads (`GetPartitionColumnNames`) cannot go.
fn check_drop_column_with_partition_constraint(
    info: &TableInfo,
    col_name: &str,
) -> Result<(), DdlPlanError> {
    if info.partition.is_none() {
        return Ok(());
    }
    let spec = stored_partition_spec(info)?;
    if spec
        .dependencies
        .iter()
        .any(|name| name.go_to_lower() == col_name)
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_DEPENDENT_BY_PARTITION_FUNCTIONAL,
            format!(
                "Column '{col_name}' has a partitioning function dependency and cannot be \
                 dropped or renamed"
            ),
        ));
    }
    Ok(())
}

/// Go `checkDropColumnWithTTLConfig` (`pkg/ddl/ttl.go`).
fn check_drop_column_with_ttl_config(info: &TableInfo, col_name: &str) -> Result<(), DdlPlanError> {
    if let Some(ttl) = &info.ttl_info {
        if ttl.read().column_name.lowercase() == col_name {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_TTL_COLUMN_CANNOT_DROP,
                format!("Cannot drop column '{col_name}': needed in TTL config"),
            ));
        }
    }
    Ok(())
}

/// Go `checkColumnReferencedByPartialCondition` (`pkg/ddl/executor.go`).
fn check_column_referenced_by_partial_condition(
    info: &TableInfo,
    column: &str,
) -> Result<(), DdlPlanError> {
    let col_name = column.go_to_lower();
    for index in info.indices.iter_deref() {
        let index = index.read();
        if index
            .affect_column
            .iter_deref()
            .any(|affected| affected.read().name.lowercase() == col_name)
        {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_MODIFY_COLUMN_REFERENCED_BY_PARTIAL_CONDITION,
                format!(
                    "Cannot drop, change or modify column '{column}': it is referenced in \
                     partial index '{}'",
                    index.name.original()
                ),
            ));
        }
    }
    Ok(())
}

/// Go `config.TableColumnCountLimit`.
fn table_column_count_limit() -> usize {
    tidb_config::config_tree::config::get_global_config().table_column_count_limit as usize
}

/// Go `checkTableInfoValidExtra`, its `ec` warnings the statement's.
fn check_table_info_valid_extra(
    context: &dyn DdlSessionContext,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
    db_name: &str,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    tidb_ddl_build::table_info_build::check_table_info_valid_extra(
        &mut |warning| {
            context.append_sql_warn(tidb_context::SqlWarn::new(WarningLevel::Warning, warning));
        },
        Some(tiflash_stores),
        db_name,
        info,
    )?;
    Ok(())
}

/// Go `checkTableInfoValid` (see [`tidb_ddl_build::table_info_build::check_table_info_valid`]).
fn check_table_info_valid(info: &mut TableInfo) -> Result<(), DdlPlanError> {
    Ok(tidb_ddl_build::table_info_build::check_table_info_valid(info)?)
}

/// The check of Go `updateVersionAndTableInfoWithCheck`: a table that fails it
/// cancels the job, which would otherwise retry the same metadata for ever.
fn check_table_info_or_cancel(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    check_table_info_valid(info).map_err(|error| cancel_ddl_job(active, error))
}

/// Go `checkAddColumnTooManyColumns` (`ddl/column.go`).
fn check_add_column_too_many_columns(col_num: usize) -> Result<(), DdlPlanError> {
    if col_num > table_column_count_limit() {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_TOO_MANY_FIELDS,
            "Too many columns",
        ));
    }
    Ok(())
}

/// Go `checkVisibleColumnCnt` (`pkg/ddl/executor.go`).
fn check_visible_column_cnt(
    info: &TableInfo,
    add_cnt: usize,
    drop_cnt: usize,
) -> Result<(), DdlPlanError> {
    let visible_column_cnt = info
        .columns
        .iter_deref()
        .filter(|column| !column.read().hidden)
        .count();
    if visible_column_cnt + add_cnt > drop_cnt {
        return Ok(());
    }
    if info.columns.len() > visible_column_cnt {
        // There are only invisible columns.
        return Err(coded_refusal(
            &tidb_dbterror::ERR_TABLE_MUST_HAVE_COLUMNS,
            "A table must have at least 1 column",
        ));
    }
    Err(coded_refusal(
        &tidb_dbterror::ERR_CANT_REMOVE_ALL_FIELDS,
        "You can't delete all columns with ALTER TABLE; use DROP TABLE instead",
    ))
}

/// Go `checkOperateDropIndexUseByForeignKey` (`multi_schema_change.go`): an
/// index this ALTER drops cannot be the only one covering a key it adds.
fn check_operate_drop_index_use_by_foreign_key(
    tb_info: &TableInfo,
    drop_indexes: &[CiString],
    add_foreign_keys: &[Vec<CiString>],
) -> Result<(), DdlPlanError> {
    let (dropping_indexes, remain_indexes): (Vec<_>, Vec<_>) =
        tb_info.indices.iter_handles().partition(|index| {
            let index = index.as_ref().expect("nil *IndexInfo in TableInfo.Indices");
            let name = index.read().name.lowercase().to_owned();
            drop_indexes
                .iter()
                .any(|dropped| dropped.lowercase() == name)
        });
    let dropping_indexes = tidb_model::GoSharedPointerSlice::from_handles(dropping_indexes);
    let remain_indexes = tidb_model::GoSharedPointerSlice::from_handles(remain_indexes);
    for cols in add_foreign_keys {
        if let Some(dropping_idx) = tidb_model::index::find_index_by_columns_for_foreign_key(
            tb_info,
            &dropping_indexes,
            cols,
        ) {
            if tidb_model::index::find_index_by_columns_for_foreign_key(
                tb_info,
                &remain_indexes,
                cols,
            )
            .is_none()
            {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_DROP_INDEX_NEEDED_IN_FOREIGN_KEY,
                    format!(
                        "Cannot drop index '{}': needed in a foreign key constraint",
                        dropping_idx.read().name
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Go `infoschema.ErrForeignKeyNotExists` (1091).
fn foreign_key_not_exists(name: &str) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY,
        format!("Can't DROP '{name}'; check that column/key exists"),
    )
}

/// A statement's `[schema.]name` as `(schema, name)`, the schema defaulting
/// to `default_schema` (Go `preprocess`'s `handleTableName`).
pub fn split_name(
    path: &[tidb_ast::Name],
    default_schema: &str,
    what: &str,
) -> Result<(String, String), DdlAdmissionError> {
    match path {
        // Go `preprocess.go handleTableName`, the ONE pass every statement's
        // table names go through:
        //
        //     if tn.Schema.L == "" {
        //         currentDB := p.sctx.GetSessionVars().CurrentDB
        //         if currentDB == "" { p.err = ErrNoDB; return }
        //         tn.Schema = ast.NewCIStr(currentDB)
        //     }
        //
        // The refusal comes BEFORE the `inCreateOrDropTable` handling there,
        // so `CREATE` is not exempt. Filling an EMPTY schema in instead left
        // this tier looking a table up in the database called `""`, which
        // answered `1049 Unknown database ''` where TiDB answers 1046 -- and
        // on a node that defaulted its sessions into `test`, the same
        // statement had silently created the table in the wrong schema.
        [object] if default_schema.is_empty() => Err(DdlAdmissionError::from_terror(
            &tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
        )),
        [object] => Ok((default_schema.to_owned(), object.to_string())),
        [schema, object] => Ok((schema.to_string(), object.to_string())),
        _ => Err(DdlAdmissionError::plain(format!(
            "{what} name `{}` is not a `[schema.]name` path",
            path.join(".")
        ))),
    }
}

/// One worker transaction decoded from a persisted active DDL job.
#[derive(Clone, Debug)]
pub struct PersistedDdlJobStep {
    /// The job as the step left it, which Go's `afterWaitSchemaSynced`
    /// call receives once the step's schema version is synchronized.
    pub job: Box<tidb_model::Job>,
    /// SessionExtendedInfoSchema and active-job mutations committed atomically by the worker.
    pub write: DdlWrite,
    /// Whether this transaction removes the job from the active table.
    pub terminal: bool,
    /// Action error for the worker's post-commit retry policy. SQL results
    /// come from durable history, not this step's return value.
    pub run_error: Option<DdlPlanError>,
    /// Error count saved in this checkpoint, including the current action.
    pub error_count: i64,
}

// Action handlers only plan metadata and update the in-memory job. The worker
// owns durable queue updates and cancellation. A handled rollback error may
// accompany metadata that Go deliberately keeps rather than resetting.
struct PersistedDdlActionStep {
    write: DdlWrite,
    update_raw_args: bool,
    run_error: Option<DdlPlanError>,
    /// A reorganization the owner must run before the job moves on; the
    /// step then commits nothing.
    reorg: Option<add_index::AddIndexReorg>,
}

/// The note Go's placement handlers append under `tidb_placement_mode =
/// 'IGNORE'` (`checkIgnorePlacementDDL`, `handleXxxPlacement`).
pub(crate) const PLACEMENT_IGNORED: &str = "Placement is ignored when TIDB_PLACEMENT_MODE is 'IGNORE'";

pub(crate) fn placement_ignored_note() -> tidb_context::SqlWarn {
    tidb_context::SqlWarn::with_code(
        WarningLevel::Note,
        tidb_errno::errcode::ErrUnknown,
        PLACEMENT_IGNORED,
    )
}

/// The job fields Go's executor sets on every statement's job literal
/// (`Version`, `Type`, `BinlogInfo`, `CDCWriteSource`, `SQLMode`) and those
/// `DoDDLJobWrapper` adds: `TraceInfo` and `setDDLJobQuery`'s query.
pub(crate) fn session_job(context: &dyn DdlSessionContext, action: ActionType) -> Job {
    let mut job = Job::default();
    job.version = get_job_ver_in_use();
    job.type_ = action;
    job.binlog_info = Some(GoShared::new(HistoryInfo::default()));
    job.query = tidb_ddl_build::partition_interval::rewritten_query(
        context.ddl_query(),
        context.ddl_query_rewrite().as_ref(),
    )
    .into();
    job.sql_mode = context.ddl_sql_mode();
    job.cdc_write_source = context.ddl_cdc_write_source();
    job.trace_info = Some(GoShared::new(TraceInfo {
        session_alias: context.ddl_session_alias().into(),
        trace_id: context.ddl_trace_id().into(),
        connection_id: context.ddl_connection_id(),
    }));
    job.session_vars = Some(GoShared::default());
    job
}

/// The whole database `schema`, and the placement policy it refers to, as a
/// job's `InvolvingSchemaInfo`.
fn involving_schema(
    schema: &str,
    policy: Option<&GoShared<tidb_model::PolicyRefInfo>>,
) -> GoSharedSlice<tidb_model::InvolvingSchemaInfo> {
    let mut involving = vec![tidb_model::InvolvingSchemaInfo {
        database: schema.into(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }];
    involving.extend(policy.map(|policy| tidb_model::InvolvingSchemaInfo {
        policy: policy.read().name.lowercase().into(),
        mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
        ..tidb_model::InvolvingSchemaInfo::default()
    }));
    GoSharedSlice::from_vec(involving)
}

/// Go's `len(t.Cols())`.
fn public_column_count(table: &TableInfo) -> usize {
    table
        .columns
        .iter_deref()
        .filter(|column| column.read().state == SchemaState::PUBLIC)
        .count()
}

/// Go's `if tblInfo.TableCacheStatusType != model.TableCacheStatusDisable`.
fn check_not_cached(table: &TableInfo, operation: &str) -> Result<(), TerrorError> {
    if table.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(tidb_dbterror::ERR_OPT_ON_CACHE_TABLE.gen_with_stack_by_args(&[operation.into()]));
    }
    Ok(())
}

/// Go's `job.AddSystemVars(vardef.TiDBScatterRegion,
/// getScatterScopeFromSessionctx(ctx))`.
pub(crate) fn add_scatter_region(job: &mut Job, context: &dyn DdlSessionContext) {
    job.add_system_var(
        tidb_vardef::tidb_vars::TIDB_SCATTER_REGION,
        context.ddl_reorg_vars().scatter_region.clone(),
    );
}

/// The `job.AddSystemVars` of a job whose owner may analyze the table: the
/// session's `tidb_enable_ddl_analyze`, `tidb_analyze_version` and
/// `tidb_distsql_scan_concurrency`.
fn add_ddl_analyze_vars(job: &mut Job, context: &dyn DdlSessionContext) {
    let vars = context.ddl_reorg_vars();
    job.add_system_var(tidb_vardef::tidb_vars::TIDB_ENABLE_DDL_ANALYZE, vars.enable_ddl_analyze.clone());
    job.add_system_var(tidb_vardef::tidb_vars::TIDB_ANALYZE_VERSION, vars.analyze_version.clone());
    job.add_system_var(
        tidb_vardef::tidb_vars::TIDB_DIST_SQL_SCAN_CONCURRENCY,
        vars.dist_sql_scan_concurrency.to_string(),
    );
}

/// [`session_job`] for a statement on one stored table.
pub(crate) fn table_job(
    context: &dyn DdlSessionContext,
    action: ActionType,
    schema_id: i64,
    schema: &str,
    table: &TableInfo,
) -> Job {
    let mut job = session_job(context, action);
    job.schema_id = schema_id;
    job.table_id = table.id;
    job.schema_name = schema.go_to_lower().into();
    job.table_name = table.name.lowercase().to_owned().into();
    job
}

/// Schema acknowledgements belong to one owner run, like Go jobContext. A new
/// owner starts without acknowledgements and recovers durable schema state.
#[derive(Clone, Debug)]
pub struct DdlJobSchemaState {
    /// Go `deliveryJob`'s `jobW`, refreshed by the scheduler between steps.
    pub delivered_job: tidb_model::JobW,
    /// Go IsMDLEnabled, including the next-generation kernel override.
    pub mdl_enabled: bool,
    /// Last version acknowledged by this owner run.
    pub synced_version: Option<i64>,
    /// Version committed by this run that still needs acknowledgement.
    pub pending_version: Option<i64>,
    /// The reorganizations and checks this owner run finished since the
    /// job's last committed step, oldest first (Go `reorgCtx.doneCh`, and the
    /// checks Go runs inside the step: a multi-schema step that publishes
    /// every sub-job needs each one's); a new owner reruns them.
    pub reorg: Vec<add_index::ReorgOutcome>,
    /// What a step reaches through Go's `*worker` (its session pool and
    /// store snapshots), which RECOVER needs. Bootstrap and tests supply
    /// the same session pool as ordinary delivery.
    pub worker: DdlStepWorker,
    /// The statement kv context of the step's transaction, which Go's
    /// `prepareTxn` tags with the job's SQL (`kv.ResourceGroupTagger`).
    /// `None` for a run without a transaction of its own.
    pub step_kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// Go `jobContext.infoCache`: the schema a step reads beside its job's
    /// own schemas, which it reads from meta (`jobCtx.metaMut`). `None` reads
    /// the whole schema from the snapshot.
    pub info_cache: Option<std::sync::Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>>,
    /// Go `stepOutcome.panicked` of the step that ran last: the job waits
    /// before its next step, whether or not this one could be saved.
    pub(crate) step_panicked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// When the step began, for Go's `DDLWorkerHistogram`.
    pub(crate) step_started: std::time::Instant,
}

impl DdlJobSchemaState {
    /// Go `jobScheduler.deliveryJob`: start an owner run with its job and worker.
    pub fn new(mdl_enabled: bool, delivered_job: tidb_model::JobW, worker: DdlStepWorker) -> Self {
        Self {
            delivered_job,
            mdl_enabled,
            synced_version: None,
            pending_version: None,
            reorg: Vec::new(),
            worker,
            step_kv_context: None,
            info_cache: None,
            step_panicked: Default::default(),
            step_started: std::time::Instant::now(),
        }
    }
}

/// A persisted job cannot advance while its previous schema publication is
/// unacknowledged. Go's scheduler recovers this barrier before calling a worker.
#[derive(Clone, Debug)]
pub enum PersistedDdlJobPlan {
    /// Release the worker without finishing the job or rewriting its row.
    Paused,
    /// Resume schema synchronization before another action or history write.
    SchemaSync {
        /// Committed version, or the latest nonempty diff on non-MDL recovery.
        version: i64,
        /// MDL-only durable table scope to clean after acknowledgement.
        mdl_info: Option<MdlInfoUpdate>,
        /// Non-MDL recovery republishes the latest version before waiting.
        publish_version: bool,
        /// The job as its last step left it, which Go's
        /// `afterWaitSchemaSynced` call receives.
        job: Box<tidb_model::Job>,
    },
    /// One action or history transaction, planned from the current active row.
    Step(PersistedDdlJobStep),
    /// A reorganization the owner runs in its own transactions before it
    /// plans the job again (Go `runReorgJob`).
    Reorg(add_index::AddIndexReorg),
}

mod action_spec;
pub mod add_column;
pub mod add_index;
pub(crate) mod analyze;
pub mod alter_table;
mod column;
mod constraint;
pub mod create_table;
pub mod drop_column;
pub mod drop_index;
pub mod drop_object;
mod engine_attribute;
pub mod exchange_partition;
pub mod foreign_key;
mod index;
mod job_worker;
pub mod modify_column;
pub mod multi_schema;
pub mod partition;
pub mod flashback_cluster;
pub mod masking_policy;
pub mod materialized_view;
pub mod placement_policy;
pub mod rename_table;
pub(crate) mod step_savepoint;
pub mod repair_table;
pub mod reorganize_partition;
pub mod resource_group;
pub mod schema;
mod schema_version;
pub mod sequence;
mod table;
pub mod table_lock;
pub mod table_mode;
pub mod truncate;
mod ttl;
mod rollingback;
pub use job_worker::transit_one_job_step;
use schema_version::{set_schema_diff_for_multi_infos, set_schema_version, update_schema_version};
pub(crate) mod recover_table;
pub use recover_table::{
    get_drop_or_truncate_table_info_from_jobs_by_store, get_gc_safe_point, get_recover_snapshot_ts, DdlStepWorker,
    SnapshotMetaAt,
};

/// Go `transitOneJobStepAndWaitSync`: recover the schema barrier before
/// entering `worker.transitOneJobStep` and opening its transaction.
pub fn schema_sync_before_step<S: MetaSnapshot>(
    snapshot: &mut S,
    schema_state: &DdlJobSchemaState,
    job: &tidb_model::Job,
) -> Result<Option<PersistedDdlJobPlan>, DdlPlanError> {
    // Go's barrier reads no schema at the step's snapshot.
    let active = tidb_ddl_systable::ddl_job_table::ActiveDdlJob::from_job(job.clone());
    recover_schema_before_step(snapshot, &active, schema_state, true).map(|(_, sync)| sync)
}

fn recover_schema_before_step<S: MetaSnapshot>(
    snapshot: &mut S,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    schema_state: &DdlJobSchemaState,
    check_barrier: bool,
) -> Result<(Option<MdlInfoUpdate>, Option<PersistedDdlJobPlan>), DdlPlanError> {
    let ddl_job_id = active.job.id;
    let mdl_info = if schema_state.mdl_enabled {
        let info = MdlInfoUpdate {
            omit_owner_id: tidb_metadef::is_system_related_db(&active.job.schema_name.to_string().go_to_lower()),
        };
        if !check_barrier { return Ok((Some(info), None)); }
        // Go `sysTblMgr.GetMDLVer` on the scheduler's session pool.
        let pool = schema_state.worker.sess_pool.sess_pool().ok_or_else(||
            DdlPlanError::Encode("the DDL session pool has no sessions".to_owned()))?;
        let mdl_ver = tidb_ddl_systable::Manager::get_mdl_ver(
            &tidb_ddl_systable::SystemTableManager::new(pool), ddl_job_id,
        );
        match mdl_ver {
            Ok(version) if Some(version) != schema_state.synced_version => {
                return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                    version,
                    mdl_info: Some(info),
                    publish_version: false,
                    job: Box::new(active.job.clone()),
                })));
            }
            Ok(_) => {}
            Err(tidb_ddl_systable::SystemTableManagerError::NotFound) => {}
            Err(error) => {
                tidb_ddl_logutil::ddl_logger()
                    .with_fields(&[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))])
                    .warn("check MDL info failed", &[tidb_logutil::zap_error(&error)]);
                return Err(DdlPlanError::Encode(error.to_string()));
            }
        }
        Some(info)
    } else {
        if !check_barrier { return Ok((None, None)); }
        // Go waitVersionSyncedWithoutMDL recovers from a fresh snapshot, not
        // from an MDL row or merely the job's possibly older LastSchemaVersion.
        let can_sync = matches!(
            active.job.state,
            JobState::RUNNING | JobState::ROLLINGBACK | JobState::DONE | JobState::ROLLBACK_DONE
        );
        if can_sync {
            if let Some(version) = schema_state.pending_version {
                return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                    version,
                    mdl_info: None,
                    publish_version: false,
                    job: Box::new(active.job.clone()),
                })));
            }
            if schema_state.synced_version.is_none() && active.job.last_schema_version > 0 {
                // Go `waitVersionSyncedWithoutMDL`: the fresh snapshot's
                // `GetSchemaVersionWithNonEmptyDiff`.
                let version =
                    tidb_infoschema_issyncer::catalog_reload::get_schema_version_with_non_empty_diff(snapshot)?;
                if version > 0 {
                    return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                        version,
                        mdl_info: None,
                        publish_version: true,
                        job: Box::new(active.job.clone()),
                    })));
                }
            }
        }
        None
    };
    Ok((mdl_info, None))
}

/// Go `jobCtx.logger`: `DDLLogger().With(zap.Int64("jobID", jobID))`.
pub(crate) fn job_logger(job_id: i64) -> tidb_log::Logger {
    tidb_ddl_logutil::ddl_logger()
        .with_fields(&[tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id))])
}

pub(crate) use tidb_ddl_jobsubmit::wrap_key_2_string;

/// Go's `afterUpdateJobToTable` call-failpoint: the job and the error of its
/// row update, which the test may replace (Go `job, &err`).
pub type AfterUpdateJobToTable = dyn Fn(&Job, &mut Option<DdlPlanError>) + Send + Sync;

/// Go `failpoint.InjectCall("modifyColumnTypeWithData", job, args)`'s
/// function.
pub type ModifyColumnTypeWithData = dyn Fn(&Job, &tidb_model::ModifyColumnArgs) + Send + Sync;

/// Go `failpoint.InjectCall("afterGetSchemaAndTableByIdent", ctx)`'s
/// function: the statement's session.
pub type AfterGetSchemaAndTableByIdent = dyn Fn(&dyn DdlSessionContext) + Send + Sync;

/// Go `failpoint.InjectCall("analyzeTableDone", job)`'s function.
pub type AnalyzeTableDone = dyn Fn(&Job) + Send + Sync;

// Action handlers select cancellation; the shared worker records this fresh
// error, discards action writes, and finalizes the job in the same transaction.
/// Go `resourcegroup.NewGroupFromOptions(groupInfo.Name.L, settings)`: the
/// group as the resource manager takes it, refusing invalid settings.
fn resource_group_proto(
    group: &tidb_model::ResourceGroupInfo,
) -> Result<tidb_proto::resource_manager::ResourceGroup, DdlPlanError> {
    tidb_ddl_resourcegroup::new_group_from_options(
        group.name.lowercase(),
        group.settings.as_deref(),
    )
    .map_err(|error| {
        DdlPlanError::Admission(DdlAdmissionError::plain(
            error.to_string(),
        ))
    })
}

/// Go `checkResourceGroupExist`: the stored group of the job's ID.
fn stored_resource_group(
    catalog: &SessionExtendedInfoSchema,
    group_id: i64,
) -> Result<&tidb_model::ResourceGroupInfo, DdlPlanError> {
    catalog
        .resource_groups()
        .find(|group| group.id == group_id)
        .ok_or_else(|| {
            coded_refusal(
                &tidb_infoschema::infoschema_errors::ERR_RESOURCE_GROUP_NOT_EXISTS,
                format!("Unknown resource group '(Group ID {group_id})'"),
            )
        })
}

/// Go's wrapping of a `createTable` affinity failure.
const CREATE_TABLE_AFFINITY_ERROR: &str = "failed to create table affinity groups in PD";

/// A PD-side step of a job that failed -- an affinity group definition it
/// cannot build, or a label-rule read -- as Go's `errors.Errorf` /
/// `errors.Wrapf`, wrapped by its caller when it wraps one. The info
/// syncer's `ErrHTTPServiceError` stays that coded error: Go reports a
/// wrapped error by its cause.
fn pd_step_error(context: Option<&str>, error: String) -> DdlPlanError {
    if let Some(coded) = tidb_domain_infosync::pd_http::http_service_error(&error) {
        return DdlPlanError::Source(coded);
    }
    DdlPlanError::Admission(DdlAdmissionError::plain(match context {
            Some(context) => format!("{context}: {error}"),
            None => error,
        },
    ))
}

/// Go `infosync.ConfigureTiFlashPDForTable` in a job step; a PD refusal is
/// the step's error.
pub(crate) fn configure_tiflash_pd_for_table(id: i64, count: u64, labels: &[String]) -> Result<(), DdlPlanError> {
    tidb_domain_infosync::tiflash_manager::configure_tiflash_pd_for_table(id, count, labels)
        .map_err(|error| pd_step_error(None, error))
}

/// Go `infosync.ConfigureTiFlashPDForPartitions` in a job step.
pub(crate) fn configure_tiflash_pd_for_partitions(
    accel: bool,
    definitions: &[tidb_model::PartitionDefinition],
    count: u64,
    labels: &[String],
    table_id: i64,
) -> Result<(), DdlPlanError> {
    let ids: Vec<i64> = definitions.iter().map(|definition| definition.id).collect();
    tidb_domain_infosync::tiflash_manager::configure_tiflash_pd_for_partitions(accel, &ids, count, labels, table_id)
        .map_err(|error| pd_step_error(None, error))
}

/// A table's TiFlash replica count and location labels.
pub(crate) fn tiflash_replica_spec(info: &TableInfo) -> Option<(u64, Vec<String>)> {
    info.tiflash_replica.as_ref().map(|replica| {
        let replica = replica.read();
        (replica.count, replica.location_labels.iter().cloned().collect())
    })
}

/// Go `checkAndMarkNonRevertible`.
fn check_and_mark_non_revertible(job: &mut Job) {
    if job.is_revertible_sub_job() {
        job.mark_non_revertible();
    }
}

/// Go `MultiSchemaInfo.SkipVersion`: a sub-job stepped after the one that
/// published this step's schema version.
fn skips_version(job: &Job) -> bool {
    job.multi_schema_info
        .as_ref()
        .is_some_and(|info| info.read().skip_version)
}

fn cancel_ddl_job(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    error: impl Into<DdlPlanError>,
) -> DdlPlanError {
    active.job.state = JobState::CANCELLED;
    error.into()
}

/// A step's write that changes `mutations` and nothing a schema version
/// publishes.
#[must_use]
pub fn job_only_write(ddl_job_id: i64, mutations: Vec<BufferMutation>) -> DdlWrite {
    DdlWrite {
        ddl_job_id,
        mutations,
        schema_version: 0,
        diff: SchemaDiff::default(),
        created_id: None,
        mdl_info_update: None,
        label_rules: Vec::new(),
        warnings: Vec::new(),
        placement_bundles: Vec::new(),
        resource_group_update: None,
    }
}

/// The write of a step that published `diff` under `schema_version` (the
/// answer of `update_schema_version`).
fn versioned_write(ddl_job_id: i64, mutations: Vec<BufferMutation>, schema_version: i64, diff: SchemaDiff) -> DdlWrite {
    DdlWrite {
        schema_version,
        diff,
        ..job_only_write(ddl_job_id, mutations)
    }
}

/// Go `updateSchemaVersion` as a step's whole write: `diff` under a new
/// version, beside `mutations`.
fn schema_version_write(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    diff: SchemaDiff,
    mutations: Vec<BufferMutation>,
) -> Result<DdlWrite, DdlPlanError> {
    let (schema_version, diff) = update_schema_version(&txn.meta(), active, diff)?;
    Ok(versioned_write(active.job.id, mutations, schema_version, diff))
}

fn job_control_step(job: &Job) -> PersistedDdlActionStep {
    PersistedDdlActionStep {
        write: job_only_write(job.id, Vec::new()),
        update_raw_args: false,
        run_error: None,
        reorg: None,
    }
}

fn cancelled_ddl_job(active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob) -> DdlPlanError {
    cancel_ddl_job(
        active,
        DdlPlanError::from(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB
                .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ),
    )
}

// Go GetTableInfoAndCancelFaultJob/checkTableExistAndCancelNonExistJob over
// `jobCtx.metaMut`. Keep the same object checks on forward CHECK and
// cancellation paths.
fn checked_job_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    require_public: bool,
) -> Result<GoShared<TableInfo>, DdlPlanError> {
    let meta = txn.meta();
    let table = match meta.table(active.job.schema_id, active.job.table_id) {
        Ok(table) => table,
        Err(tidb_meta::MetaError::DatabaseNotExists) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrBadDB)
                        .generate(format!(
                            "Unknown database '(Schema ID {})'",
                            active.job.schema_id
                        )),
                ),
            ));
        }
        Err(error) => return Err(job_meta_error(&meta, error)),
    };
    let table = table.map(GoShared::new).ok_or_else(|| {
        cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrNoSuchTable)
                    .generate(format!(
                        "Table '(Schema ID {}).(Table ID {})' doesn't exist",
                        active.job.schema_id, active.job.table_id
                    )),
            ),
        )
    })?;
    let shared = table;
    let table = shared.read();
    // Check if table name is renamed.
    if !active.job.table_name.is_empty()
        && table.name.lowercase() != active.job.table_name.to_string()
        && active.job.type_ != ActionType::ACTION_REPAIR_TABLE
    {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrNoSuchTable)
                    .generate(format!(
                        "Table '{}.{}' doesn't exist",
                        active.job.schema_name, active.job.table_name
                    )),
            ),
        ));
    }
    if require_public && table.state != SchemaState::PUBLIC {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_STATE.generate(format!(
                "table {} is not in public, but {}",
                table.name, table.state
            ))),
        ));
    }
    drop(table);
    Ok(shared)
}

/// One catalog change's complete write set.
#[derive(Clone, Debug)]
pub struct DdlWrite {
    /// Go `model.Job.ID`, allocated after IDs owned by the job.
    pub ddl_job_id: i64,
    /// Every meta-key mutation, in a deterministic order.
    pub mutations: Vec<BufferMutation>,
    /// The schema version this change produces.
    pub schema_version: i64,
    /// The diff stored under `Diff:<schema_version>`.
    pub diff: SchemaDiff,
    /// The object the change created, if it created one.
    pub created_id: Option<i64>,
    /// The `mysql.tidb_mdl_info` row that must be replaced atomically with
    /// this schema phase before the owner waits for acknowledgements.
    pub mdl_info_update: Option<MdlInfoUpdate>,
    /// The region-label rule writes the job step makes (Go
    /// `infosync.PutLabelRule` / `UpdateLabelRules`), in order, delivered
    /// to the node's label manager before the commit and failing the change.
    pub label_rules: Vec<LabelRuleStep>,
    /// The warnings the change raises, if any.
    ///
    /// Go carries these as `job.Warning` (and, for the same adjustments made
    /// at admission time, `StmtCtx.AppendWarning`); the client reads them
    /// back with `SHOW WARNINGS`. A change that silently did something other
    /// than what was written would otherwise look like it did exactly what
    /// was written.
    pub warnings: Vec<tidb_context::SqlWarn>,
    /// The placement rule bundles PD has to be told about before this change
    /// becomes visible.
    ///
    /// Go sends these inside the DDL job, BEFORE the schema version is
    /// published, and fails the job when PD refuses
    /// (`PutRuleBundlesWithDefaultRetry`). The transactional analogue is to
    /// deliver before the commit and abort the statement on failure: a
    /// catalog that claims placement PD never accepted is a table whose rows
    /// live somewhere other than where it says they do.
    pub placement_bundles: Vec<tidb_placement::Bundle>,
    /// The resource-manager write a resource-group job makes before its
    /// version is published (Go `infosync.AddResourceGroup` and its
    /// siblings), failing the change when it fails.
    pub resource_group_update: Option<ResourceGroupUpdate>,
}

/// Go's `infosync` resource-group writes from the resource-group jobs.
#[derive(Clone, Debug)]
pub enum ResourceGroupUpdate {
    /// `onCreateResourceGroup`'s `infosync.AddResourceGroup`.
    Add(Box<tidb_proto::resource_manager::ResourceGroup>),
    /// `onAlterResourceGroup`'s `infosync.ModifyResourceGroup`.
    Modify(Box<tidb_proto::resource_manager::ResourceGroup>),
    /// `onDropResourceGroup`'s `infosync.DeleteResourceGroup`.
    Delete(String),
}

impl ResourceGroupUpdate {
    /// Makes the write; the error is the job's.
    pub fn apply(&self) -> Result<(), String> {
        match self {
            Self::Add(group) => {
                let added = tidb_domain_infosync::resource_manager_client::add_resource_group((**group).clone());
                if let Err(error) = &added {
                    tidb_ddl_logutil::ddl_logger().warn(
                        "create resource group failed",
                        &[tidb_log::Field::string("group-name", group.name.as_str()), tidb_logutil::zap_error(error)],
                    );
                }
                match added {
                    // Go: TiDB adds the default group when it bootstraps, so a
                    // keyspace-mode TiDB skips that one's "already exists".
                    Err(error)
                        if error.contains("already exists")
                            && group.name == tidb_model::DEFAULT_RESOURCE_GROUP_NAME =>
                    {
                        Ok(())
                    }
                    added => added,
                }
            }
            Self::Modify(group) => tidb_domain_infosync::resource_manager_client::modify_resource_group((**group).clone())
                .inspect_err(|error| {
                    tidb_ddl_logutil::ddl_logger()
                        .warn("update resource group failed", &[tidb_logutil::zap_error(error)]);
                }),
            Self::Delete(name) => tidb_domain_infosync::resource_manager_client::delete_resource_group(name),
        }
    }
}

/// Go `checkExchangePartitionRecordValidation` expressed as a data obligation
/// on the final metadata write.
#[derive(Clone, Debug)]
pub struct ExchangePartitionValidation {
    /// Partitioned table before the physical-ID swap (Go `ptbl`).
    pub partitioned: Box<TableInfo>,
    /// Standalone table whose existing rows must all fit the partition (Go
    /// `ntbl`).
    pub standalone: Box<TableInfo>,
    /// Go `pschemaName`: the partitioned table's database, lowercase.
    pub partitioned_schema: String,
    /// Go `nschemaName`: the standalone table's database, lowercase.
    pub standalone_schema: String,
    /// Go `partitionName`.
    pub partition_name: String,
    /// Go `vardef.EnableCheckConstraint`: whether each table's writable
    /// CHECK constraints are applied to the other's rows.
    pub check_constraints: bool,
}

/// One Go `registerMDLInfo` replacement associated with a committed CHECK
/// schema phase.
#[derive(Clone, Debug)]
pub struct MdlInfoUpdate {
    /// System-table upgrades must not depend on the owner_id column.
    pub omit_owner_id: bool,
}

impl MdlInfoUpdate {
    /// Go `registerMDLInfo` on the step's session: the job's `table_ids`
    /// read back from `mysql.tidb_ddl_job`, then `replace into
    /// mysql.tidb_mdl_info` (without `owner_id` for a system database).
    ///
    /// # Errors
    ///
    /// A statement's error, or Go's "can't find ddl job" for a missing row.
    pub fn register(
        &self,
        session: &crate::job_txn::StepSession,
        start_ts: u64,
        ddl_job_id: i64,
        schema_version: i64,
        owner_id: &str,
    ) -> Result<(), DdlPlanError> {
        let rows = session
            .execute(
                start_ts,
                &format!("select table_ids from mysql.tidb_ddl_job where job_id = {ddl_job_id}"),
                "register-mdl-info",
                &[],
            )
            .map_err(DdlPlanError::from_mysql_error)?;
        let Some(ids) = rows.first().and_then(|row| row.first()) else {
            return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
                "can't find ddl job {ddl_job_id}"
            ))));
        };
        let ids = match ids {
            Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Datum::String(text) => String::from_utf8_lossy(text.bytes()).into_owned(),
            _ => String::new(),
        };
        let sql = if self.omit_owner_id {
            format!(
                "replace into mysql.tidb_mdl_info (job_id, version, table_ids) values ({ddl_job_id}, {schema_version}, '{ids}')"
            )
        } else {
            format!(
                "replace into mysql.tidb_mdl_info (job_id, version, table_ids, owner_id) values ({ddl_job_id}, {schema_version}, '{ids}', '{owner_id}')"
            )
        };
        session
            .execute(start_ts, &sql, "register-mdl-info", &[])
            .map_err(DdlPlanError::from_mysql_error)?;
        Ok(())
    }

    /// Go `jobScheduler.cleanMDLInfo`'s statement (without `owner_id` for a
    /// system database).
    #[must_use]
    pub fn clean_sql(&self, ddl_job_id: i64, owner_id: &str) -> String {
        if self.omit_owner_id {
            format!("delete from mysql.tidb_mdl_info where job_id = {ddl_job_id}")
        } else {
            format!(
                "delete from mysql.tidb_mdl_info where job_id = {ddl_job_id} and owner_id = '{owner_id}'"
            )
        }
    }

}

/// The names and post-exchange physical IDs Go uses to swap the standalone
/// table and partition label rules in PD; shared with the in-process tier.
use tidb_ddl_build::label_rules::ExchangePartitionLabelSwap;
use tidb_ddl_build::label_rules::{self, LabelRuleTable, LabelRuleWrite};

/// Go's wrapping of a failed label-rule write.
const LABEL_RULES_NOTIFY_ERROR: &str = "failed to notify PD the label rules";

/// One region-label rule write of a job step, with the context Go wraps its
/// failure in (none when Go returns the error as is).
#[derive(Clone, Debug)]
pub struct LabelRuleStep {
    /// The call.
    pub write: LabelRuleWrite,
    /// Go's `errors.Wrapf` context for a failed call.
    pub error_context: Option<&'static str>,
}

/// The label-rule writes of one job step, staged over the node's manager so
/// the step's later reads see its earlier writes, as Go's step, which writes
/// PD call by call, does.
pub(crate) struct LabelRuleSteps {
    /// Go `jobCtx.store.GetCodec()`.
    codec: tikv_client::request::Keyspace,
    staged: tidb_domain_infosync::label_manager::StagedLabelRules,
    steps: Vec<LabelRuleStep>,
}

impl LabelRuleSteps {
    fn new(codec: &tikv_client::request::Keyspace) -> Self {
        Self {
            codec: codec.clone(),
            staged: tidb_domain_infosync::label_manager::StagedLabelRules::new(
                tidb_domain_infosync::label_manager::label_rule_manager(),
            ),
            steps: Vec::new(),
        }
    }

    /// The rules as the step sees them.
    fn manager(&self) -> &dyn tidb_domain_infosync::label_manager::LabelRuleManager {
        &self.staged
    }

    fn push(
        &mut self,
        write: LabelRuleWrite,
        error_context: Option<&'static str>,
    ) -> Result<(), DdlPlanError> {
        write
            .apply(&self.staged)
            .map_err(|error| pd_step_error(error_context, error))?;
        self.steps.push(LabelRuleStep {
            write,
            error_context,
        });
        Ok(())
    }

    /// A partition job's label step, from the table before and after it.
    /// Go's `alterTableLabelRule` puts with "failed to notify PD label rule";
    /// `dropLabelRules` and the truncate patch wrap with the plural context.
    fn partition(
        &mut self,
        schema: &str,
        before: &TableInfo,
        after: &TableInfo,
        job: label_rules::PartitionLabelJob,
    ) -> Result<(), DdlPlanError> {
        let writes = label_rules::partition_label_writes(
            &self.codec,
            self.manager(),
            &schema.go_to_lower(),
            &LabelRuleTable::from_table_info(before),
            &LabelRuleTable::from_table_info(after),
            job,
        )
        .map_err(|error| pd_step_error(None, error))?;
        for write in writes {
            let context = match write {
                LabelRuleWrite::Put(_) => "failed to notify PD label rule",
                LabelRuleWrite::Patch(_) => LABEL_RULES_NOTIFY_ERROR,
            };
            self.push(write, Some(context))?;
        }
        Ok(())
    }
}

use tidb_ddl_build::session_pool::ForeignKeyCheck;


/// Go `CreateSequence`'s `BuildTableInfo(ctx, name, nil, nil, "", "")` with
/// `Sequence` set: a column-less `TableInfo` of the current version.
pub(crate) fn build_sequence_table_info(
    name: &str,
    info: tidb_model::table::SequenceInfo,
    comment: String,
) -> TableInfo {
    TableInfo {
        name: CiString::new(name.to_owned()),
        version: tidb_model::table_info::CURR_LATEST_TABLE_INFO_VERSION,
        sequence: Some(GoShared::new(tidb_model::table::SequenceInfo {
            comment,
            ..info
        })),
        ..TableInfo::default()
    }
}

/// Go `Mutator.sequenceKey` in the database hash: the sequence's counter.
fn sequence_value_kv_key(db_id: i64, sequence_id: i64) -> Vec<u8> {
    tidb_tablecodec::table_key::encode_meta_key(&key::db_key(db_id), &key::sequence_key(sequence_id))
}

/// Go `createSequenceWithCheck` / `restartSequenceValue`: the counter sits one
/// step outside `value`, so the next congruence seek returns `value` itself.
fn sequence_base_for(increment: i64, value: i64) -> i64 {
    if increment >= 0 {
        value - 1
    } else {
        value + 1
    }
}


/// The routing spec of a stored partitioned table, as this node's loader
/// builds it from Go's `PartitionInfo`.
fn stored_partition_spec(
    stored: &TableInfo,
) -> Result<tidb_table::partition_routing::PartitionExpr, DdlPlanError> {
    let partition = stored.partition.as_ref().ok_or_else(|| {
        DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ))
    })?;
    let columns = stored.columns.iter_deref().collect::<Vec<_>>();
    tidb_table::table_from_meta::partition_spec_for(stored.name.original(), &columns, &partition.read())
        .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error)))
}

fn exchange_refusal(proto: &'static TerrorError, message: impl Into<String>) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_terror(
        &proto.gen_with_stack(message.into()),
    ))
}

/// Pinned Go `checkFieldTypeCompatible`.
fn exchange_field_type_compatible(left: &FieldType, right: &FieldType) -> bool {
    const COMPARED_FLAGS: u32 = FieldTypeFlags::UNSIGNED
        | FieldTypeFlags::AUTO_INCREMENT
        | FieldTypeFlags::NOT_NULL
        | FieldTypeFlags::ZEROFILL
        | FieldTypeFlags::BINARY
        | FieldTypeFlags::PRI_KEY;
    // Integer display widths may differ; a BIT length may not, even when both
    // lengths take the same number of bytes.
    let length_compatible = left.flen() == right.flen()
        || (left.code() != tidb_datatype::FieldTypeCode::Bit && left.storage_length() != tidb_datatype::VAR_STORAGE_LEN);
    left.code() == right.code()
        && left.decimal() == right.decimal()
        && left.charset_name() == right.charset_name()
        && left.collation_name() == right.collation_name()
        && length_compatible
        && left.flags() & COMPARED_FLAGS == right.flags() & COMPARED_FLAGS
        && left.elems_snapshot() == right.elems_snapshot()
}

fn exchange_tiflash_compatible(left: &TableInfo, right: &TableInfo) -> bool {
    match (&left.tiflash_replica, &right.tiflash_replica) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            let left = left.read();
            let right = right.read();
            left.count == right.count
                && left.available == right.available
                && left.location_labels == right.location_labels
        }
        _ => false,
    }
}

/// Go `checkExchangePartition`.
fn check_exchange_partition(
    partitioned: &TableInfo,
    standalone: &TableInfo,
) -> Result<(), DdlPlanError> {
    if standalone.is_view() || standalone.is_sequence() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_CHECK_NO_SUCH_TABLE,
            "Can't open table",
        ));
    }
    if partitioned.partition.is_none() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED,
            "Partition management on a not partitioned table is not possible",
        ));
    }
    if standalone.partition.is_some() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_PART_TABLE,
            format!(
                "Table to exchange with partition is partitioned: '{}'",
                standalone.name
            ),
        ));
    }
    if standalone.affinity.is_some() || partitioned.affinity.is_some() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
            "Unsupported EXCHANGE PARTITION of a table with AFFINITY option",
        ));
    }
    if !standalone.foreign_keys.is_empty() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_FOREIGN_KEY,
            format!(
                "Table to exchange with partition has foreign key references: '{}'",
                standalone.name
            ),
        ));
    }
    materialized_view::check_exchange_partition_materialized_view_constraints(partitioned, "partitioned table")
        .and_then(|()| {
            materialized_view::check_exchange_partition_materialized_view_constraints(standalone, "non-partitioned table")
        })
        .map_err(DdlPlanError::from_mysql_error)
}

/// Go `checkExchangePartitionTableDefCompatible`: whether a partitioned table
/// and a table without partitions can exchange a partition.
fn check_exchange_partition_table_def_compatible(partitioned: &TableInfo, standalone: &TableInfo) -> Result<(), DdlPlanError> {
    if standalone.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_TEMP_TABLE,
            format!(
                "Table to exchange with partition is temporary: '{}'",
                standalone.name
            ),
        ));
    }
    let different_metadata = || exchange_refusal(
        &tidb_dbterror::ERR_TABLES_DIFFERENT_METADATA,
        "Tables have different definitions",
    );
    if partitioned.auto_random_bits != standalone.auto_random_bits
        || partitioned.auto_random_range_bits != standalone.auto_random_range_bits
        || partitioned.charset != standalone.charset
        || partitioned.collate != standalone.collate
        || partitioned.shard_row_id_bits != standalone.shard_row_id_bits
        || partitioned.max_shard_row_id_bits != standalone.max_shard_row_id_bits
        || partitioned.pk_is_handle != standalone.pk_is_handle
        || partitioned.is_common_handle != standalone.is_common_handle
        || !exchange_tiflash_compatible(partitioned, standalone)
        || partitioned.cols().len() != standalone.cols().len()
    {
        return Err(different_metadata());
    }
    for (source, target) in partitioned
        .cols()
        .iter_deref()
        .zip(standalone.cols().iter_deref())
    {
        let source = source.read();
        let target = target.read();
        if source.is_virtual_generated() != target.is_virtual_generated() {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
                "'Exchanging partitions for non-generated columns' is not supported for generated columns.",
            ));
        }
        if source.name.lowercase() != target.name.lowercase()
            || source.hidden != target.hidden
            || !exchange_field_type_compatible(&source.field_type, &target.field_type)
            || source.generated_expr_string != target.generated_expr_string
            || source.state != SchemaState::PUBLIC
            || target.state != SchemaState::PUBLIC
        {
            return Err(different_metadata());
        }
        if source.id != target.id {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'column: {}' between partition and table",
                    source.name
                ),
            ));
        }
    }
    if partitioned.indices.len() != standalone.indices.len() {
        return Err(different_metadata());
    }
    for source in partitioned.indices.iter_deref() {
        let source = source.read();
        if source.global {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'global index: {}' between partition and table",
                    source.name
                ),
            ));
        }
        let Some(target) = standalone
            .indices
            .iter_deref()
            .find(|candidate| candidate.read().name.lowercase() == source.name.lowercase())
        else {
            return Err(different_metadata());
        };
        let target = target.read();
        if source.tp != target.tp
            || source.unique != target.unique
            || source.primary != target.primary
            // A partitioned table has no partial index.
            || target.has_condition()
            || source.columns.len() != target.columns.len()
        {
            return Err(different_metadata());
        }
        for (source_column, target_column) in
            source.columns.iter_deref().zip(target.columns.iter_deref())
        {
            let source_column = source_column.read();
            let target_column = target_column.read();
            if source_column.length != target_column.length
                || source_column.name.lowercase() != target_column.name.lowercase()
            {
                return Err(different_metadata());
            }
        }
        if source.id != target.id {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'index: {}' between partition and table",
                    source.name
                ),
            ));
        }
    }
    Ok(())
}

fn read_auto_id<S: MetaSnapshot>(snapshot: &mut S, key: &[u8]) -> Result<i64, DdlPlanError> {
    match snapshot.get(key)? {
        Some(encoded) => value::parse_int_value(&encoded)
            .map_err(|error| DdlPlanError::Encode(error.to_string())),
        None => Ok(0),
    }
}

fn is_entry_too_large(error: &tidb_terror::MysqlError) -> bool {
    error.code == tidb_errno::errcode::ErrEntryTooLarge
}

/// Go `ddl.AddHistoryDDLJob` on the step's session: `addHistoryDDLJob2Table`'s
/// `insert ignore` (whose failure Go only logs), then the meta
/// `DDLJobHistory` entry. A cancelled job too large for either is retried
/// once with compacted arguments.
fn add_history_ddl_job(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &mut Job,
    update_raw_args: bool,
    writes: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    let encoded = job.encode(update_raw_args).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let table_err = add_history_ddl_job_2_table(session, start_ts, job, &encoded).err();
    if let Some(error) = &table_err {
        if job.is_cancelled() && is_entry_too_large(error) && crate::ddl_history::compact_cancelled_job_args_for_history(job) {
            return add_history_ddl_job_once(session, start_ts, job, writes);
        }
        log_history_table_failure(error);
    }
    // We always add the history DDL job to the job list at this moment.
    let meta_err = add_meta_history_ddl_job(job, encoded, writes);
    if let Err(error) = &meta_err {
        if job.is_cancelled()
            && error.equal(&tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE)
            && crate::ddl_history::compact_cancelled_job_args_for_history(job)
        {
            if table_err.is_some() {
                return add_history_ddl_job_once(session, start_ts, job, writes);
            }
            let encoded = job.encode(true).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
            return add_meta_history_ddl_job(job, encoded, writes);
        }
    }
    meta_err
}

/// Go `addHistoryDDLJobOnce`, with `updateRawArgs`.
fn add_history_ddl_job_once(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &mut Job,
    writes: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    let encoded = job.encode(true).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    if let Err(error) = add_history_ddl_job_2_table(session, start_ts, job, &encoded) {
        log_history_table_failure(&error);
    }
    add_meta_history_ddl_job(job, encoded, writes)
}

fn log_history_table_failure(error: &tidb_terror::MysqlError) {
    tidb_ddl_logutil::ddl_logger().info(
        "failed to add DDL job to history table",
        &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
    );
}

/// Go `addHistoryDDLJob2Table`.
fn add_history_ddl_job_2_table(
    session: &crate::job_txn::StepSession,
    start_ts: u64,
    job: &Job,
    encoded: &[u8],
) -> Result<(), tidb_terror::MysqlError> {
    let quote = |text: &str| tidb_go_strconv::quote_bytes(text.as_bytes());
    let sql = format!(
        "insert ignore into mysql.tidb_ddl_history(job_id, job_meta, db_name, table_name, schema_ids, table_ids, create_time) values ({}, {}, {}, {}, {}, {}, {})",
        job.id,
        wrap_key_2_string(encoded),
        quote(&job.schema_name.to_string()),
        quote(&job.table_name.to_string()),
        quote(&job.schema_id.to_string()),
        quote(&job.table_id.to_string()),
        // Go `model.TSConvert2Time(job.StartTS).String()`.
        quote(&tidb_go_time_layout::go_unix_milli_string(
            tidb_model::GoTime::from_tso(job.start_ts).unix_milli(),
        )),
    );
    session.execute(start_ts, &sql, "insert_history", &[]).map(|_| ())
}

/// Go `Mutator.AddHistoryDDLJob`: the meta `DDLJobHistory` entry, refused
/// like the memory buffer's `Set` when the entry is larger than
/// `txn-entry-size-limit` (the write itself is buffered until the step
/// commits).
fn add_meta_history_ddl_job(job: &Job, encoded: Vec<u8>, writes: &mut Vec<BufferMutation>) -> Result<(), DdlPlanError> {
    let key = key::ddl_job_history_kv_key(job.id);
    let size = (key.len() + encoded.len()) as u64;
    let limit = tidb_kv::txn_entry_size_limit();
    if size > limit {
        return Err(DdlPlanError::Source(
            tidb_kv::kv_errors::ERR_ENTRY_TOO_LARGE.gen_with_stack_by_args(&[(limit as i64).into(), (size as i64).into()]),
        ));
    }
    writes.push(BufferMutation::set(key, encoded)?);
    Ok(())
}

/// Go `handleAutoIncID`: each allocator `NewAllocatorsFromTblInfo` gives the
/// table is rebased, without allocating, to the first id the table option
/// asks for; a rebase only moves a counter forward.
pub(crate) fn handle_auto_inc_id<T: tidb_meta::transaction::MetaTransaction>(
    meta: &tidb_meta::transaction::Mutator<T>,
    db_id: i64,
    info: &TableInfo,
) -> Result<(), tidb_meta::MetaError> {
    let has_row_id = !info.pk_is_handle && !info.is_common_handle;
    let has_auto_inc_id = info.get_auto_increment_col_info().is_some();
    let sep_auto_inc = info.sep_auto_inc();
    let auto_ids = meta.auto_ids(db_id, info.id);
    let row_id = (has_row_id || (has_auto_inc_id && !sep_auto_inc)).then(|| auto_ids.row_id());
    let increment = (has_auto_inc_id && sep_auto_inc).then(|| auto_ids.increment_id(info.version));
    let random = info.contains_auto_random_bits().then(|| auto_ids.random_id());
    let auto_inc_unsigned = info.is_auto_inc_col_unsigned();
    let mut rebases = Vec::new();
    if info.auto_inc_id > 1 {
        let allocator = if sep_auto_inc { &increment } else { &row_id };
        rebases.push((allocator, info.auto_inc_id - 1, auto_inc_unsigned));
    }
    if info.auto_inc_id_extra != 0 {
        rebases.push((&row_id, info.auto_inc_id_extra - 1, auto_inc_unsigned));
    }
    if info.auto_rand_id > 1 {
        rebases.push((&random, info.auto_rand_id - 1, info.is_auto_random_bit_col_unsigned()));
    }
    for (allocator, end, unsigned) in rebases {
        let Some(allocator) = allocator else {
            continue;
        };
        let current = allocator.get()?;
        let behind = if unsigned {
            (current as u64) < (end as u64)
        } else {
            current < end
        };
        if behind {
            allocator.put(end)?;
        }
    }
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/handleAutoIncID", &mut ());
    Ok(())
}

/// A lock job's refusal as the planner reports it.
fn lock_plan_error(error: tidb_terror::MysqlError) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error))
}

/// Go `getTableInfo` over `jobCtx.metaMut`, a missing schema or table
/// answered `None`.
fn stored_table_by_ids(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
    table_id: i64,
) -> Result<Option<GoShared<TableInfo>>, DdlPlanError> {
    let meta = txn.meta();
    match meta.table(schema_id, table_id) {
        Ok(table) => Ok(table.map(GoShared::new)),
        Err(tidb_meta::MetaError::DatabaseNotExists) => Ok(None),
        Err(error) => Err(job_meta_error(&meta, error)),
    }
}

/// Go `meta.Mutator.ListTables` over `jobCtx.metaMut`.
fn job_schema_tables(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
) -> Result<Vec<TableInfo>, DdlPlanError> {
    let meta = txn.meta();
    meta.tables(schema_id)
        .map_err(|error| job_meta_error(&meta, error))
}

/// Go `meta.Mutator.GetDatabase` over `jobCtx.metaMut`.
fn job_schema(
    txn: &mut JobTxn<'_>,
    schema_id: i64,
) -> Result<Option<GoShared<DBInfo>>, DdlPlanError> {
    let meta = txn.meta();
    meta.database(schema_id)
        .map(|database| database.map(GoShared::new))
        .map_err(|error| job_meta_error(&meta, error))
}

/// Go `checkSchemaExistAndCancelNotExistJob`.
fn check_schema_exist_and_cancel_not_exist_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<GoShared<DBInfo>, DdlPlanError> {
    job_schema(txn, active.job.schema_id)?.ok_or_else(|| {
        cancel_ddl_job(
            active,
            tidb_infoschema::infoschema_errors::ERR_DATABASE_DROP_EXISTS.gen_with_stack_by_args(&["".into()]),
        )
    })
}

fn refuse_non_base_table(
    stored: &TableInfo,
    schema: &str,
    table: &str,
) -> Result<(), DdlPlanError> {
    if stored.is_view() || stored.is_sequence() {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_WRONG_OBJECT,
            format!("'{schema}.{table}' is not BASE TABLE"),
        ));
    }
    Ok(())
}

pub(crate) fn locate_table<'catalog>(
    catalog: &'catalog SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
) -> Result<(i64, GoShared<TableInfo>), DdlPlanError> {
    let (database, stored) = crate::executor::get_schema_and_table_by_ident(catalog, schema, table)?;
    let db_id = database.read().id;
    Ok((db_id, stored))
}

/// Go `CreateForeignKey` (`executor.go`) for one ADD FOREIGN KEY, as its
/// submitter checks it against the original table.
struct CreatedForeignKey {
    fk: tidb_model::table::FKInfo,
    /// No index covers the key's columns, so `CreateForeignKey` queues a
    /// `createIndex` named after the key ahead of the key's own job.
    needs_index: bool,
}

/// The checks of Go `CreateForeignKey`: `name` is already settled, as `AlterTable` names
/// an anonymous key `fk_{MaxForeignKeyID+n}` before any spec runs.
fn create_foreign_key(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    stored: &TableInfo,
    name: &str,
    definition: &tidb_ast::ForeignKeyConstraintDefinition,
    context: &dyn DdlSessionContext,
) -> Result<CreatedForeignKey, DdlPlanError> {
    let admission = DdlPlanError::Admission;
    // A temporary table takes no foreign key.
    if stored.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(coded_refusal(
            &tidb_infoschema::infoschema_errors::ERR_CANNOT_ADD_FOREIGN,
            "Cannot add foreign key constraint",
        ));
    }
    // Go `checkFKDupName`.
    if stored
        .foreign_keys
        .iter_deref()
        .any(|fk| fk.read().name.lowercase() == name.go_to_lower())
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_FK_DUP_NAME,
            format!("Duplicate foreign key constraint name '{name}'"),
        ));
    }
    let ref_schema = match definition.reference.table.as_deref() {
        Some([ref_schema, _]) => ref_schema.to_string(),
        _ => schema.to_owned(),
    };
    let fk = tidb_ddl_build::foreign_key::build_fk_info(
        name,
        &definition.parts,
        &definition.reference,
        &ref_schema,
        stored,
    )
    .map_err(admission)?;
    // Go `checkAddForeignKeyValid`.
    crate::foreign_key_build::check_table_foreign_key_valid(
        catalog,
        schema,
        stored,
        &fk,
        context.foreign_key_checks(),
        false,
    )
    .map_err(admission)?;
    let needs_index = tidb_model::index::find_index_by_columns_for_foreign_key(
        stored,
        &stored.indices,
        &fk.cols.snapshot(),
    )
    .is_none();
    // Go `createIndex`'s duplicate-name check for the key's index.
    if needs_index && find_index(stored, fk.name.original()).is_some() {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack_by_args(&[(fk
                .name
                .original()
                .to_owned())
            .into()]),
        ));
    }
    Ok(CreatedForeignKey { fk, needs_index })
}

/// The rest of Go `createIndex` for one added index named `name`, planned
/// against `info`, through the checks the in-process builder runs too:
/// `checkTooLongIndex`; `BuildHiddenColumnInfo` for each expression part, its
/// column appended to `info` with a fresh id as the job worker's
/// `createColumnInfoWithPosition` does, and `checkExpressionIndexAutoIncrement`;
/// `buildIndexColumns`, which resolves and validates every key part;
/// `checkCreateGlobalIndex`; and `validateCommentLength`. Returns the index,
/// complete except for its id.
/// Go `checkAndWarnMissingRegionSplitPolicy`: a new index on a table whose
/// indexes carry a region split policy draws a warning, read against the
/// table as the statement found it.
fn check_and_warn_missing_region_split_policy(
    stored: &TableInfo,
    new_index_name: &CiString,
    context: &dyn DdlSessionContext,
) {
    if stored
        .indices
        .iter_deref()
        .any(|index| index.read().region_split_policy.is_some())
    {
        context.append_warning_parts(
            tidb_errno::errcode::ErrUnknown,
            &format!(
                "It is recommended to add a region split strategy to the new index \
                 '{}' to avoid write hotspots",
                new_index_name.original()
            ),
        );
    }
}

/// Go `BuildIndexInfo(nil, ...)` as the owner's `checkAndBuildIndexInfo`
/// runs it: the job's index rebuilt against the table with no session, so
/// the statement's checks (global index, comment length) are not repeated
/// and the condition is restored under the default charset.
fn build_index_info(
    info: &TableInfo,
    template: &IndexInfo,
    condition: Option<&tidb_ast::Expr>,
    name: &str,
) -> Result<IndexInfo, DdlPlanError> {
    tidb_ddl_build::check_too_long_identifier(name)
        .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error)))?;
    let mut added = template.clone_like_go();
    added.name = CiString::new(name.to_owned());
    tidb_ddl_build::index::resolve_index_columns(info, &mut added, None)
        .map_err(DdlPlanError::Admission)?;
    tidb_ddl_build::table_info_build::build_index_condition(
        info,
        &mut added,
        condition,
        &tidb_metabuild::Context::new([]),
    )
    .map_err(DdlPlanError::Admission)?;
    Ok(added)
}

/// Gives a planned index its id, as Go's `checkAndBuildIndexInfo`
/// does (`AllocateIndexID`) with `setGlobalIndexVersion`. The key columns'
/// flags wait for the public state (Go `AddIndexColumnFlag` and, for a
/// primary key, `UpdateColsNull2NotNull`).
fn allocate_added_index(info: &mut TableInfo, added: &mut IndexInfo) {
    info.max_index_id += 1;
    added.id = info.max_index_id;
    set_global_index_version(info, added);
}

/// The table's index of that name, matched the way MySQL matches one:
/// case-insensitively.
fn find_index(table: &TableInfo, name: &str) -> Option<GoShared<IndexInfo>> {
    table
        .indices
        .iter_deref()
        .find(|index| index.read().name.original().go_lower_eq(name))
}

/// A schema state as an error's argument.
fn schema_state_arg(state: SchemaState) -> FormatArg {
    FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState")
}

/// Go `noSubJob`: the event belongs to the job itself.
const NO_SUB_JOB: i64 = -1;

/// The payload of Go's failpoint `afterAsyncNotifyEvent`: the job, and the
/// publication's error, which it may set.
pub type AfterAsyncNotifyEvent = dyn Fn(&Job, &mut Option<DdlPlanError>) + Send + Sync;

/// Go `asyncNotifyEvent`: publishes `event` in the step's transaction, under
/// the sub-job's id, or a multi-schema sub-job's own sequence.
fn async_notify_event(
    txn: &JobTxn<'_>,
    event: SchemaChangeEvent,
    job: &Job,
    mut sub_job_id: i64,
) -> Result<(), DdlPlanError> {
    // Skip notify for system databases, system databases are expected to
    // change at bootstrap and other nodes can also handle the changing in its
    // bootstrap rather than be notified.
    if tidb_metadef::is_mem_or_sys_db(&job.schema_name.to_string().go_to_lower()) {
        return Ok(());
    }
    // In test environments, we use a channel-based approach to handle DDL
    // events. This maintains compatibility with existing test cases that
    // expect events to be delivered through channels. In production, DDL
    // events are handled by the notifier system instead.
    if tidb_intest::in_test() {
        if let Some(ch) = txn.session().pool.ddl_event_ch() {
            // Try sending the event to the channel with a backoff strategy to
            // avoid blocking indefinitely. Since most unit tests don't consume
            // events, we make a few attempts and then give up rather than
            // blocking the DDL job forever on a full channel.
            for _ in 0..3 {
                if ch.try_send(event.clone()).is_ok() {
                    break;
                }
                tidb_goruntime::proc::sleep(std::time::Duration::from_micros(2));
            }
            // Go logs this after its loop whether or not the send succeeded.
            tidb_ddl_logutil::ddl_logger().warn(
                "fail to notify DDL event",
                &[tidb_log::Field::new("event", tidb_log::Value::Str(event.to_string()))],
            );
        }
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError").is_some() {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown("mock publish event error")));
    }
    if sub_job_id == NO_SUB_JOB {
        if let Some(info) = &job.multi_schema_info {
            sub_job_id = i64::from(info.read().seq);
        }
    }
    let mut err = pub_scheme_change_to_store(txn, job.id, sub_job_id, &event).err();
    tidb_failpoint::inject_call_ref::<AfterAsyncNotifyEvent>(
        "github.com/pingcap/tidb/pkg/ddl/afterAsyncNotifyEvent",
        |f| f(job, &mut err),
    );
    let Some(error) = err else { return Ok(()) };
    tidb_ddl_logutil::ddl_logger().error(
        "Error publish schema change event",
        &[
            tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
            tidb_log::Field::new("subJobID", tidb_log::Value::I64(sub_job_id)),
            tidb_log::Field::string("event", event.to_string()),
            tidb_logutil::zap_error(&error),
        ],
    );
    Err(error)
}

/// Go `notifier.PubSchemeChangeToStore`: the step's session runs
/// `tableStore.Insert`'s statement in the step's transaction. A run without a
/// session (bootstrap, planner tests) still stages the row itself, which Go
/// never does.
fn pub_scheme_change_to_store(
    txn: &JobTxn<'_>,
    ddl_job_id: i64,
    sub_job_id: i64,
    event: &SchemaChangeEvent,
) -> Result<(), DdlPlanError> {
    let event = serde_json::to_vec(event).map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let sql = format!(
        "INSERT INTO mysql.{TIDB_DDL_NOTIFIER_TABLE_NAME} (ddl_job_id, sub_job_id, schema_change, processed_by_flag) \
         VALUES (%?, %?, %?, 0)"
    );
    txn.execute(
        &sql,
        "ddl_notifier",
        &[
            tidb_sqlescape::SqlArg::Signed(ddl_job_id),
            tidb_sqlescape::SqlArg::Signed(sub_job_id),
            tidb_sqlescape::SqlArg::Bytes(Some(&event)),
        ],
    )
    .map(drop)
    .map_err(DdlPlanError::from_mysql_error)
}

fn event_partition_info(definitions: Vec<PartitionDefinition>) -> PartitionInfo {
    PartitionInfo {
        definitions: definitions.into(),
        ..PartitionInfo::default()
    }
}

#[cfg(test)]
mod global_index_version_tests {
    use super::*;

    #[test]
    fn set_global_index_version_matches_go_shape_rules() {
        let previous = tidb_model::index::get_global_index_v_1_supported();
        tidb_model::index::set_global_index_v_1_supported(true);

        let nullable_column = tidb_model::column::ColumnInfo {
            id: 1,
            offset: 0,
            field_type: FieldType::new(FieldTypeCode::LongLong),
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        let mut not_null_type = FieldType::new(FieldTypeCode::LongLong);
        not_null_type.add_flags(FieldTypeFlags::NOT_NULL);
        let not_null_column = tidb_model::column::ColumnInfo {
            id: 1,
            offset: 0,
            field_type: not_null_type,
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        let table = |column| TableInfo {
            columns: vec![column].into(),
            ..TableInfo::default()
        };
        let index = |unique| IndexInfo {
            global: true,
            unique,
            columns: vec![IndexColumn {
                offset: 0,
                ..IndexColumn::default()
            }]
            .into(),
            ..IndexInfo::default()
        };

        // Go assigns V1 to non-unique global indexes even when their columns
        // are NOT NULL, and to unique global indexes whenever a nullable key
        // can contain multiple NULL values across partitions.
        let mut non_unique = index(false);
        set_global_index_version(&table(not_null_column.clone()), &mut non_unique);
        assert_eq!(
            non_unique.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_V1
        );
        let mut unique_nullable = index(true);
        set_global_index_version(&table(nullable_column.clone()), &mut unique_nullable);
        assert_eq!(
            unique_nullable.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_V1
        );

        // A unique global index over only NOT NULL columns needs no partition
        // component, and clustered tables use the legacy key format.
        let mut unique_not_null = index(true);
        set_global_index_version(&table(not_null_column.clone()), &mut unique_not_null);
        assert_eq!(
            unique_not_null.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );
        let mut clustered = index(false);
        let clustered_table = TableInfo {
            columns: vec![not_null_column].into(),
            pk_is_handle: true,
            ..TableInfo::default()
        };
        set_global_index_version(&clustered_table, &mut clustered);
        assert_eq!(
            clustered.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );

        tidb_model::index::set_global_index_v_1_supported(false);
        let mut unsupported = index(false);
        set_global_index_version(&table(nullable_column), &mut unsupported);
        assert_eq!(
            unsupported.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );
        tidb_model::index::set_global_index_v_1_supported(previous);
    }
}

mod executor_alter;
pub(crate) use executor_alter::Executor;
