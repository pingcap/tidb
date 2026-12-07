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

//! Go `pkg/ddl/affinity.go`: the PD affinity groups a table's `AFFINITY`
//! option stands for, which the DDL job workers create and delete through
//! [`tidb_domain_affinity`].

use std::collections::BTreeMap;

use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_domain_affinity::{AffinityGroupKeyRange, AffinityGroups, PdHttpError};
use tidb_ast::CiString;
use tidb_model::{PartitionDefinition, TableInfo};

/// Go `GetTableAffinityGroupID`: `_tidb_t_{tableID}`.
#[must_use]
pub fn get_table_affinity_group_id(table_id: i64) -> String {
    format!("_tidb_t_{table_id}")
}

/// Go `GetPartitionAffinityGroupID`: `_tidb_pt_{tableID}_p{partitionID}`.
#[must_use]
pub fn get_partition_affinity_group_id(table_id: i64, partition_id: i64) -> String {
    format!("_tidb_pt_{table_id}_p{partition_id}")
}

/// Go `buildAffinityGroupKeyRange`: the physical table's whole keyspace, in
/// the store codec's region encoding (the classic codec memcomparable-encodes
/// both bounds).
fn build_affinity_group_key_range(physical_id: i64) -> AffinityGroupKeyRange {
    let mut start_key = Vec::new();
    let mut end_key = Vec::new();
    tidb_codec::encode_bytes(
        &mut start_key,
        &tidb_tablecodec::table_key::encode_table_prefix(physical_id),
    );
    tidb_codec::encode_bytes(
        &mut end_key,
        &tidb_tablecodec::table_key::encode_table_prefix(physical_id + 1),
    );
    AffinityGroupKeyRange { start_key, end_key }
}

/// Go `buildAffinityGroupDefinitions`: one group for a `table`-level table,
/// one per partition for a `partition`-level one. `partition_defs` names the
/// partitions to cover; `None` reads the table's own.
pub fn build_affinity_group_definitions(
    table: &TableInfo,
    partition_defs: Option<&[PartitionDefinition]>,
) -> Result<AffinityGroups, String> {
    let Some(affinity) = table.affinity.as_ref() else {
        return Ok(AffinityGroups::new());
    };
    let level = affinity.read().level.clone();
    match level.as_str() {
        // Go `ast.TableAffinityLevelTable`.
        "table" => Ok([(
            get_table_affinity_group_id(table.id),
            vec![build_affinity_group_key_range(table.id)],
        )]
        .into_iter()
        .collect()),
        // Go `ast.TableAffinityLevelPartition`.
        "partition" => {
            let definitions: Vec<PartitionDefinition> = match partition_defs {
                Some(definitions) => definitions.to_vec(),
                None => table
                    .get_partition_info()
                    .map(|partition| partition.read().definitions.snapshot())
                    .unwrap_or_default(),
            };
            if definitions.is_empty() {
                return Err(format!(
                    "partition affinity requires partition definitions for table {} (ID: {}), \
                     table metadata may be corrupted",
                    table.name.original(),
                    table.id
                ));
            }
            Ok(definitions
                .iter()
                .map(|definition| {
                    (
                        get_partition_affinity_group_id(table.id, definition.id),
                        vec![build_affinity_group_key_range(definition.id)],
                    )
                })
                .collect())
        }
        other => Err(format!(
            "invalid affinity level: {other} for table {} (ID: {})",
            table.name.original(),
            table.id
        )),
    }
}

/// Go `collectAffinityGroupIDs`.
fn collect_affinity_group_ids(groups: &AffinityGroups) -> Vec<String> {
    groups.keys().cloned().collect()
}

/// Go `createTableAffinityGroupsInPD`: creates the groups of `table` in PD,
/// of the given partitions or, with none, of all its partitions. A critical
/// operation: the caller fails the DDL when it fails. Used by CREATE TABLE
/// and ALTER TABLE AFFINITY = 'xxx'.
pub fn create_table_affinity_groups_in_pd(
    table: &TableInfo,
    partition_defs: &[PartitionDefinition],
) -> Result<(), String> {
    create_replacement_affinity_groups_in_pd(table, &BTreeMap::new(), partition_defs)
}

/// Go `createReplacementAffinityGroupsInPD`: creates the groups of `table`
/// as [`create_table_affinity_groups_in_pd`] does; a new group takes the
/// balance policy of the group `inherit_policy_from` maps its ID to, so the
/// groups TRUNCATE creates keep the policies of the groups they replace.
/// Used by TRUNCATE TABLE and TRUNCATE PARTITION.
pub fn create_replacement_affinity_groups_in_pd(
    table: &TableInfo,
    inherit_policy_from: &BTreeMap<String, String>,
    partition_defs: &[PartitionDefinition],
) -> Result<(), String> {
    if table.affinity.is_none() {
        return Ok(());
    }
    let partition_defs = (!partition_defs.is_empty()).then_some(partition_defs);
    let groups = build_affinity_group_definitions(table, partition_defs)?;
    if groups.is_empty() {
        return Ok(());
    }
    tidb_ddl_logutil::ddl_logger().info(
        "creating affinity groups in PD",
        &[
            tidb_log::Field::new("tableID", tidb_log::Value::I64(table.id)),
            tidb_log::Field::new(
                "groupIDs",
                tidb_log::Value::Str(format!("{:?}", collect_affinity_group_ids(&groups))),
            ),
            tidb_log::Field::new(
                "inheritPolicyCount",
                tidb_log::Value::I64(i64::try_from(inherit_policy_from.len()).unwrap_or(i64::MAX)),
            ),
        ],
    );
    tidb_domain_affinity::create_replacement_groups_if_not_exists(&groups, inherit_policy_from)
        .map_err(|error| error.to_string())
}

/// Go `affinityPolicySourcesOfTruncateTable`: maps the groups TRUNCATE TABLE
/// creates for `new_table` to the groups of `old_table` they replace. The
/// partitions keep their order and get new IDs.
#[must_use]
pub fn affinity_policy_sources_of_truncate_table(
    old_table: &TableInfo,
    new_table: &TableInfo,
) -> BTreeMap<String, String> {
    let (Some(old_affinity), Some(new_affinity)) = (old_table.affinity.as_ref(), new_table.affinity.as_ref()) else {
        return BTreeMap::new();
    };
    let level = new_affinity.read().level.clone();
    if old_affinity.read().level != level {
        return BTreeMap::new();
    }
    match level.as_str() {
        // Go `ast.TableAffinityLevelTable`.
        "table" => BTreeMap::from([(
            get_table_affinity_group_id(new_table.id),
            get_table_affinity_group_id(old_table.id),
        )]),
        // Go `ast.TableAffinityLevelPartition`.
        "partition" => {
            let (Some(old_partition), Some(new_partition)) =
                (old_table.get_partition_info(), new_table.get_partition_info())
            else {
                return BTreeMap::new();
            };
            let old_definitions = old_partition.read().definitions.snapshot();
            let new_definitions = new_partition.read().definitions.snapshot();
            if old_definitions.len() != new_definitions.len() {
                return BTreeMap::new();
            }
            new_definitions
                .iter()
                .zip(old_definitions.iter())
                .map(|(new_definition, old_definition)| {
                    (
                        get_partition_affinity_group_id(new_table.id, new_definition.id),
                        get_partition_affinity_group_id(old_table.id, old_definition.id),
                    )
                })
                .collect()
        }
        _ => BTreeMap::new(),
    }
}

/// Go `affinityPolicySourcesOfTruncatePartition`: maps the groups of the
/// partitions TRUNCATE PARTITION gives the IDs `new_ids` to the groups of the
/// partitions with the IDs `old_ids`.
#[must_use]
pub fn affinity_policy_sources_of_truncate_partition(
    table: &TableInfo,
    old_ids: &[i64],
    new_ids: &[i64],
) -> BTreeMap<String, String> {
    let partition_level = table
        .affinity
        .as_ref()
        .is_some_and(|affinity| affinity.read().level == "partition");
    if !partition_level {
        return BTreeMap::new();
    }
    new_ids
        .iter()
        .enumerate()
        .map(|(i, new_id)| {
            (
                get_partition_affinity_group_id(table.id, *new_id),
                get_partition_affinity_group_id(table.id, old_ids[i]),
            )
        })
        .collect()
}

/// Go `affinityPolicyGroupIDs`: the IDs of the groups whose balance policy
/// ALTER TABLE ... AFFINITY_POLICY sets -- all the groups of the table, or
/// the groups of the named partitions.
pub fn affinity_policy_group_ids(
    table: &TableInfo,
    partition_names: &[CiString],
) -> Result<Vec<String>, DdlPlanError> {
    let Some(affinity) = table.affinity.as_ref() else {
        return Err(DdlPlanError::Source(
            tidb_dbterror::ERR_CANNOT_SET_AFFINITY_ON_TABLE
                .fast_gen_by_args(&["AFFINITY_POLICY".into(), "table without AFFINITY".into()]),
        ));
    };
    if partition_names.is_empty() {
        let groups = build_affinity_group_definitions(table, None).map_err(DdlPlanError::plain_refusal)?;
        let mut ids = collect_affinity_group_ids(&groups);
        ids.sort();
        return Ok(ids);
    }
    let level = affinity.read().level.clone();
    if level != "partition" {
        return Err(DdlPlanError::Source(tidb_dbterror::ERR_CANNOT_SET_AFFINITY_ON_TABLE.fast_gen_by_args(&[
            "AFFINITY_POLICY".into(),
            format!("partition of a table with AFFINITY='{level}'").into(),
        ])));
    }
    partition_names
        .iter()
        .map(|name| {
            tidb_table::partition_routing::find_partition_by_name(table, name.lowercase())
                .map(|partition_id| get_partition_affinity_group_id(table.id, partition_id))
                .map_err(DdlPlanError::Source)
        })
        .collect()
}

/// Go `errors.Annotate(err, ...)` over a PD balance-policy error: the
/// message the job reports, with the cause `errors.Cause` reads.
#[derive(Debug)]
pub struct AffinityPolicyError {
    /// The annotation, when Go annotates the error.
    annotation: Option<String>,
    /// Go `errors.Cause(err)`'s source.
    pub cause: PdHttpError,
}

impl std::fmt::Display for AffinityPolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.annotation {
            // Go `errors.Annotate(cause, message)`: "message: cause".
            Some(annotation) => write!(f, "{annotation}: {}", self.cause),
            None => self.cause.fmt(f),
        }
    }
}

impl AffinityPolicyError {
    /// Go `errors.Cause(err) == affinity.ErrPolicyNotSupported`.
    #[must_use]
    pub fn is_policy_not_supported(&self) -> bool {
        matches!(self.cause, PdHttpError::PolicyNotSupported(_))
    }

    /// Go `affinity.IsRetryablePolicyError(err)`.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        tidb_domain_affinity::is_retryable_policy_error(&self.cause)
    }

    /// Go `toTError(err)`: a coded cause stays coded (without the
    /// annotation); any other error is a plain one with the whole text.
    #[must_use]
    pub fn into_step_error(self) -> DdlPlanError {
        fn coded_cause(error: &PdHttpError) -> Option<&str> {
            match error {
                PdHttpError::Coded { message, .. } => Some(message),
                PdHttpError::Status { error, .. } => coded_cause(error),
                PdHttpError::Message(_) | PdHttpError::GroupNotFound(_) | PdHttpError::PolicyNotSupported(_) => None,
            }
        }
        match coded_cause(&self.cause).and_then(tidb_domain_infosync::pd_http::http_service_error) {
            Some(coded) => DdlPlanError::Source(coded),
            None => DdlPlanError::plain_refusal(self.to_string()),
        }
    }
}

/// Go `setAffinityPolicyInPD`: sets the balance policy of the groups of a
/// table in PD, which stores the policy only there.
pub fn set_affinity_policy_in_pd(
    table: &TableInfo,
    group_ids: &[String],
    policy: &str,
) -> Result<(), AffinityPolicyError> {
    tidb_ddl_logutil::ddl_logger().info(
        "setting the balance policy of affinity groups in PD",
        &[
            tidb_log::Field::new("tableID", tidb_log::Value::I64(table.id)),
            tidb_log::Field::new("policy", tidb_log::Value::Str(policy.to_owned())),
            tidb_log::Field::new(
                "groupCount",
                tidb_log::Value::I64(i64::try_from(group_ids.len()).unwrap_or(i64::MAX)),
            ),
        ],
    );
    let Err(cause) = tidb_domain_affinity::update_group_policies_with_retry(group_ids, policy) else {
        return Ok(());
    };
    let annotation = match &cause {
        PdHttpError::GroupNotFound(_) => {
            let level = table
                .affinity
                .as_ref()
                .map(|affinity| affinity.read().level.clone())
                .unwrap_or_default();
            Some(format!(
                "an affinity group of table {} does not exist in PD, and ALTER TABLE ... AFFINITY = '{level}' creates the missing groups",
                table.name.original()
            ))
        }
        PdHttpError::PolicyNotSupported(_) => None,
        _ => Some("failed to set the balance policy of affinity groups in PD".to_owned()),
    };
    Err(AffinityPolicyError { annotation, cause })
}

/// Go `deleteTableAffinityGroupsWithTimeout`: the deletion rollback and
/// post-commit cleanup run, after the step context may be cancelled. These
/// PD calls take no context.
pub fn delete_table_affinity_groups_with_timeout(
    table: &TableInfo,
    partition_defs: Option<&[PartitionDefinition]>,
) -> Result<(), String> {
    delete_table_affinity_groups(table, partition_defs)
}

/// Go `deleteTableAffinityGroups`.
fn delete_table_affinity_groups(
    table: &TableInfo,
    partition_defs: Option<&[PartitionDefinition]>,
) -> Result<(), String> {
    let groups = build_affinity_group_definitions(table, partition_defs)?;
    tidb_domain_affinity::delete_groups_with_retry(&collect_affinity_group_ids(&groups))
        .map_err(|error| error.to_string())
}

/// Go `partitionDefinitionsFromIDs`: an explicit list even when `ids` is
/// empty, since no list selects all of a table's partitions.
#[must_use]
pub fn partition_definitions_from_ids(ids: &[i64]) -> Vec<PartitionDefinition> {
    ids.iter()
        .map(|id| PartitionDefinition {
            id: *id,
            ..PartitionDefinition::default()
        })
        .collect()
}

/// Go `affinityGroupIDPrefix`: the group ID prefix of every affinity group
/// in `codec`'s namespace (classic, or the current NextGen keyspace).
#[must_use]
pub fn affinity_group_id_prefix(codec: &dyn tidb_ddl_label::LabelCodec) -> String {
    if tidb_ddl_label::use_keyspace_aware_rules(codec) {
        format!("_tidb_ks{}_", codec.keyspace_id())
    } else {
        "_tidb_".to_owned()
    }
}

/// Go `GetTableAffinityGroupID(codec, tableID)`.
fn table_group_id(codec: &dyn tidb_ddl_label::LabelCodec, table_id: i64) -> String {
    format!("{}t_{table_id}", affinity_group_id_prefix(codec))
}

/// Go `GetPartitionAffinityGroupID(codec, tableID, partitionID)`.
fn partition_group_id(codec: &dyn tidb_ddl_label::LabelCodec, table_id: i64, partition_id: i64) -> String {
    format!("{}pt_{table_id}_p{partition_id}", affinity_group_id_prefix(codec))
}

/// Go `ParseAffinityGroupID`: strictly parses a group ID of `codec`'s
/// namespace into (table ID, partition ID, is partition); `None` for other
/// keyspaces, other namespaces, non-`_tidb_` IDs, non-positive IDs, leading
/// zeros and trailing data.
#[must_use]
pub fn parse_affinity_group_id(codec: &dyn tidb_ddl_label::LabelCodec, group_id: &str) -> Option<(i64, i64, bool)> {
    let rest = group_id.strip_prefix(&affinity_group_id_prefix(codec))?;
    if let Some(raw_table_id) = rest.strip_prefix("t_") {
        let table_id = tidb_go_strconv::parse_int(raw_table_id, 10, 64).ok()?;
        return (table_id > 0 && table_group_id(codec, table_id) == group_id).then_some((table_id, 0, false));
    }
    let (raw_table_id, raw_partition_id) = rest.strip_prefix("pt_")?.split_once("_p")?;
    let table_id = tidb_go_strconv::parse_int(raw_table_id, 10, 64).ok()?;
    let partition_id = tidb_go_strconv::parse_int(raw_partition_id, 10, 64).ok()?;
    (table_id > 0 && partition_id > 0 && partition_group_id(codec, table_id, partition_id) == group_id)
        .then_some((table_id, partition_id, true))
}

/// Go `buildRetiredTableAffinityGroupIDs`.
fn build_retired_table_affinity_group_ids(
    codec: &dyn tidb_ddl_label::LabelCodec,
    affinity: &tidb_model::TableAffinityInfo,
    table_id: i64,
    partition_ids: &[i64],
) -> Vec<String> {
    if table_id == 0 {
        return Vec::new();
    }
    match affinity.level.as_str() {
        "table" => vec![table_group_id(codec, table_id)],
        "partition" => {
            let mut ids: Vec<String> =
                partition_ids.iter().map(|partition_id| partition_group_id(codec, table_id, *partition_id)).collect();
            ids.sort();
            ids
        }
        _ => Vec::new(),
    }
}

/// Go `jobHistoryTableAffinity`.
fn job_history_table_affinity(job: &tidb_model::Job) -> Option<tidb_model::TableAffinityInfo> {
    let history = job.binlog_info.as_ref()?;
    let table = history.read().table_info.clone()?;
    let affinity = table.read().affinity.as_ref().map(|affinity| affinity.read().clone());
    affinity
}

/// Go `inspectRetiredAffinityTargets`: a finished job, in memory only.
/// Single-table jobs give their retired group IDs; DROP DATABASE gives its
/// dropped physical IDs when the PD groups must be listed.
fn inspect_retired_affinity_targets(
    codec: &dyn tidb_ddl_label::LabelCodec,
    job: &tidb_model::Job,
) -> Result<(Vec<String>, Vec<i64>), String> {
    use tidb_model::ActionType;
    if !job.is_done() && !job.is_synced() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut job = job.clone();
    let partition_ids = |job: &mut tidb_model::Job, drop_table: bool| -> Result<Vec<i64>, String> {
        if drop_table {
            Ok(tidb_model::get_finished_drop_table_args(job)
                .map_err(|error| error.to_string())?
                .map(|args| args.read().old_partition_ids.clone())
                .unwrap_or_default())
        } else {
            Ok(tidb_model::get_finished_truncate_table_args(job)
                .map_err(|error| error.to_string())?
                .map(|args| args.read().old_partition_ids.get().snapshot())
                .unwrap_or_default())
        }
    };
    match job.type_ {
        ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => {
            let Some(affinity) = job_history_table_affinity(&job) else {
                return Ok((Vec::new(), Vec::new()));
            };
            let ids = partition_ids(&mut job, true)?;
            Ok((build_retired_table_affinity_group_ids(codec, &affinity, job.table_id, &ids), Vec::new()))
        }
        ActionType::ACTION_TRUNCATE_TABLE => {
            let Some(affinity) = job_history_table_affinity(&job) else {
                return Ok((Vec::new(), Vec::new()));
            };
            let ids = partition_ids(&mut job, false)?;
            Ok((build_retired_table_affinity_group_ids(codec, &affinity, job.table_id, &ids), Vec::new()))
        }
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
            let Some(affinity) = job_history_table_affinity(&job).filter(|affinity| affinity.level == "partition") else {
                return Ok((Vec::new(), Vec::new()));
            };
            let ids = partition_ids(&mut job, false)?;
            Ok((build_retired_table_affinity_group_ids(codec, &affinity, job.table_id, &ids), Vec::new()))
        }
        ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => {
            let args = tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args(&mut job)
                .map_err(|error| error.to_string())?
                .map(|args| args.read().clone())
                .unwrap_or_default();
            if !args.old_mview_has_affinity || args.old_mview_id == 0 {
                return Ok((Vec::new(), Vec::new()));
            }
            Ok((vec![table_group_id(codec, args.old_mview_id)], Vec::new()))
        }
        ActionType::ACTION_DROP_SCHEMA => {
            let Some(args) = tidb_model::get_finished_drop_schema_args(&mut job).map_err(|error| error.to_string())? else {
                return Ok((Vec::new(), Vec::new()));
            };
            let args = args.read();
            let dropped = args.all_dropped_table_ids.get().snapshot();
            if args.has_affinity_tables.get() == Some(false) || dropped.is_empty() {
                return Ok((Vec::new(), Vec::new()));
            }
            Ok((Vec::new(), dropped))
        }
        _ => Ok((Vec::new(), Vec::new())),
    }
}

/// Go `ResolveRetiredAffinityGroupIDs`: the PD affinity group IDs a finished
/// DDL job retired, for delete-range GC after the safe point. Single-table
/// DDLs rebuild the IDs from the job; DROP DATABASE skips PD when it
/// recorded no affinity table and otherwise lists the namespace's groups
/// once and keeps the dropped tables' (after the safe point an earlier
/// truncated partition of a dropped table is past the GC window too, so
/// partitions match by parent table).
///
/// # Errors
/// The job's arguments do not decode, or PD's listing fails.
pub fn resolve_retired_affinity_group_ids(
    codec: &dyn tidb_ddl_label::LabelCodec,
    job: &tidb_model::Job,
) -> Result<Vec<String>, String> {
    let (group_ids, dropped_schema_ids) = inspect_retired_affinity_targets(codec, job)?;
    if dropped_schema_ids.is_empty() {
        return Ok(group_ids);
    }
    resolve_drop_schema_affinity_group_ids(codec, &dropped_schema_ids, true)
}

/// Go `resolveDropSchemaAffinityGroupIDs`.
fn resolve_drop_schema_affinity_group_ids(
    codec: &dyn tidb_ddl_label::LabelCodec,
    all_dropped_table_ids: &[i64],
    match_parent_table: bool,
) -> Result<Vec<String>, String> {
    let groups = tidb_domain_affinity::get_groups_by_prefix(&affinity_group_id_prefix(codec))
        .map_err(|error| error.to_string())?;
    let dropped: std::collections::HashSet<i64> = all_dropped_table_ids.iter().copied().collect();
    let mut ids: Vec<String> = groups
        .into_keys()
        .filter(|group_id| match parse_affinity_group_id(codec, group_id) {
            Some((table_id, partition_id, true)) => {
                dropped.contains(&partition_id) || (match_parent_table && dropped.contains(&table_id))
            }
            Some((table_id, _, false)) => dropped.contains(&table_id),
            None => false,
        })
        .collect();
    ids.sort();
    Ok(ids)
}

/// Go `gcAffinityTopology`: what the TiDB server topology says about the
/// GC-based cleanup of retired affinity groups.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GcAffinityTopology {
    /// The topology could not be read or holds no complete set of eligible
    /// serving TiDB entries.
    Unknown,
    /// Every eligible serving TiDB advertises `gc_affinity_groups`.
    AllSupported,
    /// An eligible serving TiDB does not, and could hold GC leadership.
    HasIncompatible,
}

/// Go `checkGCAffinityTopology`.
fn check_gc_affinity_topology() -> (GcAffinityTopology, Option<String>) {
    let servers = match tidb_domain_serverinfo::serverinfo_syncer::get_all_server_info_global() {
        Ok(servers) => servers,
        Err(error) => return (GcAffinityTopology::Unknown, Some(error)),
    };
    let mut has_eligible_server = false;
    for server in servers.values() {
        if server.static_info.is_assumed() || server.static_info.is_disable_rpc() {
            continue;
        }
        has_eligible_server = true;
        if !server.static_info.gc_affinity_groups {
            return (GcAffinityTopology::HasIncompatible, None);
        }
    }
    if !has_eligible_server {
        return (GcAffinityTopology::Unknown, None);
    }
    (GcAffinityTopology::AllSupported, None)
}

/// Go `cleanupRetiredAffinityGroupsForMixedCluster`: deletes the groups a
/// done job retired right after its commit when the topology shows a
/// serving TiDB that does not GC affinity groups (an older GC leader would
/// finish the delete ranges without removing them). An unknown topology
/// keeps the groups for GC so RECOVER and FLASHBACK retain them and their
/// balance policies within the GC window.
pub(crate) fn cleanup_retired_affinity_groups_for_mixed_cluster(job: &tidb_model::Job) {
    cleanup_retired_affinity_groups_with_check(job, check_gc_affinity_topology);
}

/// Go `cleanupRetiredAffinityGroupsWithCheck`.
pub(crate) fn cleanup_retired_affinity_groups_with_check(
    job: &tidb_model::Job,
    check_topology: impl FnOnce() -> (GcAffinityTopology, Option<String>),
) {
    let codec = tidb_ddl_label::CodecV1;
    let warn = |message: &str, error: String| {
        tidb_ddl_logutil::ddl_logger().warn(
            message,
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
                tidb_log::Field::new("error", tidb_log::Value::Str(error)),
            ],
        );
    };
    let (mut group_ids, dropped_schema_ids) = match inspect_retired_affinity_targets(&codec, job) {
        Ok(targets) => targets,
        Err(error) => return warn("failed to inspect job args for post-commit affinity cleanup", error),
    };
    if group_ids.is_empty() && dropped_schema_ids.is_empty() {
        return;
    }
    match check_topology() {
        (GcAffinityTopology::AllSupported, _) => return,
        (GcAffinityTopology::Unknown, error) => {
            return warn(
                "unknown TiDB topology, keep retired affinity groups for GC after the safe point",
                error.unwrap_or_default(),
            )
        }
        (GcAffinityTopology::HasIncompatible, _) => {}
    }
    if !dropped_schema_ids.is_empty() {
        // Scope the post-commit DROP DATABASE cleanup strictly to the
        // physical IDs this drop retired, so earlier truncated partitions
        // still inside the GC window keep their groups for FLASHBACK/RECOVER.
        group_ids = match resolve_drop_schema_affinity_group_ids(&codec, &dropped_schema_ids, false) {
            Ok(ids) => ids,
            Err(error) => return warn("failed to resolve retired affinity groups during rolling upgrade", error),
        };
    }
    if let Err(error) = tidb_domain_affinity::delete_groups_with_retry(&group_ids) {
        warn("failed to delete retired affinity groups during rolling upgrade", error.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(id: i64, level: &str, partitions: &[i64]) -> TableInfo {
        let mut table = TableInfo {
            id,
            name: tidb_ast::CiString::new("t".to_owned()),
            ..TableInfo::default()
        };
        table.affinity = tidb_model::new_table_affinity_info_with_level(level)
            .unwrap()
            .map(tidb_model::GoShared::new);
        if !partitions.is_empty() {
            let definitions = partitions
                .iter()
                .map(|id| PartitionDefinition {
                    id: *id,
                    ..PartitionDefinition::default()
                })
                .collect();
            table.partition = Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
                enable: true,
                definitions: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(definitions),
                ..tidb_model::PartitionInfo::default()
            }));
        }
        table
    }

    #[test]
    fn table_level_is_one_group_over_the_table() {
        let groups = build_affinity_group_definitions(&table(42, "table", &[]), None).unwrap();
        assert_eq!(groups.keys().collect::<Vec<_>>(), ["_tidb_t_42"]);
        assert_eq!(
            groups["_tidb_t_42"],
            vec![build_affinity_group_key_range(42)]
        );
    }

    #[test]
    fn partition_level_is_one_group_per_partition() {
        let groups =
            build_affinity_group_definitions(&table(42, "partition", &[43, 44]), None).unwrap();
        assert_eq!(
            groups.keys().collect::<Vec<_>>(),
            ["_tidb_pt_42_p43", "_tidb_pt_42_p44"]
        );
        let only = [PartitionDefinition {
            id: 44,
            ..PartitionDefinition::default()
        }];
        let groups =
            build_affinity_group_definitions(&table(42, "partition", &[43, 44]), Some(&only))
                .unwrap();
        assert_eq!(groups.keys().collect::<Vec<_>>(), ["_tidb_pt_42_p44"]);
    }

    #[test]
    fn no_affinity_is_no_group_and_partition_level_needs_partitions() {
        assert!(
            build_affinity_group_definitions(&TableInfo::default(), None)
                .unwrap()
                .is_empty()
        );
        assert!(build_affinity_group_definitions(&table(42, "partition", &[]), None).is_err());
    }

    /// Go master `TestParseAffinityGroupID` (6cc48a0c639), classic codec.
    #[test]
    fn test_parse_affinity_group_id() {
        let codec = tidb_ddl_label::CodecV1;
        let max = i64::MAX;
        assert_eq!(parse_affinity_group_id(&codec, &get_table_affinity_group_id(123)), Some((123, 0, false)));
        assert_eq!(parse_affinity_group_id(&codec, &get_partition_affinity_group_id(123, 456)), Some((123, 456, true)));
        assert_eq!(parse_affinity_group_id(&codec, &get_partition_affinity_group_id(max, max)), Some((max, max, true)));
        for invalid in [
            "",
            "_tidb_",
            "_tidb_t_",
            "_tidb_t_0",
            "_tidb_t_-1",
            "_tidb_t_+1",
            "_tidb_t_01",
            "_tidb_t_1_extra",
            "_tidb_t_9223372036854775808",
            "_tidb_pt_1",
            "_tidb_pt_1_p0",
            "_tidb_pt_0_p1",
            "_tidb_pt_01_p2",
            "_tidb_pt_1_p02",
            "_tidb_pt_1_p2_p3",
            "_tidb_pt_1_p-2",
            "custom_group_1",
            "user_t_123",
        ] {
            assert_eq!(parse_affinity_group_id(&codec, invalid), None, "{invalid}");
        }
    }

    fn finished_job(job_type: tidb_model::ActionType, table_id: i64, affinity: Option<&str>) -> tidb_model::Job {
        let mut job = tidb_model::Job::default();
        job.version = tidb_model::JobVersion::V2;
        job.id = 1;
        job.type_ = job_type;
        job.table_id = table_id;
        job.binlog_info = Some(tidb_model::GoShared::new(tidb_model::HistoryInfo::default()));
        let info = TableInfo {
            id: table_id,
            affinity: affinity.and_then(|level| tidb_model::new_table_affinity_info_with_level(level).unwrap()).map(tidb_model::GoShared::new),
            ..TableInfo::default()
        };
        job.finish_table_job(tidb_model::JobState::DONE, tidb_model::SchemaState::NONE, 1, Some(tidb_model::GoShared::new(info)));
        job
    }

    fn round_trip(mut job: tidb_model::Job) -> tidb_model::Job {
        let bytes = job.encode(true).unwrap();
        let mut decoded = tidb_model::Job::default();
        decoded.decode(&bytes).unwrap();
        decoded
    }

    /// Go master `TestResolveDropTableAffinityGroupIDs` and the retired
    /// targets of TRUNCATE, TRUNCATE PARTITION and DROP DATABASE.
    #[test]
    fn test_inspect_retired_affinity_targets() {
        let codec = tidb_ddl_label::CodecV1;
        let mut drop_partitioned = finished_job(tidb_model::ActionType::ACTION_DROP_TABLE, 20, Some("partition"));
        drop_partitioned.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropTableArgs {
            old_partition_ids: vec![22, 21],
            ..Default::default()
        })));
        assert_eq!(
            resolve_retired_affinity_group_ids(&codec, &round_trip(drop_partitioned)).unwrap(),
            [get_partition_affinity_group_id(20, 21), get_partition_affinity_group_id(20, 22)]
        );
        let mut drop_plain = finished_job(tidb_model::ActionType::ACTION_DROP_TABLE, 30, None);
        drop_plain.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropTableArgs::default())));
        assert!(resolve_retired_affinity_group_ids(&codec, &round_trip(drop_plain)).unwrap().is_empty());

        let mut truncate = finished_job(tidb_model::ActionType::ACTION_TRUNCATE_TABLE, 40, Some("table"));
        truncate.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::TruncateTableArgs::default())));
        assert_eq!(resolve_retired_affinity_group_ids(&codec, &round_trip(truncate)).unwrap(), [get_table_affinity_group_id(40)]);

        // TRUNCATE PARTITION of a table-level table retires no group.
        let mut truncate_partition = finished_job(tidb_model::ActionType::ACTION_TRUNCATE_TABLE_PARTITION, 50, Some("table"));
        truncate_partition.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::TruncateTableArgs {
            old_partition_ids: tidb_model::GoField::new(vec![51_i64].into()),
            ..Default::default()
        })));
        assert!(resolve_retired_affinity_group_ids(&codec, &round_trip(truncate_partition)).unwrap().is_empty());

        // DROP DATABASE without affinity tables asks PD nothing.
        let mut drop_db = tidb_model::Job::default();
        drop_db.version = tidb_model::JobVersion::V2;
        drop_db.type_ = tidb_model::ActionType::ACTION_DROP_SCHEMA;
        drop_db.state = tidb_model::JobState::DONE;
        drop_db.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropSchemaArgs {
            all_dropped_table_ids: tidb_model::GoField::new(vec![60_i64].into()),
            has_affinity_tables: tidb_model::GoField::new(Some(false)),
            ..Default::default()
        })));
        assert_eq!(inspect_retired_affinity_targets(&codec, &round_trip(drop_db)).unwrap(), (Vec::new(), Vec::new()));

        // An unfinished job retires nothing.
        let mut running = finished_job(tidb_model::ActionType::ACTION_TRUNCATE_TABLE, 70, Some("table"));
        running.state = tidb_model::JobState::RUNNING;
        assert_eq!(inspect_retired_affinity_targets(&codec, &running).unwrap(), (Vec::new(), Vec::new()));
    }

    /// Go master `cleanupRetiredAffinityGroupsWithCheck`: only a topology
    /// with an incompatible TiDB deletes the retired groups post-commit.
    #[test]
    fn test_cleanup_retired_affinity_groups_with_check() {
        tidb_domain_affinity::init_manager(None);
        let group = get_table_affinity_group_id(80);
        let groups: AffinityGroups = [(group.clone(), Vec::new())].into_iter().collect();
        let mut truncate = finished_job(tidb_model::ActionType::ACTION_TRUNCATE_TABLE, 80, Some("table"));
        truncate.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::TruncateTableArgs::default())));
        let job = round_trip(truncate);
        let held = || tidb_domain_affinity::get_groups(&[group.clone()]).unwrap().contains_key(&group);
        tidb_domain_affinity::create_groups_if_not_exists(&groups).unwrap();
        for topology in [GcAffinityTopology::AllSupported, GcAffinityTopology::Unknown] {
            cleanup_retired_affinity_groups_with_check(&job, || (topology, None));
            assert!(held(), "{topology:?} keeps the group for GC");
        }
        cleanup_retired_affinity_groups_with_check(&job, || (GcAffinityTopology::HasIncompatible, None));
        assert!(!held(), "an incompatible GC leader deletes it now");
    }

}
