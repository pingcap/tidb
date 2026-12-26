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

//! `SHOW TABLE ... [PARTITION (...)] [INDEX ...] REGIONS | DISTRIBUTIONS`.
//!
//! Go builds the answer in `ShowExec.fetchShowTableRegions`
//! (`pkg/executor/show.go`) from `getTableRegions` / `getTableIndexRegions`
//! (`pkg/executor/split.go`): for every physical table, the regions covering
//! its record range and then each index range, de-duplicated by region id,
//! each key rendered by `regionKeyDecoder`. The regions come from the store's
//! region cache and PD ([`tidb_kv::region_map::RegionStore`]).

use std::collections::HashSet;

use tidb_table::tables::TableCommon;
use tidb_domain_infosync::region::PlacementScheduleState;
use tidb_kv::region_map::{RegionMeta, RegionStore};
use crate::show::placement::{fetch_schedule_state, ScheduleStates};
use crate::{SessionExtendedInfoSchema, DriverError, MysqlError, TableEntry};
use tidb_codec::decode_int;
use tidb_datatype::Datum;
use tidb_hack::GoCaseCompare;
use tidb_hack::GoToLower;
use tidb_model::PlacementSettings;

/// The table a `SHOW TABLE` statement names, reduced to what Go's region
/// listing reads of its `TableInfo`.
struct Target<'a> {
    name: String,
    id: i64,
    /// `None` for a view, a sequence or a memory table, which have an id and
    /// nothing else.
    table: Option<&'a TableCommon>,
}

fn resolve<'a>(
    catalog: &'a SessionExtendedInfoSchema,
    database: &str,
    table_name: &str,
    what: &'static str,
) -> Result<Target<'a>, DriverError> {
    let Some(entry) = catalog.table_in(database, table_name) else {
        return Err(DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&table_name).into()]),
        ));
    };
    let target = match entry {
        TableEntry::Kv(table) => Target {
            name: match table.name() {
                name if name.is_empty() => table_name.to_owned(),
                name => name,
            },
            id: table.table_id(),
            table: Some(table),
        },
        TableEntry::View(view) => Target {
            name: table_name.to_owned(),
            id: view.read().id,
            table: None,
        },
        TableEntry::Sequence(sequence) => Target {
            name: table_name.to_owned(),
            id: sequence.id,
            table: None,
        },
    };
    if target.table.is_some_and(TableCommon::is_temporary) {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&[what.into()]),
        ));
    }
    Ok(target)
}

/// The physical ids the statement covers, and whether a global index makes the
/// logical table's own id part of them. Go `fetchShowTableRegions` and
/// `fetchShowDistributions` share this resolution of `PARTITION (...)`.
fn physical_ids(
    target: &Target<'_>,
    partitions: &[String],
) -> Result<(Vec<i64>, bool), DriverError> {
    let Some(pi) = target.table.and_then(|table| table.read_meta().get_partition_info()) else {
        if !partitions.is_empty() {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            ));
        }
        return Ok((vec![target.id], false));
    };
    let definitions = pi.read().definitions.snapshot();
    let mut ids = Vec::new();
    for name in partitions {
        let definition = definitions
            .iter()
            .find(|definition| definition.name.lowercase().go_equal_fold(&name.go_to_lower()))
            .ok_or_else(|| {
                DriverError::from(
                    tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(
                        &[name.go_to_lower().into(), target.name.clone().into()],
                    ),
                )
            })?;
        ids.push(definition.id);
    }
    if ids.is_empty() {
        ids = definitions
            .iter()
            .map(|definition| definition.id)
            .collect();
    }
    let has_global_index = target
        .table
        .is_some_and(|table| table.indexes().iter().any(|index| index.read().global));
    Ok((ids, has_global_index))
}

/// One region of the listing, with the physical table that first reached it.
struct Row {
    region: RegionMeta,
    start: String,
    end: String,
    physical_id: i64,
}

/// Go `regionKeyDecoder`.
struct KeyDecoder {
    physical_id: i64,
    table_prefix: Vec<u8>,
    record_prefix: Vec<u8>,
    index_prefix: Vec<u8>,
    index_id: i64,
    unsigned_int_handle: bool,
}

impl KeyDecoder {
    fn decode(&self, key: &[u8]) -> String {
        let id = self.physical_id;
        if !self.index_prefix.is_empty() && key.starts_with(&self.index_prefix) {
            return format!(
                "t_{id}_i_{}_{}",
                self.index_id,
                tidb_goruntime::go_hex::encode_to_string(&key[self.index_prefix.len()..])
            );
        }
        if !self.record_prefix.is_empty() && key.starts_with(&self.record_prefix) {
            if self.record_prefix.len() == key.len() {
                return format!("t_{id}_r");
            }
            let rest = &key[self.record_prefix.len()..];
            if rest.len() == 8 {
                if let Ok((_, handle)) = decode_int(rest) {
                    return if self.unsigned_int_handle {
                        format!("t_{id}_r_{}", handle as u64)
                    } else {
                        format!("t_{id}_r_{handle}")
                    };
                }
            }
            return format!("t_{id}_r_{}", tidb_goruntime::go_hex::encode_to_string(rest));
        }
        if !self.table_prefix.is_empty() && key.starts_with(&self.table_prefix) {
            let rest = &key[self.table_prefix.len()..];
            let Some(rest) = rest.strip_prefix(b"_i") else {
                return format!("t_{id}_{}", tidb_goruntime::go_hex::encode_to_string(rest));
            };
            if let Ok((tail, index_id)) = decode_int(rest) {
                return format!("t_{id}_i_{index_id}_{}", tidb_goruntime::go_hex::encode_to_string(tail));
            }
            return format!("t_{id}_i__{}", tidb_goruntime::go_hex::encode_to_string(rest));
        }
        if let Some(rest) = key.strip_prefix(b"t") {
            if let Ok((tail, table_id)) = decode_int(rest) {
                return format!("t_{table_id}_{}", tidb_goruntime::go_hex::encode_to_string(tail));
            }
            return format!("t_{}", tidb_goruntime::go_hex::encode_to_string(rest));
        }
        tidb_goruntime::go_hex::encode_to_string(key)
    }
}

/// Go `getRegionMeta`: the regions not seen yet, with their keys decoded.
fn collect(
    store: &dyn RegionStore,
    range: (Vec<u8>, Vec<u8>),
    decoder: &KeyDecoder,
    seen: &mut HashSet<u64>,
    rows: &mut Vec<Row>,
) -> Result<(), DriverError> {
    let regions = store
        .load_regions_in_key_range(&range.0, &range.1)
        .map_err(|error| DriverError::Mysql(MysqlError::unknown(error)))?;
    for region in regions {
        if !seen.insert(region.id) {
            continue;
        }
        rows.push(Row {
            start: decoder.decode(&region.start_key),
            end: decoder.decode(&region.end_key),
            region,
            physical_id: decoder.physical_id,
        });
    }
    Ok(())
}

/// Go `getPhysicalTableRegions`: the record range, then every index range.
fn table_regions(
    store: &dyn RegionStore,
    target: &Target<'_>,
    physical_id: i64,
    seen: &mut HashSet<u64>,
    rows: &mut Vec<Row>,
) -> Result<(), DriverError> {
    let decoder = |index_prefix: Vec<u8>, index_id: i64| KeyDecoder {
        physical_id,
        table_prefix: tidb_tablecodec::table_key::gen_table_prefix(physical_id),
        record_prefix: tidb_tablecodec::table_key::gen_table_record_prefix(physical_id),
        index_prefix,
        index_id,
        unsigned_int_handle: target.table.is_some_and(TableCommon::unsigned_pk_handle),
    };
    collect(
        store,
        tidb_tablecodec::table_key::get_table_handle_key_range(physical_id),
        &decoder(Vec::new(), 0),
        seen,
        rows,
    )?;
    for index in target.table.map_or(&[][..], TableCommon::indexes) {
        collect(
            store,
            tidb_tablecodec::get_table_index_key_range(physical_id, index.read().id),
            &decoder(
                tidb_tablecodec::table_key::encode_table_index_prefix(physical_id, index.read().id),
                index.read().id,
            ),
            seen,
            rows,
        )?;
    }
    Ok(())
}

/// Go `getPhysicalIndexRegions`.
fn index_regions(
    store: &dyn RegionStore,
    index_id: i64,
    physical_id: i64,
    seen: &mut HashSet<u64>,
    rows: &mut Vec<Row>,
) -> Result<(), DriverError> {
    let index_prefix = tidb_tablecodec::table_key::encode_table_index_prefix(physical_id, index_id);
    let decoder = KeyDecoder {
        physical_id,
        table_prefix: tidb_tablecodec::table_key::gen_table_prefix(physical_id),
        record_prefix: tidb_tablecodec::table_key::gen_table_record_prefix(physical_id),
        index_prefix,
        index_id,
        unsigned_int_handle: false,
    };
    collect(
        store,
        tidb_tablecodec::get_table_index_key_range(physical_id, index_id),
        &decoder,
        seen,
        rows,
    )
}

/// Go `getPolicyPlacement`.
pub fn get_policy_placement(
    catalog: &SessionExtendedInfoSchema,
    policy: Option<&tidb_model::PolicyRefInfo>,
) -> Result<Option<PlacementSettings>, DriverError> {
    let Some(policy) = policy else {
        return Ok(None);
    };
    let Some(found) = catalog.policy(policy.name.original()) else {
        return Err(DriverError::Mysql(MysqlError::unknown(&format!(
            "Policy with name '{}' not found",
            policy.name.original()
        ))));
    };
    Ok(found
        .placement_settings
        .as_ref()
        .map(|settings| settings.read().clone()))
}

/// Go `fetchSchedulingInfo`: each physical id's placement, as the listing
/// prints it. A partition without a policy of its own inherits the table's.
fn scheduling(
    catalog: &SessionExtendedInfoSchema,
    target: &Target<'_>,
) -> Result<std::collections::HashMap<i64, (PlacementSettings, PlacementScheduleState)>, DriverError> {
    let table_placement =
        get_policy_placement(catalog, target.table.and_then(TableCommon::placement_policy).as_ref())?;
    let mut schedule_state = ScheduleStates::new();
    let mut by_id = std::collections::HashMap::new();
    match target.table.and_then(|table| table.read_meta().get_partition_info()) {
        Some(pi) => {
            for definition in pi.read().definitions.snapshot() {
                let state = fetch_schedule_state(&mut schedule_state, definition.id)?;
                let policy = definition
                    .placement_policy_ref
                    .as_ref()
                    .map(|reference| reference.read().clone());
                let placement = get_policy_placement(catalog, policy.as_ref())?
                    .or_else(|| table_placement.clone());
                if let Some(placement) = placement {
                    by_id.insert(definition.id, (placement, state));
                }
            }
        }
        None => {
            let state = fetch_schedule_state(&mut schedule_state, target.id)?;
            if let Some(placement) = table_placement {
                by_id.insert(target.id, (placement, state));
            }
        }
    }
    Ok(by_id)
}

/// The rows of `SHOW TABLE <table> [PARTITION (...)] [INDEX <index>] REGIONS`.
///
/// `table_path` is the statement's name, `[table]` or `[database, table]`,
/// resolved against `current_database` as Go's planner does.
pub fn show_table_regions(
    catalog: &SessionExtendedInfoSchema,
    store: &dyn RegionStore,
    database: &str,
    table_name: &str,
    partitions: &[String],
    index: Option<&str>,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let target = resolve(catalog, database, table_name, "show table regions")?;
    let (mut physical_ids, has_global_index) = physical_ids(&target, partitions)?;
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    match index.filter(|name| !name.is_empty()) {
        Some(name) => {
            let found = target.table.and_then(|table| {
                table
                    .indexes()
                    .iter()
                    .find(|index| index.read().name.original().go_lower_eq(name))
            });
            let Some(found) = found else {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST.gen_with_stack_by_args(
                        &[name.to_owned().into(), target.name.clone().into()],
                    ),
                ));
            };
            if found.read().global {
                physical_ids = vec![target.id];
            }
            for physical_id in physical_ids {
                index_regions(store, found.read().id, physical_id, &mut seen, &mut rows)?;
            }
        }
        None => {
            if has_global_index {
                physical_ids.insert(0, target.id);
            }
            for physical_id in physical_ids {
                table_regions(store, &target, physical_id, &mut seen, &mut rows)?;
            }
        }
    }
    // Go `checkRegionsStatus`: whether PD is scattering each region.
    for row in &mut rows {
        row.region.scattering = store
            .check_region_in_scattering(row.region.id)
            .map_err(|error| DriverError::Mysql(MysqlError::unknown(error)))?;
    }
    let placements = scheduling(catalog, &target)?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let (constraints, state) = match placements.get(&row.physical_id) {
                Some((placement, state)) => (placement.to_string(), state.to_string()),
                None => (String::new(), String::new()),
            };
            vec![
                Datum::UInt(row.region.id),
                Datum::Bytes(row.start.into_bytes()),
                Datum::Bytes(row.end.into_bytes()),
                Datum::UInt(row.region.peer_id),
                Datum::UInt(row.region.store_id),
                Datum::Bytes(
                    row.region
                        .peers
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                        .into_bytes(),
                ),
                Datum::Int(i64::from(row.region.scattering)),
                Datum::UInt(row.region.written_bytes),
                Datum::UInt(row.region.read_bytes),
                Datum::Int(row.region.approximate_size),
                Datum::Int(row.region.approximate_keys),
                Datum::Bytes(constraints.into_bytes()),
                Datum::Bytes(state.into_bytes()),
            ]
        })
        .collect())
}

/// `SHOW TABLE <table> [PARTITION (...)] DISTRIBUTIONS`: Go asks PD's HTTP API
/// (`infosync.GetRegionDistributionByKeyRange`), which a store without PD does
/// not have. The statement still validates the table and partitions first.
pub fn show_table_distributions(
    catalog: &SessionExtendedInfoSchema,
    database: &str,
    table_name: &str,
    partitions: &[String],
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let target = resolve(catalog, database, table_name, "show table distributions")?;
    let (physical_ids, _) = physical_ids(&target, partitions)?;
    // Go: the named partitions (lowercased) or every definition, else the
    // table's own lowercased name.
    let partition_names: Vec<String> = match target.table.and_then(|table| table.read_meta().get_partition_info()) {
        Some(pi) if partitions.is_empty() => pi
            .read()
            .definitions
            .snapshot()
            .iter()
            .map(|definition| definition.name.lowercase().to_owned())
            .collect(),
        Some(_) => partitions.iter().map(|name| name.go_to_lower()).collect(),
        None => vec![target.name.go_to_lower()],
    };
    let mut rows = Vec::new();
    for (pid, partition_name) in physical_ids.into_iter().zip(partition_names) {
        let mut start_key = Vec::new();
        tidb_codec::encode_bytes(&mut start_key, &tidb_tablecodec::table_key::gen_table_prefix(pid));
        let mut end_key = Vec::new();
        tidb_codec::encode_bytes(&mut end_key, &tidb_tablecodec::table_key::gen_table_prefix(pid + 1));
        // todo: support engine type
        let resp = tidb_domain_infosync::region::get_region_distribution_by_key_range(&start_key, &end_key, "")
            .map_err(|error| DriverError::Mysql(MysqlError::unknown(error)))?;
        // Go `fillDistributionsToChunk`.
        for dis in resp.region_distributions {
            rows.push(vec![
                Datum::new_string_datum(partition_name.as_str()),
                Datum::UInt(dis.store_id),
                Datum::new_string_datum(dis.engine_type.as_str()),
                Datum::Int(dis.region_leader_count),
                Datum::Int(dis.region_peer_count),
                Datum::UInt(dis.region_write_bytes),
                Datum::UInt(dis.region_write_keys),
                Datum::UInt(dis.region_write_query),
                Datum::UInt(dis.region_leader_read_bytes),
                Datum::UInt(dis.region_leader_read_keys),
                Datum::UInt(dis.region_leader_read_query),
                Datum::UInt(dis.region_peer_read_bytes),
                Datum::UInt(dis.region_peer_read_keys),
                Datum::UInt(dis.region_peer_read_query),
            ]);
        }
    }
    Ok(rows)
}
