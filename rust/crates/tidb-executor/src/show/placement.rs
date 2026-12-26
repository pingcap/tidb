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

//! The rows of `SHOW PLACEMENT [FOR DATABASE | TABLE | PARTITION]`, from Go's
//! `executor/show_placement.go`.
//!
//! The scheduling state of every object is what `infosync.GetReplicationState`
//! answers for its key range; a table's also covers its partitions and a
//! database's all its tables.

use std::collections::HashMap;

use tidb_datatype::Datum;
use tidb_domain_infosync::region::{get_replication_state, PlacementScheduleState};
use crate::show_regions::get_policy_placement;
use crate::{SessionExtendedInfoSchema, TableEntry};
use tidb_hack::GoCaseCompare;
use tidb_model::PlacementSettings;

use crate::DriverError;

/// Go's `map[int64]infosync.PlacementScheduleState`: the state of each
/// physical table a statement asked PD about.
pub type ScheduleStates = HashMap<i64, PlacementScheduleState>;

/// Go `fetchScheduleState`: the state of one physical table's key range,
/// asked once per statement.
pub fn fetch_schedule_state(schedule_state: &mut ScheduleStates, id: i64) -> Result<PlacementScheduleState, DriverError> {
    if let Some(state) = schedule_state.get(&id) {
        return Ok(*state);
    }
    let table_key = |id: i64| {
        let mut key = Vec::new();
        tidb_codec::encode_bytes(&mut key, &tidb_tablecodec::table_key::gen_table_prefix(id));
        key
    };
    let schedule = replication_state(&table_key(id), &table_key(id + 1))?;
    schedule_state.insert(id, schedule);
    Ok(schedule)
}

/// Go `infosync.GetReplicationState` with the executor's error.
pub fn replication_state(start_key: &[u8], end_key: &[u8]) -> Result<PlacementScheduleState, DriverError> {
    let pd_error = |error| DriverError::Mysql(crate::MysqlError::unknown(error));
    let syncer = tidb_domain_infosync::info_syncer::get();
    if let Some(codec) = syncer.codec().filter(|_| tidb_config_kerneltype::is_next_gen()) {
        let raw = |key: &[u8]| {
            if key.is_empty() {
                return Ok(Vec::new());
            }
            tidb_codec::decode_bytes(key).map(|(_, raw)| raw).map_err(|err| pd_error(err.to_string()))
        };
        let (start, end) = codec.encode_region_range(&raw(start_key)?, &raw(end_key)?);
        return get_replication_state(&start, &end).map_err(pd_error);
    }
    get_replication_state(start_key, end_key).map_err(pd_error)
}

/// Go `fetchTableScheduleState`: the least complete state of the table's own
/// range and its partitions', which are asked only while it is scheduled. A
/// view and a sequence have an own range too.
fn fetch_table_schedule_state(
    schedule_state: &mut ScheduleStates,
    entry: &TableEntry,
) -> Result<PlacementScheduleState, DriverError> {
    let (id, partition_info) = match entry {
        TableEntry::Kv(table) => (table.table_id(), table.read_meta().get_partition_info()),
        TableEntry::View(view) => (view.read().id, None),
        TableEntry::Sequence(sequence) => (sequence.id, None),
    };
    let mut state = fetch_schedule_state(schedule_state, id)?;
    let definitions = partition_info.map(|pi| pi.read().definitions.snapshot());
    for definition in definitions.iter().flatten() {
        if state != PlacementScheduleState::Scheduled {
            break;
        }
        state = state.min(fetch_schedule_state(schedule_state, definition.id)?);
    }
    Ok(state)
}

/// Go `fetchDBScheduleState`: the least complete state of the database's
/// tables, scheduled when it has none.
fn fetch_db_schedule_state(
    catalog: &SessionExtendedInfoSchema,
    schedule_state: &mut ScheduleStates,
    database: &str,
) -> Result<PlacementScheduleState, DriverError> {
    let mut state = PlacementScheduleState::Scheduled;
    for table_name in catalog.table_names(database).unwrap_or_default() {
        let Some(entry) = catalog.table_in(database, &table_name) else {
            continue;
        };
        state = state.min(fetch_table_schedule_state(schedule_state, entry)?);
        if state != PlacementScheduleState::Scheduled {
            break;
        }
    }
    Ok(state)
}

/// One `Target | Placement | Scheduling_State` row.
pub fn row(target: String, placement: &PlacementSettings, state: PlacementScheduleState) -> Vec<Datum> {
    vec![
        Datum::Bytes(target.into_bytes()),
        Datum::Bytes(placement.to_string().into_bytes()),
        Datum::Bytes(state.to_string().into_bytes()),
    ]
}

/// One table's placement rows, which Go builds table first and its
/// partitions after (`fetchAllTablePlacements`): the table's own row, then
/// each partition's.
pub fn table_rows(
    catalog: &SessionExtendedInfoSchema,
    schedule_state: &mut ScheduleStates,
    database: &str,
    entry: &TableEntry,
    table_name: &str,
) -> Result<(Option<Vec<Datum>>, Vec<Vec<Datum>>), DriverError> {
    let TableEntry::Kv(table) = entry else {
        return Ok((None, Vec::new()));
    };
    let table_placement = get_policy_placement(catalog, table.placement_policy().as_ref())?;
    let own = match &table_placement {
        Some(placement) => {
            let state = fetch_table_schedule_state(schedule_state, entry)?;
            Some(row(format!("TABLE {database}.{table_name}"), placement, state))
        }
        None => None,
    };
    let mut rows = Vec::new();
    if let Some(pi) = table.read_meta().get_partition_info() {
        for definition in pi.read().definitions.snapshot() {
            let policy = definition
                .placement_policy_ref
                .as_ref()
                .map(|reference| reference.read().clone());
            let placement = get_policy_placement(catalog, policy.as_ref())?
                .or_else(|| table_placement.clone());
            if let Some(placement) = placement {
                rows.push(row(
                    format!(
                        "TABLE {database}.{table_name} PARTITION {}",
                        definition.name
                    ),
                    &placement,
                    fetch_schedule_state(schedule_state, definition.id)?,
                ));
            }
        }
    }
    Ok((own, rows))
}

/// The schema's own placement row, if it has a policy.
pub fn database_rows(
    catalog: &SessionExtendedInfoSchema,
    schedule_state: &mut ScheduleStates,
    database: &str,
) -> Result<Option<Vec<Datum>>, DriverError> {
    let Some(placement) = get_policy_placement(catalog, catalog.database_placement_policy(database).as_ref())?
    else {
        return Ok(None);
    };
    let state = fetch_db_schedule_state(catalog, schedule_state, database)?;
    Ok(Some(row(format!("DATABASE {database}"), &placement, state)))
}

/// The table `SHOW PLACEMENT FOR TABLE | PARTITION` names, with the schema and
/// table names as the catalog stores them.
pub fn placement_table<'a>(
    catalog: &'a SessionExtendedInfoSchema,
    database: &str,
    table_name: &str,
) -> Result<(String, String, &'a TableEntry), DriverError> {
    let missing = || {
        DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&table_name).into()]),
        )
    };
    let Some(entry) = catalog.table_in(database, table_name) else {
        return Err(missing());
    };
    let stored_database = catalog
        .database_names()
        .into_iter()
        .find(|name| name.go_lower_eq(database))
        .unwrap_or_else(|| database.to_owned());
    let stored_table = match entry {
        TableEntry::Kv(table) if !table.name().is_empty() => table.name().to_owned(),
        _ => table_name.to_owned(),
    };
    Ok((stored_database, stored_table, entry))
}

/// Go `fetchRangesPlacementPlocy`: the `global`, then the `meta` range, when
/// a policy holds it (`infosync.GetReplicationState` is PENDING without
/// PD), whose settings `settings_of` reads from the catalog. Then the
/// unqualified global bundle a Go or older node left in PD, which on a
/// next-generation kernel still places every keyspace's keys until the
/// operator removes it (multi-keyspace design §6.2); its policy may be
/// another keyspace's, and then the row names it.
///
/// # Errors
/// PD's, the catalog's, or a range policy the catalog does not have.
pub fn range_rows(
    settings_of: &mut dyn FnMut(&str) -> Result<Option<String>, DriverError>,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let pd_error = |error| DriverError::Mysql(crate::MysqlError::unknown(error));
    let mut rows = Vec::new();
    for range_bundle_id in [
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL,
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_META,
    ] {
        let policy_name =
            tidb_ddl::cluster_ddl::placement_policy::get_range_placement_policy_name(range_bundle_id).map_err(pd_error)?;
        if policy_name.is_empty() {
            continue;
        }
        let Some(settings) = settings_of(&policy_name)? else {
            return Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                "Policy with name '{policy_name}' not found"
            ))));
        };
        let (start, end) = tidb_placement::get_range_start_and_end_key_hex(range_bundle_id);
        let state = replication_state(
            &tidb_goruntime::go_hex::decode_string(&start).unwrap_or_default(),
            &tidb_goruntime::go_hex::decode_string(&end).unwrap_or_default(),
        )?;
        rows.push(range_row(format!("RANGE {range_bundle_id}"), settings, state));
    }
    let legacy_policy =
        tidb_ddl::cluster_ddl::placement_policy::get_legacy_global_placement_policy_name().map_err(pd_error)?;
    if !legacy_policy.is_empty() {
        let settings = settings_of(&legacy_policy)?.unwrap_or_else(|| format!("POLICY={legacy_policy}"));
        rows.push(range_row(
            format!("RANGE {} (legacy, every keyspace)", tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL),
            settings,
            get_replication_state(&[], &[]).map_err(pd_error)?,
        ));
    }
    Ok(rows)
}

fn range_row(target: String, settings: String, state: PlacementScheduleState) -> Vec<Datum> {
    vec![
        Datum::Bytes(target.into_bytes()),
        Datum::Bytes(settings.into_bytes()),
        Datum::Bytes(state.to_string().into_bytes()),
    ]
}
