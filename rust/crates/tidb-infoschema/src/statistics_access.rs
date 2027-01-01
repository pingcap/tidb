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

//! The statistics a statement's planning reads beside the schema image: Go's
//! `Handle.GetPhysicalTableStats` over the domain's statistics view, the
//! sync and async load of the items the plan needs
//! (`SyncWaitStatsLoad`, `CollectColumnStatsUsage`), and the in-process
//! statistics tests publish.

use crate::*;

impl SessionExtendedInfoSchema {
    /// The `TableInfo` facts Go `Handle.getStatsByPhysicalID` reads on a
    /// statistics cache miss, for a table or partition id of this image. One
    /// map serves every lookup in the image, as Go's `SnapshotTableInfoGetter`
    /// (`NewSnapshotTableInfoGetter`, `buildPartitionID2TableID`) does; an image over the V2 schema asks its
    /// partition index.
    #[must_use]
    pub fn statistics_schema(&self, table_id: i64) -> Option<Arc<tidb_stats::PseudoStatsTable>> {
        let schemas = self.statistics_schemas.get_or_init(|| {
                let mut schemas = HashMap::default();
                // The shared schema's tables and the session's LOCAL
                // temporary ones, which Go's `TableByID` finds too.
                let entries = self
                    .schema.databases
                    .values()
                    .flat_map(|database| {
                        let database_name = database.name().go_to_lower();
                        database
                            .tables
                            .values()
                            .map(move |entry| (database_name.clone(), entry))
                    })
                    .chain(
                        self.local_temporary
                            .iter()
                            .map(|(key, entry)| (key.database.clone(), entry)),
                    );
                for (database_name, entry) in entries {
                    // Go `Handle.isSystemTable`: `filter.IsSystemSchema(db.Name.L)`,
                    // which `SkipSystemTableCheck` skips in tests.
                    let system_schema = !skip_system_table_check() && tidb_filter::is_system_schema(&database_name);
                    {
                        let TableEntry::Kv(table) = entry.as_ref() else {
                            continue;
                        };
                        let schema = Arc::new(tidb_stats::PseudoStatsTable {
                            info: table.meta(),
                            partitioned: table.partition().is_some(),
                            cacheable: table.temp_table_type() == tidb_model::TempTableType::NONE
                                && !system_schema,
                        });
                        if let Some(pi) = table.read_meta().get_partition_info() {
                            for id in pi.read().definitions.map_visible(|definition| definition.id) {
                                schemas.insert(id, Arc::clone(&schema));
                            }
                        }
                        schemas.insert(table.table_id(), schema);
                    }
                }
                schemas
            });
        schemas.get(&table_id).cloned().or_else(|| {
            let v2 = self.v2()?;
            let id = v2.table_id_by_partition_id(table_id).unwrap_or(table_id);
            let item = v2.table_item_by_id(id)?;
            let table = v2.table_for_item(&item, false).ok()?;
            let meta = table.info.read();
            Some(Arc::new(tidb_stats::PseudoStatsTable {
                info: table.info.clone(), partitioned: meta.get_partition_info().is_some(),
                cacheable: meta.temp_table_type == tidb_model::TempTableType::NONE
                    && (skip_system_table_check() || !tidb_filter::is_system_schema(item.db_name.lowercase())),
            }))
        })
    }

    /// Go `SnapshotTableInfoGetter.ParentTableID`: the table that has the
    /// partition `physical_id`; `None` for a table's own id.
    #[must_use]
    pub fn parent_table_id(&self, physical_id: i64) -> Option<i64> {
        if let Some(v2) = self.v2() {
            return v2.table_id_by_partition_id(physical_id);
        }
        let table_id = self.statistics_schema(physical_id)?.info.read().id;
        (table_id != physical_id).then_some(table_id)
    }

    /// Go `GetTblInfoForUsedStatsByPhysicalID`'s name: the table's name, then
    /// ` <partition>` for a partition id or ` global` for a partitioned
    /// table's own id, and `tableID <id>` when no table owns the id.
    pub fn get_tbl_info_for_used_stats_by_physical_id(&self, physical_id: i64) -> String {
        let Some((_, table)) = self.table_by_id(physical_id) else {
            return format!("tableID {physical_id}");
        };
        let mut name = table.name().clone();
        if let Some(pi) = table.read_meta().get_partition_info() {
            let definitions = pi.read().definitions.snapshot();
            match definitions
                .iter()
                .find(|definition| definition.id == physical_id)
            {
                Some(definition) => {
                    name.push(' ');
                    name.push_str(definition.name.original());
                }
                None if !definitions.is_empty() => name.push_str(" global"),
                None => {}
            }
        }
        name
    }
}

/// Go `tableStatsGetter.getStatsByPhysicalID`'s `SkipSystemTableCheck`: a
/// test caches a system table's pseudo statistics like any other's.
fn skip_system_table_check() -> bool {
    let mut skip = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/statistics/handle/SkipSystemTableCheck", |value| skip = value.as_bool() == Some(true));
    skip
}
