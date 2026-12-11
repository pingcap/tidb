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

use std::fmt::Write;

use serde::{Deserialize, Serialize};
use tidb_ast::CiString;
use tidb_model::column::ColumnInfo;
use tidb_model::index::IndexInfo;
use tidb_model::partition::PartitionInfo;
use tidb_model::{ActionType, DBInfo, TableInfo};

/// Go `notifier.SchemaChangeEvent`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaChangeEvent {
    inner: JsonSchemaChangeEvent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct JsonSchemaChangeEvent {
    /// Go master `MLogTableInfo`.
    #[serde(
        rename = "mlog_table_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    mlog_table_info: Option<Box<TableInfo>>,
    /// Go master `OldMLogTableInfo`.
    #[serde(
        rename = "old_mlog_table_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    old_mlog_table_info: Option<Box<TableInfo>>,
    #[serde(
        rename = "mini_db_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    mini_db_info: Option<MiniDbInfoForSchemaEvent>,
    #[serde(
        rename = "table_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    table_info: Option<Box<TableInfo>>,
    #[serde(
        rename = "old_table_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    old_table_info: Option<Box<TableInfo>>,
    #[serde(
        rename = "added_partition_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    added_partition_info: Option<Box<PartitionInfo>>,
    #[serde(
        rename = "dropped_partition_info",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    dropped_partition_info: Option<Box<PartitionInfo>>,
    #[serde(rename = "columns", default, skip_serializing_if = "Vec::is_empty")]
    columns: Vec<ColumnInfo>,
    #[serde(rename = "indexes", default, skip_serializing_if = "Vec::is_empty")]
    indexes: Vec<IndexInfo>,
    // The capitalized wire name is intentional and matches pinned Go.
    #[serde(rename = "Analyzed", default, skip_serializing_if = "is_false")]
    analyzed: bool,
    #[serde(
        rename = "old_table_id_for_partition",
        default,
        skip_serializing_if = "is_zero"
    )]
    old_table_id_for_partition: i64,
    #[serde(rename = "type", default, skip_serializing_if = "is_none_action")]
    action_type: ActionType,
}

const fn is_false(value: &bool) -> bool {
    !*value
}

const fn is_zero(value: &i64) -> bool {
    *value == 0
}

const fn is_none_action(value: &ActionType) -> bool {
    value.0 == ActionType::ACTION_NONE.0
}

impl std::fmt::Display for SchemaChangeEvent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = format!("(Event Type: {}", self.inner.action_type);
        if let Some(table) = self.inner.table_info.as_deref() {
            let _ = write!(out, ", Table ID: {}, Table Name: {}", table.id, table.name);
        }
        if let Some(table) = self.inner.old_table_info.as_deref() {
            let _ = write!(
                out,
                ", Old Table ID: {}, Old Table Name: {}",
                table.id, table.name
            );
        }
        if self.inner.old_table_id_for_partition != 0 {
            let _ = write!(
                out,
                ", Old Table ID for Partition: {}",
                self.inner.old_table_id_for_partition
            );
        }
        for (info, name_prefix, id_prefix) in [
            (
                self.inner.added_partition_info.as_deref(),
                ", Partition Name: ",
                ", Partition ID: ",
            ),
            (
                self.inner.dropped_partition_info.as_deref(),
                ", Dropped Partition Name: ",
                ", Dropped Partition ID: ",
            ),
        ] {
            if let Some(partitions) = info {
                partitions.definitions.with_visible(|definitions| {
                    for partition in definitions {
                        if !partition.name.lowercase().is_empty() {
                            out.push_str(name_prefix);
                            out.push_str(partition.name.original());
                        }
                        out.push_str(id_prefix);
                        let _ = write!(out, "{}", partition.id);
                    }
                });
            }
        }
        for column in &self.inner.columns {
            let _ = write!(
                out,
                ", Column ID: {}, Column Name: {}",
                column.id, column.name
            );
        }
        for index in &self.inner.indexes {
            let _ = write!(out, ", Index ID: {}, Index Name: {}", index.id, index.name);
        }
        out.push(')');
        formatter.write_str(&out)
    }
}

impl SchemaChangeEvent {
    /// Go `GetType`.
    pub const fn action_type(&self) -> ActionType {
        self.inner.action_type
    }

    /// Go `NewCreateTableEvent`.
    pub fn create_table(table: TableInfo) -> Self {
        Self::with_table(ActionType::ACTION_CREATE_TABLE, table)
    }

    /// Go `GetCreateTableInfo`.
    pub fn get_create_table_info(&self) -> &TableInfo {
        self.assert_type(ActionType::ACTION_CREATE_TABLE);
        self.table_info()
    }

    /// Go master `NewAlterMaterializedViewRefreshEvent`: an MV refresh metadata change.
    pub fn alter_materialized_view_refresh(table: TableInfo, old_table: TableInfo) -> Self {
        Self::with_table_and_old(
            ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH,
            table,
            old_table,
        )
    }

    /// Go master `GetAlterMaterializedViewRefreshInfo`.
    pub fn get_alter_materialized_view_refresh_info(&self) -> &TableInfo {
        self.assert_type(ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH);
        self.table_info()
    }

    /// Go master `NewAlterMaterializedViewAttributesEvent`: an MV attributes change.
    pub fn alter_materialized_view_attributes(table: TableInfo, old_table: TableInfo) -> Self {
        Self::with_table_and_old(
            ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES,
            table,
            old_table,
        )
    }

    /// Go master `GetAlterMaterializedViewAttributesInfo`.
    pub fn get_alter_materialized_view_attributes_info(&self) -> &TableInfo {
        self.assert_type(ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES);
        self.table_info()
    }

    /// Go master `NewAlterMaterializedViewLogPurgeEvent`: an MLog purge metadata change.
    pub fn alter_materialized_view_log_purge(table: TableInfo, old_table: TableInfo) -> Self {
        Self::with_table_and_old(
            ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE,
            table,
            old_table,
        )
    }

    /// Go master `GetAlterMaterializedViewLogPurgeInfo`.
    pub fn get_alter_materialized_view_log_purge_info(&self) -> &TableInfo {
        self.assert_type(ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE);
        self.table_info()
    }

    /// Go master `NewMViewRefreshOutOfPlaceCutoverEvent`: the new and old
    /// view, and the replacement and retired output logs (`None` for a view
    /// without its own log).
    pub fn mview_refresh_out_of_place_cutover(
        table: TableInfo,
        old_table: TableInfo,
        mlog: Option<TableInfo>,
        old_mlog: Option<TableInfo>,
    ) -> Self {
        let mut event = Self::with_table_and_old(
            ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER,
            table,
            old_table,
        );
        event.inner.mlog_table_info = mlog.map(Box::new);
        event.inner.old_mlog_table_info = old_mlog.map(Box::new);
        event
    }

    /// Go master `GetMViewRefreshOutOfPlaceCutoverMLogInfo`: "the replacement
    /// output logs, or nil for a target without its own MLog".
    pub fn get_mview_refresh_out_of_place_cutover_mlog_info(
        &self,
    ) -> (Option<&TableInfo>, Option<&TableInfo>) {
        self.assert_type(ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER);
        (
            self.inner.mlog_table_info.as_deref(),
            self.inner.old_mlog_table_info.as_deref(),
        )
    }

    /// Go master `GetMViewRefreshOutOfPlaceCutoverInfo`: the new and old
    /// materialized view.
    pub fn get_mview_refresh_out_of_place_cutover_info(&self) -> (&TableInfo, &TableInfo) {
        self.assert_type(ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER);
        (self.table_info(), self.old_table_info())
    }

    fn with_table_and_old(action_type: ActionType, table: TableInfo, old_table: TableInfo) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type,
                table_info: Some(Box::new(table)),
                old_table_info: Some(Box::new(old_table)),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `NewTruncateTableEvent`.
    pub fn truncate_table(table: TableInfo, old_table: TableInfo) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_TRUNCATE_TABLE,
                table_info: Some(Box::new(table)),
                old_table_info: Some(Box::new(old_table)),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `GetTruncateTableInfo`.
    pub fn get_truncate_table_info(&self) -> (&TableInfo, &TableInfo) {
        self.assert_type(ActionType::ACTION_TRUNCATE_TABLE);
        (self.table_info(), self.old_table_info())
    }

    /// Go `NewDropTableEvent`.
    pub fn drop_table(old_table: TableInfo) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_DROP_TABLE,
                old_table_info: Some(Box::new(old_table)),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `GetDropTableInfo`.
    pub fn get_drop_table_info(&self) -> &TableInfo {
        self.assert_type(ActionType::ACTION_DROP_TABLE);
        self.old_table_info()
    }

    /// Go `NewAddColumnEvent`.
    pub fn add_columns(table: TableInfo, columns: Vec<ColumnInfo>) -> Self {
        Self::with_columns(ActionType::ACTION_ADD_COLUMN, table, columns, false)
    }

    /// Go `GetAddColumnInfo`.
    pub fn get_add_column_info(&self) -> (&TableInfo, &[ColumnInfo]) {
        self.assert_type(ActionType::ACTION_ADD_COLUMN);
        (self.table_info(), &self.inner.columns)
    }

    /// Go `NewModifyColumnEvent`.
    pub fn modify_columns(table: TableInfo, columns: Vec<ColumnInfo>, analyzed: bool) -> Self {
        Self::with_columns(ActionType::ACTION_MODIFY_COLUMN, table, columns, analyzed)
    }

    /// Go `GetModifyColumnInfo`.
    pub fn get_modify_column_info(&self) -> (&TableInfo, &[ColumnInfo], bool) {
        self.assert_type(ActionType::ACTION_MODIFY_COLUMN);
        (self.table_info(), &self.inner.columns, self.inner.analyzed)
    }

    /// Go `NewAddPartitionEvent`.
    pub fn new_add_partition_event(table: TableInfo, added: PartitionInfo) -> Self {
        Self::with_partitions(
            ActionType::ACTION_ADD_TABLE_PARTITION,
            table,
            Some(added),
            None,
        )
    }

    /// Go `GetAddPartitionInfo`.
    pub fn get_add_partition_info(&self) -> (&TableInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_ADD_TABLE_PARTITION);
        (self.table_info(), self.added_partition_info())
    }

    /// Go `NewTruncatePartitionEvent`.
    pub fn new_truncate_partition_event(
        table: TableInfo,
        added: PartitionInfo,
        dropped: PartitionInfo,
    ) -> Self {
        Self::with_partitions(
            ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
            table,
            Some(added),
            Some(dropped),
        )
    }

    /// Go `GetTruncatePartitionInfo`.
    pub fn get_truncate_partition_info(&self) -> (&TableInfo, &PartitionInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_TRUNCATE_TABLE_PARTITION);
        (
            self.table_info(),
            self.added_partition_info(),
            self.dropped_partition_info(),
        )
    }

    /// Go `NewDropPartitionEvent`.
    pub fn new_drop_partition_event(table: TableInfo, dropped: PartitionInfo) -> Self {
        Self::with_partitions(
            ActionType::ACTION_DROP_TABLE_PARTITION,
            table,
            None,
            Some(dropped),
        )
    }

    /// Go `GetDropPartitionInfo`.
    pub fn get_drop_partition_info(&self) -> (&TableInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_DROP_TABLE_PARTITION);
        (self.table_info(), self.dropped_partition_info())
    }

    /// Go `NewExchangePartitionEvent`.
    pub fn exchange_partition(
        table: TableInfo,
        partition: PartitionInfo,
        old_table: TableInfo,
    ) -> Self {
        let mut event = Self::with_partitions(
            ActionType::ACTION_EXCHANGE_TABLE_PARTITION,
            table,
            Some(partition),
            None,
        );
        event.inner.old_table_info = Some(Box::new(old_table));
        event
    }

    /// Go `GetExchangePartitionInfo`.
    pub fn exchange_partition_info(&self) -> (&TableInfo, &PartitionInfo, &TableInfo) {
        self.assert_type(ActionType::ACTION_EXCHANGE_TABLE_PARTITION);
        (
            self.table_info(),
            self.added_partition_info(),
            self.old_table_info(),
        )
    }

    /// Go `NewReorganizePartitionEvent`.
    pub fn reorganize_partitions(
        table: TableInfo,
        added: PartitionInfo,
        dropped: PartitionInfo,
    ) -> Self {
        Self::with_partitions(
            ActionType::ACTION_REORGANIZE_PARTITION,
            table,
            Some(added),
            Some(dropped),
        )
    }

    /// Go `GetReorganizePartitionInfo`.
    pub fn get_reorganize_partition_info(&self) -> (&TableInfo, &PartitionInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_REORGANIZE_PARTITION);
        (
            self.table_info(),
            self.added_partition_info(),
            self.dropped_partition_info(),
        )
    }

    /// Go `NewAddPartitioningEvent`.
    pub fn new_add_partitioning_event(
        old_table_id: i64,
        table: TableInfo,
        added: PartitionInfo,
    ) -> Self {
        let mut event = Self::with_partitions(
            ActionType::ACTION_ALTER_TABLE_PARTITIONING,
            table,
            Some(added),
            None,
        );
        event.inner.old_table_id_for_partition = old_table_id;
        event
    }

    /// Go `GetAddPartitioningInfo`.
    pub fn get_add_partitioning_info(&self) -> (i64, &TableInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_ALTER_TABLE_PARTITIONING);
        (
            self.inner.old_table_id_for_partition,
            self.table_info(),
            self.added_partition_info(),
        )
    }

    /// Go `NewRemovePartitioningEvent`.
    pub fn remove_partitioning(
        old_table_id: i64,
        table: TableInfo,
        dropped: PartitionInfo,
    ) -> Self {
        let mut event = Self::with_partitions(
            ActionType::ACTION_REMOVE_PARTITIONING,
            table,
            None,
            Some(dropped),
        );
        event.inner.old_table_id_for_partition = old_table_id;
        event
    }

    /// Go `GetRemovePartitioningInfo`.
    pub fn get_remove_partitioning_info(&self) -> (i64, &TableInfo, &PartitionInfo) {
        self.assert_type(ActionType::ACTION_REMOVE_PARTITIONING);
        (
            self.inner.old_table_id_for_partition,
            self.table_info(),
            self.dropped_partition_info(),
        )
    }

    /// Go `NewAddIndexEvent`.
    pub fn add_indexes(table: TableInfo, indexes: Vec<IndexInfo>, analyzed: bool) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_ADD_INDEX,
                table_info: Some(Box::new(table)),
                indexes,
                analyzed,
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `GetAddIndexInfo`.
    pub fn get_add_index_info(&self) -> (&TableInfo, &[IndexInfo], bool) {
        self.assert_type(ActionType::ACTION_ADD_INDEX);
        (self.table_info(), &self.inner.indexes, self.inner.analyzed)
    }

    /// Go `NewFlashbackClusterEvent`.
    pub fn flashback_cluster() -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_FLASHBACK_CLUSTER,
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `NewCreateSchemaEvent`.
    pub fn create_schema(database: &DBInfo) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_CREATE_SCHEMA,
                mini_db_info: Some(MiniDbInfoForSchemaEvent {
                    id: database.id,
                    name: database.name.clone(),
                    tables: Vec::new(),
                }),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `NewDropSchemaEvent`: a drop schema event from already-extracted
    /// table information, a deliberately small payload.
    pub fn drop_schema(database: &DBInfo, tables: &[MiniTableInfoForSchemaEvent]) -> Self {
        let tables = tables.to_vec();
        Self {
            inner: JsonSchemaChangeEvent {
                action_type: ActionType::ACTION_DROP_SCHEMA,
                mini_db_info: Some(MiniDbInfoForSchemaEvent {
                    id: database.id,
                    name: database.name.clone(),
                    tables,
                }),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    /// Go `GetCreateSchemaInfo`.
    pub fn get_create_schema_info(&self) -> &MiniDbInfoForSchemaEvent {
        self.assert_type(ActionType::ACTION_CREATE_SCHEMA);
        self.inner
            .mini_db_info
            .as_ref()
            .expect("create-schema event has mini database info")
    }

    /// Go `GetDropSchemaInfo`.
    pub fn get_drop_schema_info(&self) -> &MiniDbInfoForSchemaEvent {
        self.assert_type(ActionType::ACTION_DROP_SCHEMA);
        self.inner
            .mini_db_info
            .as_ref()
            .expect("drop-schema event has mini database info")
    }

    fn with_table(action_type: ActionType, table: TableInfo) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type,
                table_info: Some(Box::new(table)),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    fn with_columns(
        action_type: ActionType,
        table: TableInfo,
        columns: Vec<ColumnInfo>,
        analyzed: bool,
    ) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type,
                table_info: Some(Box::new(table)),
                columns,
                analyzed,
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    fn with_partitions(
        action_type: ActionType,
        table: TableInfo,
        added: Option<PartitionInfo>,
        dropped: Option<PartitionInfo>,
    ) -> Self {
        Self {
            inner: JsonSchemaChangeEvent {
                action_type,
                table_info: Some(Box::new(table)),
                added_partition_info: added.map(Box::new),
                dropped_partition_info: dropped.map(Box::new),
                ..JsonSchemaChangeEvent::default()
            },
        }
    }

    fn assert_type(&self, expected: ActionType) {
        assert_eq!(self.inner.action_type, expected);
    }

    fn table_info(&self) -> &TableInfo {
        self.inner
            .table_info
            .as_deref()
            .expect("event has table info")
    }

    fn old_table_info(&self) -> &TableInfo {
        self.inner
            .old_table_info
            .as_deref()
            .expect("event has old table info")
    }

    fn added_partition_info(&self) -> &PartitionInfo {
        self.inner
            .added_partition_info
            .as_deref()
            .expect("event has added partition info")
    }

    fn dropped_partition_info(&self) -> &PartitionInfo {
        self.inner
            .dropped_partition_info
            .as_deref()
            .expect("event has dropped partition info")
    }
}

/// Go `MiniDBInfoForSchemaEvent`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MiniDbInfoForSchemaEvent {
    /// Database ID.
    pub id: i64,
    /// Database name.
    pub name: CiString,
    /// Tables dropped with the database.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tables: Vec<MiniTableInfoForSchemaEvent>,
}

/// Go `MiniTableInfoForSchemaEvent`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MiniTableInfoForSchemaEvent {
    /// Table ID.
    pub id: i64,
    /// Table name.
    pub name: CiString,
    /// Physical partitions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partitions: Vec<MiniPartitionInfoForSchemaEvent>,
}

impl MiniTableInfoForSchemaEvent {
    /// Go `NewMiniTableInfoForSchemaEvent`.
    #[must_use]
    pub fn new(table: &TableInfo) -> Self {
        Self {
            id: table.id,
            name: table.name.clone(),
            partitions: table
                .partition
                .as_ref()
                .map(|partition| {
                    partition.read().definitions.map_visible(|definition| {
                        MiniPartitionInfoForSchemaEvent {
                            id: definition.id,
                            name: definition.name.clone(),
                        }
                    })
                })
                .unwrap_or_default(),
        }
    }
}

/// Go `MiniPartitionInfoForSchemaEvent`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MiniPartitionInfoForSchemaEvent {
    /// Partition ID.
    pub id: i64,
    /// Partition name.
    pub name: CiString,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_goruntime::go_runtime::GoSharedSlice;
    use tidb_model::partition::PartitionDefinition;

    #[test]
    fn event_string_matches_go() {
        let partitions = |ids: &[i64]| PartitionInfo {
            definitions: GoSharedSlice::from_vec(
                ids.iter()
                    .map(|id| PartitionDefinition {
                        id: *id,
                        ..Default::default()
                    })
                    .collect::<Vec<_>>(),
            ),
            ..PartitionInfo::default()
        };
        let mut event = SchemaChangeEvent::add_columns(
            TableInfo {
                id: 1,
                name: CiString::new("Table1"),
                ..Default::default()
            },
            vec![
                ColumnInfo {
                    id: 7,
                    name: CiString::new("Column1"),
                    ..Default::default()
                },
                ColumnInfo {
                    id: 8,
                    name: CiString::new("Column2"),
                    ..Default::default()
                },
            ],
        );
        event.inner.old_table_info = Some(Box::new(TableInfo {
            id: 4,
            name: CiString::new("Table2"),
            ..Default::default()
        }));
        event.inner.added_partition_info = Some(Box::new(partitions(&[2, 3])));
        event.inner.dropped_partition_info = Some(Box::new(partitions(&[5, 6])));
        event.inner.indexes = vec![
            IndexInfo {
                id: 9,
                name: CiString::new("Index1"),
                ..Default::default()
            },
            IndexInfo {
                id: 10,
                name: CiString::new("Index2"),
                ..Default::default()
            },
        ];
        assert_eq!(
            event.to_string(),
            "(Event Type: add column, Table ID: 1, Table Name: Table1, Old Table ID: 4, Old Table Name: Table2, Partition ID: 2, Partition ID: 3, Dropped Partition ID: 5, Dropped Partition ID: 6, Column ID: 7, Column Name: Column1, Column ID: 8, Column Name: Column2, Index ID: 9, Index Name: Index1, Index ID: 10, Index Name: Index2)"
        );
    }

    #[test]
    fn event_json_round_trips_go_shape() {
        let event = SchemaChangeEvent::create_table(TableInfo {
            id: 1000,
            name: CiString::new("t1"),
            ..Default::default()
        });
        let bytes = serde_json::to_vec(&event).unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("\"type\":3"));
        let decoded: SchemaChangeEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.get_create_table_info().id, 1000);
        assert_eq!(decoded.get_create_table_info().name.original(), "t1");
    }

    #[test]
    fn every_go_event_constructor_round_trips_its_payload() {
        let table = |id| TableInfo {
            id,
            name: CiString::new(format!("t{id}")),
            ..TableInfo::default()
        };
        let partition = |id| PartitionInfo {
            definitions: GoSharedSlice::from_vec(vec![PartitionDefinition {
                id,
                name: CiString::new(format!("p{id}")),
                ..PartitionDefinition::default()
            }]),
            ..PartitionInfo::default()
        };
        let column = ColumnInfo {
            id: 11,
            name: CiString::new("c"),
            ..ColumnInfo::default()
        };
        let index = IndexInfo {
            id: 12,
            name: CiString::new("i"),
            ..IndexInfo::default()
        };
        let database = DBInfo {
            id: 13,
            name: CiString::new("db"),
            ..DBInfo::default()
        };
        let round_trip = |event: SchemaChangeEvent| {
            serde_json::from_slice::<SchemaChangeEvent>(
                &serde_json::to_vec(&event).expect("event serializes"),
            )
            .expect("event deserializes")
        };

        let event = round_trip(SchemaChangeEvent::create_table(table(1)));
        assert_eq!(event.get_create_table_info().id, 1);

        let event = round_trip(SchemaChangeEvent::truncate_table(table(2), table(1)));
        assert_eq!(
            (
                event.get_truncate_table_info().0.id,
                event.get_truncate_table_info().1.id
            ),
            (2, 1)
        );

        let event = round_trip(SchemaChangeEvent::drop_table(table(2)));
        assert_eq!(event.get_drop_table_info().id, 2);

        let event = round_trip(SchemaChangeEvent::add_columns(
            table(3),
            vec![column.clone()],
        ));
        assert_eq!(
            (
                event.get_add_column_info().0.id,
                event.get_add_column_info().1[0].id
            ),
            (3, 11)
        );

        let event = round_trip(SchemaChangeEvent::modify_columns(
            table(3),
            vec![column],
            true,
        ));
        let (modified_table, columns, analyzed) = event.get_modify_column_info();
        assert_eq!((modified_table.id, columns[0].id, analyzed), (3, 11, true));

        let event = round_trip(SchemaChangeEvent::new_add_partition_event(
            table(4),
            partition(41),
        ));
        assert_eq!(
            (
                event.get_add_partition_info().0.id,
                event.get_add_partition_info().1.definitions.snapshot()[0].id,
            ),
            (4, 41)
        );

        let event = round_trip(SchemaChangeEvent::new_truncate_partition_event(
            table(4),
            partition(42),
            partition(41),
        ));
        let (partitioned, added, dropped) = event.get_truncate_partition_info();
        assert_eq!(
            (
                partitioned.id,
                added.definitions.snapshot()[0].id,
                dropped.definitions.snapshot()[0].id,
            ),
            (4, 42, 41)
        );

        let event = round_trip(SchemaChangeEvent::new_drop_partition_event(
            table(4),
            partition(42),
        ));
        assert_eq!(
            (
                event.get_drop_partition_info().0.id,
                event.get_drop_partition_info().1.definitions.snapshot()[0].id,
            ),
            (4, 42)
        );

        let event = round_trip(SchemaChangeEvent::exchange_partition(
            table(4),
            partition(43),
            table(5),
        ));
        let (partitioned, exchanged, standalone) = event.exchange_partition_info();
        assert_eq!(
            (
                partitioned.id,
                exchanged.definitions.snapshot()[0].id,
                standalone.id,
            ),
            (4, 43, 5)
        );

        let event = round_trip(SchemaChangeEvent::reorganize_partitions(
            table(4),
            partition(44),
            partition(43),
        ));
        let (partitioned, added, dropped) = event.get_reorganize_partition_info();
        assert_eq!(
            (
                partitioned.id,
                added.definitions.snapshot()[0].id,
                dropped.definitions.snapshot()[0].id,
            ),
            (4, 44, 43)
        );

        let event = round_trip(SchemaChangeEvent::new_add_partitioning_event(
            6,
            table(7),
            partition(71),
        ));
        let (old_table_id, partitioned, added) = event.get_add_partitioning_info();
        assert_eq!(
            (
                old_table_id,
                partitioned.id,
                added.definitions.snapshot()[0].id
            ),
            (6, 7, 71)
        );

        let event = round_trip(SchemaChangeEvent::remove_partitioning(
            7,
            table(8),
            partition(71),
        ));
        let (old_table_id, standalone, dropped) = event.get_remove_partitioning_info();
        assert_eq!(
            (
                old_table_id,
                standalone.id,
                dropped.definitions.snapshot()[0].id,
            ),
            (7, 8, 71)
        );

        let event = round_trip(SchemaChangeEvent::add_indexes(table(9), vec![index], true));
        let (indexed, indexes, analyzed) = event.get_add_index_info();
        assert_eq!((indexed.id, indexes[0].id, analyzed), (9, 12, true));

        let event = round_trip(SchemaChangeEvent::flashback_cluster());
        assert_eq!(event.action_type(), ActionType::ACTION_FLASHBACK_CLUSTER);

        let event = round_trip(SchemaChangeEvent::drop_schema(
            &database,
            &[MiniTableInfoForSchemaEvent::new(&table(10))],
        ));
        assert_eq!(event.get_drop_schema_info().id, 13);
        assert_eq!(event.get_drop_schema_info().tables[0].id, 10);
    }
}
