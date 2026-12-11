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

//! Go `schema_internal_test.go`'s `TestDropSchemaEventBatchEnd` and
//! `TestDropSchemaEventSize` (aa35ae3bb3d).

use super::*;
use tidb_ddl_notifier::{MiniPartitionInfoForSchemaEvent, MiniTableInfoForSchemaEvent};
use tidb_mysql::consts::{MaxDatabaseNameLength, MaxTableNameLength};

const PARTITION_COUNT_LIMIT: usize = tidb_mysql::consts::PartitionCountLimit as usize;

/// A table named by its number of partitions.
fn new_table(partition_cnt: usize) -> MiniTableInfoForSchemaEvent {
    MiniTableInfoForSchemaEvent {
        id: 1,
        name: tidb_ast::CiString::new("t"),
        partitions: (0..partition_cnt)
            .map(|_| MiniPartitionInfoForSchemaEvent {
                id: 1,
                name: tidb_ast::CiString::new("p"),
            })
            .collect(),
    }
}

fn size_of(partition_cnt: usize) -> usize {
    tidb_model::serde_helpers::to_go_json(&new_table(partition_cnt))
        .unwrap()
        .len()
}

fn batch_sizes(max_tables: usize, max_size: usize, partition_counts: &[usize]) -> Vec<usize> {
    let tables: Vec<_> = partition_counts.iter().map(|cnt| new_table(*cnt)).collect();
    let mut sizes = Vec::new();
    let mut start = 0;
    while start < tables.len() {
        let end = drop_schema_event_batch_end(&tables, start, max_tables, max_size).unwrap();
        assert!(end > start);
        sizes.push(end - start);
        start = end;
    }
    sizes
}

#[test]
fn test_drop_schema_event_batch_end() {
    assert!(batch_sizes(100, 1000, &[]).is_empty());
    // Only the number of tables limits the batches of small tables.
    assert_eq!(
        batch_sizes(3, 100 * size_of(0), &[0, 0, 0, 0, 0, 0, 0]),
        [3, 3, 1]
    );
    // The partitions add to the size of a table.
    let max_size = size_of(4) + size_of(5);
    assert_eq!(batch_sizes(100, max_size, &[4, 5, 9, 3, 5]), [2, 1, 2]);
    assert_eq!(batch_sizes(100, max_size, &[5, 5]), [1, 1]);
    // A table exceeding the limit on its own still gets a batch.
    assert_eq!(batch_sizes(100, max_size, &[0, 20, 30, 0, 0]), [1, 1, 1, 2]);
}

/// The drop schema events with several tables stay small, also with many
/// partitions and the longest names, whatever characters the names use.
/// Only an event with a single table can be larger.
#[test]
fn test_drop_schema_event_size() {
    // Tables per schema event, larger than the number of tables below.
    const TABLES_PER_EVENT: usize = 500;
    let db_info = tidb_model::DBInfo {
        id: 1,
        name: tidb_ast::CiString::new("d".repeat(MaxDatabaseNameLength)),
        ..Default::default()
    };
    // Characters of 1 and 4 bytes, and one that is escaped when encoded.
    for ch in ["P", "\u{1F600}", "<"] {
        let mut tables = Vec::new();
        for (i, partition_cnt) in [
            PARTITION_COUNT_LIMIT,
            PARTITION_COUNT_LIMIT,
            100,
            100,
            100,
            PARTITION_COUNT_LIMIT / 4,
            0,
            0,
        ]
        .into_iter()
        .enumerate()
        {
            let mut table = MiniTableInfoForSchemaEvent {
                id: 1 << 40,
                name: tidb_ast::CiString::new(ch.repeat(MaxTableNameLength)),
                partitions: Vec::new(),
            };
            for j in 0..partition_cnt {
                let prefix = format!("P{i}_{j}_");
                // Partition names have the same length limit as table names.
                let name = prefix.clone() + &ch.repeat(MaxTableNameLength - prefix.len());
                table.partitions.push(MiniPartitionInfoForSchemaEvent {
                    id: (1 << 40) + i64::try_from(j).unwrap(),
                    name: tidb_ast::CiString::new(name),
                });
            }
            tables.push(table);
        }

        let mut batches = Vec::new();
        let mut start = 0;
        while start < tables.len() {
            let end = drop_schema_event_batch_end(
                &tables,
                start,
                TABLES_PER_EVENT,
                MAX_DROP_SCHEMA_EVENT_SIZE,
            )
            .unwrap();
            assert!(end > start);
            if end - start > 1 {
                let data = serde_json::to_vec(&SchemaChangeEvent::drop_schema(
                    &db_info,
                    &tables[start..end],
                ))
                .unwrap();
                // The event has a little more than the tables, like the schema
                // name.
                assert!(
                    data.len() < MAX_DROP_SCHEMA_EVENT_SIZE + 4096,
                    "char {ch:?}"
                );
            }
            batches.push(end - start);
            start = end;
        }
        // The two tables with the maximum number of partitions do not fit in
        // one event, while the smaller tables share events.
        assert!(batches.len() > 1, "char {ch:?}");
        assert!(batches.len() < tables.len(), "char {ch:?}");
    }
    assert!(
        u64::try_from(MAX_DROP_SCHEMA_EVENT_SIZE).unwrap()
            < tidb_kv::DEFAULT_TXN_ENTRY_SIZE_LIMIT / 2
    );
}
