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

use tidb_datatype::Datum;
use tidb_stats::copy_index;
use tidb_stats::index_is_all_evicted;
use tidb_stats::Bucket;
use tidb_stats::CmsSketch;
use tidb_stats::FmSketch;
use tidb_stats::Histogram;
use tidb_stats::Index;
use tidb_stats::StatsLoadedStatus;
use tidb_stats::TopN;
use tidb_stats::ALL_EVICTED;

fn populated_index(version: i64) -> Index {
    let mut top_n = TopN::new(1);
    top_n.append(b"top", 3);
    let mut cmsketch = CmsSketch::new(2, 4);
    cmsketch.insert_bytes_by_count(b"cms", 4);
    Index {
        cmsketch: Some(cmsketch),
        top_n: Some(top_n),
        fm_sketch: Some(FmSketch::new(8)),
        info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 9,
            name: tidb_ast::CiString::new("idx_a".to_owned()),
            columns: (vec!["a".to_owned()])
                .into_iter()
                .map(|name: String| tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new(name),
                    ..Default::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::IndexInfo::default()
        })),
        histogram: Histogram {
            id: 9,
            null_count: 1,
            buckets: vec![Bucket {
                count: 6,
                repeat: 1,
                ndv: 2,
                lower_bound: Datum::Bytes(b"a".to_vec()),
                upper_bound: Datum::Bytes(b"z".to_vec()),
            }]
            .into(),
            ..Histogram::default()
        },
        stats_loaded_status: StatsLoadedStatus::full_load(),
        stats_version: version,
        physical_id: 12,
    }
}

#[test]
fn source_copy_nil_and_deep_boundaries_match() {
    assert!(copy_index(None).is_none());
    let source = populated_index(2);
    let mut copied = copy_index(Some(&source)).unwrap();
    copied.histogram.buckets[0].count = 100;
    copied
        .info
        .as_mut()
        .unwrap()
        .write()
        .columns
        .push_go(tidb_model::IndexColumn {
            name: tidb_ast::CiString::new("b"),
            ..tidb_model::IndexColumn::default()
        });
    copied.cmsketch.as_mut().unwrap().insert_bytes(b"new");
    assert_eq!(source.histogram.buckets[0].count, 6);
    let names = source
        .info
        .as_ref()
        .unwrap()
        .read()
        .columns
        .iter_deref()
        .map(|column| column.read().name.lowercase().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(names, ["a"]);
    assert_eq!(source.cmsketch.as_ref().unwrap().total_count(), 4);
}

#[test]
fn source_count_factor_query_and_accessors_match() {
    let v1 = populated_index(1);
    assert_eq!(v1.total_row_count(), 7.0);
    assert_eq!(v1.get_increase_factor(14), 2.0);
    assert_eq!(v1.query_bytes(b"top", 8), 3);
    assert_eq!(v1.query_bytes(b"cms", 8), 4);
    let mut histogram_only = v1.clone();
    histogram_only.cmsketch = None;
    assert_eq!(histogram_only.query_bytes(b"other", 8), 8);
    assert_eq!(v1.item_id(), 9);
    assert_eq!(v1.stats_version(), 1);
    assert!(v1.is_analyzed());
    assert!(v1.is_cms_exist());
    assert_eq!(v1.histogram().id, 9);
    assert_eq!(v1.top_n().unwrap().total_count(), 3);

    let mut v2 = populated_index(2);
    assert_eq!(v2.total_row_count(), 10.0);
    v2.histogram.buckets.clear();
    v2.histogram.null_count = 0;
    v2.top_n = Some(TopN::default());
    assert_eq!(v2.get_increase_factor(100), 1.0);
}

/// Go `(*TopN).TotalCount` returns 0 for a nil TopN, so a version-2
/// index without one counts its histogram alone.
#[test]
fn source_v2_count_treats_a_missing_topn_as_empty() {
    let mut index = populated_index(2);
    index.top_n = None;
    assert_eq!(index.total_row_count(), index.histogram.total_row_count());
}

#[test]
fn source_drop_and_test_only_evict_match_status_boundaries() {
    for version in [1, 2] {
        let mut index = populated_index(version);
        index.drop_unnecessary_data();
        assert_eq!(index.cmsketch.is_some(), version >= 2);
        assert!(index.top_n.is_none());
        assert!(index.histogram.buckets.is_empty());
        assert!(index.is_all_evicted());
        assert!(index.is_evicted());
    }
    assert!(index_is_all_evicted(None));

    let mut index = populated_index(2);
    index.evict_all_stats();
    assert!(index.cmsketch.is_none());
    assert!(index.top_n.is_none());
    assert_eq!(index.evicted_status(), ALL_EVICTED);
}

#[test]
fn source_memory_excludes_fm_sketch() {
    let index = populated_index(1);
    let histogram_memory = index.histogram.memory_usage();
    let usage = index.memory_usage();
    assert_eq!(usage.index_id, 9);
    assert_eq!(usage.histogram_mem_usage, histogram_memory);
    assert_eq!(usage.cmsketch_mem_usage, 32);
    assert_eq!(usage.topn_mem_usage, 67);
    assert_eq!(
        usage.total_mem_usage,
        histogram_memory + usage.cmsketch_mem_usage + usage.topn_mem_usage
    );
}

/// Go statistics/index.go and globalstats/global_stats.go distinguish schema
/// uniqueness from disjoint local partition NDVs.
#[test]
fn stats_ndv_batch_schema_unique_admission_and_local_partition_bounds() {
    use tidb_model::{IndexColumn, IndexInfo, SchemaState, TableInfo};
    use tidb_stats::index::{unique_by_local_index, unique_by_schema};
    use tidb_stats_handle_globalstats::unique_global_ndv;
    let column_with = |id: i64, flags: usize| {
        let mut field_type = tidb_model::ColumnInfo::default().field_type;
        field_type.add_flags(flags as u32);
        tidb_model::ColumnInfo {
            id,
            offset: id - 3,
            field_type,
            ..tidb_model::ColumnInfo::default()
        }
    };
    let not_null_flag = tidb_mysql::types::NotNullFlag;
    let column =
        |id: i64, not_null: bool| column_with(id, if not_null { not_null_flag } else { 0 });
    let key = |offsets: &[usize]| IndexInfo {
        id: 9,
        unique: true,
        state: SchemaState::PUBLIC,
        columns: offsets
            .iter()
            .map(|offset| IndexColumn {
                offset: *offset as i64,
                length: -1,
                ..IndexColumn::default()
            })
            .collect::<Vec<_>>()
            .into(),
        ..IndexInfo::default()
    };
    let table_of = |index: &IndexInfo, columns: Vec<tidb_model::ColumnInfo>| TableInfo {
        columns: columns.into(),
        indices: vec![index.clone()].into(),
        ..TableInfo::default()
    };
    // A one-column key proves its index and its column; a global index only
    // for one ANALYZE snapshot (`UniqueBySchema`), not across partitions
    // (`UniqueByLocalIndex`).
    let mut index = key(&[0]);
    let table = table_of(&index, vec![column(3, false)]);
    for (is_index, id) in [(false, 3), (true, 9)] {
        assert!(unique_by_schema(&table, is_index, id));
        assert!(unique_by_local_index(&table, is_index, id));
        assert!(!unique_by_schema(&table, is_index, 99));
        table.indices.get(0).unwrap().write().global = true;
        assert!(unique_by_schema(&table, is_index, id));
        assert!(!unique_by_local_index(&table, is_index, id));
        table.indices.get(0).unwrap().write().global = false;
    }
    // Go `isUniqueKey`: public, unique or primary, no prefix, no condition.
    let unique_index =
        |index: &IndexInfo| unique_by_schema(&table_of(index, vec![column(3, false)]), true, 9);
    index.unique = false;
    index.primary = true;
    assert!(unique_index(&index));
    index.primary = false;
    assert!(!unique_index(&index));
    index.unique = true;
    index.invisible = true;
    assert!(unique_index(&index));
    index.condition_expr_string = "a > 0".into();
    assert!(!unique_index(&index));
    index.condition_expr_string.clear();
    index.columns.get(0).unwrap().write().length = 3;
    assert!(!unique_index(&index));
    index.columns.get(0).unwrap().write().length = -1;
    index.state = SchemaState::WRITE_ONLY;
    assert!(!unique_index(&index));
    // Go 7778eaf1a6b: a composite key is distinct only when every column is
    // NOT NULL, and it proves no single column.
    let composite = key(&[0, 1]);
    let nullable = table_of(&composite, vec![column(3, true), column(4, false)]);
    assert!(!unique_by_schema(&nullable, true, 9));
    let not_null = table_of(&composite, vec![column(3, true), column(4, true)]);
    assert!(unique_by_schema(&not_null, true, 9));
    assert!(unique_by_local_index(&not_null, true, 9));
    assert!(!unique_by_schema(&not_null, false, 3));
    // The integer handle has no index entry but is distinct.
    let mut handle = TableInfo {
        columns: vec![column_with(
            3,
            not_null_flag | tidb_mysql::types::PriKeyFlag,
        )]
        .into(),
        pk_is_handle: true,
        ..TableInfo::default()
    };
    assert!(unique_by_schema(&handle, false, 3));
    assert!(unique_by_local_index(&handle, false, 3));
    handle.pk_is_handle = false;
    assert!(!unique_by_schema(&handle, false, 3));
    let hists = [
        tidb_stats::Histogram {
            ndv: 4,
            ..Default::default()
        },
        tidb_stats::Histogram {
            ndv: 7,
            ..Default::default()
        },
    ];
    assert_eq!(unique_global_ndv(&hists, 20), 11);
    assert_eq!(unique_global_ndv(&hists, 9), 9);
    assert_eq!(unique_global_ndv(&hists[..0], 9), 0);
}
