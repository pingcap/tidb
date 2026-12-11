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

//! Go `pkg/statistics/handle/globalstats`: the per-column merge of partition
//! payloads.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use chrono::Utc;
use tidb_codec::encode_key;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_sqlkiller::{KillSignal, SqlKiller};
use tidb_stats::histogram::{Bucket, Histogram};
use tidb_stats::{CmsSketch, FmSketch, TopN, MAX_SKETCH_SIZE};
use tidb_stats_handle_globalstats::{
    merge_partition_stats_item, GlobalStatsMergeError, PartitionStatsItem,
};

fn encoded(value: i64) -> Vec<u8> {
    encode_key(&[Datum::Int(value)]).expect("integer key encodes")
}

fn partition_item(fm_hashes: impl IntoIterator<Item = u64>) -> PartitionStatsItem {
    PartitionStatsItem {
        histogram: Histogram {
            id: 1,
            ndv: 2,
            null_count: 0,
            last_update_version: 7,
            tot_col_size: 10,
            correlation: 0.0,
            buckets: vec![Bucket {
                count: 10,
                repeat: 1,
                ndv: 2,
                lower_bound: Datum::Int(1),
                upper_bound: Datum::Int(4),
            }]
            .into(),
            ..Default::default()
        },
        cmsketch: None,
        topn: None,
        fm_sketch: Some(FmSketch::from_raw_parts(0, MAX_SKETCH_SIZE, fm_hashes)),
    }
}

#[test]
fn source_merge_item_uses_fm_ndv_and_clears_bucket_ndv() {
    let killer = SqlKiller::default();
    let merged = merge_partition_stats_item(
        Some(&Utc),
        100,
        256,
        20,
        &FieldType::new(FieldTypeCode::Tiny),
        false,
        vec![partition_item([1, 2]), partition_item([2, 3])],
        &killer,
    )
    .expect("global item merge succeeds");
    let histogram = merged.histogram.expect("histogram is produced");
    assert_eq!(histogram.ndv, 3);
    assert!(histogram.buckets.iter().all(|bucket| bucket.ndv == 0));
}

#[test]
fn source_merge_item_without_fm_uses_go_s_nil_ndv() {
    let killer = SqlKiller::default();
    let mut item = partition_item([]);
    item.fm_sketch = None;
    let merged = merge_partition_stats_item(
        Some(&Utc),
        100,
        256,
        10,
        &FieldType::new(FieldTypeCode::Tiny),
        false,
        vec![item],
        &killer,
    )
    .expect("Go's nil FM sketch receiver reports NDV zero");
    assert_eq!(merged.histogram.expect("histogram is produced").ndv, 0);
}

/// Pinned `globalstats.TestEmptyHists`: deleting every histogram row leaves
/// no partition items, and the merge returns an empty global result without
/// error.
#[test]
fn source_empty_histograms_are_noop() {
    let killer = SqlKiller::default();
    {
        let merged = merge_partition_stats_item(
            Some(&Utc),
            0,
            256,
            0,
            &FieldType::new(FieldTypeCode::LongLong),
            false,
            Vec::new(),
            &killer,
        )
        .expect("empty histogram merge is a no-op");
        assert!(merged.histogram.is_none());
        assert!(merged.cmsketch.is_none());
        assert!(merged.topn.is_none());
    }
}

#[test]
fn source_cms_nil_order_matches_go_worker() {
    let killer = SqlKiller::default();
    let first = partition_item([1]);
    let mut second = partition_item([2]);
    let mut cms = CmsSketch::new(2, 8);
    cms.insert_bytes_by_count(b"x", 5);
    second.cmsketch = Some(cms);
    let merge = || {
        merge_partition_stats_item(
            Some(&Utc),
            100,
            256,
            20,
            &FieldType::new(FieldTypeCode::Tiny),
            false,
            vec![first.clone(), second.clone()],
            &killer,
        )
        .expect("global item merge succeeds")
    };
    assert_eq!(
        merge()
            .cmsketch
            .expect("async worker adopts the later sketch")
            .total_count(),
        5
    );
}

/// Go `MergePartTopNAndHistToGlobal` polls the statement killer on its
/// first merge-walk step.
#[test]
fn source_merge_item_preserves_the_kill_error() {
    let killer = SqlKiller::default();
    killer.send_kill_signal(KillSignal::QueryInterrupted);
    let mut item = partition_item([1]);
    let mut topn = TopN::new(1);
    topn.append(&encoded(1), 1);
    item.topn = Some(topn);
    let error = merge_partition_stats_item(
        Some(&Utc),
        1,
        256,
        10,
        &FieldType::new(FieldTypeCode::Tiny),
        false,
        vec![item],
        &killer,
    )
    .expect_err("the merge walk checks the statement killer");
    assert!(matches!(error, GlobalStatsMergeError::Killed(ref error) if error.code == 1317));
}
