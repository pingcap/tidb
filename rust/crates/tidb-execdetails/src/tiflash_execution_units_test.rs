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

//! Go `tiflash_execution_units_test.go`.

use tidb_proto::tipb::executor_execution_summary::DetailInfo;
use tidb_proto::tipb::{
    ColumnarScanContext, TiFlashHashTableSizeKind, TiFlashHashTableStats, TiFlashJoinStats,
    TiFlashNetWorkSummary, TiFlashScanContext,
};
use tidb_proto::ExecutorExecutionSummary;

use super::*;

fn summary(id: &str) -> ExecutorExecutionSummary {
    ExecutorExecutionSummary {
        executor_id: Some(id.to_owned()),
        ..Default::default()
    }
}

fn rows(id: &str, rows: u64) -> ExecutorExecutionSummary {
    ExecutorExecutionSummary {
        num_produced_rows: Some(rows),
        ..summary(id)
    }
}

#[test]
fn test_tiflash_execution_units() {
    let id = "HashJoin_1";
    let (size, bytes, joined) = (1_u64, 20_u64, 12_u64);
    let mut s = ExecutorExecutionSummary {
        tiflash_hash_table_stats: Some(TiFlashHashTableStats {
            size: Some(size),
            ..Default::default()
        }),
        tiflash_join_stats: Some(TiFlashJoinStats {
            joined_rows: Some(joined),
        }),
        detail_info: Some(DetailInfo::TiflashScanContext(TiFlashScanContext {
            user_read_bytes: Some(bytes),
            ..Default::default()
        })),
        tiflash_network_summary: Some(TiFlashNetWorkSummary {
            inner_zone_send_bytes: Some(bytes),
            inter_zone_send_bytes: Some(size),
            inner_zone_receive_bytes: Some(bytes),
            ..Default::default()
        }),
        ..rows(id, 8)
    };
    let stats = RuntimeStatsColl::new(None);
    stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
    // Go's `size = 8` rewrites the one variable both `Size_` and
    // `InterZoneSendBytes` point to.
    s.tiflash_network_summary
        .as_mut()
        .unwrap()
        .inter_zone_send_bytes = Some(8);
    let hash = s.tiflash_hash_table_stats.as_mut().unwrap();
    hash.size = Some(8);
    hash.size_kind = Some(TiFlashHashTableSizeKind::TiflashHashTableSizeKindBuildRowCount as i32);
    stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
    let units = stats.get_tiflash_execution_units(1).expect("found");
    assert!(!units.invalid);
    assert_eq!(units.rows, 16);
    assert_eq!(units.joined_rows, 24);
    assert_eq!(units.hash_distinct_entries, 1);
    assert_eq!(units.hash_build_rows, 8);
    assert_eq!(units.user_read_bytes, 40);
    assert_eq!(units.inner_zone_send_bytes, 40);
    assert_eq!(units.inter_zone_send_bytes, 9);
    assert_eq!(units.missing, 0);

    // Dummy/legacy fields cannot establish new evidence. Explicit zero can.
    stats.record_tiflash_execution_summaries(&[1], &[summary(id)]);
    stats.record_tiflash_execution_summaries(&[1], &[rows(id, 0)]);
    let units = stats.get_tiflash_execution_units(1).unwrap();
    assert_ne!(units.missing & TIFLASH_UNIT_ROWS, 0);
    assert_ne!(units.observed & TIFLASH_UNIT_ROWS, 0);
    assert_eq!(units.rows, 16);

    // Collector reuse is the usual next-statement path, including reused
    // plan ids.
    let stats = RuntimeStatsColl::new(Some(stats));
    assert!(stats.get_tiflash_execution_units(1).is_none());
    stats.record_tiflash_execution_summaries(&[1], &[rows(id, 0)]);
    let units = stats.get_tiflash_execution_units(1).expect("found");
    assert_eq!(units.rows, 0);
    assert_ne!(units.observed & TIFLASH_UNIT_ROWS, 0);
}

#[test]
fn test_tiflash_execution_units_invalid() {
    let (id, other) = ("TableScan_1", "TableScan_2");
    let too_many = i64::MAX.unsigned_abs() + 1;
    // Go's nil entry has no Rust counterpart: a summary slice holds values.
    let cases = [
        ("duplicate", vec![summary(id), summary(id)], true),
        ("row conversion overflow", vec![rows(id, too_many)], true),
        ("unrelated", vec![rows(other, too_many), rows(id, 1)], false),
    ];
    for (name, summaries, invalid) in cases {
        let stats = RuntimeStatsColl::new(None);
        stats.record_tiflash_execution_summaries(&[1], &summaries);
        // Later normal evidence must not erase invalid state.
        stats.record_tiflash_execution_summaries(&[1], &[rows(id, 1)]);
        let units = stats.get_tiflash_execution_units(1).unwrap_or_default();
        assert_eq!(units.invalid, invalid, "{name}");
        assert!(stats.get_tiflash_execution_units(2).is_none(), "{name}");
    }

    let stats = RuntimeStatsColl::new(None);
    let s = ExecutorExecutionSummary {
        tiflash_network_summary: Some(TiFlashNetWorkSummary {
            inner_zone_send_bytes: Some(u64::MAX),
            ..Default::default()
        }),
        ..summary(id)
    };
    stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
    stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
    assert!(stats.get_tiflash_execution_units(1).unwrap().invalid);

    let stats = RuntimeStatsColl::new(None);
    let s = ExecutorExecutionSummary {
        tiflash_hash_table_stats: Some(TiFlashHashTableStats {
            size: Some(1),
            size_kind: Some(99),
            ..Default::default()
        }),
        ..rows(id, 1)
    };
    stats.record_tiflash_execution_summaries(&[1], &[s]);
    let units = stats.get_tiflash_execution_units(1).unwrap();
    assert!(!units.invalid);
    assert_eq!(units.rows, 1);
    assert_ne!(units.missing & TIFLASH_UNIT_HASH, 0);
    assert_eq!(units.hash_distinct_entries + units.hash_build_rows, 0);
}

#[test]
fn test_tiflash_execution_units_columnar() {
    let id = "TableScan_1";
    for (name, bytes, want_bytes, observed, invalid) in [
        ("missing", None, 0, false, false),
        ("zero", Some(0), 0, true, false),
        ("nonzero", Some(20), 40, true, false),
        ("overflow", Some(u64::MAX), u64::MAX, true, true),
    ] {
        let stats = RuntimeStatsColl::new(None);
        let s = ExecutorExecutionSummary {
            detail_info: Some(DetailInfo::ColumnarScanContext(ColumnarScanContext {
                user_read_bytes: bytes,
                mvcc_input_bytes: Some(100),
                ..Default::default()
            })),
            ..summary(id)
        };
        // Task contributions merge, but MVCC input bytes are not added to
        // user-read bytes.
        stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
        stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
        let units = stats.get_tiflash_execution_units(1).expect(name);
        assert_eq!(units.user_read_bytes, want_bytes, "{name}");
        assert_eq!(units.observed & TIFLASH_UNIT_SCAN != 0, observed, "{name}");
        assert_eq!(units.missing & TIFLASH_UNIT_SCAN != 0, !observed, "{name}");
        assert_eq!(units.invalid, invalid, "{name}");
    }
}

#[test]
fn test_tiflash_execution_units_join() {
    let id = "HashJoin_1";
    for (name, join, want, observed) in [
        ("missing message", None, 0, false),
        ("missing count", Some(TiFlashJoinStats::default()), 0, false),
        (
            "zero",
            Some(TiFlashJoinStats {
                joined_rows: Some(0),
            }),
            0,
            true,
        ),
        (
            "pairs",
            Some(TiFlashJoinStats {
                joined_rows: Some(12),
            }),
            24,
            true,
        ),
    ] {
        let stats = RuntimeStatsColl::new(None);
        // Join evidence does not depend on output rows or hash-table stats.
        let s = ExecutorExecutionSummary {
            tiflash_join_stats: join,
            ..summary(id)
        };
        stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
        stats.record_tiflash_execution_summaries(&[1], std::slice::from_ref(&s));
        let units = stats.get_tiflash_execution_units(1).expect(name);
        assert!(!units.invalid, "{name}");
        assert_eq!(units.joined_rows, want, "{name}");
        assert_eq!(units.observed & TIFLASH_UNIT_JOIN != 0, observed, "{name}");
        assert_eq!(units.missing & TIFLASH_UNIT_JOIN != 0, !observed, "{name}");
        // A legacy or interrupted task cannot erase earlier work or presence.
        stats.record_tiflash_execution_summaries(&[1], &[summary(id)]);
        let units = stats.get_tiflash_execution_units(1).unwrap();
        assert_eq!(units.joined_rows, want, "{name}");
        assert_eq!(units.observed & TIFLASH_UNIT_JOIN != 0, observed, "{name}");
        assert_ne!(units.missing & TIFLASH_UNIT_JOIN, 0, "{name}");
        let stats = RuntimeStatsColl::new(Some(stats));
        assert!(stats.get_tiflash_execution_units(1).is_none(), "{name}");
    }
}
