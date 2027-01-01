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

//! Byte-literal and numeric anchors that upgrade the structural ports of
//! `pkg/distsql/request_builder_test.go`.
//!
//! The sibling `request_builder_source.rs` derives its expectations with the
//! same codec primitives as the implementation, exactly like Go's own
//! `getExpectedRanges` helper does. This module adds the complementary
//! anchors that cannot be derived locally: the checked-in byte arrays every
//! Go `require.Equal(t, expect[i], actual[i])` compares against (copied
//! verbatim from `origin/master`'s `TestTableRangesToKVRanges` /
//! `TestIndexRangesToKVRanges`), plus the numeric `kv.Request` field values
//! those tests pin through their struct literals.

use tidb_ranger::types::Range;
use tidb_distsql::{index_ranges_to_kv_ranges, table_ranges_to_kv_ranges, DistSQLContext, RequestBuilder, RequestEnvelope};
use tidb_kv::Priority;
use tidb_kv::RequestType;
use tidb_kv::ReplicaReadType;
use tidb_paging::MIN_PAGING_SIZE;
use tidb_paging::MIN_ALLOWED_MAX_PAGING_SIZE;
use tidb_kv::IsolationLevel;

fn datum(value: i64) -> tidb_datatype::Datum {
    tidb_datatype::Datum::Int(value)
}

/// Go's test ranges: `&ranger.Range{LowVal: ..., HighVal: ...,
/// Collators: collate.GetBinaryCollatorSlice(1)}`.
fn range(
    low: Vec<tidb_datatype::Datum>,
    high: Vec<tidb_datatype::Datum>,
    low_exclude: bool,
    high_exclude: bool,
) -> Range {
    Range {
        collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::Binary, low.len()),
        low_val: low.into(),
        high_val: high.into(),
        low_exclude,
        high_exclude,
    }
}

fn source_ranges() -> Vec<Range> {
    vec![
        range(vec![datum(1)], vec![datum(2)], false, false),
        range(vec![datum(2)], vec![datum(4)], true, true),
        range(vec![datum(4)], vec![datum(19)], false, true),
        range(vec![datum(19)], vec![datum(32)], true, false),
        range(vec![datum(34)], vec![datum(34)], true, false),
    ]
}

/// Record-key header shared by every expectation: `t` + complemented-int64
/// table id 13 + `_r`, before the encoded boundary.
fn record_prefix() -> Vec<u8> {
    vec![
        0x74, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0d, 0x5f, 0x72,
    ]
}

fn master_table_range(low_tail: u8, high_tail: u8) -> (Vec<u8>, Vec<u8>) {
    let mut start = record_prefix();
    start.extend_from_slice(&[0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, low_tail]);
    let mut end = record_prefix();
    end.extend_from_slice(&[0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, high_tail]);
    (start, end)
}

/// Source: `pkg/distsql/request_builder_test.go::TestTableRangesToKVRanges`
/// (`pkg/distsql/request_builder.go:707 TableRangesToKVRanges`).
///
/// Five signed ranger ranges over table id 13 must land in these exact bytes;
/// the exclusion adjustments and PrefixNext expansion are anchored by
/// `origin/master` literals rather than re-derived encodings.
#[test]
fn table_ranges_to_kv_ranges_matches_master_byte_literals() {
    let actual = table_ranges_to_kv_ranges(13, &source_ranges()).expect("table ranges");
    let expected = [
        master_table_range(0x01, 0x03),
        master_table_range(0x03, 0x04),
        master_table_range(0x04, 0x13),
        master_table_range(0x14, 0x21),
        master_table_range(0x23, 0x23),
    ];
    assert_eq!(actual.len(), expected.len());
    for (range, (start_key, end_key)) in actual.iter().zip(expected) {
        assert_eq!(range.start_key.as_slice(), start_key.as_slice());
        assert_eq!(range.end_key.as_slice(), end_key.as_slice());
    }
}

/// Index-seek-key header: `t` + table id 12 + `_i` + complemented-int64 index
/// id 15, before the encoded boundary.
fn index_seek_prefix() -> Vec<u8> {
    vec![
        0x74, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x5f, 0x69, 0x80, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x0f,
    ]
}

fn master_index_range(low_tail: u8, high_tail: u8) -> (Vec<u8>, Vec<u8>) {
    let mut start = index_seek_prefix();
    start.extend_from_slice(&[0x03, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, low_tail]);
    let mut end = index_seek_prefix();
    end.extend_from_slice(&[0x03, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, high_tail]);
    (start, end)
}

/// Source: `pkg/distsql/request_builder_test.go::TestIndexRangesToKVRanges`
/// (`pkg/distsql/request_builder.go:969 IndexRangesToKVRanges`).
///
/// Same five ranges against table id 12, index id 15. The 28-byte literals
/// pin the full seek-key layout, including the mem-comparable int-value
/// prefix `0x03` the Go source keeps inside every encoded boundary.
#[test]
fn index_ranges_to_kv_ranges_matches_master_byte_literals() {
    let actual = index_ranges_to_kv_ranges(None, &[12], 15, &source_ranges()).expect("index ranges");
    let expected = [
        master_index_range(0x01, 0x03),
        master_index_range(0x03, 0x04),
        master_index_range(0x04, 0x13),
        master_index_range(0x14, 0x21),
        master_index_range(0x23, 0x23),
    ];
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].len(), expected.len());
    for (range, (start_key, end_key)) in actual[0].iter().zip(expected) {
        assert_eq!(range.start_key.as_slice(), start_key.as_slice());
        assert_eq!(range.end_key.as_slice(), end_key.as_slice());
    }
}

/// Go `IndexRangesToKVRangesWithInterruptSignal`'s charge to its
/// `memTracker`, captured by calling it on these ranges: a `kv.KeyRange`
/// per range, then the first range's four encoded keys' capacities per
/// range -- `EncodeKey`'s `preRealloc` estimate, a string's `EncodeBytes`
/// reallocation when its collation key outgrows it, a decimal's appends, and
/// `PrefixNext`'s exact copy.
#[test]
fn index_ranges_to_kv_ranges_charges_go_key_capacities() {
    use std::sync::Arc;
    use tidb_datatype::Datum;
    let charge = |ranges: &[Range]| {
        let tracker: Arc<tidb_memory::Tracker> = tidb_memory::Tracker::new(-1, -1);
        tidb_distsql::index_ranges_to_kv_ranges_with_mem_tracker(None, 12, 15, ranges, &tracker)
            .expect("index ranges");
        tracker.bytes_consumed()
    };
    assert_eq!(charge(&source_ranges()), 610);
    let text = Datum::new_collation_string_datum("abcdefghij", tidb_charset::Collation::Utf8Mb4GeneralCi);
    let strings = [
        Range {
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Utf8Mb4GeneralCi, tidb_charset::Collation::Binary]),
            low_val: vec![text.clone(), datum(7)].into(),
            high_val: vec![text.clone(), datum(7)].into(),
            low_exclude: false,
            high_exclude: false,
        },
        Range {
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Utf8Mb4GeneralCi, tidb_charset::Collation::Binary]),
            low_val: vec![text.clone(), datum(8)].into(),
            high_val: vec![text, datum(9)].into(),
            low_exclude: false,
            high_exclude: false,
        },
    ];
    assert_eq!(charge(&strings), 522);
    // A lone string's collation key outgrows the estimate: `EncodeBytes`
    // reallocates to exactly its groups.
    let text = Datum::new_collation_string_datum("abcdefghij", tidb_charset::Collation::Utf8Mb4GeneralCi);
    let lone = Range {
        collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Utf8Mb4GeneralCi]),
        low_val: tidb_ranger::types::RangeBound::one(text.clone()),
        high_val: tidb_ranger::types::RangeBound::one(text),
        low_exclude: false,
        high_exclude: true,
    };
    assert_eq!(charge(&[lone]), 198);
    let decimal = Datum::Decimal(tidb_datatype::Decimal::from_string("12.345").0);
    assert_eq!(charge(&[range(vec![decimal.clone()], vec![decimal], false, false)]), 145);
}

/// Source: request-builder default fields across
/// `TestRequestBuilder1..8` (`pkg/distsql/request_builder_test.go:249-798`).
///
/// Every Go expectation lists `Tp`, `IsolationLevel`, `Priority`,
/// `ReplicaRead`, `ResourceGroupName`, and paging bounds as concrete values.
/// The sibling port checks these only partially through field-by-field
/// comparisons that mirror several expectations at once; this pins the
/// complete default projection Go states in all eight literals.
#[test]
fn builder_session_projection_pins_the_go_request_field_defaults() {
    // DAG/Analyze/Checksum wire types from the expected structs.
    assert_eq!(RequestType::Dag.raw(), 103);
    assert_eq!(RequestType::Analyze.raw(), 104);
    assert_eq!(RequestType::Checksum.raw(), 105);

    // TestRequestBuilder5/6 set their own options; builders 1-4 and 7-8 run
    // SetFromSessionVars over a default session context, expecting exactly
    // Concurrency=DefDistSQLScanConcurrency, IsolationLevel=SI, Priority=0,
    // NotFillCache=false, ReplicaRead=leader, scope=global, name=default.
    let mut builder = RequestBuilder::new();
    builder
        .set_non_partitioned_key_ranges(Vec::new())
        .set_dag_request(RequestEnvelope::new(Vec::new()), vec![])
        .set_desc(false)
        .set_keep_order(false)
        .set_from_session_vars(&DistSQLContext::default(), None);
    let request = builder.build().expect("session-projected request");

    assert_eq!(request.request_type, RequestType::Dag);
    assert_eq!(request.isolation_level, IsolationLevel::Snapshot);
    assert_eq!(request.priority, Priority::Normal);
    assert_eq!(request.replica_read, ReplicaReadType::Leader);
    assert!(!request.not_fill_cache);
    assert_eq!(request.resource_group_name, "default");
    assert_eq!(request.start_ts, 0);
    assert_eq!(
        request.paging.min_size,
        u64::try_from(MIN_PAGING_SIZE).unwrap_or(request.paging.min_size)
    );
    assert_eq!(
        request.paging.max_size,
        u64::try_from(MIN_ALLOWED_MAX_PAGING_SIZE).unwrap_or(request.paging.max_size)
    );

    // `expect.Paging.MinPagingSize = paging.MinPagingSize` /
    // `MaxPagingSize = paging.MinAllowedMaxPagingSize` keep the Go constants.
    assert_eq!(MIN_PAGING_SIZE, 128);
    assert_eq!(MIN_ALLOWED_MAX_PAGING_SIZE, 50_000);
}
