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

//! Direct paging-continuation tables from `pkg/store/copr`.

use std::time::Duration;

use prost::Message;
use tidb_copr::cop_paging::calculate_paging_remain;
use tidb_copr::cop_paging::calculate_paging_retry;
use tidb_copr::cop_paging::coprocessor_response_process_time_nanos;
use tidb_copr::cop_paging::decode_tikv_unary_response;
use tidb_copr::cop_paging::paging_response_read_bytes;
use tidb_copr::cop_paging::BatchBucketVersionUpdate;
use tidb_copr::cop_paging::CopPagingError;
use tidb_copr::cop_paging::CopPagingState;
use tidb_copr::cop_paging::CopRuntimeConfig;
use tidb_copr::cop_paging::ReadEngineGeneration;
use tidb_copr::key_ranges::KeyRanges;
use tidb_copr::region_task::RegionTaskEnvelope;
use tidb_copr::region_task::RegionTaskTopology;
use tidb_copr::response_channel::ResponseChannelEvent;
use tidb_kv::Key;
use tidb_kv::KeyRange;
use tidb_proto::{
    CoprocessorExecDetails, CoprocessorExecDetailsV2, CoprocessorKeyRange, CoprocessorResponse,
    CoprocessorScanDetailV2, CoprocessorTimeDetail, CoprocessorTimeDetailV2, KvrpcLockInfo,
};

fn ranges(keys: &[&str]) -> KeyRanges {
    KeyRanges::new(
        keys.chunks_exact(2)
            .map(|pair| {
                KeyRange::new(
                    Key::from_bytes(pair[0].as_bytes()),
                    Key::from_bytes(pair[1].as_bytes()),
                )
            })
            .collect(),
    )
}

fn split(start: &str, end: &str) -> CoprocessorKeyRange {
    CoprocessorKeyRange {
        start: start.as_bytes().to_vec().into(),
        end: end.as_bytes().to_vec().into(),
    }
}

fn strings(ranges: &KeyRanges) -> Vec<(String, String)> {
    ranges
        .to_ranges()
        .into_iter()
        .map(|range| {
            (
                String::from_utf8(range.start_key.as_bytes().to_vec()).unwrap(),
                String::from_utf8(range.end_key.as_bytes().to_vec()).unwrap(),
            )
        })
        .collect()
}

fn owned_ranges(ranges: Vec<(&str, &str)>) -> Vec<(String, String)> {
    ranges
        .into_iter()
        .map(|(start, end)| (start.to_owned(), end.to_owned()))
        .collect()
}

#[test]
fn retry_and_remain_match_every_directional_source_case() {
    let source = ranges(&["a", "c", "e", "g"]);
    let retry_cases = [
        ("b", "c", false, vec![("b", "c"), ("e", "g")]),
        ("e", "f", true, vec![("a", "c"), ("e", "f")]),
        ("b", "f", false, vec![("b", "c"), ("e", "g")]),
        ("b", "f", true, vec![("a", "c"), ("e", "f")]),
        ("a", "g", false, vec![("a", "c"), ("e", "g")]),
        ("a", "g", true, vec![("a", "c"), ("e", "g")]),
    ];
    for (start, end, desc, expected) in retry_cases {
        assert_eq!(
            strings(&calculate_paging_retry(
                &source,
                Some(&split(start, end)),
                desc
            )),
            owned_ranges(expected)
        );
    }
    assert_eq!(calculate_paging_retry(&source, None, false), source);

    let source = ranges(&["a", "c", "e", "g"]);
    let remain_cases = [
        ("a", "b", false, vec![("b", "c"), ("e", "g")]),
        ("f", "g", true, vec![("a", "c"), ("e", "f")]),
        ("a", "f", false, vec![("f", "g")]),
        ("b", "g", true, vec![("a", "b")]),
        ("a", "g", false, vec![]),
        ("a", "g", true, vec![]),
    ];
    for (start, end, desc, expected) in remain_cases {
        assert_eq!(
            strings(&calculate_paging_remain(
                &source,
                Some(&split(start, end)),
                desc
            )),
            owned_ranges(expected)
        );
    }
    assert_eq!(calculate_paging_remain(&source, None, true), source);
}

#[test]
fn response_read_bytes_matches_classic_and_next_generation_tables() {
    assert_eq!(
        paging_response_read_bytes(None, ReadEngineGeneration::Classic),
        0
    );
    let empty = CoprocessorResponse::default();
    assert_eq!(
        paging_response_read_bytes(Some(&empty), ReadEngineGeneration::Classic),
        0
    );
    for (processed, total, classic, next_generation) in [
        (1_048_576, 2_097_152, 1_048_576, 2_097_152),
        (1_048_576, 512 * 1024, 1_048_576, 1_048_576),
    ] {
        let response = CoprocessorResponse {
            exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
                scan_detail_v2: Some(CoprocessorScanDetailV2 {
                    processed_versions_size: processed,
                    total_versions_size: total,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            paging_response_read_bytes(Some(&response), ReadEngineGeneration::Classic),
            classic
        );
        assert_eq!(
            paging_response_read_bytes(Some(&response), ReadEngineGeneration::NextGeneration),
            next_generation
        );
    }
}

#[test]
fn paging_generation_defaults_to_the_source_kernel_type() {
    // Go `pagingResponseReadBytes` reads the compile-time
    // `clientgoconfig.NextGen` const (`config/nextgen_on.go` /
    // `nextgen_off.go`). The production transport default must follow
    // `tidb_config_kerneltype::is_next_gen()` rather than hardcoding the
    // classic basis.
    let expected = if tidb_config_kerneltype::is_next_gen() {
        ReadEngineGeneration::NextGeneration
    } else {
        ReadEngineGeneration::Classic
    };
    assert_eq!(ReadEngineGeneration::from_kernel_type(), expected);
    assert_eq!(CopRuntimeConfig::default().read_engine_generation, expected);
}

#[test]
fn response_process_time_prefers_nanoseconds_and_falls_back_to_milliseconds() {
    assert_eq!(
        coprocessor_response_process_time_nanos(&CoprocessorResponse::default()),
        None
    );
    let legacy_time = CoprocessorTimeDetail {
        process_wall_time_ms: 7,
        ..Default::default()
    };
    let legacy = CoprocessorResponse {
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
            time_detail: Some(legacy_time.clone()),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert_eq!(
        coprocessor_response_process_time_nanos(&legacy),
        Some(7_000_000)
    );
    let v2 = CoprocessorResponse {
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
            time_detail: Some(legacy_time),
            time_detail_v2: Some(CoprocessorTimeDetailV2 {
                process_wall_time_ns: 8_765_432,
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert_eq!(
        coprocessor_response_process_time_nanos(&v2),
        Some(8_765_432)
    );

    let response_legacy_time = CoprocessorResponse {
        exec_details: Some(CoprocessorExecDetails {
            time_detail: Some(CoprocessorTimeDetail {
                process_wall_time_ms: 9,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        coprocessor_response_process_time_nanos(&response_legacy_time),
        Some(9_000_000)
    );

    // Go treats the V2 envelope as authoritative when present, even when its
    // time-detail projections are both absent.
    let mixed = CoprocessorResponse {
        exec_details: response_legacy_time.exec_details.clone(),
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2::default())),
        ..Default::default()
    };
    assert_eq!(coprocessor_response_process_time_nanos(&mixed), None);
}

#[test]
fn decoded_response_reuses_go_lock_and_process_time_fields() {
    // Go `pkg/store/copr/coprocessor.go:1863-1881` decodes one response, then
    // reuses that object for lock handling at `:2162-2167` and coprocessor
    // runtime/cache process time at `:2667-2682`.
    // The Rust transport must expose those borrows from its one decoded
    // `CopReadTaskResponse` instead of parsing the protobuf a second time.
    let response = CoprocessorResponse {
        locked: Some(KvrpcLockInfo {
            key: b"lock-key".to_vec(),
            ..Default::default()
        }),
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
            time_detail_v2: Some(CoprocessorTimeDetailV2 {
                process_wall_time_ns: 123_456,
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let decoded = decode_tikv_unary_response(response.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.locked_ref().unwrap().key, b"lock-key");
    assert_eq!(decoded.process_time_nanos(), Some(123_456));
}

#[test]
fn successful_page_updates_ema_grows_size_and_feeds_response_channel() {
    let task = RegionTaskEnvelope {
        ranges: vec![
            KeyRange {
                start_key: b"a".to_vec().into(),
                end_key: b"c".to_vec().into(),
            },
            KeyRange {
                start_key: b"e".to_vec().into(),
                end_key: b"g".to_vec().into(),
            },
        ]
        .into(),
        paging: true,
        paging_size: 128,
        ..Default::default()
    };
    let mut state =
        CopPagingState::new(&task, false, 1024, ReadEngineGeneration::Classic, 4_194_304);
    let response = CoprocessorResponse {
        data: b"select-response".to_vec().into(),
        range: Some(split("a", "b")),
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
            scan_detail_v2: Some(CoprocessorScanDetailV2 {
                processed_versions_size: 1_000_000,
                total_versions_size: 2_000_000,
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let outcome = state
        .accept_response(&response, Duration::from_secs(1_000_000))
        .unwrap();
    assert_eq!(outcome.observed_read_bytes, 1_000_000);
    assert_eq!(outcome.next_paging_size, 256);
    assert_eq!(outcome.remaining_ranges[0].start_key, b"b");
    assert_eq!(state.predicted_read_bytes(), 1_000_000);
    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Result(
            b"select-response".to_vec().into()
        ))
    );

    let retry = state.retry_after_error(Some(&split("b", "c")));
    assert_eq!(retry.next_paging_size, 256);
    assert_eq!(retry.observed_read_bytes, 0);
}

#[test]
fn terminal_nil_range_cannot_resurrect_completed_paging_state() {
    let task = RegionTaskEnvelope {
        ranges: vec![KeyRange {
            start_key: b"a".to_vec().into(),
            end_key: b"z".to_vec().into(),
        }]
        .into(),
        paging: true,
        paging_size: 128,
        ..Default::default()
    };
    let mut state =
        CopPagingState::new(&task, false, 1024, ReadEngineGeneration::Classic, 4_194_304);
    let terminal = state
        .accept_response(
            &CoprocessorResponse {
                data: b"final-page".to_vec().into(),
                range: None,
                ..Default::default()
            },
            Duration::from_secs(1_000_000),
        )
        .unwrap();
    assert!(terminal.remaining_ranges.is_empty());
    assert_eq!(terminal.next_paging_size, 0);

    let retry = state.retry_after_error(Some(&split("m", "z")));
    assert!(retry.remaining_ranges.is_empty());
    assert_eq!(retry.next_paging_size, 0);

    let duplicate = state
        .accept_response(
            &CoprocessorResponse {
                data: b"must-not-reopen".to_vec().into(),
                range: Some(split("a", "m")),
                ..Default::default()
            },
            Duration::from_secs(1_000_001),
        )
        .unwrap();
    assert!(duplicate.remaining_ranges.is_empty());
    assert_eq!(duplicate.next_paging_size, 0);
    assert_eq!(duplicate.observed_read_bytes, 0);
}

#[test]
fn bounded_multi_page_channel_drains_then_emits_terminal_closed() {
    let task = RegionTaskEnvelope {
        ranges: vec![KeyRange {
            start_key: b"a".to_vec().into(),
            end_key: b"z".to_vec().into(),
        }]
        .into(),
        paging: true,
        paging_size: 128,
        response_channel_capacity: 2,
        ..Default::default()
    };
    let mut state = CopPagingState::new(&task, false, 1024, ReadEngineGeneration::Classic, 0);
    state
        .accept_response(
            &CoprocessorResponse {
                data: b"page-1".to_vec().into(),
                range: Some(split("a", "m")),
                ..Default::default()
            },
            Duration::from_secs(1_000_000),
        )
        .unwrap();
    state
        .accept_response(
            &CoprocessorResponse {
                data: b"page-2".to_vec().into(),
                range: None,
                ..Default::default()
            },
            Duration::from_secs(1_000_001),
        )
        .unwrap();

    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Result(b"page-1".to_vec().into()))
    );
    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Result(b"page-2".to_vec().into()))
    );
    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Closed)
    );
    assert_eq!(state.next_response().map(|(event, _)| event), None);
}

#[test]
fn bounded_channel_applies_backpressure_before_continuation_mutation() {
    let task = RegionTaskEnvelope {
        ranges: vec![KeyRange {
            start_key: b"a".to_vec().into(),
            end_key: b"z".to_vec().into(),
        }]
        .into(),
        paging: true,
        paging_size: 128,
        response_channel_capacity: 1,
        ..Default::default()
    };
    let mut state = CopPagingState::new(&task, false, 1024, ReadEngineGeneration::Classic, 0);
    let first = CoprocessorResponse {
        data: b"page-1".to_vec().into(),
        range: Some(split("a", "m")),
        ..Default::default()
    };
    state
        .accept_response(&first, Duration::from_secs(1_000_000))
        .unwrap();

    let second = CoprocessorResponse {
        data: b"page-2".to_vec().into(),
        range: Some(split("m", "t")),
        ..Default::default()
    };
    assert_eq!(
        state.accept_response(&second, Duration::from_secs(1_000_001)),
        Err(CopPagingError::Backpressure { capacity: 1 })
    );
    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Result(b"page-1".to_vec().into()))
    );
    let accepted = state
        .accept_response(&second, Duration::from_secs(1_000_001))
        .unwrap();
    assert_eq!(accepted.remaining_ranges[0].start_key, b"t");
    assert_eq!(
        state.next_response().map(|(event, _)| event),
        Some(ResponseChannelEvent::Result(b"page-2".to_vec().into()))
    );
}

#[test]
fn bucket_version_mismatch_targets_the_child_region_not_parent() {
    let child = RegionTaskEnvelope {
        region_id: 2,
        task_id: 1,
        buckets_version: 11,
        ..Default::default()
    };
    let parent = RegionTaskEnvelope {
        region_id: 1,
        buckets_version: 7,
        batch_task_list: vec![child],
        ..Default::default()
    };
    let keys = vec![b"m".to_vec(), b"n".to_vec(), Vec::new()];
    let update = BatchBucketVersionUpdate::for_child(&parent, 1, 99, keys.clone()).unwrap();
    assert_eq!(update.region_id, 2);
    assert_eq!(update.request_version, 11);
    let mut topology = vec![
        RegionTaskTopology {
            region_id: 1,
            buckets_version: 7,
            ..Default::default()
        },
        RegionTaskTopology {
            region_id: 2,
            buckets_version: 11,
            ..Default::default()
        },
    ];
    assert!(update.apply(&mut topology));
    assert_eq!(topology[0].buckets_version, 7);
    assert_eq!(topology[1].buckets_version, 99);
    assert_eq!(topology[1].bucket_keys, keys);
}
