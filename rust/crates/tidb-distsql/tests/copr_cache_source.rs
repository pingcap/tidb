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

//! Direct coprocessor cache key and admission obligations from TiDB's Go tests.

use prost::Message;
use tidb_copr::copr_cache::build_copr_cache_key;
use tidb_copr::copr_cache::CoprCache;
use tidb_copr::copr_cache::CoprCacheAdmission;
use tidb_config::tikvcfg::CoprocessorCache;
use tidb_copr::copr_cache::CoprCacheError;
use tidb_copr::copr_cache::CoprCacheRequestContext;
use tidb_copr::copr_cache::CoprCacheResponseContext;
use tidb_copr::copr_cache::CoprCacheResponseOutcome;
use tidb_copr::copr_cache::CoprCacheValue;
use tidb_copr::coprocessor_request::CopRequest;
use tidb_kv::KeyRange;
use tidb_proto::{CoprocessorKeyRange, CoprocessorRequest, CoprocessorResponse};

const MILLISECOND: i64 = 1_000_000;

/// Go's zero `config.CoprocessorCache`.
const UNSET: CoprocessorCache = CoprocessorCache {
    capacity_mb: 0.0,
    admission_max_ranges: 0,
    admission_max_result_mb: 0.0,
    admission_min_process_ms: 0,
};

fn admission(config: CoprocessorCache) -> CoprCacheAdmission {
    CoprCacheAdmission::from_config(&config)
        .expect("valid source config")
        .expect("enabled source config")
}

fn cache() -> CoprCache {
    CoprCache::from_config(&CoprocessorCache {
        admission_min_process_ms: 5,
        admission_max_result_mb: 1.0,
        capacity_mb: 1.0,
        ..UNSET
    })
    .expect("valid source config")
    .expect("enabled source config")
}

#[test]
fn cloned_cache_handles_share_process_owned_entries() {
    let writer = cache();
    let reader = writer.clone();
    assert!(writer.set(
        b"shared".to_vec(),
        CoprCacheValue {
            data: b"across-statements".to_vec().into(),
            ..CoprCacheValue::default()
        },
    ));
    writer.wait();
    assert_eq!(
        reader.get(b"shared").map(|value| value.data.to_vec()),
        Some(b"across-statements".to_vec())
    );
}

fn request_context(region_id: u64, start_ts: u64) -> CoprCacheRequestContext {
    CoprCacheRequestContext {
        is_unary_cop: true,
        cacheable: true,
        region_id,
        start_ts,
    }
}

fn response_context(
    region_id: u64,
    start_ts: u64,
    paging_enabled: bool,
) -> CoprCacheResponseContext {
    CoprCacheResponseContext {
        start_ts,
        region_id,
        process_time_nanos: Some(5 * MILLISECOND),
        paging_task_index: 0,
        paging_enabled,
    }
}

#[test]
fn test_build_cache_key() {
    const BYTE_PAGING_SIZE: u64 = 0x0102_0304_0506_0708;
    const ROW_PAGING_SIZE: u64 = 0x1112_1314_1516_1718;

    let mut request = CopRequest {
        pb: CoprocessorRequest {
            tp: 0xab,
            start_ts: 0xaa_bb_cc,
            data: vec![0x18, 0, 0x20, 0, 0x40, 0, 0x5a, 0].into(),
            ..Default::default()
        },
        ranges: vec![
            KeyRange {
                start_key: vec![0x01].into(),
                end_key: vec![0x01, 0x02].into(),
            },
            KeyRange {
                start_key: vec![0x01, 0x01, 0x02].into(),
                end_key: vec![0x01, 0x01, 0x03].into(),
            },
        ].into(),
    };

    let expected = vec![
        0xab, 0x08, 0, 0, 0, 0x18, 0, 0x20, 0, 0x40, 0, 0x5a, 0, 0x01, 0, 0x01, 0x02, 0, 0x01,
        0x02, 0x03, 0, 0x01, 0x01, 0x02, 0x03, 0, 0x01, 0x01, 0x03,
    ];
    assert_eq!(build_copr_cache_key(&request).unwrap(), expected);

    request.pb.paging_size_bytes = BYTE_PAGING_SIZE;
    let mut paging_expected = expected.clone();
    paging_expected.push(1);
    assert_eq!(build_copr_cache_key(&request).unwrap(), paging_expected);

    request.pb.paging_size = ROW_PAGING_SIZE;
    request.pb.paging_size_bytes = 0;
    assert_eq!(build_copr_cache_key(&request).unwrap(), paging_expected);

    request.pb.paging_size_bytes = BYTE_PAGING_SIZE;
    assert_eq!(build_copr_cache_key(&request).unwrap(), paging_expected);

    request = CopRequest {
        pb: CoprocessorRequest {
            tp: 0xabcc,
            start_ts: 0xaa_bb_cc,
            data: vec![0x18].into(),
            ..Default::default()
        },
        ranges: Default::default(),
    };
    assert_eq!(
        build_copr_cache_key(&request),
        Err(CoprCacheError::RequestTypeTooBig)
    );
}

#[test]
fn test_admission() {
    let cache = admission(CoprocessorCache {
        admission_min_process_ms: 5,
        admission_max_result_mb: 1.0,
        capacity_mb: 1.0,
        ..UNSET
    });

    assert!(cache.check_request(0));
    assert!(cache.check_request(1000));
    assert!(!cache.check_response(0, 0, 0));
    assert!(!cache.check_response(0, 4 * MILLISECOND, 0));
    assert!(!cache.check_response(0, 5 * MILLISECOND, 0));
    assert!(!cache.check_response(1, 0, 0));
    assert!(!cache.check_response(1, 4 * MILLISECOND, 0));
    assert!(cache.check_response(1, 5 * MILLISECOND, 0));
    assert!(cache.check_response(1024, 5 * MILLISECOND, 0));
    assert!(cache.check_response(1024 * 1024, 5 * MILLISECOND, 0));
    assert!(!cache.check_response(1024 * 1024 + 1, 5 * MILLISECOND, 0));
    assert!(!cache.check_response(1024 * 1024 + 1, 4 * MILLISECOND, 0));
    assert!(cache.check_response(1024, 4 * MILLISECOND, 1));
    assert!(!cache.check_response(1024, 4 * MILLISECOND, 51));

    let cache = admission(CoprocessorCache {
        admission_max_ranges: 5,
        admission_min_process_ms: 5,
        admission_max_result_mb: 1.0,
        capacity_mb: 1.0,
    });
    assert!(cache.check_request(0));
    assert!(cache.check_request(5));
    assert!(!cache.check_request(6));
}

#[test]
fn test_disable() {
    let mut disabled = CoprCache::from_config(&CoprocessorCache {
        capacity_mb: 0.0,
        ..UNSET
    })
    .unwrap();
    assert!(disabled.is_none());

    // Go permits calls through a nil *coprCache and returns false/nil. The
    // Rust owner makes disabled state explicit, so its caller performs the
    // same three operations through Option without fabricating an enabled
    // cache value.
    assert!(!disabled
        .as_mut()
        .is_some_and(|cache| cache.set(b"foo".to_vec(), CoprCacheValue::default(),)));
    assert!(disabled
        .as_ref()
        .and_then(|cache| cache.get(b"foo"))
        .is_none());
    assert!(!disabled
        .as_ref()
        .is_some_and(|cache| { cache.check_response_admission(1024, 5_000 * MILLISECOND, 0) }));

    assert_eq!(
        CoprCache::from_config(&CoprocessorCache {
            capacity_mb: 0.001,
            ..UNSET
        })
        .unwrap_err(),
        CoprCacheError::AdmissionMaxResultMustBePositive
    );

    assert!(CoprCache::from_config(&CoprocessorCache {
        capacity_mb: 0.001,
        admission_max_result_mb: 1.0,
        ..UNSET
    })
    .unwrap()
    .is_some());

    let less_than_one_byte_mb = 0.5 / (1024.0 * 1024.0);
    assert_eq!(
        CoprCache::from_config(&CoprocessorCache {
            capacity_mb: less_than_one_byte_mb,
            admission_max_result_mb: 1.0,
            ..UNSET
        })
        .unwrap_err(),
        CoprCacheError::CapacityMustBePositive
    );
    assert_eq!(
        CoprCache::from_config(&CoprocessorCache {
            capacity_mb: 1.0,
            admission_max_result_mb: less_than_one_byte_mb,
            ..UNSET
        })
        .unwrap_err(),
        CoprCacheError::AdmissionMaxResultMustBePositive
    );
}

#[test]
fn test_cache_value_len() {
    // On the source's 64-bit target this is four 24-byte slice headers and
    // four 8-byte integers, the Go unsafe.Sizeof value the accounting keeps
    // whatever the Rust value's own layout is.
    assert_eq!(tidb_copr::copr_cache::GO_COPR_CACHE_VALUE_SIZE, 128);

    let value = CoprCacheValue {
        timestamp: 0x123,
        region_id: 0x1,
        region_data_version: 0x3,
        ..CoprCacheValue::default()
    };
    assert_eq!(value.len(), 128);

    let value = CoprCacheValue {
        key: b"foobar".to_vec(),
        data: b"12345678".to_vec().into(),
        timestamp: 0x123,
        region_id: 0x1,
        region_data_version: 0x3,
        ..CoprCacheValue::default()
    };
    assert_eq!(value.len(), 128 + value.key.len() + value.data.len());

    let value = CoprCacheValue {
        key: b"foobar".to_vec(),
        data: b"12345678".to_vec().into(),
        timestamp: 0x123,
        region_id: 0x1,
        region_data_version: 0x3,
        page_end: Some(b"3235".to_vec()),
        ..CoprCacheValue::default()
    };
    assert_eq!(
        value.len(),
        128 + value.key.len() + value.data.len() + value.page_end.as_ref().unwrap().len()
    );
}

#[test]
fn test_get_set_and_live_request_response_lifecycle() {
    // Go `DistSQLCoprCacheCounter`, as `/metrics` shows it.
    let counted = |label| tidb_metrics::distsql::COPR_CACHE.with_label_values(&[label]).get();
    let (miss_before, hit_before) = (counted("miss"), counted("hit"));
    let cache = cache();
    assert!(cache.get(b"foo").is_none());
    assert!(cache.set(
        b"foo".to_vec(),
        CoprCacheValue {
            key: b"caller value is replaced".to_vec(),
            data: b"bar".to_vec().into(),
            timestamp: 0x123,
            region_id: 0x1,
            region_data_version: 0x3,
            ..CoprCacheValue::default()
        }
    ));
    cache.wait();
    assert_eq!(cache.get(b"foo").unwrap().data.as_ref(), b"bar");
    assert_eq!(cache.get(b"foo").unwrap().key, b"foo");
    assert!(cache.get(b"foO").is_none());

    // Rust owns both map and retained-value keys. Mutating a caller copy can
    // neither invalidate the insertion nor make another exact key match.
    let mut caller_key = b"stable-key".to_vec();
    assert!(cache.set(
        caller_key.clone(),
        CoprCacheValue {
            data: b"stable-value".to_vec().into(),
            ..CoprCacheValue::default()
        },
    ));
    cache.wait();
    caller_key.fill(b'x');
    assert_eq!(
        cache.get(b"stable-key").unwrap().data.as_ref(),
        b"stable-value"
    );
    assert!(cache.get(&caller_key).is_none());

    let mut request = CopRequest {
        pb: CoprocessorRequest {
            tp: 0xab,
            data: b"dag".to_vec().into(),
            paging_size_bytes: 1024,
            ..Default::default()
        },
        ranges: vec![KeyRange {
            start_key: b"a".to_vec().into(),
            end_key: b"z".to_vec().into(),
        }].into(),
    };
    let lookup = cache
        .prepare_request(&mut request, request_context(7, 100))
        .unwrap();
    assert!(request.pb.is_cache_enabled);
    assert_eq!(request.pb.cache_if_match_version, 0);
    assert!(lookup.value().is_none());

    let mut miss = CoprocessorResponse {
        data: b"cached".to_vec().into(),
        range: Some(CoprocessorKeyRange {
            start: b"m".to_vec().into(),
            end: b"z".to_vec().into(),
        }),
        cache_last_version: 9,
        can_be_cached: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        cache
            .handle_response(&mut miss, Some(&lookup), response_context(7, 100, true),)
            .unwrap(),
        CoprCacheResponseOutcome::Stored
    );
    cache.wait();

    let lookup = cache
        .prepare_request(&mut request, request_context(7, 101))
        .unwrap();
    assert_eq!(request.pb.cache_if_match_version, 9);
    assert_eq!(
        lookup.value().unwrap().page_start.as_deref(),
        Some(&b"m"[..])
    );

    cache.wait();
    let mut hit = CoprocessorResponse {
        is_cache_hit: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        cache
            .handle_response(&mut hit, Some(&lookup), response_context(7, 101, true),)
            .unwrap(),
        CoprCacheResponseOutcome::Hit
    );
    assert_eq!(hit.data.as_ref(), b"cached");
    assert_eq!(hit.range.unwrap().start.as_ref(), b"m");
    // The counters are process-global like Go's Prometheus vectors. Other
    // parallel tests can only increase them, so assert the lifecycle's
    // monotonic minimum rather than an exact isolated delta.
    assert!(counted("miss") >= miss_before + 1.0);
    assert!(counted("hit") >= hit_before + 1.0);

    let stale_region = cache
        .prepare_request(&mut request, request_context(8, 101))
        .unwrap();
    assert_eq!(request.pb.cache_if_match_version, 0);
    assert!(stale_region.value().is_none());

    let stale_timestamp = cache
        .prepare_request(&mut request, request_context(7, 99))
        .unwrap();
    assert_eq!(request.pb.cache_if_match_version, 0);
    assert!(stale_timestamp.value().is_none());
}

#[test]
fn request_eligibility_and_bounded_storage_stay_inside_the_owner() {
    let cache = CoprCache::from_config(&CoprocessorCache {
        capacity_mb: 0.0003,
        admission_max_ranges: 1,
        admission_max_result_mb: 1.0,
        ..UNSET
    })
    .unwrap()
    .unwrap();
    let mut request = CopRequest {
        pb: CoprocessorRequest {
            tp: 1,
            ..Default::default()
        },
        ranges: vec![KeyRange::default(), KeyRange::default()].into(),
    };
    assert!(cache
        .prepare_request(&mut request, request_context(1, 1))
        .is_none());
    assert!(!request.pb.is_cache_enabled);

    request.ranges = request.ranges.slice(0, 1);
    assert!(cache
        .prepare_request(
            &mut request,
            CoprCacheRequestContext {
                cacheable: false,
                ..request_context(1, 1)
            },
        )
        .is_none());
    assert!(!request.pb.is_cache_enabled);

    let small_value = CoprCacheValue {
        data: vec![1; 100].into(),
        ..CoprCacheValue::default()
    };
    assert!(cache.set(b"first".to_vec(), small_value.clone()));
    cache.wait();
    assert!(cache.set(b"second".to_vec(), small_value));
    cache.wait();
    assert_eq!(cache.len(), 1);
    assert_eq!(
        [b"first".as_slice(), b"second".as_slice()]
            .into_iter()
            .filter(|key| cache.get(key).is_some())
            .count(),
        1
    );
    assert!(cache.set(
        b"oversize".to_vec(),
        CoprCacheValue {
            data: vec![2; 400].into(),
            ..CoprCacheValue::default()
        },
    ));
    cache.wait();
    assert!(cache.get(b"oversize").is_none());
    assert_eq!(cache.len(), 1);
}

#[test]
fn response_cache_fields_keep_exact_wire_numbers() {
    let response = CoprocessorResponse {
        is_cache_hit: true,
        cache_last_version: 42,
        can_be_cached: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        response.encode_to_vec(),
        vec![0x38, 0x01, 0x40, 0x2a, 0x48, 0x01]
    );
}

#[test]
fn hit_without_a_valid_local_value_is_rejected() {
    let cache = cache();
    let mut response = CoprocessorResponse {
        data: b"tikv must remain untouched".to_vec().into(),
        range: Some(CoprocessorKeyRange {
            start: b"a".to_vec().into(),
            end: b"z".to_vec().into(),
        }),
        is_cache_hit: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        cache.handle_response(&mut response, None, response_context(7, 100, false)),
        Err(CoprCacheError::IllegalCacheHit)
    );
    assert_eq!(response.data.as_ref(), b"tikv must remain untouched");
    assert_eq!(response.range.unwrap().start.as_ref(), b"a");
}

#[test]
fn paging_hit_preserves_absent_present_empty_and_nonpaging_range_states() {
    let cache = cache();
    let mut request = CopRequest {
        pb: CoprocessorRequest {
            tp: 1,
            data: b"range-presence".to_vec().into(),
            paging_size_bytes: 1,
            ..Default::default()
        },
        ranges: vec![KeyRange {
            start_key: b"a".to_vec().into(),
            end_key: b"z".to_vec().into(),
        }].into(),
    };
    let lookup = cache
        .prepare_request(&mut request, request_context(7, 100))
        .unwrap();
    let mut empty_range_miss = CoprocessorResponse {
        data: b"empty-range".to_vec().into(),
        range: Some(CoprocessorKeyRange::default()),
        cache_last_version: 1,
        can_be_cached: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        cache
            .handle_response(
                &mut empty_range_miss,
                Some(&lookup),
                response_context(7, 100, true),
            )
            .unwrap(),
        CoprCacheResponseOutcome::Stored
    );
    cache.wait();
    let empty_range_lookup = cache
        .prepare_request(&mut request, request_context(7, 101))
        .unwrap();
    assert_eq!(
        empty_range_lookup.value().unwrap().page_start.as_deref(),
        Some(&b""[..])
    );
    let mut empty_range_hit = CoprocessorResponse {
        is_cache_hit: true,
        ..CoprocessorResponse::default()
    };
    cache
        .handle_response(
            &mut empty_range_hit,
            Some(&empty_range_lookup),
            response_context(7, 101, true),
        )
        .unwrap();
    assert_eq!(empty_range_hit.range, Some(CoprocessorKeyRange::default()));

    let absent_key = build_copr_cache_key(&CopRequest {
        pb: CoprocessorRequest {
            data: b"absent-range".to_vec().into(),
            ..request.pb.clone()
        },
        ranges: request.ranges.clone(),
    })
    .unwrap();
    assert!(cache.set(
        absent_key,
        CoprCacheValue {
            data: b"absent-range".to_vec().into(),
            timestamp: 100,
            region_id: 7,
            region_data_version: 2,
            page_start: None,
            page_end: None,
            ..CoprCacheValue::default()
        },
    ));
    cache.wait();
    let mut absent_request = CopRequest {
        pb: CoprocessorRequest {
            data: b"absent-range".to_vec().into(),
            ..request.pb
        },
        ranges: request.ranges,
    };
    let absent_lookup = cache
        .prepare_request(&mut absent_request, request_context(7, 101))
        .unwrap();
    let mut absent_hit = CoprocessorResponse {
        is_cache_hit: true,
        range: Some(CoprocessorKeyRange {
            start: b"stale".to_vec().into(),
            end: b"stale".to_vec().into(),
        }),
        ..CoprocessorResponse::default()
    };
    cache
        .handle_response(
            &mut absent_hit,
            Some(&absent_lookup),
            response_context(7, 101, true),
        )
        .unwrap();
    assert!(absent_hit.range.is_none());

    let mut nonpaging_hit = CoprocessorResponse {
        is_cache_hit: true,
        range: Some(CoprocessorKeyRange {
            start: b"transport".to_vec().into(),
            end: b"range".to_vec().into(),
        }),
        ..CoprocessorResponse::default()
    };
    cache
        .handle_response(
            &mut nonpaging_hit,
            Some(&absent_lookup),
            response_context(7, 101, false),
        )
        .unwrap();
    assert_eq!(nonpaging_hit.range.unwrap().start.as_ref(), b"transport");
}

#[test]
fn cache_key_rejects_oversized_range_keys_in_source_order() {
    // Go `coprCacheBuildKey` checks the start key before the end key and
    // requires both to fit the two-byte length prefix (`math.MaxUint16`).
    // Go's own `TestBuildCacheKey` exercises only the `Tp too big` branch, so
    // these two error paths are pinned here.
    let oversized = vec![0u8; usize::from(u16::MAX) + 1];
    let mut request = CopRequest {
        pb: CoprocessorRequest {
            tp: 1,
            ..Default::default()
        },
        ranges: vec![KeyRange {
            start_key: oversized.clone().into(),
            end_key: b"z".to_vec().into(),
        }].into(),
    };
    assert_eq!(
        build_copr_cache_key(&request),
        Err(CoprCacheError::StartKeyTooBig)
    );

    request.ranges.reset(vec![KeyRange {
        start_key: b"a".to_vec().into(),
        end_key: oversized.into(),
    }]);
    assert_eq!(
        build_copr_cache_key(&request),
        Err(CoprCacheError::EndKeyTooBig)
    );
}

#[test]
fn negative_request_type_keeps_go_uint8_low_byte() {
    // Go only rejects `Tp > math.MaxUint8`, so a negative `kv.Request.Tp`
    // still reaches `key[0] = uint8(copReq.Tp)` and keeps its low byte.
    let request = CopRequest {
        pb: CoprocessorRequest {
            tp: -1,
            ..Default::default()
        },
        ranges: Default::default(),
    };
    let key = build_copr_cache_key(&request).expect("a negative Tp is not rejected");
    assert_eq!(key[0], 0xff);
}

#[test]
fn test_issue_24118() {
    let error = CoprCacheAdmission::from_config(&CoprocessorCache {
        admission_min_process_ms: 5,
        admission_max_result_mb: 1.0,
        capacity_mb: -1.0,
        ..UNSET
    })
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Capacity must be > 0 to enable the cache"
    );
}

#[test]
fn frequently_read_coprocessor_result_survives_cold_admission() {
    let cache = CoprCache::from_config(&CoprocessorCache {
        capacity_mb: 300.0 / 1_048_576.0,
        admission_max_result_mb: 1.0,
        ..UNSET
    })
    .unwrap()
    .unwrap();
    let value = CoprCacheValue {
        data: vec![1; 100].into(),
        ..CoprCacheValue::default()
    };
    assert!(cache.set(b"hot".to_vec(), value.clone()));
    cache.wait();
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    for _ in 0..1024 {
        assert!(cache.get(b"hot").is_some());
    }
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    assert!(cache.set(b"cold".to_vec(), value));
    cache.wait();
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    assert!(
        cache.get(b"hot").is_some(),
        "hot result lost to a never-read replacement"
    );
    assert!(cache.get(b"cold").is_none());
}

#[test]
fn cache_close_joins_shared_owner_and_retained_values_survive() {
    let cache = cache();
    cache.set(
        b"retained".to_vec(),
        CoprCacheValue {
            data: b"payload".to_vec().into(),
            ..Default::default()
        },
    );
    cache.wait();
    let value = cache.get(b"retained").unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &value,
        &cache.get(b"retained").unwrap()
    ));
    let alias = cache.clone();
    cache.close();
    assert!(alias.get(b"retained").is_none());
    assert!(!alias.set(b"new".to_vec(), CoprCacheValue::default()));
    assert_eq!(value.data.as_ref(), b"payload");
}

/// Go stores `slices.Clone(resp.pbResp.Data)`. The response's bytes are a
/// slice of the connection's receive buffer, which a cached slice of it would
/// keep whole while the cache counts the slice alone.
#[test]
fn a_cached_response_does_not_keep_the_receive_buffer() {
    let cache = cache();
    let mut request = CopRequest {
        pb: CoprocessorRequest {
            data: b"dag".to_vec().into(),
            ..Default::default()
        },
        ranges: vec![KeyRange { start_key: b"a".to_vec().into(), end_key: b"z".to_vec().into() }].into(),
    };
    let lookup = cache.prepare_request(&mut request, request_context(7, 100)).unwrap();
    let receive_buffer = prost::bytes::Bytes::from(vec![7; 64 << 10]);
    let mut response = CoprocessorResponse {
        data: receive_buffer.slice(100..400),
        cache_last_version: 9,
        can_be_cached: true,
        ..CoprocessorResponse::default()
    };
    assert_eq!(
        cache.handle_response(&mut response, Some(&lookup), response_context(7, 100, false)).unwrap(),
        CoprCacheResponseOutcome::Stored
    );
    cache.wait();
    drop(response);
    assert_eq!(cache.get(lookup.key()).unwrap().data.as_ref(), &[7; 300]);
    assert!(receive_buffer.is_unique());
}
