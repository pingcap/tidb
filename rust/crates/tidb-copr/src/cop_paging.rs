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

//! The coprocessor read: Go `pkg/store/copr/coprocessor.go`.

mod cop_config;
mod cop_iterator;
mod cop_request;
pub(crate) mod cop_worker;
pub(crate) mod log_fields;
mod native_transport;
#[cfg(test)]
mod native_transport_tests;
mod tikv_rpc_contract;

pub use cop_config::CopRuntimeConfig;
pub use cop_iterator::{set_lite_worker_fallback_hook_for_test, CopIterator};
pub(crate) use native_transport::killed_error;
pub(crate) use cop_iterator::start_concurrent;
pub use log_fields::lock_info_text;
pub use native_transport::NativeCopResponse;

use tidb_proto::{CoprocessorKeyRange, CoprocessorResponse};

use crate::key_ranges::KeyRanges;

/// Storage-engine generation controlling the billed MVCC-byte basis.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadEngineGeneration {
    /// Classic TiKV bills processed MVCC bytes.
    Classic,
    /// Next-generation TiKV bills the larger of total and processed bytes.
    NextGeneration,
}

impl ReadEngineGeneration {
    /// Selects the generation from the source's compile-time kernel type.
    ///
    /// Go `pagingResponseReadBytes` reads `clientgoconfig.NextGen`, a const
    /// chosen by the `nextgen` build tag (`config/nextgen_on.go` /
    /// `nextgen_off.go`). `tidb-config`'s `nextgen` feature is that tag, so the
    /// production transport default follows the kernel instead of hardcoding
    /// the classic basis.
    #[must_use]
    pub fn from_kernel_type() -> Self {
        if tidb_config_kerneltype::is_next_gen() {
            Self::NextGeneration
        } else {
            Self::Classic
        }
    }
}

/// Extracts the MVCC byte count observed by adaptive paging.
#[must_use]
pub fn paging_response_read_bytes(
    response: Option<&CoprocessorResponse>,
    generation: ReadEngineGeneration,
) -> u64 {
    let Some(scan) = response
        .and_then(|response| response.exec_details_v2.as_ref())
        .and_then(|details| details.scan_detail_v2.as_ref())
    else {
        return 0;
    };
    match generation {
        ReadEngineGeneration::Classic => scan.processed_versions_size,
        ReadEngineGeneration::NextGeneration => {
            scan.total_versions_size.max(scan.processed_versions_size)
        }
    }
}

/// Extracts the TiKV process duration used by coprocessor-cache admission.
///
/// Go prefers the V2 envelope (nanoseconds, then its deprecated millisecond
/// projection) and reads the legacy response-level details only when that
/// complete envelope is absent.
#[must_use]
pub fn coprocessor_response_process_time_nanos(response: &CoprocessorResponse) -> Option<i64> {
    if let Some(details) = response.exec_details_v2.as_ref() {
        if let Some(time) = details.time_detail_v2.as_ref() {
            return Some(time.process_wall_time_ns as i64);
        }
        return details
            .time_detail
            .as_ref()
            .map(|time| (time.process_wall_time_ms as i64).wrapping_mul(1_000_000));
    }
    response
        .exec_details
        .as_ref()
        .and_then(|details| details.time_detail.as_ref())
        .map(|time| (time.process_wall_time_ms as i64).wrapping_mul(1_000_000))
}

/// Calculates ranges that must be retried after a partial paging response.
#[must_use]
pub fn calculate_paging_retry(
    ranges: &KeyRanges,
    split: Option<&CoprocessorKeyRange>,
    descending: bool,
) -> KeyRanges {
    let Some(split) = split else {
        return ranges.clone();
    };
    let key = if descending { &split.end } else { &split.start };
    ranges.split_for_paging(key, descending)
}

/// Calculates unconsumed ranges after a successful paging response.
#[must_use]
pub fn calculate_paging_remain(
    ranges: &KeyRanges,
    split: Option<&CoprocessorKeyRange>,
    descending: bool,
) -> KeyRanges {
    let Some(split) = split else {
        return ranges.clone();
    };
    let key = if descending { &split.start } else { &split.end };
    ranges.split_for_paging(key, descending)
}

/// Go `processedKeysOf`: the keys a response read, zero when it says nothing.
pub(crate) fn processed_keys_of(details: Option<&tidb_proto::kvrpcpb::ExecDetailsV2>) -> u64 {
    details
        .and_then(|details| details.scan_detail_v2.as_ref())
        .map_or(0, |scan| scan.processed_versions)
}

/// Go `sizeofExecDetails`, `unsafe.Sizeof(execdetails.ExecDetails{})`.
const SIZEOF_EXEC_DETAILS: i64 = 160;

/// Go `copResponse.MemSize`: the response's start key, its `CopRuntimeStats`
/// when execution info is collected, and its protobuf size. Go counts the
/// start key's capacity; this counts its length.
pub fn cop_response_mem_size(response: &CoprocessorResponse, start_key_len: usize, has_detail: bool) -> i64 {
    use prost::Message;
    let mut size = start_key_len as i64;
    if has_detail {
        size += SIZEOF_EXEC_DETAILS;
    }
    size + response.encoded_len() as i64
}

/// Go `MockResponseSizeForTest`: the size tests charge for one response.
pub const MOCK_RESPONSE_SIZE_FOR_TEST: i64 = 100 * 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_kv::KeyRange;

    #[test]
    fn paging_keeps_the_requested_half_of_already_split_ranges() {
        let range = |start: &[u8], end: &[u8]| KeyRange::new(start.into(), end.into());
        let original = KeyRanges::new(vec![range(b"a", b"e"), range(b"f", b"")]);
        let (_, ranges) = original.split(&b"b".as_slice().into());
        let page = CoprocessorKeyRange {
            start: b"c".as_slice().into(),
            end: b"f".as_slice().into(),
        };

        assert_eq!(
            calculate_paging_remain(&ranges, Some(&page), false).to_ranges(),
            [range(b"f", b"")],
        );
        assert_eq!(
            calculate_paging_retry(&ranges, Some(&page), false).to_ranges(),
            [range(b"c", b"e"), range(b"f", b"")],
        );
        assert_eq!(
            calculate_paging_remain(&ranges, Some(&page), true).to_ranges(),
            [range(b"b", b"c")],
        );
        assert_eq!(
            calculate_paging_retry(&ranges, Some(&page), true).to_ranges(),
            [range(b"b", b"e")],
        );
    }
}
