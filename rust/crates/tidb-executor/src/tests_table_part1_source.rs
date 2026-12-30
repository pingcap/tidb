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

//! Source-backed inventory for manifest batch `b150`, `pkg/table`.
//!
//! This is the deterministic items 1--60 of the repository-wide `pkg/table`
//! test enumeration. The module keeps one Rust carrier for every upstream
//! `Test*` or `Benchmark*` function. Runnable carriers use the executor's
//! public SQL, key-codec, and metadata seams; Go-only transaction-buffer,
//! failpoint, cache-lease, and session/information-schema behavior remains an
//! explicit ignored carrier rather than an invented approximation.

#![cfg(test)]



/// `pkg/table/tables/tables_test.go:271::TestRowKeyCodec`.
#[test]
fn test_row_key_codec() {
    use tidb_tablecodec::table_key::{
        decode_record_key, decode_row_key, encode_row_key_with_handle, RecordHandle,
    };

    for (table_id, handle) in [(1, 1_234_567_890), (2, 1), (3, -1), (4, -1)] {
        let key = encode_row_key_with_handle(table_id, &RecordHandle::Int(handle));
        assert_eq!(
            decode_record_key(&key),
            Ok((table_id, RecordHandle::Int(handle)))
        );
        assert_eq!(decode_row_key(&key), Ok(RecordHandle::Int(handle)));
    }
    for invalid in [
        "",
        "x",
        "t1",
        "t12345678",
        "t12345678_i",
        "t12345678_r1",
        "t12345678_r1234567",
    ] {
        assert!(
            decode_row_key(invalid.as_bytes()).is_err(),
            "invalid: {invalid:?}"
        );
    }
}
