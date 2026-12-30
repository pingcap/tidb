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

//! The encrypted-spill vectors recorded from Go, for the chunk and the row
//! containers.

use tidb_datatype::{FieldType, FieldTypeCode};

use crate::chunk::Chunk;

const ENCRYPTED_GO_VECTORS: &str =
    include_str!("../../../difftests/chunk-tests/fixtures/encrypted_spill_vectors.tsv");

pub(crate) fn encrypted_go_vector(key: &str) -> &'static str {
    ENCRYPTED_GO_VECTORS
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix('\t'))
        .unwrap_or_else(|| panic!("encrypted fixture line {key} missing"))
}

pub(crate) fn fixture_cipher(key: &str) -> tidb_encrypt::CtrCipher {
    let specification = encrypted_go_vector(key);
    let (key_hex, nonce_hex) = specification
        .strip_prefix("key=")
        .and_then(|value| value.split_once(",nonce="))
        .expect("key and nonce fixture");
    let key: [u8; 16] = bytes_of(key_hex).try_into().expect("AES-128 key");
    let nonce: [u8; 8] = bytes_of(nonce_hex).try_into().expect("CTR nonce");
    tidb_encrypt::CtrCipher::new_for_test(key, u64::from_be_bytes(nonce))
        .expect("fixture cipher")
}

pub(crate) fn bytes_of(hex: &str) -> Vec<u8> {
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("hex pair"), 16)
                .expect("hex byte")
        })
        .collect()
}

pub(crate) fn encrypted_chunks() -> (Vec<FieldType>, Vec<Chunk>) {
    let fields = vec![
        FieldType::new(FieldTypeCode::Varchar),
        FieldType::new(FieldTypeCode::LongLong),
    ];
    let mut chunks = Vec::new();
    for chunk_idx in 0..9usize {
        let mut chk = Chunk::new_chunk_with_capacity(&fields, 32);
        for row_idx in 0..32usize {
            let ordinal = chunk_idx * 32 + row_idx;
            chk.append_string(0, "x".repeat(ordinal % 31 + 1));
            if ordinal % 11 == 5 {
                chk.append_null(1);
            } else {
                chk.append_int64(1, (ordinal * 17) as i64 - 9);
            }
        }
        chunks.push(chk);
    }
    (fields, chunks)
}
