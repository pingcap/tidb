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

//! What a handle map charges beyond the tests of `pkg/kv/key_test.go`.

use tidb_kv::{CommonHandle, Handle, HandleMap, PartitionHandle};

#[test]
fn partition_map_retains_its_charge_after_deleting_colliding_common_handles() {
    let handles: Vec<_> = (0..24)
        .map(|i| {
            let mut bytes = vec![0x80; 257];
            bytes[16 + 8 * i] = 0xff;
            let mut encoded = vec![2];
            tidb_codec::encode_compact_bytes(&mut encoded, &bytes);
            let common = CommonHandle::new(encoded).unwrap();
            Handle::from(PartitionHandle::new(7, Some(common.into())))
        })
        .collect();
    let mut map = HandleMap::new();
    for (i, key) in handles.iter().enumerate() {
        assert_eq!(map.set(key.clone(), i), None);
    }
    let full = map.mem_usage();
    let mut copy = map.clone();
    for (i, key) in handles.iter().enumerate().rev() {
        assert_eq!(copy.get(key), Some(&i));
        assert_eq!(copy.set(key.clone(), i + 1), Some(i));
        assert_eq!(copy.delete(key), Some(i + 1));
        assert_eq!(copy.delete(key), None);
    }
    assert!(copy.is_empty());
    assert_eq!(copy.mem_usage(), 32 + 16);
    assert_eq!(map.mem_usage(), full);
    let mut values = Vec::new();
    map.range(|key, value| {
        assert_eq!(map.get(key), Some(value));
        values.push(*value);
        true
    });
    values.sort_unstable();
    assert_eq!(values, (0..handles.len()).collect::<Vec<_>>());
    copy.set(handles[0].clone(), 0);
    assert_eq!(copy.get(&handles[0]), Some(&0));
}
