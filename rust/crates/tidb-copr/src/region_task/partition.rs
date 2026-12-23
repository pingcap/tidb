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

use super::KeyRanges;

/// Go builds cop tasks per partition, even when a region spans several
/// partitions. The table reader sends a sorted, flat list of record ranges.
/// Recover each physical table boundary without copying the ranges.
pub(super) fn record_group_end(ranges: &KeyRanges, first: usize, end: usize) -> usize {
    if first + 1 >= end {
        return end;
    }
    let start = |i| ranges.ref_at(i).start_key.as_slice();
    let key = start(first);
    // tablecodec.GenTableRecordPrefix: t + eight-byte ID + _r, after
    // the optional API V2 keyspace prefix.
    let offset = if key.first() == Some(&b'x') { 4 } else { 0 };
    if key.get(offset) != Some(&b't') || key.get(offset + 9..offset + 11) != Some(b"_r") {
        return end;
    }
    let prefix = &key[..offset + 11];
    if start(end - 1).starts_with(prefix) {
        return end;
    }
    let mut lo = first + 1;
    let mut hi = end;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if start(mid).starts_with(prefix) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[cfg(test)]
mod tests {
    use super::super::*;

    fn range(space: &[u8], pid: u64, lo: u8, hi: u8) -> KeyRange {
        let key = |handle| {
            let mut bytes = space.to_vec();
            bytes.push(b't');
            bytes.extend_from_slice(&(pid ^ (1 << 63)).to_be_bytes());
            bytes.extend_from_slice(b"_r");
            bytes.push(handle);
            Key::from_bytes(bytes)
        };
        KeyRange::new(key(lo), key(hi))
    }

    #[test]
    fn shared_region_keeps_table_partitions_separate() {
        for space in [b"".as_slice(), b"x\x00\x00\x01".as_slice()] {
            let ranges = vec![range(space, 7, 1, 3), range(space, 7, 5, 7), range(space, 8, 1, 9)];
            let mut metadata = KvRequestMetadata::default();
            metadata.request_type = tidb_kv::RequestType::Dag;
            metadata.key_ranges = Some(PartitionedKeyRanges::new_non_partitioned(ranges.clone()).into());
            let mut topology = [RegionTaskTopology { region_id: 1, ..Default::default() }];
            let tasks = build_region_tasks(&metadata, &topology).unwrap();
            assert_eq!(tasks.len(), 2);
            assert_eq!(tasks[0].ranges.to_ranges(), ranges[..2]);
            assert_eq!(tasks[1].ranges.to_ranges(), ranges[2..]);
            assert!(tasks.iter().all(|t| t.region_id == 1));

            // A bucket may split a range before the next partition begins.
            topology[0].bucket_keys = vec![range(space, 7, 6, 7).start_key.as_slice().to_vec().into()];
            let tasks = build_region_tasks(&metadata, &topology).unwrap();
            assert_eq!(tasks.len(), 3);
            assert_eq!(tasks[0].ranges.to_ranges(), [ranges[0].clone(), range(space, 7, 5, 6)]);
            assert_eq!(tasks[1].ranges.to_ranges(), [range(space, 7, 6, 7)]);
            assert_eq!(tasks[2].ranges.to_ranges(), ranges[2..]);
        }
    }
}
