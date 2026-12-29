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

use std::sync::Arc;

use tidb_bitmap::ConcurrentBitmap;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::RowPtr;
use tidb_datatype::{Datum, Decimal, FieldType, FieldTypeCode};
use tidb_memory::ActionOnExceed;
use tidb_variable::mem_quota::StatementMemory;

use super::{
    ConcurrentMapHashTable, HashContext, HashRowContainer, NaEntry, RowContainerForProbe, UnsafeHashTable,
    ENTRY_SIZE, ENTRY_STORE_SIZE,
};
use crate::concurrent_map::{ConcurrentMap, SHARD_COUNT};

/// Go `initBuildChunk`, but for its JSON column.
fn init_build_chunk(num_rows: i64) -> (Chunk, Vec<FieldType>) {
    use FieldTypeCode as T;
    let types = [T::LongLong, T::LongLong, T::Varchar, T::Varchar, T::NewDecimal].map(FieldType::new).to_vec();
    let mut chunk = Chunk::new_chunk_with_capacity(&types, num_rows as usize);
    for i in 0..num_rows {
        let text = format!("{i}.12345");
        chunk.append_null(0);
        chunk.append_int64(1, i);
        chunk.append_bytes(2, text.as_bytes());
        chunk.append_bytes(3, text.as_bytes());
        chunk.append_datum(4, &Datum::Decimal(Decimal::from_string(&text).0));
    }
    (chunk, types)
}

/// Go `testHashRowContainer`: two equal chunks, looked up by row 1's key.
/// `hash_row` is the row whose hash the probe uses: another than 1 stands for
/// Go's `hashCollision`.
fn check_hash_row_container(spill: bool, hash_row: usize) -> i64 {
    let num_rows = 10;
    let (mut chk0, types) = init_build_chunk(num_rows);
    let (chk1, _) = init_build_chunk(num_rows);
    let h_ctx = || HashContext::new(types[1..3].to_vec(), vec![1, 2], Vec::new());
    let memory = StatementMemory::default();
    let mut rows = HashRowContainer::new(h_ctx(), &types, num_rows as usize, memory.spill_storage());
    if spill {
        rows.row_container().action_spill_for_test().action(rows.mem_tracker());
    }
    rows.put_chunk_selected(chk0.alias(), None, &[]).unwrap();
    rows.put_chunk_selected(chk1, None, &[]).unwrap();
    assert_eq!(rows.hash_state_rows(), 20);
    assert_eq!(rows.len(), 20);
    rows.row_container().action_spill().wait_for_test();
    assert_eq!(rows.row_container().already_spilled(), spill);
    assert_eq!(rows.row_container().mem_tracker().bytes_consumed() == 0, spill);
    assert_eq!(rows.row_container().disk_tracker().bytes_consumed() > 0, spill);
    // The hash table itself stays in memory.
    assert!(rows.mem_tracker().bytes_consumed() > 0);

    let mut probe_ctx = h_ctx();
    probe_ctx.hash_chunk(&chk0, None, &[]).unwrap();
    let rows = Arc::new(rows);
    let mut probe = RowContainerForProbe::new(Arc::clone(&rows));
    probe.start_chunk();
    let (mut matched, mut ptrs) = (Vec::new(), Vec::new());
    let (key, row) = (probe_ctx.hash_vals[hash_row].sum64(), chk0.get_row(1));
    probe.get_matched_rows_and_ptrs(key, row, &probe_ctx, &mut matched, Some(&mut ptrs)).unwrap();
    let one = probe.get_one_matched_row(key, row, &probe_ctx).unwrap();
    if hash_row == 1 {
        // The last row put comes first.
        assert_eq!(ptrs, [RowPtr::new(1, 1), RowPtr::new(0, 1)]);
        assert!(one.is_some());
        probe.get_matched_rows_and_ptrs(key, row, &probe_ctx, &mut matched, None).unwrap();
        for ptr in &matched {
            let found = probe.chunks()[ptr.chk_idx as usize].get_row(ptr.row_idx as usize);
            assert_eq!(found.get_datum_row(&types), row.get_datum_row(&types));
        }
        assert_eq!(matched.len(), 2);
    } else {
        assert!(matched.is_empty() && ptrs.is_empty() && one.is_none());
    }
    rows.probe_collision()
}

/// Go `TestHashRowContainer`.
#[test]
fn test_hash_row_container() {
    for spill in [false, true] {
        assert_eq!(check_hash_row_container(spill, 1), 0, "spill={spill}");
        // Two rows have the key, each looked at by both searches.
        assert_eq!(check_hash_row_container(spill, 2), 4, "spill={spill}");
    }
    let mut state = HashRowContainer::new(HashContext::default(), &[], 1, StatementMemory::default().spill_storage());
    (0..2).for_each(|i| state.hash_table.put(i, RowPtr::new(0, 0)));
    for _ in 0..3 {
        state.hash_na_null_bucket.push(NaEntry { ptr: RowPtr::new(0, 0), null_bit_map: ConcurrentBitmap::new(1) });
    }
    assert_eq!(state.hash_state_rows(), 5);
}

/// The bytes of the slices Go's `entryStore` has after `entries` entries.
fn entry_slices_bytes(entries: i64) -> i64 {
    let mut lens = std::iter::successors(Some(64), |len| Some((len * 2).min(8192)));
    let mut allocated = lens.next().unwrap();
    while allocated < entries {
        allocated += lens.next().unwrap();
    }
    allocated * ENTRY_SIZE
}

/// Go `TestConcurrentMapHashTableMemoryUsage`.
#[test]
fn test_concurrent_map_hash_table_memory_usage() {
    let tracked = |m: &ConcurrentMapHashTable| {
        // Go `concurrentMapHashTableTrackedMemoryUsage`.
        ConcurrentMapHashTable::SIZE
            + SHARD_COUNT as i64 * ConcurrentMapHashTable::SHARD_SIZE
            + m.hash_map.bytes() as i64
            + ENTRY_STORE_SIZE
            + entry_slices_bytes(m.len() as i64)
    };
    let mut m = ConcurrentMapHashTable::new();
    assert_eq!(tracked(&m), m.mem_delta);
    for i in 0..6656u32 {
        m.put(u64::from(i) * SHARD_COUNT as u64, RowPtr::new(i, i));
    }
    // Seven slices, of 64 to 4,096 entries.
    assert_eq!(entry_slices_bytes(6656), 8128 * ENTRY_SIZE);
    assert!(m.hash_map.bytes() >= m.hash_map.real_bytes() * 75 / 100);
    assert_eq!(tracked(&m), m.get_and_clean_memory_delta());
    assert_eq!(m.get_and_clean_memory_delta(), 0);
}

/// Go `TestConcurrentMap`.
#[test]
fn test_concurrent_map() {
    const ITERATIONS: u32 = 1000;
    const MOD: u32 = 111;
    let mut m = ConcurrentMapHashTable::new();
    for i in 0..ITERATIONS {
        m.put(u64::from(i % MOD), RowPtr::new(i, i));
    }
    for i in 0..ITERATIONS {
        assert!(m.get(u64::from(i % MOD)).any(|ptr| ptr == RowPtr::new(i, i)), "{i}");
    }
    assert_eq!(m.get(u64::from(MOD)).count(), 0);
    assert_eq!(m.get(u64::from(MOD + 1)).count(), 0);
    let mut seen = Vec::new();
    m.iter(|key, ptr| {
        assert_eq!(key, u64::from(ptr.row_idx % MOD));
        seen.push(ptr.row_idx);
    });
    seen.sort_unstable();
    assert_eq!(seen, (0..ITERATIONS).collect::<Vec<_>>());
}

/// Go `TestConcurrentMapMemoryUsage`.
#[test]
fn test_concurrent_map_memory_usage() {
    let mut m = ConcurrentMap::new();
    let mut store = super::EntryStore::new();
    let mut mem_usage = m.bytes() as i64;
    for i in 0..10_240u32 {
        let (entry, _) = store.get_store(RowPtr::new(i, i));
        mem_usage += m.insert(u64::from(i), entry, &mut store);
    }
    assert_eq!(mem_usage, 283_840);
    assert_eq!(m.bytes(), 283_840);
    assert_eq!(m.real_bytes(), 376_320);
}

/// Go `unsafeHashTable`: a key's rows, the last one put first.
#[test]
fn an_unsafe_hash_table_returns_the_newest_row_first() {
    let mut table = UnsafeHashTable::new(4);
    for i in 0..6 {
        table.put(u64::from(i % 2), RowPtr::new(0, i));
    }
    assert_eq!(table.get(1).map(|ptr| ptr.row_idx).collect::<Vec<_>>(), [5, 3, 1]);
    assert_eq!(table.get(2).count(), 0);
}
