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

use foldhash::fast::SeedableRandomState;
use foldhash::SharedSeed;
use hashbrown::HashMap;
use hashbrown::hash_map::RawEntryMut;
use std::alloc::Layout;
use std::borrow::Borrow;
use std::collections::hash_map::DefaultHasher;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::OnceLock;

/// Maximum Go Swiss-map table capacity before a directory split.
const MAX_TABLE_CAPACITY: usize = 1024;

/// Deterministic seed used by the original ABI test.
const MOCK_SEED_FOR_TEST: u64 = 4_992_862_800_126_241_206;

const SOURCE_GROUP_SLOTS: usize = 8;
const SOURCE_MAP_SIZE: u64 = 48;
const SOURCE_TABLE_SIZE: u64 = 32;
const SOURCE_POINTER_SIZE: u64 = 8;
const SOURCE_MAX_GROUPS_PER_TABLE: usize = MAX_TABLE_CAPACITY / SOURCE_GROUP_SLOTS;

/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_MAP_STRING_TO_ANY: u64 = 312;
/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_SET_STRING: u64 = 248;
/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_SET_FLOAT64: u64 = 184;
/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_SET_INT64: u64 = 184;
/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_MAP_STRING_TO_DECIMAL: u64 = 248;
/// Go Swiss-map bucket estimate retained for aggregate compatibility.
pub const DEF_BUCKET_MEMORY_USAGE_FOR_MAP_STRING_TO_STRING: u64 = 312;

/// Go runtime size and alignment of a Rust type's source counterpart.
///
/// Go obtains this information from the map's runtime type descriptor. Rust
/// has no equivalent runtime descriptor, so native counterpart types provide
/// the two values explicitly.
pub trait MapValueLayout {
    /// Source value size in bytes.
    const SOURCE_SIZE: usize;
    /// Source value alignment in bytes.
    const SOURCE_ALIGN: usize;
}

macro_rules! primitive_layout {
    ($($type:ty),+ $(,)?) => {
        $(
            impl MapValueLayout for $type {
                const SOURCE_SIZE: usize = std::mem::size_of::<Self>();
                const SOURCE_ALIGN: usize = std::mem::align_of::<Self>();
            }
        )+
    };
}

primitive_layout!(
    (),
    bool,
    i8,
    i16,
    i32,
    i64,
    isize,
    u8,
    u16,
    u32,
    u64,
    usize,
    f32,
    f64,
);

impl MapValueLayout for String {
    const SOURCE_SIZE: usize = 16;
    const SOURCE_ALIGN: usize = 8;
}

impl<T> MapValueLayout for Vec<T> {
    const SOURCE_SIZE: usize = 24;
    const SOURCE_ALIGN: usize = 8;
}

impl<T> MapValueLayout for Box<T> {
    const SOURCE_SIZE: usize = SOURCE_POINTER_SIZE as usize;
    const SOURCE_ALIGN: usize = SOURCE_POINTER_SIZE as usize;
}

/// Source-shaped key/value slot and control-group geometry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MapType {
    /// Bytes in one control group plus its key/value slots.
    pub group_size: usize,
    /// Padded bytes in one key/value slot.
    pub slot_size: usize,
    /// Offset of the value inside the logical slot.
    pub elem_offset: usize,
}

fn map_type<K, V>() -> MapType
where
    K: MapValueLayout,
    V: MapValueLayout,
{
    let key = Layout::from_size_align(K::SOURCE_SIZE, K::SOURCE_ALIGN)
        .expect("source key layout must be valid");
    let value = Layout::from_size_align(V::SOURCE_SIZE, V::SOURCE_ALIGN)
        .expect("source value layout must be valid");
    let (slot, elem_offset) = key
        .extend(value)
        .expect("key/value layout must fit address space");
    // Go's struct layout pads a trailing zero-size field by one byte, so a
    // pointer to it never points past the slot: a set's
    // `struct{key K; elem struct{}}` slot is a byte longer, then aligned.
    let slot = if V::SOURCE_SIZE == 0 && K::SOURCE_SIZE != 0 {
        Layout::from_size_align(slot.size() + 1, slot.align()).expect("padded slot layout")
    } else {
        slot
    };
    let slot = slot.pad_to_align();
    let controls = Layout::new::<u64>();
    let slots = Layout::from_size_align(
        slot.size()
            .checked_mul(SOURCE_GROUP_SLOTS)
            .expect("map group layout must fit address space"),
        slot.align(),
    )
    .expect("map slot layout");
    let (group, _) = controls
        .extend(slots)
        .expect("map group layout must fit address space");

    MapType {
        group_size: group.pad_to_align().size(),
        slot_size: slot.size(),
        elem_offset,
    }
}

const TABLE_LOAD: usize = SOURCE_MAX_GROUPS_PER_TABLE * (SOURCE_GROUP_SLOTS - 1);

/// Total directory entries, distinct tables and control groups in Go's map.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MapGeometry {
    directory: usize,
    tables: usize,
    groups: usize,
}

impl MapGeometry {
    fn reserved(capacity: usize) -> Self {
        if capacity <= SOURCE_GROUP_SLOTS {
            return Self {
                directory: 0,
                tables: 0,
                groups: 1,
            };
        }
        // Go NewMap divides the target slot count across directories before
        // newTable rounds each reservation to a power of two.
        let slots = capacity
            .checked_mul(SOURCE_GROUP_SLOTS)
            .expect("map capacity must fit usize")
            / (SOURCE_GROUP_SLOTS - 1);
        let tables = slots.div_ceil(MAX_TABLE_CAPACITY).next_power_of_two();
        let groups = (slots / tables).next_power_of_two() / SOURCE_GROUP_SLOTS * tables;
        Self {
            directory: tables,
            tables,
            groups,
        }
    }

    fn single_table(used: usize) -> Self {
        if used <= SOURCE_GROUP_SLOTS {
            return Self {
                directory: 0,
                tables: 0,
                groups: 1,
            };
        }
        Self {
            directory: 1,
            tables: 1,
            groups: used.div_ceil(SOURCE_GROUP_SLOTS - 1).next_power_of_two(),
        }
    }

    fn size(self, group_size: u64) -> u64 {
        SOURCE_MAP_SIZE
            + self.directory as u64 * SOURCE_POINTER_SIZE
            + self.tables as u64 * SOURCE_TABLE_SIZE
            + self.groups as u64 * group_size
    }

    // Also return a lower bound on how many distinct inserts every leaf can
    // accommodate. Deletes and overwrites cannot increase its allocation.
    fn measure<'a, K: Hash + 'a>(
        capacity: usize,
        keys: impl ExactSizeIterator<Item = &'a K> + Clone,
        seed: u64,
    ) -> (Self, usize) {
        let used = keys.len();
        // Before any table can split, only the reservation and the load matter.
        let reservation = Self::reserved(capacity);
        let initial = reservation.tables.max(1);
        let groups_per_table = reservation.groups / initial;
        let load = if reservation.tables == 0 {
            SOURCE_GROUP_SLOTS
        } else {
            groups_per_table * (SOURCE_GROUP_SLOTS - 1)
        };
        if used <= load {
            return (reservation, load - used);
        }
        if initial == 1 && used <= TABLE_LOAD {
            let geometry = Self::single_table(used.max(capacity));
            return (geometry, geometry.groups * (SOURCE_GROUP_SLOTS - 1) - used);
        }
        let bins = initial.max(used.div_ceil(TABLE_LOAD / 2).next_power_of_two());
        let depth = bins.ilog2();
        let bucket = |hash: u64| (hash >> (u64::BITS - depth)) as usize;
        let mut counts = vec![0usize; bins];
        for key in keys.clone() {
            counts[bucket(source_hash(seed, key))] += 1;
        }
        let mut geometry = Self {
            directory: initial,
            tables: initial,
            groups: 0,
        };
        let mut spare = TABLE_LOAD;
        if counts.iter().any(|&count| count > TABLE_LOAD) {
            spare = 0;
            // Resolve only the overloaded prefixes at finer depths. Sorting the
            // hashes within them avoids allocating a huge sparse histogram.
            let mut spill: Vec<_> = keys
                .map(|key| source_hash(seed, key))
                .filter(|&hash| counts[bucket(hash)] > TABLE_LOAD)
                .collect();
            spill.sort_unstable();
            for prefix in spill.chunk_by(|a, b| bucket(*a) == bucket(*b)) {
                geometry.split_prefix(prefix, depth);
            }
        }
        // Each overloaded parent prefix split exactly once. Siblings that
        // still fit share one table even when other branches split deeper.
        let mut width = bins;
        while width > initial {
            for parent in 0..width / 2 {
                let left = counts[2 * parent];
                let right = counts[2 * parent + 1];
                let count = left + right;
                if count > TABLE_LOAD {
                    for child in [left, right] {
                        if child <= TABLE_LOAD {
                            spare = spare.min(TABLE_LOAD - child);
                        }
                    }
                    geometry.tables += 1;
                    geometry.directory = geometry.directory.max(width);
                }
                counts[parent] = count;
            }
            width /= 2;
        }
        geometry.groups = (geometry.tables - initial) * SOURCE_MAX_GROUPS_PER_TABLE;
        for &count in &counts[..initial] {
            let groups = count
                .min(TABLE_LOAD)
                .div_ceil(SOURCE_GROUP_SLOTS - 1)
                .next_power_of_two();
            let groups = groups.max(groups_per_table);
            geometry.groups += groups;
            if count <= TABLE_LOAD {
                spare = spare.min(groups * (SOURCE_GROUP_SLOTS - 1) - count);
            }
        }
        (geometry, spare)
    }

    fn split_prefix(&mut self, hashes: &[u64], depth: u32) {
        if hashes.len() <= TABLE_LOAD {
            return;
        }
        let width = 1usize
            .checked_shl(depth + 1)
            .expect("map directory must fit usize");
        self.directory = self.directory.max(width);
        self.tables += 1;
        let bit = 1u64 << (u64::BITS - 1 - depth);
        let right = hashes.partition_point(|hash| hash & bit == 0);
        self.split_prefix(&hashes[..right], depth + 1);
        self.split_prefix(&hashes[right..], depth + 1);
    }
}

fn source_hash<T>(seed: u64, value: &T) -> u64
where
    T: Hash + ?Sized,
{
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    value.hash(&mut hasher);
    hasher.finish()
}

/// A read-only wrapper exposing source Swiss-map geometry and allocation.
pub struct SwissMapWrap<'a, K, V, S = SeedableRandomState>
where
    K: MapValueLayout,
    V: MapValueLayout,
{
    map: &'a HashMap<K, V, S>,
    geometry: OnceLock<MapGeometry>,
}

/// Wraps a native map for source allocation and geometry inspection.
pub const fn to_swiss_map<K, V, S>(map: &HashMap<K, V, S>) -> SwissMapWrap<'_, K, V, S>
where
    K: MapValueLayout,
    V: MapValueLayout,
{
    SwissMapWrap {
        map,
        geometry: OnceLock::new(),
    }
}

impl<K, V, S> SwissMapWrap<'_, K, V, S>
where
    K: Hash + MapValueLayout,
    V: MapValueLayout,
{
    fn geometry(&self) -> MapGeometry {
        let used = self.map.len();
        if used <= TABLE_LOAD {
            return if used == 0 {
                MapGeometry::reserved(self.map.capacity())
            } else {
                MapGeometry::single_table(used)
            };
        }
        *self
            .geometry
            .get_or_init(|| MapGeometry::measure(0, self.map.keys(), 0).0)
    }

    /// Returns the number of elements.
    #[must_use]
    pub fn used(&self) -> usize {
        self.map.len()
    }

    /// Returns the source map capacity represented by the current allocation.
    pub fn cap(&self) -> u64 {
        u64::try_from(self.geometry().groups * SOURCE_GROUP_SLOTS)
            .expect("source map capacity must fit u64")
    }

    /// Returns the source map header plus its current table allocation.
    pub fn size(&self) -> u64 {
        self.geometry()
            .size(u64::try_from(map_type::<K, V>().group_size).expect("group size must fit u64"))
    }

    /// Returns the source-shaped key/value geometry.
    #[must_use]
    pub fn map_type(&self) -> MapType {
        map_type::<K, V>()
    }

    /// Iterates over all entries without exposing raw table slots.
    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.map.iter()
    }

    #[cfg(test)]
    fn directory_len(&self) -> usize {
        self.geometry().directory
    }
}

/// Go's checkpointed allocation estimate, shared by maps and string sets.
pub struct MapMemoryUsage {
    group_size: u64,
    next_checkpoint: usize,
    bytes: u64,
}

impl MapMemoryUsage {
    /// Initial accounting for an empty source map reserved for `capacity` entries.
    pub fn with_capacity<K: MapValueLayout, V: MapValueLayout>(capacity: usize) -> Self {
        Self::from_geometry::<K, V>(MapGeometry::reserved(capacity), 0)
    }

    fn from_geometry<K: MapValueLayout, V: MapValueLayout>(
        geometry: MapGeometry,
        used: usize,
    ) -> Self {
        let group_size =
            u64::try_from(map_type::<K, V>().group_size).expect("map group size must fit u64");
        Self {
            group_size,
            next_checkpoint: if used <= SOURCE_GROUP_SLOTS {
                SOURCE_GROUP_SLOTS * 2
            } else {
                used + used.min(MAX_TABLE_CAPACITY)
            },
            bytes: geometry.size(group_size),
        }
    }

    /// Returns the byte estimate at the latest checkpoint.
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Updates the estimate for the distinct entry count after an insertion.
    pub fn after_insert(&mut self, used: usize) -> i64 {
        if used < self.next_checkpoint {
            return 0;
        }

        let old_bytes = self.bytes;
        self.bytes = self.bytes.max(approx_size(
            self.group_size,
            u64::try_from(used).expect("map length must fit u64"),
        ));
        self.next_checkpoint = used + used.min(MAX_TABLE_CAPACITY);
        i64::try_from(self.bytes).expect("map size must fit i64")
            - i64::try_from(old_bytes).expect("map size must fit i64")
    }
}

/// A hash map with Go-compatible checkpointed memory accounting.
pub struct MemAwareMap<K, V> {
    map: HashMap<K, V, SeedableRandomState>,
    usage: MapMemoryUsage,
    source_capacity: usize,
    real_bytes_floor: AtomicU64,
    valid_through: AtomicUsize,
    seed_for_test: u64,
    clear_sequence: u64,
}

impl<K, V> MemAwareMap<K, V>
where
    K: Eq + Hash + MapValueLayout,
    V: MapValueLayout,
{
    /// Creates an empty map with the requested initial capacity.
    pub fn new(capacity: usize) -> Self {
        let map = HashMap::with_capacity_and_hasher(capacity, SeedableRandomState::default());
        Self::from_map(map, capacity)
    }

    fn from_map(map: HashMap<K, V, SeedableRandomState>, source_capacity: usize) -> Self {
        let used = map.len();
        let (geometry, spare) = MapGeometry::measure(source_capacity, map.keys(), 0);
        let usage = MapMemoryUsage::from_geometry::<K, V>(geometry, used);
        Self {
            map,
            real_bytes_floor: AtomicU64::new(usage.bytes()),
            valid_through: AtomicUsize::new(used + spare),
            usage,
            source_capacity,
            seed_for_test: 0,
            clear_sequence: 0,
        }
    }

    /// Replaces the map and returns its initial source memory size.
    pub fn init(&mut self, map: HashMap<K, V, SeedableRandomState>) -> i64 {
        *self = Self::from_map(map, 0);
        i64::try_from(self.usage.bytes()).expect("map size must fit i64")
    }

    /// Returns the number of elements.
    pub fn count(&self) -> usize {
        self.map.len()
    }

    /// Returns whether the map is empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Go `m.M[key]` for an in-place update of the value.
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.map.get_mut(key)
    }

    /// Go `for k, v := range m.M` over a map that is dropped afterwards.
    pub fn into_iter(self) -> impl Iterator<Item = (K, V)> {
        self.map.into_iter()
    }

    /// Returns whether `key` exists.
    pub fn contains_key(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    /// Gets a value.
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.map.get(key)
    }

    /// Removes a value through the source map field.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let removed = self.map.remove(key);
        if removed.is_some() {
            // Freed space may be in a different table from the next insert.
            // A falling len must not give us credit for another insertion.
            let limit = self.valid_through.get_mut();
            *limit = limit.saturating_sub(1);
            if self.map.is_empty() {
                self.seed_for_test = self.seed_for_test.wrapping_add(1);
            }
        }
        removed
    }

    /// Returns the number of elements.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns the current accounted map bytes.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.usage.bytes()
    }

    /// Returns the current map header plus table allocation.
    pub fn real_bytes(&self) -> u64 {
        let used = self.map.len();
        let floor = self.real_bytes_floor.load(Ordering::Relaxed);
        if used <= self.valid_through.load(Ordering::Relaxed) {
            return floor;
        }
        let (geometry, spare) =
            MapGeometry::measure(self.source_capacity, self.map.keys(), self.seed_for_test);
        let bytes = floor.max(geometry.size(self.usage.group_size));
        self.real_bytes_floor.store(bytes, Ordering::Relaxed);
        self.valid_through.store(used + spare, Ordering::Relaxed);
        bytes
    }

    /// Inserts or replaces a value and returns Go's checkpointed memory delta.
    pub fn set(&mut self, key: K, value: V) -> i64 {
        self.replace(key, value).1
    }

    /// Go `old := m.M[key]; m.Set(key, value)`: the value `key` had before,
    /// and the checkpointed memory delta.
    pub fn replace(&mut self, key: K, value: V) -> (Option<V>, i64) {
        let old = self.map.insert(key, value);
        (old, self.usage.after_insert(self.map.len()))
    }

    /// Inserts using a key borrowed from the value and owns that key only on a miss.
    pub fn set_with_borrowed_key<Q>(&mut self, value: V, key_of: impl FnOnce(&V) -> &Q) -> i64
    where
        K: Borrow<Q> + for<'a> From<&'a Q>,
        Q: Hash + Eq + ?Sized,
    {
        let key = key_of(&value);
        let hash = self.map.hasher().hash_one(key);
        match self.map.raw_entry_mut().from_key_hashed_nocheck(hash, key) {
            RawEntryMut::Occupied(mut entry) => {
                *entry.get_mut() = value;
                0
            }
            RawEntryMut::Vacant(entry) => {
                entry.insert_hashed_nocheck(hash, K::from(key), value);
                self.usage.after_insert(self.map.len())
            }
        }
    }

    /// Looks up `key` by borrowed form, inserting `make_value()` (and owning
    /// `key` via `make_key`) only on a miss, returning `(&mut V, delta, inserted)`.
    pub fn get_or_insert_with_borrowed<Q>(
        &mut self,
        key: &Q,
        make_key: impl FnOnce() -> K,
        make_value: impl FnOnce() -> V,
    ) -> (&mut V, i64, bool)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.map.hasher().hash_one(key);
        let next_len = self.map.len() + 1;
        // Go's map starts with a group of eight slots; the table's own first
        // sizes, of three and seven, would be moved out of at once.
        if self.map.capacity() == 0 {
            self.map.reserve(8);
        }
        match self.map.raw_entry_mut().from_key_hashed_nocheck(hash, key) {
            RawEntryMut::Occupied(entry) => (entry.into_mut(), 0, false),
            RawEntryMut::Vacant(entry) => {
                let (_, val) = entry.insert_hashed_nocheck(hash, make_key(), make_value());
                let delta = self.usage.after_insert(next_len);
                (val, delta, true)
            }
        }
    }

    /// Inserts or replaces a value and reports allocation delta and insertion.
    pub fn set_ext(&mut self, key: K, value: V) -> (i64, bool) {
        let used = self.map.len();
        let delta = self.set(key, value);
        (delta, used != self.map.len())
    }

    /// Clears entries while retaining capacity, then refreshes test seed state.
    pub fn clear(&mut self) {
        let _ = self.real_bytes();
        let capacity = self.map.capacity();
        self.map = HashMap::with_capacity_and_hasher(capacity, SeedableRandomState::default());
        *self.valid_through.get_mut() = 0;
        self.clear_sequence = self.clear_sequence.wrapping_add(1);
        self.seed_for_test = self.seed_for_test.wrapping_add(1);
    }

    /// Iterates over entries.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.map.iter()
    }

    /// Sets the deterministic source-test seed marker.
    ///
    /// # Panics
    ///
    /// Panics unless the map is empty, matching the Go package.
    pub fn mock_seed_for_test(&mut self) {
        assert!(
            self.map.is_empty(),
            "MockSeedForTest can only be called on empty map"
        );
        let capacity = self.map.capacity();
        self.map = HashMap::with_capacity_and_hasher(
            capacity,
            SeedableRandomState::with_seed(MOCK_SEED_FOR_TEST, SharedSeed::global_fixed()),
        );
        self.seed_for_test = MOCK_SEED_FOR_TEST;
    }

    #[cfg(test)]
    pub(super) const fn seed_for_test(&self) -> u64 {
        self.seed_for_test
    }

    #[cfg(test)]
    pub(super) const fn clear_sequence(&self) -> u64 {
        self.clear_sequence
    }
}

impl<K, V> IntoIterator for MemAwareMap<K, V> {
    type Item = (K, V);
    type IntoIter = hashbrown::hash_map::IntoIter<K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.map.into_iter()
    }
}

fn approx_size(group_size: u64, max_len: u64) -> u64 {
    const RATIO: u64 = 204;
    group_size
        .checked_mul(max_len)
        .and_then(|size| size.checked_mul(RATIO))
        .expect("map approximation must fit u64")
        / 1000
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    #[test]
    fn get_or_insert_with_borrowed_and_into_iter_avoid_redundant_allocs() {
        let mut map: MemAwareMap<Vec<u8>, i64> = MemAwareMap::new(0);
        let mut allocs = 0usize;
        let (v, _delta, inserted) = map.get_or_insert_with_borrowed(
            b"alpha".as_slice(),
            || {
                allocs += 1;
                b"alpha".to_vec()
            },
            || 10,
        );
        assert!(inserted);
        assert_eq!(*v, 10);
        *v += 5;
        let (v2, delta2, inserted2) = map.get_or_insert_with_borrowed(
            b"alpha".as_slice(),
            || {
                allocs += 1;
                b"alpha".to_vec()
            },
            || 999,
        );
        assert!(!inserted2);
        assert_eq!(delta2, 0);
        assert_eq!(*v2, 15);
        assert_eq!(allocs, 1);

        let entries: Vec<_> = map.into_iter().collect();
        assert_eq!(entries, vec![(b"alpha".to_vec(), 15)]);
    }

    use super::*;

    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    struct ComplexBits {
        real: u64,
        imaginary: u64,
    }

    impl MapValueLayout for ComplexBits {
        const SOURCE_SIZE: usize = 16;
        const SOURCE_ALIGN: usize = 8;
    }

    #[test]
    fn reservation_rounds_each_swiss_table_after_division() {
        // From Go make(map[uint64]uint64, hint) and MemAwareMap.RealBytes.
        for (hint, bytes) in [(896, 17_496), (897, 17_536), (898, 34_944)] {
            let map = MemAwareMap::<u64, u64>::new(hint);
            assert_eq!(map.bytes(), bytes, "hint {hint}");
            assert_eq!(map.real_bytes(), bytes);
        }
    }

    #[test]
    fn real_bytes_rechecks_prefixes_after_replacing_a_removed_key() {
        // Fill one four-bit prefix, with keys on both sides of its next split.
        let mut clustered = (0u64..).filter(|key| source_hash(0, key) >> 60 == 0);
        let mut map = MemAwareMap::<u64, u64>::new(0);
        for key in clustered.by_ref().take(TABLE_LOAD) {
            map.set(key, 1);
        }
        let other = (0u64..).find(|key| source_hash(0, key) >> 63 == 1).unwrap();
        map.set(other, 1);
        let size = |directory, tables| {
            MapGeometry {
                directory,
                tables,
                groups: tables * SOURCE_MAX_GROUPS_PER_TABLE,
            }
            .size(map_type::<u64, u64>().group_size as u64)
        };
        assert_eq!(map.real_bytes(), size(2, 2));
        assert_eq!(map.remove(&other), Some(1));
        map.set(clustered.next().unwrap(), 2);
        assert_eq!(map.len(), TABLE_LOAD + 1);
        assert_eq!(map.real_bytes(), size(32, 6));
        let wrap = to_swiss_map(&map.map);
        assert_eq!(wrap.cap(), (6 * MAX_TABLE_CAPACITY) as u64);
        assert_eq!(wrap.size(), size(32, 6));
        map.clear();
        map.mock_seed_for_test();
        assert_eq!(map.real_bytes(), size(32, 6));
    }

    #[test]
    fn repeated_edits_can_fill_a_different_table_at_the_same_count() {
        let mut map = MemAwareMap::<u64, u64>::new(0);
        let mut left = (0u64..).filter(|key| source_hash(0, key) >> 63 == 0);
        let right: Vec<_> = (0u64..)
            .filter(|key| source_hash(0, key) >> 63 == 1)
            .take(600)
            .collect();
        for key in left.by_ref().take(600).chain(right.iter().copied()) {
            map.set(key, key);
        }
        let group_size = map_type::<u64, u64>().group_size as u64;
        let mut floor = map.real_bytes();
        let start = floor;
        for (i, old) in right.into_iter().enumerate() {
            map.remove(&old);
            let key = left.next().unwrap();
            map.set(key, key);
            if i % 11 == 0 || i == 599 {
                let (current, _) = MapGeometry::measure(0, map.map.keys(), 0);
                floor = floor.max(current.size(group_size));
                assert_eq!(map.real_bytes(), floor);
            }
        }
        assert!(floor > start);
    }

    #[test]
    fn TestSwissTable() {
        assert_eq!(MAX_TABLE_CAPACITY, 1024);

        let integer = map_type::<i64, i64>();
        assert_eq!(integer.group_size, 136);
        assert_eq!(integer.slot_size, 16);
        assert_eq!(integer.elem_offset, 8);

        let int32 = map_type::<i32, i32>();
        assert_eq!(int32.group_size, 72);
        assert_eq!(int32.slot_size, 8);
        assert_eq!(int32.elem_offset, 4);

        let int8 = map_type::<i8, i8>();
        assert_eq!(int8.group_size, 24);
        assert_eq!(int8.slot_size, 2);
        assert_eq!(int8.elem_offset, 1);

        let mixed = map_type::<i64, f64>();
        assert_eq!(mixed.group_size, 136);
        assert_eq!(mixed.slot_size, 16);
        assert_eq!(mixed.elem_offset, 8);

        let complex = map_type::<ComplexBits, ComplexBits>();
        assert_eq!(complex.group_size, 264);
        assert_eq!(complex.slot_size, 32);
        assert_eq!(complex.elem_offset, 16);

        let mut inspected = MemAwareMap::<u64, u64>::new(0);
        inspected.mock_seed_for_test();
        inspected.set(1234, 5678);
        for index in 0..1024_u64 {
            inspected.set(index, index * 2);
        }
        assert_eq!(inspected.len(), 1025);
        let wrapper = to_swiss_map(&inspected.map);
        assert_eq!(wrapper.used(), 1025);
        assert_eq!(
            (wrapper.map_type().group_size - 8) / wrapper.map_type().slot_size,
            SOURCE_GROUP_SLOTS
        );
        assert!(wrapper
            .iter()
            .any(|(key, value)| *key == 1234 && *value == 5678));
        let original_seed = inspected.seed_for_test();
        let keys = inspected.map.keys().copied().collect::<Vec<_>>();
        for key in keys {
            inspected.remove(&key);
        }
        assert_ne!(inspected.seed_for_test(), original_seed);

        let mut strings = MemAwareMap::<String, i32>::new(0);
        strings.mock_seed_for_test();
        for index in 0..2000 {
            strings.set(format!("key-{index}"), index);
        }
        assert_eq!(strings.len(), 2000);
        let strings = to_swiss_map(&strings.map);
        assert_eq!(strings.used(), 2000);
        assert_eq!(strings.map_type().group_size, 200);
        assert_eq!(strings.directory_len(), 4);
        assert_eq!(strings.size(), 102_608);

        let mut small = MemAwareMap::<i64, i64>::new(0);
        small.mock_seed_for_test();
        assert_eq!(small.len(), 0);
        assert_eq!(small.real_bytes(), 184);
        for index in 0..8 {
            assert_eq!(small.set(index, index), 0);
        }
        assert_eq!(small.len(), 8);
        assert_eq!(small.real_bytes(), 184);
        assert_eq!(small.set(9, 9), 0);
        assert_eq!(small.len(), 9);
        assert_eq!(small.real_bytes(), 360);

        let mut aware = MemAwareMap::<ComplexBits, ComplexBits>::new(0);
        aware.mock_seed_for_test();
        let mut delta = i64::try_from(aware.bytes()).expect("initial size");
        for index in 0..(1024 * 50 - 1) {
            let key = ComplexBits {
                real: index,
                imaginary: index,
            };
            let growth = aware.set(key, key);
            delta += growth;
            if growth > 0 {
                let real = aware.real_bytes();
                let expected_minimum = real * 75 / 100;
                assert!(
                    aware.bytes() >= expected_minimum,
                    "ApproxSize {}, RealSize {real}, index {index}, expMin {expected_minimum}",
                    aware.bytes()
                );
                assert!(
                    approx_size(
                        aware.usage.group_size,
                        u64::try_from(aware.len()).expect("map length must fit u64")
                    ) >= expected_minimum
                );
            }
        }
        let size = aware.real_bytes();
        assert_eq!(size, 2_165_296);
        assert_eq!(delta, 2_702_278);
        assert_eq!(delta, i64::try_from(aware.bytes()).expect("map size"));
        assert_eq!(aware.seed_for_test(), MOCK_SEED_FOR_TEST);

        let clear_sequence = aware.clear_sequence();
        aware.clear();
        assert!(aware.is_empty());
        assert_eq!(aware.clear_sequence(), clear_sequence + 1);
        assert_ne!(aware.seed_for_test(), MOCK_SEED_FOR_TEST);
        assert_eq!(aware.real_bytes(), size);
        assert_eq!(delta, i64::try_from(aware.bytes()).expect("map size"));

        aware.mock_seed_for_test();
        for index in 0..1024 {
            let key = ComplexBits {
                real: index,
                imaginary: index,
            };
            let (growth, inserted) = aware.set_ext(key, key);
            assert_eq!(growth, 0);
            assert!(inserted);
        }
        assert_eq!(aware.len(), 1024);
    }
}
