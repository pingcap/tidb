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

//! Keyed, primitive, and memory-aware sets from `pkg/util/set`.
//!
//! [`KeyedSet`] retains the source-specific stable-key rule. The primitive
//! sets preserve Go map equality and unspecified iteration. The five concrete
//! memory-aware types report the same checkpoint deltas and expose trackers
//! only on the three source types that support one.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod keyset;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

use foldhash::fast::RandomState;
use hashbrown::{hash_table::Entry, HashTable};
use tidb_datatype::MyDecimal;
use tidb_goruntime::go_bytes::equal as string_bytes_equal;
use tidb_goruntime::GoString;
use tidb_hack::{MapMemoryUsage, MapValueLayout, MemAwareMap};
use tidb_memory::Tracker;
use tidb_mysql::{to_lowercase, to_uppercase};

/// A value whose set identity is an arbitrary-byte Go string.
pub trait SetKey {
    /// Returns the value's stable identity.
    fn set_key(&self) -> GoString;
}

/// A set that keeps the latest value for each stable string key.
pub struct KeyedSet<T> {
    values: HashMap<GoString, T, RandomState>,
}

impl<T> Clone for KeyedSet<T>
where
    T: Clone + SetKey,
{
    fn clone(&self) -> Self {
        Self {
            values: self.values.clone(),
        }
    }
}

impl<T> Default for KeyedSet<T>
where
    T: Clone + SetKey,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T> KeyedSet<T>
where
    T: Clone + SetKey,
{
    /// Creates an empty set.
    pub fn new() -> Self {
        Self {
            values: HashMap::default(),
        }
    }

    /// Adds values, replacing an older value with the same key.
    pub fn add(&mut self, values: impl IntoIterator<Item = T>) {
        for value in values {
            self.values.insert(value.set_key(), value);
        }
    }

    /// Returns whether a value with the same key exists.
    pub fn contains(&self, value: &T) -> bool {
        self.values.contains_key(&value.set_key())
    }

    /// Removes the value with the same key.
    pub fn remove(&mut self, value: &T) {
        self.values.remove(&value.set_key());
    }

    /// Returns cloned values in stable key order.
    pub fn to_list(&self) -> Vec<T> {
        let mut entries: Vec<_> = self.values.iter().collect();
        entries.sort_unstable_by_key(|(key, _)| *key);
        entries
            .into_iter()
            .map(|(_, value)| value.clone())
            .collect()
    }

    /// Returns the number of distinct keys.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether the set has no values.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns the source `String` representation without assuming UTF-8.
    pub fn string(&self) -> GoString {
        let mut keys: Vec<_> = self.values.keys().collect();
        keys.sort_unstable();
        let key_bytes: usize = keys.iter().map(|key| key.len()).sum();
        let mut out = Vec::with_capacity(2 + key_bytes + 2 * keys.len().saturating_sub(1));
        out.push(b'{');
        for (index, key) in keys.iter().enumerate() {
            if index != 0 {
                out.extend_from_slice(b", ");
            }
            out.extend_from_slice(key.as_bytes());
        }
        out.push(b'}');
        GoString::from_bytes(out)
    }
}

// The indices are increasing, just as in an include-first traversal of
// the sorted input. Advance only positions that can still be filled.
fn collect_combinations<S>(len: usize, count: usize, make: impl Fn(&[usize]) -> S) -> Vec<S> {
    debug_assert!(count > 0 && count < len);
    let mut indices: Vec<_> = (0..count).collect();
    let mut result = Vec::new();
    loop {
        result.push(make(&indices));
        let Some(pivot) = (0..count).rfind(|&i| indices[i] < len - count + i) else {
            return result;
        };
        let next = indices[pivot] + 1;
        for (offset, index) in indices[pivot..].iter_mut().enumerate() {
            *index = next + offset;
        }
    }
}

/// Converts a list to a set.
pub fn list_to_set<T>(values: impl IntoIterator<Item = T>) -> KeyedSet<T>
where
    T: Clone + SetKey,
{
    let mut result = KeyedSet::new();
    result.add(values);
    result
}

/// Returns the union of all input sets.
pub fn union<T>(sets: &[&KeyedSet<T>]) -> KeyedSet<T>
where
    T: Clone + SetKey,
{
    let Some((&last, earlier)) = sets.split_last() else {
        return KeyedSet::new();
    };
    // The last set containing a key supplies its representative.
    let mut result = last.clone();
    for set in earlier.iter().rev() {
        for (key, value) in &set.values {
            result
                .values
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
    }
    result
}

/// Returns the intersection of all input sets.
pub fn intersection<T>(sets: &[&KeyedSet<T>]) -> KeyedSet<T>
where
    T: Clone + SetKey,
{
    let Some((&first, rest)) = sets.split_first() else {
        return KeyedSet::new();
    };
    if rest.is_empty() {
        return first.clone();
    }
    let smallest = sets.iter().copied().min_by_key(|set| set.len()).unwrap();
    let mut retained = Vec::new();
    for (key, candidate) in &smallest.values {
        let value = if std::ptr::eq(first, smallest) {
            candidate
        } else if let Some(value) = first.values.get(key) {
            value
        } else {
            continue;
        };
        if rest
            .iter()
            .all(|&set| std::ptr::eq(set, smallest) || set.values.contains_key(key))
        {
            retained.push((key, value));
        }
    }
    clone_retained(first, retained)
}

/// Returns the values present in `left` but absent from `right`.
pub fn difference<T>(left: &KeyedSet<T>, right: &KeyedSet<T>) -> KeyedSet<T>
where
    T: Clone + SetKey,
{
    if right.len() <= left.len() / 2 {
        // Most entries survive. Keep their original hash table.
        let mut result = left.clone();
        for key in right.values.keys() {
            result.values.remove(key);
        }
        return result;
    }
    let retained = left
        .values
        .iter()
        .filter(|(key, _)| !right.values.contains_key(*key))
        .collect();
    clone_retained(left, retained)
}

fn clone_retained<T: Clone + SetKey>(
    source: &KeyedSet<T>,
    retained: Vec<(&GoString, &T)>,
) -> KeyedSet<T> {
    if retained.len() == source.len() {
        // All original representatives survived. Copy their buckets directly.
        return source.clone();
    }
    let values = retained
        .into_iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    KeyedSet { values }
}

/// Returns every size-`count` combination in stable source order.
pub fn combinations<T>(set: &KeyedSet<T>, count: isize) -> Vec<KeyedSet<T>>
where
    T: Clone + SetKey,
{
    let Ok(count) = usize::try_from(count) else {
        return Vec::new();
    };
    if count == 0 {
        return vec![KeyedSet::new()];
    }
    if count > set.len() {
        return Vec::new();
    }
    if count == set.len() {
        return vec![set.clone()];
    }
    let mut entries: Vec<_> = set.values.iter().collect();
    entries.sort_unstable_by_key(|(key, _)| *key);
    collect_combinations(entries.len(), count, |indices| {
        let values = indices
            .iter()
            .map(|&i| {
                let (key, value) = entries[i];
                (key.clone(), value.clone())
            })
            .collect();
        KeyedSet { values }
    })
}

macro_rules! numeric_set {
    ($name:ident, $value:ty, $doc:literal) => {
        #[doc = $doc]
        pub struct $name {
            values: HashSet<$value>,
        }

        impl $name {
            /// Builds a set from initial values.
            pub fn new(values: impl IntoIterator<Item = $value>) -> Self {
                Self {
                    values: values.into_iter().collect(),
                }
            }

            /// Inserts a value.
            pub fn insert(&mut self, value: $value) {
                self.values.insert(value);
            }

            /// Returns whether `value` exists.
            pub fn contains(&self, value: &$value) -> bool {
                self.values.contains(value)
            }

            /// Returns the number of values.
            pub fn len(&self) -> usize {
                self.values.len()
            }

            /// Returns whether the set has no values.
            pub fn is_empty(&self) -> bool {
                self.values.is_empty()
            }

            /// Iterates over values in unspecified map order.
            pub fn iter(&self) -> impl Iterator<Item = &$value> {
                self.values.iter()
            }
        }
    };
}

numeric_set!(IntSet, isize, "Source `IntSet`.");
numeric_set!(Int64Set, i64, "Source `Int64Set`.");

/// An arbitrary-byte string set.
#[derive(Clone)]
pub struct StringSet {
    values: HashTable<GoString>,
    hash: StringSetHash,
    // A retained subset can have stale bits, but an unset bit always rules
    // out the queried length and initial byte.
    key_filter: u64,
}

#[derive(Clone)]
struct StringSetHash {
    state: RandomState,
    // Start with the length, prefix, middle and suffix. Additional offsets
    // separate keys that share those samples. Short keys use full hashes.
    full_through: usize,
    extra_words: Vec<usize>,
}

enum HashAdjustment {
    AddWord(usize),
    FullThrough(usize),
}

impl StringSetHash {
    fn sampled() -> Self {
        Self {
            state: RandomState::default(),
            full_through: 16,
            extra_words: Vec::new(),
        }
    }

    fn after_collision(&self, left: &[u8], right: &[u8]) -> HashAdjustment {
        // Bound the number of rebuilds for inputs that differ at new offsets.
        if self.extra_words.len() == 8 || left.len() != right.len() {
            return HashAdjustment::FullThrough(usize::MAX);
        }
        // A whole short key is cheaper to hash than several scattered words.
        // Keep sampling longer keys in the same set.
        if left.len() <= 512 && !self.extra_words.is_empty() {
            return HashAdjustment::FullThrough(512);
        }
        let (blocks, tail) = left.as_chunks::<8>();
        let offset = blocks
            .iter()
            .zip(right.as_chunks::<8>().0)
            .position(|(a, b)| a != b)
            .map_or(left.len() - tail.len(), |index| index * 8)
            .min(left.len() - 8);
        if self.extra_words.contains(&offset) {
            HashAdjustment::FullThrough(usize::MAX)
        } else {
            HashAdjustment::AddWord(offset)
        }
    }

    #[inline]
    fn hash(&self, bytes: &[u8]) -> u64 {
        if bytes.len() <= self.full_through {
            return self.state.hash_one(bytes);
        }
        let prefix = bytes.first_chunk::<16>().unwrap();
        let head = u64::from_ne_bytes(*prefix.first_chunk().unwrap())
            ^ u64::from_ne_bytes(*prefix.last_chunk().unwrap()).rotate_left(11);
        let tail = u64::from_ne_bytes(*bytes.last_chunk().unwrap());
        let middle = u64::from_ne_bytes(*bytes[bytes.len() / 2..].first_chunk().unwrap());
        let mut sample = head ^ tail.rotate_left(19) ^ middle.rotate_left(37) ^ bytes.len() as u64;
        for &offset in &self.extra_words {
            if let Some(word) = bytes.get(offset..).and_then(|suffix| suffix.first_chunk()) {
                sample = sample.rotate_left(19) ^ u64::from_ne_bytes(*word);
            }
        }
        self.state.hash_one(sample)
    }
}

#[inline]
fn string_filter_bit(bytes: &[u8]) -> u64 {
    let first = bytes.first().copied().unwrap_or(0);
    1u64 << ((bytes.len() ^ usize::from(first)) % 64)
}

impl fmt::Debug for StringSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StringSet")
            .field("values", &self.values)
            .finish()
    }
}

impl PartialEq for StringSet {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.values.iter().all(|key| other.contains(key))
    }
}

impl Eq for StringSet {}

impl StringSet {
    /// Builds a string set from initial values.
    pub fn new<I, S>(values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<GoString>,
    {
        let values = values.into_iter();
        let mut set = Self::with_capacity(values.size_hint().0);
        for value in values {
            set.insert(value);
        }
        set
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            values: HashTable::with_capacity(capacity),
            hash: StringSetHash::sampled(),
            key_filter: 0,
        }
    }

    /// Inserts a string.
    pub fn insert(&mut self, value: impl Into<GoString>) {
        let value = value.into();
        let bytes = value.as_bytes();
        self.key_filter |= string_filter_bit(bytes);
        let hash = self.hash.hash(bytes);
        let mut adjustment = None;
        match self.values.entry(
            hash,
            |key| {
                let stored = key.as_bytes();
                if string_bytes_equal(stored, bytes) {
                    return true;
                }
                if bytes.len() > self.hash.full_through && self.hash.hash(stored) == hash {
                    adjustment = Some(self.hash.after_collision(stored, bytes));
                }
                false
            },
            |key| self.hash.hash(key.as_bytes()),
        ) {
            Entry::Vacant(slot) => {
                slot.insert(value);
            }
            Entry::Occupied(mut entry) => {
                // Go map assignment retains the incoming equal string's backing.
                *entry.get_mut() = value;
                return;
            }
        }
        match adjustment {
            None => return,
            Some(HashAdjustment::AddWord(offset)) => self.hash.extra_words.push(offset),
            Some(HashAdjustment::FullThrough(limit)) => self.hash.full_through = limit,
        }
        let mut table = HashTable::with_capacity(self.values.capacity());
        for key in self.values.drain() {
            table.insert_unique(self.hash.hash(key.as_bytes()), key, |key| {
                self.hash.hash(key.as_bytes())
            });
        }
        self.values = table;
    }

    /// Returns whether a byte string exists.
    #[inline]
    pub fn contains(&self, value: &GoString) -> bool {
        !self.is_empty() && self.find_bytes(value.as_bytes()).is_some()
    }

    #[inline(never)]
    fn find_bytes(&self, bytes: &[u8]) -> Option<&GoString> {
        if self.key_filter & string_filter_bit(bytes) == 0 {
            return None;
        }
        self.values.find(self.hash.hash(bytes), |key| {
            string_bytes_equal(key.as_bytes(), bytes)
        })
    }

    /// Returns the intersection with `right`.
    pub fn intersection(&self, right: &Self) -> Self {
        let (smaller, larger) = if self.len() <= right.len() {
            (self, right)
        } else {
            (right, self)
        };
        let mut result = smaller.clone();
        result.values.retain(|key| {
            let Some(found) = larger.find_bytes(key.as_bytes()) else {
                return false;
            };
            // Go inserts keys from the receiver into the result.
            if std::ptr::eq(larger, self) {
                key.clone_from(found);
            }
            true
        });
        result
    }

    /// Returns original values from `right` whose lower/upper-case form is in
    /// this set.
    pub fn intersection_with_case(&self, right: &Self, to_lower: bool) -> Self {
        let mut result = Self::new([] as [GoString; 0]);
        let mut ascii = Vec::new();
        for original in &right.values {
            let bytes = original.as_bytes();
            let matched = if bytes.is_ascii() {
                ascii.clear();
                ascii.extend_from_slice(bytes);
                if to_lower {
                    ascii.make_ascii_lowercase();
                } else {
                    ascii.make_ascii_uppercase();
                }
                self.find_bytes(ascii.as_slice()).is_some()
            } else {
                let text = match std::str::from_utf8(bytes) {
                    Ok(text) => Cow::Borrowed(text),
                    Err(_) => Cow::Owned(original.to_utf8_lossy_go()),
                };
                let folded = if to_lower {
                    to_lowercase(&text)
                } else {
                    to_uppercase(&text)
                };
                self.find_bytes(folded.as_bytes()).is_some()
            };
            if matched {
                result.insert(original.clone());
            }
        }
        result
    }

    /// Returns the number of values.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Removes every value.
    pub fn clear(&mut self) {
        self.values.clear();
        self.hash.full_through = 16;
        self.hash.extra_words.clear();
        self.key_filter = 0;
    }

    /// Calls `function` for every value in unspecified map order.
    pub fn iterate_with(&self, mut function: impl FnMut(GoString)) {
        for value in &self.values {
            function(value.clone());
        }
    }
}

/// A float set with Go map equality: signed zero aliases, while every NaN
/// insertion is distinct and a NaN lookup never succeeds.
#[derive(Clone, Debug)]
pub struct Float64Set {
    numbers: HashSet<u64>,
    nan_count: usize,
}

impl Float64Set {
    /// Builds a float set from initial values.
    pub fn new(values: impl IntoIterator<Item = f64>) -> Self {
        let mut result = Self {
            numbers: HashSet::new(),
            nan_count: 0,
        };
        for value in values {
            result.insert(value);
        }
        result
    }

    /// Inserts a value.
    pub fn insert(&mut self, value: f64) {
        match canonical_float_bits(value) {
            Some(bits) => {
                self.numbers.insert(bits);
            }
            None => {
                self.nan_count += 1;
            }
        }
    }

    /// Returns whether `value` exists. NaN never equals a map key in Go.
    pub fn contains(&self, value: f64) -> bool {
        canonical_float_bits(value).is_some_and(|bits| self.numbers.contains(&bits))
    }

    /// Returns the number of map entries.
    pub fn len(&self) -> usize {
        self.numbers.len() + self.nan_count
    }

    /// Returns whether the set has no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn canonical_float_bits(value: f64) -> Option<u64> {
    if value.is_nan() {
        None
    } else if value == 0.0 {
        Some(0)
    } else {
        Some(value.to_bits())
    }
}

fn track_map_growth(delta: i64, tracker: Option<&Arc<Tracker>>) -> i64 {
    if let Some(tracker) = tracker.filter(|_| delta != 0) {
        let _ = tracker.consume(delta);
        return 0;
    }
    delta
}

/// A hash map that reports native allocation deltas and can consume them
/// immediately on a TiDB memory tracker.
struct MemoryMap<K, V> {
    map: MemAwareMap<K, V>,
    tracker: Option<Arc<Tracker>>,
}

impl<K, V> MemoryMap<K, V>
where
    K: Eq + Hash + MapValueLayout,
    V: MapValueLayout,
{
    /// Creates an empty map.
    fn new() -> Self {
        Self::with_capacity(0)
    }

    /// Creates an empty map with capacity for at least `capacity` values.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            map: MemAwareMap::new(capacity),
            tracker: None,
        }
    }

    /// Inserts or replaces a value and returns its allocation delta.
    fn insert(&mut self, key: K, value: V) -> i64 {
        self.insert_ext(key, value).0
    }

    /// Inserts or replaces a value, returning allocation delta and whether
    /// the key was new.
    fn insert_ext(&mut self, key: K, value: V) -> (i64, bool) {
        let (delta, inserted) = self.map.set_ext(key, value);
        (track_map_growth(delta, self.tracker.as_ref()), inserted)
    }

    /// Installs the tracker that consumes future allocation changes.
    fn set_tracker(&mut self, tracker: Option<Arc<Tracker>>) {
        self.tracker = tracker;
    }

    /// Returns whether a key exists.
    fn contains_key(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    /// Gets a value.
    fn get(&self, key: &K) -> Option<&V> {
        self.map.get(key)
    }

    /// Returns the number of entries.
    fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns whether the map is empty.
    fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Returns the current accounted map bytes.
    const fn accounted_bytes(&self) -> u64 {
        self.map.bytes()
    }

    /// Iterates over entries.
    fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.map.iter()
    }
}

impl<K, V> Default for MemoryMap<K, V>
where
    K: Eq + Hash + MapValueLayout,
    V: MapValueLayout,
{
    fn default() -> Self {
        Self::new()
    }
}

/// A hash set that reports native table-allocation changes.
struct MemorySet<K> {
    map: MemoryMap<K, ()>,
}

impl<K> MemorySet<K>
where
    K: Eq + Hash + MapValueLayout,
{
    /// Creates an empty set.
    fn new() -> Self {
        Self::with_capacity(0)
    }

    /// Creates an empty set with capacity for at least `capacity` values.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            map: MemoryMap::with_capacity(capacity),
        }
    }

    /// Inserts a value, returning allocation delta and whether it was new.
    fn insert(&mut self, value: K) -> (i64, bool) {
        self.map.insert_ext(value, ())
    }

    /// Returns whether a value exists.
    fn contains(&self, value: &K) -> bool {
        self.map.contains_key(value)
    }

    /// Returns the number of values.
    fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns whether the set is empty.
    fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Returns current accounted table bytes.
    const fn accounted_bytes(&self) -> u64 {
        self.map.accounted_bytes()
    }

    /// Iterates over values.
    fn iter(&self) -> impl Iterator<Item = &K> {
        self.map.iter().map(|(key, ())| key)
    }
}

impl<K> Default for MemorySet<K>
where
    K: Eq + Hash + MapValueLayout,
{
    fn default() -> Self {
        Self::new()
    }
}

macro_rules! tracked_memory_map {
    ($name:ident, $value:ty) => {
        /// A source memory-aware string map.
        pub struct $name {
            values: MemoryMap<GoString, $value>,
        }

        impl $name {
            /// Builds an empty map and returns its initial accounted bytes.
            pub fn new() -> (Self, i64) {
                let values = MemoryMap::new();
                let bytes = i64::try_from(values.accounted_bytes()).unwrap_or(i64::MAX);
                (Self { values }, bytes)
            }

            /// Inserts or replaces one value and returns the allocation delta.
            pub fn insert(&mut self, key: GoString, value: $value) -> i64 {
                self.values.insert(key, value)
            }

            /// Sets or clears the tracker that consumes future deltas.
            pub fn set_tracker(&mut self, tracker: Option<Arc<Tracker>>) {
                self.values.set_tracker(tracker);
            }

            /// Returns the value for `key`.
            pub fn get(&self, key: &GoString) -> Option<&$value> {
                self.values.get(key)
            }

            /// Returns the number of entries.
            pub fn len(&self) -> usize {
                self.values.len()
            }

            /// Returns whether the map is empty.
            pub fn is_empty(&self) -> bool {
                self.values.is_empty()
            }

            /// Iterates over entries in unspecified map order.
            pub fn iter(&self) -> impl Iterator<Item = (&GoString, &$value)> {
                self.values.iter()
            }
        }
    };
}

tracked_memory_map!(StringToStringMapWithMemoryUsage, GoString);
tracked_memory_map!(StringToDecimalMapWithMemoryUsage, Box<MyDecimal>);

/// A source memory-aware string set.
pub struct StringSetWithMemoryUsage {
    values: StringSet,
    usage: MapMemoryUsage,
    tracker: Option<Arc<Tracker>>,
}

impl StringSetWithMemoryUsage {
    /// Builds a set and returns its initial accounted bytes.
    pub fn new<I>(values: I) -> (Self, i64)
    where
        I: IntoIterator<Item = GoString>,
        I::IntoIter: ExactSizeIterator,
    {
        let values = values.into_iter();
        let mut result = Self {
            values: StringSet::with_capacity(values.len()),
            usage: MapMemoryUsage::with_capacity::<GoString, ()>(values.len()),
            tracker: None,
        };
        for value in values {
            result.insert(value);
        }
        let bytes = i64::try_from(result.usage.bytes()).unwrap_or(i64::MAX);
        (result, bytes)
    }

    /// Inserts one value and returns its allocation delta.
    pub fn insert(&mut self, value: GoString) -> i64 {
        self.values.insert(value);
        let delta = self.usage.after_insert(self.values.len());
        track_map_growth(delta, self.tracker.as_ref())
    }

    /// Sets or clears the tracker that consumes future deltas.
    pub fn set_tracker(&mut self, tracker: Option<Arc<Tracker>>) {
        self.tracker = tracker;
    }

    /// Returns whether `value` exists.
    pub fn contains(&self, value: &GoString) -> bool {
        self.values.contains(value)
    }

    /// Probes a borrowed byte string without allocating a stored key.
    #[inline]
    pub fn contains_bytes(&self, bytes: &[u8]) -> bool {
        !self.is_empty() && self.values.find_bytes(bytes).is_some()
    }

    /// Returns the number of entries.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Iterates over values in unspecified map order.
    pub fn iter(&self) -> impl Iterator<Item = &GoString> {
        self.values.values.iter()
    }
}

/// A source memory-aware signed-64-bit set.
pub struct Int64SetWithMemoryUsage {
    values: MemorySet<i64>,
}

impl Int64SetWithMemoryUsage {
    /// Builds a set and returns its initial accounted bytes.
    pub fn new<I>(values: I) -> (Self, i64)
    where
        I: IntoIterator<Item = i64>,
        I::IntoIter: ExactSizeIterator,
    {
        let values = values.into_iter();
        let mut result = Self {
            values: MemorySet::with_capacity(values.len()),
        };
        for value in values {
            result.insert(value);
        }
        let bytes = i64::try_from(result.values.accounted_bytes()).unwrap_or(i64::MAX);
        (result, bytes)
    }

    /// Inserts one value and returns its allocation delta.
    pub fn insert(&mut self, value: i64) -> i64 {
        self.values.insert(value).0
    }

    /// Returns whether `value` exists.
    pub fn contains(&self, value: i64) -> bool {
        self.values.contains(&value)
    }

    /// Returns the number of entries.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Iterates over values in unspecified map order.
    pub fn iter(&self) -> impl Iterator<Item = &i64> {
        self.values.iter()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum FloatKey {
    Number(u64),
    Nan { bits: u64, identity: u64 },
}

impl MapValueLayout for FloatKey {
    const SOURCE_SIZE: usize = 8;
    const SOURCE_ALIGN: usize = 8;
}

impl FloatKey {
    fn value(self) -> f64 {
        match self {
            Self::Number(bits) | Self::Nan { bits, .. } => f64::from_bits(bits),
        }
    }
}

/// Source float memory-aware set with Go map equality.
pub struct Float64SetWithMemoryUsage {
    values: MemorySet<FloatKey>,
    next_nan_identity: u64,
}

impl Float64SetWithMemoryUsage {
    /// Builds a set from initial values and returns its accounted bytes.
    pub fn new<I>(values: I) -> (Self, i64)
    where
        I: IntoIterator<Item = f64>,
        I::IntoIter: ExactSizeIterator,
    {
        let values = values.into_iter();
        let mut result = Self {
            values: MemorySet::with_capacity(values.len()),
            next_nan_identity: 0,
        };
        for value in values {
            result.insert(value);
        }
        let bytes = i64::try_from(result.accounted_bytes()).unwrap_or(i64::MAX);
        (result, bytes)
    }

    /// Inserts a float and returns the allocation delta.
    pub fn insert(&mut self, value: f64) -> i64 {
        let key = match canonical_float_bits(value) {
            Some(bits) => FloatKey::Number(bits),
            None => {
                let identity = self.next_nan_identity;
                self.next_nan_identity = self.next_nan_identity.wrapping_add(1);
                FloatKey::Nan {
                    bits: value.to_bits(),
                    identity,
                }
            }
        };
        self.values.insert(key).0
    }

    /// Returns whether a float exists. NaN lookups always fail.
    pub fn contains(&self, value: f64) -> bool {
        canonical_float_bits(value)
            .is_some_and(|bits| self.values.contains(&FloatKey::Number(bits)))
    }

    /// Returns the number of entries.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns whether the set contains no values.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns current accounted table bytes.
    pub const fn accounted_bytes(&self) -> u64 {
        self.values.accounted_bytes()
    }

    /// Iterates over stored values in unspecified map order.
    pub fn iter(&self) -> impl Iterator<Item = f64> + '_ {
        self.values.iter().map(|value| value.value())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct Item(&'static str);

    /// Go 1.26's `set.New{Int64,Float64,String}SetWithMemoryUsage` (printed
    /// from `pkg/util/set`): an empty set holds one group -- 184, 184 and
    /// 248 bytes, its `struct{}` element padded by a byte -- and only the
    /// sixteenth insert grows it, by 259, 259 and 404.
    #[test]
    fn memory_usage_sets_charge_gos_map_sizes() {
        let (mut ints, int_bytes) = Int64SetWithMemoryUsage::new(std::iter::empty());
        let (mut reals, real_bytes) = Float64SetWithMemoryUsage::new(std::iter::empty());
        let (mut strings, string_bytes) = StringSetWithMemoryUsage::new(std::iter::empty());
        assert_eq!((int_bytes, real_bytes, string_bytes), (184, 184, 248));
        for i in 0..20 {
            let deltas = (
                ints.insert(i),
                reals.insert(i as f64),
                strings.insert(GoString::from(i.to_string())),
            );
            let expected = if i == 15 { (259, 259, 404) } else { (0, 0, 0) };
            assert_eq!(deltas, expected, "insert {i}");
        }
    }

    #[test]
    fn tracked_string_set_duplicate_replaces_backing_without_charging() {
        let first = GoString::from(vec![0xff; 513]);
        let replacement = GoString::from(first.as_bytes());
        let (mut set, _) = StringSetWithMemoryUsage::new([first.clone()]);
        let tracker = Tracker::new(0, -1);
        set.set_tracker(Some(tracker.clone()));
        assert_eq!(set.insert(replacement.clone()), 0);
        assert_eq!(tracker.bytes_consumed(), 0);
        assert_eq!(set.len(), 1);
        assert_eq!(
            set.iter().next().unwrap().as_bytes().as_ptr(),
            replacement.as_bytes().as_ptr()
        );
    }

    #[test]
    fn tracked_string_set_charges_the_active_tracker_at_checkpoints() {
        let (mut set, initial) = StringSetWithMemoryUsage::new([]);
        let mut source = MemAwareMap::<GoString, ()>::new(0);
        assert_eq!(initial as u64, source.bytes());
        let first = Tracker::new(0, -1);
        let second = Tracker::new(0, -1);
        let mut charged = [0; 2];
        let mut active = None;
        for i in 0..2100 {
            match i {
                15 | 1000 => {
                    set.set_tracker(Some(first.clone()));
                    active = Some(0);
                }
                31 | 2000 => {
                    set.set_tracker(Some(second.clone()));
                    active = Some(1);
                }
                50 => {
                    set.set_tracker(None);
                    active = None;
                }
                _ => {}
            }
            let mut bytes = vec![0xff; 513];
            bytes[113..117].copy_from_slice(&(i as u32).to_be_bytes());
            let key = GoString::from(bytes);
            let delta = source.set(key.clone(), ());
            let returned = set.insert(key.clone());
            if let Some(index) = active {
                charged[index] += delta;
                assert_eq!(returned, 0);
            } else {
                assert_eq!(returned, delta);
            }
            assert!(set.contains(&key));
            assert_eq!(set.insert(key), 0);
            assert_eq!([first.bytes_consumed(), second.bytes_consumed()], charged);
        }
        assert_eq!(set.len(), source.len());
    }

    impl SetKey for Item {
        fn set_key(&self) -> GoString {
            self.0.into()
        }
    }

    fn keyed(values: &[&'static str]) -> KeyedSet<Item> {
        let mut result = KeyedSet::new();
        result.add(values.iter().copied().map(Item));
        result
    }

    #[test]
    fn test_set_basic() {
        let mut set = keyed(&[]);
        set.add([Item("q1"), Item("q2"), Item("q3")]);
        assert!(set.contains(&Item("q1")));
        assert!(set.contains(&Item("q2")));
        assert!(set.contains(&Item("q3")));
        assert!(!set.contains(&Item("q4")));
        assert_eq!(set.len(), 3);
        assert_eq!(set.to_list(), [Item("q1"), Item("q2"), Item("q3")]);
        set.remove(&Item("q2"));
        assert!(!set.contains(&Item("q2")));
        assert_eq!(set.len(), 2);
        let cloned = set.clone();
        set.remove(&Item("q1"));
        assert!(!set.contains(&Item("q1")));
        assert!(cloned.contains(&Item("q1")));
        assert_eq!(cloned.len(), 2);
    }

    #[test]
    fn test_set_operation() {
        let left = keyed(&["q1", "q2", "q3"]);
        let right = keyed(&["q2", "q3", "q4"]);
        assert_eq!(union(&[&left, &right]).string(), "{q1, q2, q3, q4}");
        assert_eq!(intersection(&[&left, &right]).string(), "{q2, q3}");
        assert_eq!(difference(&left, &right).string(), "{q1}");
        assert_eq!(difference(&right, &left).string(), "{q4}");
    }

    #[test]
    fn keyed_operations_keep_the_source_representatives() {
        #[derive(Clone, Debug, Eq, PartialEq)]
        struct Tagged(&'static str, u8);

        impl SetKey for Tagged {
            fn set_key(&self) -> GoString {
                self.0.into()
            }
        }

        let left = list_to_set([Tagged("b", 0), Tagged("a", 1), Tagged("b", 2)]);
        let right = list_to_set([Tagged("b", 3), Tagged("c", 4)]);
        assert_eq!(left.clone().to_list(), [Tagged("a", 1), Tagged("b", 2)]);
        assert_eq!(
            union(&[&left, &right]).to_list(),
            [Tagged("a", 1), Tagged("b", 3), Tagged("c", 4)]
        );
        assert_eq!(intersection(&[&left, &right]).to_list(), [Tagged("b", 2)]);
        assert_eq!(difference(&left, &right).to_list(), [Tagged("a", 1)]);
    }

    #[test]
    fn string_set_duplicate_retains_incoming_backing() {
        let first = GoString::from(vec![0xfb; 257]);
        let replacement = GoString::from(first.as_bytes());
        let mut set = StringSet::new([first.clone()]);
        set.insert(replacement.clone());
        assert_eq!(set.len(), 1);
        set.iterate_with(|stored| {
            assert_eq!(stored.as_bytes().as_ptr(), replacement.as_bytes().as_ptr());
        });
    }

    #[test]
    fn string_set_intersection_retains_receiver_backing() {
        let left_key = GoString::from(vec![0xfb; 257]);
        let right_key = GoString::from(left_key.as_bytes());
        let left = StringSet::new([left_key.clone(), GoString::from("extra")]);
        let right = StringSet::new([right_key]);
        let common = left.intersection(&right);
        assert_eq!(common.len(), 1);
        common
            .iterate_with(|key| assert_eq!(key.as_bytes().as_ptr(), left_key.as_bytes().as_ptr()));
    }

    #[test]
    fn string_set_distinguishes_colliding_long_keys() {
        // Change one interior byte at a time. The keys share the same length,
        // ends and middle, including when the set grows or is cloned.
        let mut stored = Vec::new();
        let mut set = StringSet::new([GoString::from(vec![0x80; 513])]);
        for i in 0..20 {
            let mut bytes = vec![0x80; 513];
            bytes[16 + i * 8] = 0xff;
            let key = GoString::from(bytes);
            set.insert(key.clone());
            stored.push(key);
        }
        let subset = StringSet::new(stored.iter().rev());
        assert_eq!(set.intersection(&subset), subset);
        assert_eq!(set.len(), 21);
        assert!(stored.iter().all(|key| set.contains(key)));
        let mut absent = vec![0x80; 513];
        absent[191] = 0xff;
        assert!(!set.contains(&GoString::from(absent)));
        let cloned = set.clone();
        set.clear();
        assert!(set.is_empty());
        set.insert(stored[0].clone());
        assert_eq!(set.len(), 1);
        assert_eq!(cloned.len(), 21);
    }

    #[test]
    fn string_set_case_intersection_preserves_original_bytes() {
        let malformed = GoString::from(&b"\xe2\x82"[..]);
        let original = StringSet::new([
            GoString::from("AbC"),
            GoString::from("İ"),
            malformed.clone(),
        ]);
        let lower = StringSet::new(["abc", "i", "��"]);
        assert_eq!(lower.intersection_with_case(&original, true), original);

        let original = StringSet::new([GoString::from("abC"), GoString::from("ſ"), malformed]);
        let upper = StringSet::new(["ABC", "S", "��"]);
        assert_eq!(upper.intersection_with_case(&original, false), original);
    }

    #[test]
    fn keyed_operations_only_clone_values_needed_for_sparse_results() {
        use std::{cell::Cell, rc::Rc};

        struct Entry(u8, u8, Rc<Cell<usize>>);
        impl Clone for Entry {
            fn clone(&self) -> Self {
                self.2.set(self.2.get() + 1);
                Self(self.0, self.1, Rc::clone(&self.2))
            }
        }
        impl SetKey for Entry {
            fn set_key(&self) -> GoString {
                GoString::from(&[self.0][..])
            }
        }
        let clones = Rc::new(Cell::new(0));
        let make = |keys: &[u8], tag| {
            list_to_set(keys.iter().map(|&key| Entry(key, tag, Rc::clone(&clones))))
        };
        let left = make(&[0xFF, 0x80, 1, 0], 1);
        let small = make(&[0x80, 2], 2);
        let third = make(&[0x80, 2, 3], 3);

        let combined = union(&[&left, &small, &third]);
        assert_eq!(clones.replace(0), combined.len());
        assert_eq!(combined.values[&GoString::from(&[0x80][..])].1, 3);

        let common = intersection(&[&left, &small, &third]);
        assert_eq!(clones.replace(0), 1);
        assert_eq!(common.values.values().next().unwrap().1, 1);
        assert!(difference(&left, &left).is_empty());
        assert_eq!(clones.get(), 0);
        assert!(combinations(&left, 5).is_empty());
        assert_eq!(clones.get(), 0);

        let sets = combinations(&left, 3);
        assert_eq!(clones.get(), 12);
        let keys: Vec<Vec<_>> = sets
            .iter()
            .map(|set| set.to_list().into_iter().map(|item| item.0).collect())
            .collect();
        assert_eq!(
            keys,
            [[0, 1, 0x80], [0, 1, 0xFF], [0, 0x80, 0xFF], [1, 0x80, 0xFF]]
        );
    }

    #[test]
    fn test_set_combination() {
        let set = keyed(&["q1", "q2", "q3", "q4"]);
        let render = |count| {
            combinations(&set, count)
                .into_iter()
                .map(|set| set.string().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        assert_eq!(render(1), "{q1}, {q2}, {q3}, {q4}");
        assert_eq!(
            render(2),
            "{q1, q2}, {q1, q3}, {q1, q4}, {q2, q3}, {q2, q4}, {q3, q4}"
        );
        assert_eq!(
            render(3),
            "{q1, q2, q3}, {q1, q2, q4}, {q1, q3, q4}, {q2, q3, q4}"
        );
        assert_eq!(render(4), "{q1, q2, q3, q4}");
        assert_eq!(render(5), "");
    }

    #[test]
    fn test_float64_set() {
        let mut set = Float64Set::new([]);
        let values = [1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9, 2.0];
        for value in values {
            for _ in 0..5 {
                set.insert(value);
            }
        }
        assert_eq!(set.len(), values.len());
        assert!(values.into_iter().all(|value| set.contains(value)));
        assert!(!set.contains(3.0));
    }

    #[test]
    fn test_int_set() {
        let mut set = IntSet::new([]);
        let values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        for value in values {
            for _ in 0..5 {
                set.insert(value);
            }
        }
        assert_eq!(set.len(), values.len());
        assert!(values.iter().all(|value| set.contains(value)));
        assert!(!set.contains(&11));
    }

    #[test]
    fn test_int64_set() {
        let set = Int64Set::new([1, 2, 3, 4, 5, 6]);
        assert!((1..7).all(|value| set.contains(&value)));
        assert!(!set.contains(&7));
    }

    #[test]
    fn test_string_set() {
        let mut set = StringSet::new([] as [&str; 0]);
        let values = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"];
        for value in values {
            for _ in 0..5 {
                set.insert(value);
            }
        }
        assert_eq!(set.len(), values.len());
        assert!(values
            .iter()
            .all(|value| set.contains(&GoString::from(*value))));
        assert!(!set.contains(&GoString::from("11")));
        let intersection =
            StringSet::new(["1", "2", "3"]).intersection(&StringSet::new(["4", "2", "3"]));
        assert_eq!(intersection, StringSet::new(["2", "3"]));
        assert_eq!(
            intersection.intersection(&StringSet::new(["4", "5", "3"])),
            StringSet::new(["3"])
        );
        assert!(intersection
            .intersection(&StringSet::new(["4", "5"]))
            .is_empty());
    }
}
