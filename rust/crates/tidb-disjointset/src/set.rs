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

//! Sparse generic disjoint set.

use std::hash::{BuildHasher, Hash, Hasher};

use foldhash::fast::{FoldHasher, RandomState};
use hashbrown::{hash_table::Entry, HashTable};

use crate::int_set::find_root;

#[cfg(has_min_specialization)]
mod key_eq;
#[cfg(has_min_specialization)]
use key_eq::keys_equal;

#[cfg(not(has_min_specialization))]
#[inline]
fn keys_equal<T: Eq>(left: &T, right: &T) -> bool {
    left == right
}

#[derive(Copy, Clone)]
enum KeyHash {
    Sample(Option<usize>),
    Full,
}

/// Samples long byte writes so that comparing the candidate key is cheaper
/// than first hashing the whole key. The fallback hashes entire keys.
struct KeySample<'a>(FoldHasher<'a>, Option<usize>);

impl KeySample<'_> {
    #[inline]
    fn hash<T: Hash>(key: &T, hasher: &RandomState, interior: Option<usize>) -> u64 {
        let mut sample = Self(hasher.build_hasher(), interior);
        key.hash(&mut sample);
        sample.finish()
    }
}

impl Hasher for KeySample<'_> {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        if bytes.len() > 64 {
            let first = u64::from_ne_bytes(*bytes.first_chunk().unwrap());
            let last = u64::from_ne_bytes(*bytes.last_chunk().unwrap());
            self.0.write_u64(first ^ last.rotate_left(25));
            if let Some(offset) = self.1 {
                if let Some(word) = bytes.get(offset..).and_then(|suffix| suffix.first_chunk()) {
                    self.0.write_u64(u64::from_ne_bytes(*word));
                }
            }
            self.0.write_usize(bytes.len());
        } else {
            self.0.write(bytes);
        }
    }

    #[inline]
    fn write_u8(&mut self, value: u8) {
        self.0.write_u8(value);
    }

    #[inline]
    fn write_isize(&mut self, value: isize) {
        self.0.write_isize(value);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.0.write_usize(value);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0.finish()
    }
}

// Examine borrowed byte writes only during Hash::hash. A distinguishing word is
// a hint for the index; exact key equality still decides every hit.
struct FirstLongWrite<F>(Option<F>);

impl<F: FnOnce(&[u8])> Hasher for FirstLongWrite<F> {
    fn write(&mut self, bytes: &[u8]) {
        if bytes.len() > 64 {
            if let Some(visit) = self.0.take() {
                visit(bytes);
            }
        }
    }

    fn finish(&self) -> u64 {
        0
    }
}

fn distinguishing_word<T: Hash>(stored: &T, incoming: &T) -> Option<usize> {
    let mut offset = None;
    stored.hash(&mut FirstLongWrite(Some(|a: &[u8]| {
        incoming.hash(&mut FirstLongWrite(Some(|b: &[u8]| {
            if a.len() == b.len() {
                // Straddle the first differing byte so the sample also sees
                // neighboring digits or bytes across aligned word boundaries.
                for (word, (left, right)) in a
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .zip(b.as_chunks::<8>().0)
                    .enumerate()
                {
                    let changed = u64::from_le_bytes(*left) ^ u64::from_le_bytes(*right);
                    if changed != 0 {
                        let byte = word * 8 + changed.trailing_zeros() as usize / 8;
                        offset = Some(byte.saturating_sub(3).min(a.len() - 8));
                        break;
                    }
                }
            }
        })));
    })));
    offset
}

/// Disjoint set for sparse or non-integer element domains.
pub struct Set<T> {
    parent: Vec<isize>,
    index: HashTable<(u64, isize)>,
    hasher: RandomState,
    mode: KeyHash,
    values: Vec<T>,
}

impl<T> Set<T>
where
    T: Clone + Eq + Hash,
{
    /// Creates an empty sparse disjoint set with the requested capacity.
    pub fn new(capacity: isize) -> Self {
        let capacity = usize::try_from(capacity).expect("negative disjoint set size");
        Self {
            parent: Vec::with_capacity(capacity),
            index: HashTable::with_capacity(capacity),
            hasher: RandomState::default(),
            mode: KeyHash::Sample(None),
            values: Vec::with_capacity(capacity),
        }
    }

    #[inline]
    fn find_root_original_value(&mut self, value: T) -> isize {
        let index = self.parent.len() as isize;
        match self.mode {
            KeyHash::Sample(interior) => {
                if matches!(self.values.as_slice(), [only] if keys_equal(only, &value)) {
                    return 0;
                }
                let sample = KeySample::hash(&value, &self.hasher, interior);
                match self.index.entry(
                    sample,
                    |&(stored, _)| stored == sample,
                    |&(stored, _)| stored,
                ) {
                    Entry::Vacant(entry) => {
                        entry.insert((sample, index));
                    }
                    Entry::Occupied(entry) => {
                        let &(_, existing) = entry.get();
                        if keys_equal(&self.values[existing as usize], &value) {
                            return self.find_root_internal(existing);
                        }
                        self.resolve_collision(existing as usize, &value, interior.is_none());
                    }
                }
            }
            KeyHash::Full => {
                let hash = self.hasher.hash_one(&value);
                match self.index.entry(
                    hash,
                    |&(stored, idx)| {
                        stored == hash && keys_equal(&self.values[idx as usize], &value)
                    },
                    |&(stored, _)| stored,
                ) {
                    Entry::Occupied(entry) => {
                        let &(_, existing) = entry.get();
                        return self.find_root_internal(existing);
                    }
                    Entry::Vacant(entry) => {
                        entry.insert((hash, index));
                    }
                }
            }
        }

        self.parent.push(index);
        self.values.push(value);
        index
    }

    // Learn at most one interior position. If it cannot distinguish every
    // stored key, promote once to the full-hash index.
    #[cold]
    fn resolve_collision(&mut self, existing: usize, incoming: &T, try_interior: bool) {
        if try_interior {
            if let Some(offset) = distinguishing_word(&self.values[existing], incoming) {
                if self.reindex(incoming, KeyHash::Sample(Some(offset))) {
                    return;
                }
            }
        }
        self.reindex(incoming, KeyHash::Full);
    }

    fn reindex(&mut self, incoming: &T, mode: KeyHash) -> bool {
        let mut table = HashTable::with_capacity(self.index.capacity().max(self.values.len() + 1));
        for (idx, key) in self
            .values
            .iter()
            .chain(std::iter::once(incoming))
            .enumerate()
        {
            let hash = match mode {
                KeyHash::Sample(offset) => {
                    let hash = KeySample::hash(key, &self.hasher, offset);
                    if table.find(hash, |&(stored, _)| stored == hash).is_some() {
                        return false;
                    }
                    hash
                }
                KeyHash::Full => self.hasher.hash_one(key),
            };
            table.insert_unique(hash, (hash, idx as isize), |&(stored, _)| stored);
        }
        self.index = table;
        self.mode = mode;
        true
    }

    fn find_root_internal(&mut self, index: isize) -> isize {
        find_root(&mut self.parent, index)
    }

    /// Returns whether two values belong to the same group.
    ///
    /// Missing values are inserted as singleton groups, matching Go.
    pub fn in_same_group(&mut self, a: T, b: T) -> bool {
        self.find_root_original_value(a) == self.find_root_original_value(b)
    }

    /// Joins the two groups, preserving `a`'s root as the new root.
    pub fn union(&mut self, a: T, b: T) {
        let root_a = self.find_root_original_value(a);
        let root_b = self.find_root_original_value(b);
        if root_a != root_b {
            self.parent[usize::try_from(root_b).expect("negative disjoint set index")] = root_a;
        }
    }

    /// Finds the integer root for a value, inserting a missing singleton.
    pub fn find_root(&mut self, value: T) -> isize {
        self.find_root_original_value(value)
    }

    /// Finds the original value associated with an index's current root.
    ///
    /// Panics when `index` is outside the inserted domain.
    pub fn find_val(&mut self, index: isize) -> Option<T> {
        let root = self.find_root_internal(index);
        self.values
            .get(usize::try_from(root).expect("negative disjoint set index"))
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::Set;

    #[test]
    fn sample_collisions_preserve_values_and_representatives() {
        let mut set = Set::new(16);
        let prefix = "shared prefix".repeat(8);
        let suffix = "shared suffix".repeat(8);
        let first = format!("{prefix}1{suffix}");
        let first_copy = first.clone();
        let second = format!("{prefix}2{suffix}");
        let third = format!("{prefix}3{suffix}");

        assert_eq!(set.find_root(first.as_str()), 0);
        assert_eq!(set.find_root(first_copy.as_str()), 0);
        assert_eq!(set.find_root(second.as_str()), 1);
        assert!(matches!(set.mode, super::KeyHash::Sample(Some(_))));
        set.union(second.as_str(), first.as_str());
        assert_eq!(set.find_root(first.as_str()), 1);
        assert_eq!(set.find_val(0), Some(second.as_str()));
        assert_eq!(set.find_root(third.as_str()), 2);
        assert!(!set.in_same_group(second.as_str(), third.as_str()));
    }

    #[test]
    fn borrowed_string_keys_compare_contents_and_slice_lengths() {
        let text = "0123456789abcdef".repeat(16);
        let copy = text.clone();
        let mut set = Set::new(0);
        // Same start with different lengths, same contents at different starts,
        // overlapping shifted slices, and equal contents from another allocation.
        let key = &text[..128];
        let shorter = &text[..127];
        let shifted = &text[1..129];
        assert_eq!(set.find_root(key), 0);
        assert_eq!(set.find_root(shorter), 1);
        assert_eq!(set.find_root(&text[16..144]), 0);
        assert_eq!(set.find_root(shifted), 2);
        assert_eq!(set.find_root(&copy[..128]), 0);
        set.union(shifted, shorter);
        assert_eq!(set.find_val(1), Some(shifted));
        assert!(!set.in_same_group(key, shorter));
    }

    #[test]
    fn long_borrowed_string_keys_compare_every_block_and_tail() {
        let base = "a".repeat(2049);
        for pos in [0, 15, 127, 128, 255, 256, 511, 1023, 1024, 2047, 2048] {
            let mut other = base.clone();
            other.replace_range(pos..pos + 1, "b");
            let mut set = Set::new(2);
            assert!(!set.in_same_group(base.as_str(), other.as_str()), "{pos}");
        }
    }

    #[test]
    fn full_hash_collisions_preserve_distinct_keys_and_roots() {
        #[derive(Clone, PartialEq, Eq)]
        struct Key(Vec<u8>, u8);
        impl std::hash::Hash for Key {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.0.hash(state);
            }
        }

        let a = Key(vec![0; 128], 0);
        let mut b = a.clone();
        b.0[40] = 1;
        let mut c = b.clone();
        c.1 = 1;
        let mut set = Set::new(0);
        assert_eq!(set.find_root(a.clone()), 0);
        assert_eq!(set.find_root(b.clone()), 1);
        set.union(b.clone(), a.clone());
        assert_eq!(set.find_root(c.clone()), 2);
        assert!(matches!(set.mode, super::KeyHash::Full));
        assert!(!set.in_same_group(b.clone(), c.clone()));
        assert_eq!(set.find_root(a), 1);
        set.union(c.clone(), b);
        assert!(set.find_val(0) == Some(c));
    }

    /// Go `pkg/util/disjointset/set_test.go` `TestDisjointSet`.
    #[test]
    fn test_disjoint_set() {
        let mut set = Set::new(10);
        assert!(!set.in_same_group("a", "b"));
        assert_eq!(set.parent.len(), 2);
        set.union("a", "b");
        assert!(set.in_same_group("a", "b"));
        assert!(!set.in_same_group("a", "c"));
        assert_eq!(set.parent.len(), 3);
        assert!(!set.in_same_group("b", "c"));
        assert_eq!(set.parent.len(), 3);
        set.union("b", "c");
        assert!(set.in_same_group("a", "c"));
        assert!(set.in_same_group("b", "c"));
        set.union("d", "e");
        set.union("e", "f");
        set.union("f", "g");
        assert_eq!(set.parent.len(), 7);
        assert!(!set.in_same_group("a", "d"));
        assert!(set.in_same_group("d", "g"));
        assert!(!set.in_same_group("c", "g"));
        set.union("a", "g");
        assert!(set.in_same_group("a", "d"));
        assert!(set.in_same_group("b", "g"));
        assert!(set.in_same_group("c", "f"));
        assert!(set.in_same_group("a", "e"));
        assert!(set.in_same_group("b", "c"));
    }
}
