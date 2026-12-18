// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! An unkeyed hasher for maps whose keys come from the cluster: store and
//! region ids, store addresses. It is rustc's FxHash. The standard SipHash
//! resists hash flooding by untrusted input, which these keys are not, and
//! costs several times more per lookup; Go's runtime map hash is the fast,
//! unkeyed kind too.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

const SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

#[derive(Clone, Copy, Default)]
pub(crate) struct FxHasher {
    hash: u64,
}

impl FxHasher {
    #[inline]
    fn add(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(SEED);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for chunk in &mut chunks {
            self.add(u64::from_le_bytes(chunk.try_into().expect("an 8-byte chunk")));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            let mut word = [0u8; 8];
            word[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(word));
        }
    }

    #[inline]
    fn write_u8(&mut self, value: u8) {
        self.add(u64::from(value));
    }

    #[inline]
    fn write_u16(&mut self, value: u16) {
        self.add(u64::from(value));
    }

    #[inline]
    fn write_u32(&mut self, value: u32) {
        self.add(u64::from(value));
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.add(value);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.add(value as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

pub(crate) type FxBuildHasher = BuildHasherDefault<FxHasher>;

/// A [`HashMap`] keyed by cluster-assigned values (see the module).
pub(crate) type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::{BuildHasher, Hash};

    fn hash_of(value: impl Hash) -> u64 {
        FxBuildHasher::default().hash_one(value)
    }

    #[test]
    fn equal_keys_hash_equal_and_small_ids_spread() {
        assert_eq!(hash_of(42u64), hash_of(42u64));
        assert_eq!(hash_of("127.0.0.1:20160"), hash_of(String::from("127.0.0.1:20160")));
        assert_ne!(hash_of("127.0.0.1:20160"), hash_of("127.0.0.1:20161"));
        // Sequential ids land in distinct buckets of a small table and
        // differ in the top bits the table's control bytes use.
        let low: std::collections::HashSet<u64> = (1..=64u64).map(|id| hash_of(id) & 63).collect();
        assert!(low.len() > 48, "low bits collide: {}", low.len());
        let top: std::collections::HashSet<u64> = (1..=64u64).map(|id| hash_of(id) >> 57).collect();
        assert!(top.len() > 32, "top bits collide: {}", top.len());
    }

    #[test]
    fn a_map_finds_what_it_stores() {
        let mut map = FxHashMap::default();
        for id in 0..1000u64 {
            map.insert(id, id * 2);
        }
        assert!((0..1000u64).all(|id| map.get(&id) == Some(&(id * 2))));
    }
}
