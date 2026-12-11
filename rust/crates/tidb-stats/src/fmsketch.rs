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

//! Raw hash-set Flajolet-Martin sketch geometry from
//! `pkg/statistics/fmsketch.go`.
//!
//! The Go owner also hashes `types.Datum` values through tablecodec, feeds
//! sketches from the row sampler, and persists them through tipb protobufs.
//! This leaf owns the raw-hash state machine. Datum encoding and protobuf
//! framing are layered in `fmsketch_codec`; sampler and handle integration
//! remain separate owners.

use std::collections::HashMap;

use hashbrown::DefaultHashBuilder;

/// Go's fixed fallback used by `DecodeFMSketch` after protobuf restoration.
pub const MAX_SKETCH_SIZE: usize = 10_000;

/// The dependency-closed core of TiDB's FM sketch.
///
/// The sketch keeps unique hashes that satisfy the current mask.  When the
/// set grows past `max_size`, the mask advances from `m` to `2*m + 1` and
/// hashes that do not have all newly-required zero bits are removed.  This is
/// the exact level transition in Go, including wrapping `u64` arithmetic.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FmSketch {
    /// Go `hashset`: the value is true only in a sketch of sampled rows, for
    /// a hash seen more than once.
    pub(crate) hashes: HashMap<u64, bool, DefaultHashBuilder>,
    /// Go `ndvCounts`: set only in a sketch of sampled rows (c765e5bb969).
    pub(crate) ndv_counts: Option<NdvCounts>,
    pub(crate) mask: u64,
    pub(crate) max_size: usize,
}

/// Go `ndvCounts`: the row counts that GEE needs besides the sketch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NdvCounts {
    /// Go `rows`: visible rows in the scan, sampled or not.
    pub rows: i64,
    /// Go `samples`: rows TiKV sampled for NDV, NULL rows included.
    pub samples: i64,
    /// Go `nulls`: rows in which the column is NULL, scaled up to `rows`.
    pub nulls: i64,
}

impl FmSketch {
    /// Go `NewFMSketch`, retaining its signed `int` allocation boundary.
    ///
    /// A negative map capacity panics in Go before a sketch is returned.
    pub fn new_fm_sketch(max_size: isize) -> Self {
        assert!(max_size >= 0, "FM sketch capacity cannot be negative");
        Self::new(max_size as usize)
    }

    /// Creates an empty sketch with the source hash-set threshold.
    #[must_use]
    pub fn new(max_size: usize) -> Self {
        Self {
            hashes: HashMap::with_capacity_and_hasher(max_size, DefaultHashBuilder::default()),
            ndv_counts: None,
            mask: 0,
            max_size,
        }
    }

    /// Reconstructs protobuf-owned state without reapplying admission.
    #[must_use]
    pub fn from_raw_parts(
        mask: u64,
        max_size: usize,
        hashes: impl IntoIterator<Item = u64>,
    ) -> Self {
        Self {
            hashes: hashes.into_iter().map(|hash| (hash, false)).collect(),
            ndv_counts: None,
            mask,
            max_size,
        }
    }

    /// Go `newSampledFMSketch`: a sketch of sampled rows, whose `hashset`
    /// hashes were seen once and `multi_hashset` hashes more than once.
    #[must_use]
    pub fn new_sampled(
        mask: u64,
        hashset: &[u64],
        multi_hashset: &[u64],
        counts: NdvCounts,
    ) -> Self {
        let mut hashes = HashMap::with_capacity_and_hasher(
            hashset.len() + multi_hashset.len(),
            DefaultHashBuilder::default(),
        );
        hashes.extend(hashset.iter().map(|&hash| (hash, false)));
        hashes.extend(multi_hashset.iter().map(|&hash| (hash, true)));
        Self {
            hashes,
            ndv_counts: Some(counts),
            mask,
            max_size: MAX_SKETCH_SIZE,
        }
    }

    /// Go `Sampled`: whether the NDV is estimated from sampled rows.
    #[must_use]
    pub const fn sampled(&self) -> bool {
        self.ndv_counts.is_some()
    }

    /// Go `ndvCounts` of a sampled sketch.
    #[must_use]
    pub const fn ndv_counts(&self) -> Option<NdvCounts> {
        self.ndv_counts
    }

    /// Go `NotNullRows`: the non-NULL rows a sampled sketch's ANALYZE saw; a
    /// full-input sketch answers its NDV.
    #[must_use]
    pub fn not_null_rows(&self) -> i64 {
        match self.ndv_counts {
            Some(counts) => counts.rows.wrapping_sub(counts.nulls),
            None => self.ndv(),
        }
    }

    /// Whether a sampled sketch saw `hash` more than once.
    #[must_use]
    pub fn repeated(&self, hash: u64) -> bool {
        self.hashes.get(&hash).copied().unwrap_or(false)
    }

    /// Go `sampledNDV`: the GEE estimate from a sketch of sampled rows.
    fn sampled_ndv(&self, counts: NdvCounts) -> i64 {
        // TiKV sets the sample count even if it sampled no row. The sketch is
        // then empty, and the division below would give NaN.
        if counts.samples == 0 {
            return 0;
        }
        // A sketch over maxSize keeps about 1/weight of its hashes.
        let weight = self.mask.wrapping_add(1) as f64;
        // d: distinct values in the sample, at most the sampled rows.
        let d = (counts.samples as f64).min(weight * self.hashes.len() as f64);
        let singles = self.hashes.values().filter(|repeated| !**repeated).count();
        // f1: values the sample has once; a part of d.
        let f1 = d.min(weight * singles as f64);
        let estimate =
            (d + ((counts.rows as f64 / counts.samples as f64).sqrt() - 1.0) * f1).round();
        // The NDV cannot exceed the non-NULL rows.
        (estimate as i64).min(counts.rows.wrapping_sub(counts.nulls))
    }

    /// Returns the current mask.  A value of `2^r - 1` means that hashes need
    /// at least `r` trailing zero bits to remain in the set.
    #[must_use]
    pub const fn mask(&self) -> u64 {
        self.mask
    }

    /// Returns the source hash-set threshold.
    #[must_use]
    pub const fn max_size(&self) -> usize {
        self.max_size
    }

    /// Sets Go `maxSize`, as Go's tests assign it.
    pub fn set_max_size(&mut self, max_size: usize) {
        self.max_size = max_size;
    }

    /// Returns the number of retained unique hashes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Returns whether no hash is retained.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Returns a stable view of retained hashes for persistence owners.
    ///
    /// The source map is intentionally unordered; callers that serialize the
    /// set must choose and document their own deterministic ordering.
    #[must_use]
    pub fn contains(&self, hash: u64) -> bool {
        self.hashes.contains_key(&hash)
    }

    /// Returns deterministic hash-set contents for persistence and evidence.
    #[must_use]
    pub fn sorted_hashes(&self) -> Vec<u64> {
        let mut hashes: Vec<u64> = self.hashes.keys().copied().collect();
        hashes.sort_unstable();
        hashes
    }

    /// Go `FMSketchToProto`'s split: the sorted hashes seen once (`hashset`)
    /// and the sorted hashes seen more than once (`multi_hashset`).
    #[must_use]
    pub fn sorted_hashes_by_repeat(&self) -> (Vec<u64>, Vec<u64>) {
        let (mut once, mut multi) = (Vec::new(), Vec::new());
        for (&hash, &repeated) in &self.hashes {
            if repeated {
                multi.push(hash)
            } else {
                once.push(hash)
            }
        }
        once.sort_unstable();
        multi.sort_unstable();
        (once, multi)
    }

    /// Returns the source's estimated distinct-value count.
    pub fn ndv(&self) -> i64 {
        if let Some(counts) = self.ndv_counts {
            return self.sampled_ndv(counts);
        }
        (self.mask.wrapping_add(1) as i64).wrapping_mul(self.hashes.len() as i64)
    }

    /// Returns the source's portable sketch memory estimate.
    pub fn memory_usage(&self) -> u64 {
        // Go c765e5bb969: 80 is the 32-byte struct plus the 48-byte Go map
        // header; an entry takes about 30 bytes.
        let sum = 80_u64.wrapping_add(30_u64.wrapping_mul(self.hashes.len() as u64));
        // A sampled sketch also keeps three 8-byte row counts.
        if self.ndv_counts.is_some() {
            sum + 24
        } else {
            sum
        }
    }

    /// Inserts an already-hashed value using the source level transition.
    pub fn insert_hash(&mut self, hash: u64) {
        self.merge_hash_value(hash, false);
    }

    /// Go `mergeHashValue`: adds a hash from a row (seen once) or a merged
    /// sketch; `repeated` is true if the source saw it more than once.
    fn merge_hash_value(&mut self, hash: u64, repeated: bool) {
        // Go's `(hashVal & mask) != 0` is the complete admission rule.
        if hash & self.mask != 0 {
            return;
        }
        if let Some(already_repeated) = self.hashes.get_mut(&hash) {
            // A sampled sketch sees the hash again here, so it is now repeated.
            if self.ndv_counts.is_some() {
                *already_repeated = true;
            }
            return;
        }
        // A new hash keeps the flag of its source.
        self.hashes.insert(hash, repeated);
        if self.hashes.len() > self.max_size {
            self.mask = self.mask.wrapping_mul(2).wrapping_add(1);
            self.filter_hashes();
        }
    }

    /// Go `filterHashes` (518bfd82dcf): drops the hashes the mask now rejects.
    fn filter_hashes(&mut self) {
        let mask = self.mask;
        self.hashes.retain(|hash, _| hash & mask == 0);
    }

    /// Inserts several already-hashed values in source stream order.
    pub fn insert_hashes<I>(&mut self, hashes: I)
    where
        I: IntoIterator<Item = u64>,
    {
        for hash in hashes {
            self.insert_hash(hash);
        }
    }

    /// Merges another sketch into this one.
    ///
    /// Go first raises the destination mask to the source mask and filters
    /// existing values, then replays source hashes through normal insertion.
    /// There is no dimension check: different `max_size` values are valid and
    /// the destination's threshold controls subsequent transitions.
    pub fn merge(&mut self, source: &Self) {
        // Sampled sketches of one ANALYZE share a rate; an empty destination
        // allocated before the first response becomes sampled with it.
        if let Some(other) = source.ndv_counts {
            let counts = self.ndv_counts.get_or_insert_with(NdvCounts::default);
            counts.rows = counts.rows.wrapping_add(other.rows);
            counts.samples = counts.samples.wrapping_add(other.samples);
            counts.nulls = counts.nulls.wrapping_add(other.nulls);
        }
        if self.mask < source.mask {
            self.mask = source.mask;
            self.filter_hashes();
        }
        for (&hash, &repeated) in &source.hashes {
            self.merge_hash_value(hash, repeated);
        }
    }
}

/// Go `(*FMSketch).Copy`, including its nil receiver result.
#[must_use]
pub fn copy_fm_sketch(sketch: Option<&FmSketch>) -> Option<FmSketch> {
    sketch.cloned()
}

/// Go `(*FMSketch).NDV`, including the nil receiver's zero estimate.
pub fn fm_sketch_ndv(sketch: Option<&FmSketch>) -> i64 {
    sketch.map_or(0, FmSketch::ndv)
}

/// Go `(*FMSketch).MergeFMSketch`, whose nil destination or source is a
/// no-op. The destination threshold continues to govern level transitions.
pub fn merge_fm_sketch(destination: Option<&mut FmSketch>, source: Option<&FmSketch>) {
    if let (Some(destination), Some(source)) = (destination, source) {
        destination.merge(source);
    }
}
