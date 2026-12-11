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

//! Go `pkg/statistics/partition_ndv.go` (6e7213df1bb).

use std::collections::HashMap;

use crate::FmSketch;

/// Go `PartitionNDVMerger`: estimates global NDV from partition sketches.
///
/// The estimate is the FMSketch NDV, but each kept hash h has a count. It is
/// GEE with the scale of each partition p, because partitions differ in
/// sampling rate:
///
/// ```text
/// NDV      = (mask + 1) * sum of count(h)
/// count(h) = sqrt(rows_p / samples_p)  if only p has h, and its sample has h once
/// count(h) = 1                         otherwise
/// ```
#[derive(Debug, Default)]
pub struct PartitionNdvMerger {
    /// Go `sketch`: the merge state until sampled input needs per-hash
    /// counts. After conversion, only its mask and maxSize remain in use.
    sketch: Option<FmSketch>,
    /// Go `distinctPerHash`: each kept hash's distinct values, 1 for a known
    /// value, the partition's GEE scale for a sampled singleton.
    distinct_per_hash: Option<HashMap<u64, f64>>,
}

impl PartitionNdvMerger {
    /// Go `Merge`: takes a partition sketch. GEE scales every singleton by one
    /// ratio, which fits only one sampling rate, so each singleton keeps its
    /// partition's scale here. Values from full-input partitions are known and
    /// never scaled.
    pub fn merge(&mut self, sketch: Option<FmSketch>) {
        let Some(sketch) = sketch else {
            return;
        };
        if self.distinct_per_hash.is_none() {
            let Some(current) = &mut self.sketch else {
                self.sketch = Some(sketch);
                return;
            };
            if !current.sampled() && !sketch.sampled() {
                current.merge(&sketch);
                return;
            }
            self.init_distinct_per_hash();
        }
        let (current, distinct) = self.state();
        if current.mask < sketch.mask {
            current.mask = sketch.mask;
            let mask = current.mask;
            distinct.retain(|hash, _| hash & mask == 0);
        }
        let scale = singleton_scale(&sketch);
        for (&hash, &repeated) in &sketch.hashes {
            self.insert_hash(hash, if repeated { 1.0 } else { scale });
        }
    }

    /// Go `NDV`: the estimated number of distinct values in the merged
    /// partitions.
    #[must_use]
    pub fn ndv(&self) -> i64 {
        let Some(distinct) = &self.distinct_per_hash else {
            // This also preserves the sampled estimate's bounds when only one
            // partition has a sketch.
            return crate::fm_sketch_ndv(self.sketch.as_ref());
        };
        let sum: f64 = distinct.values().sum();
        let mask = self.sketch.as_ref().map_or(0, |sketch| sketch.mask);
        (mask.wrapping_add(1) as f64 * sum).round() as i64
    }

    /// Go `Sampled`: whether any merged partition sketch was sampled.
    #[must_use]
    pub fn sampled(&self) -> bool {
        self.distinct_per_hash.is_some() || self.sketch.as_ref().is_some_and(FmSketch::sampled)
    }

    fn state(&mut self) -> (&mut FmSketch, &mut HashMap<u64, f64>) {
        (
            self.sketch
                .as_mut()
                .expect("a converted merger keeps its sketch"),
            self.distinct_per_hash
                .as_mut()
                .expect("the merger is converted"),
        )
    }

    /// Go `initDistinctPerHash`.
    fn init_distinct_per_hash(&mut self) {
        let sketch = self.sketch.as_mut().expect("conversion needs a sketch");
        let scale = singleton_scale(sketch);
        let distinct = sketch
            .hashes
            .iter()
            .map(|(&hash, &repeated)| (hash, if repeated { 1.0 } else { scale }))
            .collect();
        // distinctPerHash now holds these hashes and their scale, and later
        // merges update only it. Drop the sketch's copy.
        sketch.hashes = HashMap::default();
        sketch.ndv_counts = None;
        self.distinct_per_hash = Some(distinct);
    }

    /// Go `insertHash`: the partition's scale if one sampled partition saw
    /// the hash exactly once and no other partition saw it, else 1.
    fn insert_hash(&mut self, hash: u64, mut scale: f64) {
        let (sketch, distinct) = self.state();
        if hash & sketch.mask != 0 {
            return;
        }
        if distinct.contains_key(&hash) {
            scale = 1.0;
        }
        distinct.insert(hash, scale);
        if distinct.len() > sketch.max_size {
            sketch.mask = sketch.mask.wrapping_mul(2).wrapping_add(1);
            let mask = sketch.mask;
            distinct.retain(|hash, _| hash & mask == 0);
        }
    }

    /// The merge state's mask (Go `sketch.mask`), for tests.
    #[must_use]
    pub fn mask(&self) -> Option<u64> {
        self.sketch.as_ref().map(|sketch| sketch.mask)
    }
}

/// Go `singletonScale`: the GEE scale of a singleton, sqrt(N/n), or 1 for
/// full input, whose values count once.
fn singleton_scale(sketch: &FmSketch) -> f64 {
    match sketch.ndv_counts {
        None => 1.0,
        Some(counts) => (counts.rows as f64 / counts.samples as f64).sqrt(),
    }
}
