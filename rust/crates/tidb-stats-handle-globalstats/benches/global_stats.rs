// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/statistics/handle/globalstats/topn_bench_test.go`
//! (a17d9ca1220): `MergePartTopNAndHistToGlobal` over overlapping and
//! disjoint partition keys.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::hint::black_box;
use std::time::Instant;

use chrono::Utc;
use tidb_codec::encode_key;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_stats::histogram::{merge_part_top_n_and_hist_to_global, Histogram};
use tidb_stats::TopN;
use tidb_sqlkiller::SqlKiller;

const BENCHMARK_SIZES: [usize; 9] = [1, 2, 5, 10, 100, 1000, 2000, 5000, 8192];
const PER_PART: i64 = 500;

fn encoded(value: i64) -> Vec<u8> {
    encode_key(&[Datum::Int(value)]).expect("integer key encodes")
}

/// A deterministic stand-in for Go's seeded `rng.Intn(1000)`.
fn count(partition: usize, value: i64) -> u64 {
    ((partition as i64 * 7919 + value * 104_729) % 1_000) as u64
}

/// Go `prepareOverlappingTopNsAndHists`: every partition draws from the same
/// 500-key domain.
fn prepare_overlapping_topns_and_hists(partitions: usize) -> (Vec<TopN>, Vec<Histogram>, FieldType) {
    let topns = (0..partitions)
        .map(|i| {
            let mut topn = TopN::new(PER_PART as usize);
            for j in 1..=PER_PART {
                if i % 2 == 0 && j % 2 == 0 {
                    continue;
                }
                topn.append(&encoded(j), count(i, j));
            }
            topn
        })
        .collect();
    let field_type = FieldType::new(FieldTypeCode::Tiny);
    let hists = (0..partitions)
        .map(|_| {
            let mut h = Histogram::new(1, PER_PART, 0, 0, &field_type, 32, 0);
            for j in 1..=PER_PART {
                h.append_bucket(Datum::Int(j), Datum::Int(j), 10 + j * 10, 10);
            }
            h
        })
        .collect();
    (topns, hists, field_type)
}

/// Go `prepareSkewedTopNsAndHists`: each partition owns a disjoint 500-key
/// range.
fn prepare_skewed_topns_and_hists(partitions: usize) -> (Vec<TopN>, Vec<Histogram>, FieldType) {
    let topns = (0..partitions)
        .map(|i| {
            let base = i as i64 * PER_PART;
            let mut topn = TopN::new(PER_PART as usize);
            for j in 1..=PER_PART {
                topn.append(&encoded(base + j), count(i, j));
            }
            topn
        })
        .collect();
    let field_type = FieldType::new(FieldTypeCode::Long);
    let hists = (0..partitions)
        .map(|i| {
            let base = i as i64 * PER_PART;
            let mut h = Histogram::new(1, PER_PART, 0, 0, &field_type, 32, 0);
            for j in 1..=PER_PART {
                h.append_bucket(Datum::Int(base + j), Datum::Int(base + j), 10 + j * 10, 10);
            }
            h
        })
        .collect();
    (topns, hists, field_type)
}

fn main() {
    let killer = SqlKiller::default();
    for (name, prepare) in [
        ("BenchmarkGlobalStatsMerge", prepare_overlapping_topns_and_hists as fn(usize) -> _),
        ("BenchmarkGlobalStatsMergeSkewed", prepare_skewed_topns_and_hists),
    ] {
        for partitions in BENCHMARK_SIZES {
            let (topns, hists, field_type) = prepare(partitions);
            let topn_refs = topns.iter().map(Some).collect::<Vec<_>>();
            let hist_refs = hists.iter().map(Some).collect::<Vec<_>>();
            let opts = tidb_stats::analyze::HistogramOptions {
                num_top_n: 100,
                num_buckets: 256,
                allow_top_n_pruning: true,
                ..Default::default()
            };
            let started = Instant::now();
            black_box(
                merge_part_top_n_and_hist_to_global(Some(&Utc), &killer, &topn_refs, &hist_refs, &field_type, opts, false)
                    .expect("global stats merge"),
            );
            println!("{name}/Size{partitions}: {:?}", started.elapsed());
        }
    }
}
