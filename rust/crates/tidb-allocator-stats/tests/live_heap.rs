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

//! The live-heap sample behind Go's `runtime.MemStats.HeapInuse`.

use tidb_jemalloc as _;

#[test]
fn the_sample_follows_the_live_heap() {
    const SIZE: usize = 64 << 20;
    let sample = || tidb_allocator_stats::sample().expect("jemalloc is built with its statistics");
    let (before, ..) = sample();
    let block = std::hint::black_box(vec![1_u8; SIZE]);
    let (during, active, resident) = sample();
    assert!(during - before >= SIZE as i64, "{before} -> {during}");
    assert!(active >= during && resident >= active, "{during} {active} {resident}");
    drop(block);
    let (after, ..) = sample();
    assert!(during - after >= SIZE as i64, "{during} -> {after}");
}
