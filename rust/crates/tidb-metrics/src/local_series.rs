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

//! Per-thread bound series of label vectors (not a Go file).
//!
//! `MetricVec::with_label_values` takes the vector's shared read lock and
//! clones the child's `Arc` on every call, so on a many-core server every
//! statement thread writes the same two cache lines. Go resolves its
//! fixed-label series once (`InitMetricsVars`); a series whose labels are
//! only known per statement (statement type, database, resource group) is
//! resolved here once per thread and then used by reference. The series are
//! the very children the vector exports.
//!
//! Only for vectors whose series no code removes (`remove_label_values`,
//! `reset`): a removed child would stay cached here, detached.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use prometheus::core::{MetricVec, MetricVecBuilder};

/// The resolved children a thread keeps before it starts over, so labels
/// with unbounded values (database names) cannot grow it without limit.
const MAX_SERIES: usize = 1024;

/// The key is already a hash.
#[derive(Default)]
struct KeyHasher(u64);

impl Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
        }
    }

    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

struct Entry {
    vec: usize,
    labels: Box<[Box<str>]>,
    series: Box<dyn Any>,
}

#[derive(Default)]
struct Series {
    len: usize,
    by_key: HashMap<u64, Vec<Entry>, BuildHasherDefault<KeyHasher>>,
}

thread_local! {
    static SERIES: RefCell<Series> = RefCell::default();
}

fn key_of(vec: usize, labels: &[&str]) -> u64 {
    let mut hash = FNV_OFFSET;
    for byte in vec.to_le_bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
    }
    for label in labels {
        for &byte in label.as_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
        }
        hash = (hash ^ 0xff).wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Runs `f` on `vec`'s child for `labels` (`with_label_values`), resolved
/// once per thread.
///
/// # Panics
///
/// As `with_label_values`, when `labels` does not match the vector's label
/// names.
pub fn with_series<T, R>(vec: &'static MetricVec<T>, labels: &[&str], f: impl FnOnce(&T::M) -> R) -> R
where
    T: MetricVecBuilder,
    T::M: 'static,
{
    let addr = std::ptr::from_ref(vec) as usize;
    let key = key_of(addr, labels);
    SERIES.with(|cell| {
        // A metric update never reenters; if one did, it resolves directly.
        let Ok(mut series) = cell.try_borrow_mut() else {
            return f(&vec.with_label_values(labels));
        };
        let found = series.by_key.get(&key).and_then(|bucket| {
            bucket
                .iter()
                .find(|entry| entry.vec == addr && entry.labels.iter().map(|label| &**label).eq(labels.iter().copied()))
        });
        if let Some(child) = found.and_then(|entry| entry.series.downcast_ref::<T::M>()) {
            return f(child);
        }
        if series.len >= MAX_SERIES {
            series.by_key.clear();
            series.len = 0;
        }
        let child = vec.with_label_values(labels);
        let out = f(&child);
        series.by_key.entry(key).or_default().push(Entry {
            vec: addr,
            labels: labels.iter().map(|label| Box::from(*label)).collect(),
            series: Box::new(child),
        });
        series.len += 1;
        out
    })
}

/// [`with_series`] for a per-thread sharded histogram vector
/// (`tikv_client::metrics::ShardedHistogramVec`): its children are resolved
/// once per thread too, so a statement neither takes the vector's lock nor
/// writes a shared reference count.
pub fn with_sharded_series<R>(
    vec: &'static tikv_client::metrics::ShardedHistogramVec,
    labels: &[&str],
    f: impl FnOnce(&tikv_client::metrics::ShardedHistogram) -> R,
) -> R {
    let addr = std::ptr::from_ref(vec) as usize;
    let key = key_of(addr, labels);
    SERIES.with(|cell| {
        let Ok(mut series) = cell.try_borrow_mut() else {
            return f(&vec.with_label_values(labels));
        };
        let found = series.by_key.get(&key).and_then(|bucket| {
            bucket
                .iter()
                .find(|entry| entry.vec == addr && entry.labels.iter().map(|label| &**label).eq(labels.iter().copied()))
        });
        if let Some(child) = found.and_then(|entry| entry.series.downcast_ref::<tikv_client::metrics::ShardedHistogram>()) {
            return f(child);
        }
        if series.len >= MAX_SERIES {
            series.by_key.clear();
            series.len = 0;
        }
        let child = vec.with_label_values(labels);
        let out = f(&child);
        series.by_key.entry(key).or_default().push(Entry {
            vec: addr,
            labels: labels.iter().map(|label| Box::from(*label)).collect(),
            series: Box::new(child),
        });
        series.len += 1;
        out
    })
}

#[cfg(test)]
mod tests {
    use prometheus::{CounterVec, Opts};
    use std::sync::LazyLock;

    static VEC: LazyLock<CounterVec> =
        LazyLock::new(|| CounterVec::new(Opts::new("local_series_test", "test"), &["a", "b"]).unwrap());

    #[test]
    fn a_cached_series_is_the_exported_child() {
        for _ in 0..3 {
            super::with_series(&VEC, &["x", "y"], |counter| counter.inc());
        }
        super::with_series(&VEC, &["x", "z"], |counter| counter.inc_by(5.0));
        assert_eq!(VEC.with_label_values(&["x", "y"]).get(), 3.0);
        assert_eq!(VEC.with_label_values(&["x", "z"]).get(), 5.0);
        // Another thread resolves its own copy of the same child.
        std::thread::spawn(|| super::with_series(&VEC, &["x", "y"], |counter| counter.inc())).join().unwrap();
        assert_eq!(VEC.with_label_values(&["x", "y"]).get(), 4.0);
    }

    #[test]
    fn the_cache_starts_over_when_full() {
        static WIDE: LazyLock<CounterVec> =
            LazyLock::new(|| CounterVec::new(Opts::new("local_series_wide", "test"), &["n"]).unwrap());
        for round in 0..2 {
            for n in 0..super::MAX_SERIES + 10 {
                super::with_series(&WIDE, &[&n.to_string()], |counter| counter.inc());
            }
            assert_eq!(WIDE.with_label_values(&["0"]).get(), f64::from(round + 1));
        }
        super::SERIES.with(|series| assert!(series.borrow().len <= super::MAX_SERIES));
    }
}
