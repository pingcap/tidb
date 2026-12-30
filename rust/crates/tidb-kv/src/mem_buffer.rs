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

use std::convert::Infallible;
use std::sync::Arc;

use crate::{Key, KvIterator};

/// Go `kv.MemBuffer.SnapshotGetter()` / `SnapshotIter` as `UnionScanExec`
/// reads them: the transaction's buffered entries of the scanned tables as
/// the statement found them -- copied when the executor is built, before the
/// statement writes anything, so `INSERT INTO t SELECT ... FROM t` reads the
/// rows it started from. A tombstone is an empty value, as in the buffer.
///
/// Go's snapshot is the buffer's first staging, which a statement opens as it
/// starts. This buffer also stages user savepoints, so its first staging is
/// not the statement's; the copy taken at the statement's start is.
#[derive(Debug, Default)]
pub struct MemBufferSnapshot {
    /// The staged pairs in key order.
    entries: Vec<(Key, Vec<u8>)>,
}

impl MemBufferSnapshot {
    /// The snapshot holding `entries`, whose keys are distinct.
    pub fn new(mut entries: Vec<(Key, Vec<u8>)>) -> Self {
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        MemBufferSnapshot { entries }
    }

    /// Go `kv.Getter.Get`: `None` is `kv.ErrNotExist`; a tombstone is
    /// `Some(empty)`.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.entries
            .binary_search_by(|(entry, _)| entry.as_bytes().cmp(key))
            .ok()
            .map(|position| self.entries[position].1.as_slice())
    }

    /// Go `SnapshotIter(start, end)`, or `SnapshotIterReverse(end, start)`
    /// when `reverse`: tombstones included.
    pub fn snapshot_iter(self: &Arc<Self>, start: &Key, end: &Key, reverse: bool) -> MemBufferSnapshotIter {
        let position = |key: &Key| self.entries.partition_point(|(entry, _)| entry < key);
        let low = position(start);
        MemBufferSnapshotIter { snapshot: Arc::clone(self), low, high: position(end).max(low), reverse }
    }

    /// The entries in key order, tombstones included.
    pub fn entries(&self) -> &[(Key, Vec<u8>)] {
        &self.entries
    }

    /// The entries in key order, tombstones included, given away.
    pub fn into_entries(self) -> Vec<(Key, Vec<u8>)> {
        self.entries
    }

    /// Whether the copy holds nothing at all.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// The iterator of [`MemBufferSnapshot::snapshot_iter`]: the entries
/// `low..high` not walked yet, from their end when `reverse`.
#[derive(Debug)]
pub struct MemBufferSnapshotIter {
    snapshot: Arc<MemBufferSnapshot>,
    low: usize,
    high: usize,
    reverse: bool,
}

impl MemBufferSnapshotIter {
    fn entry(&self) -> &(Key, Vec<u8>) {
        assert!(self.valid(), "an iterator past its end has no entry");
        &self.snapshot.entries[if self.reverse { self.high - 1 } else { self.low }]
    }
}

impl KvIterator for MemBufferSnapshotIter {
    type Error = Infallible;

    fn valid(&self) -> bool {
        self.low < self.high
    }

    fn key(&self) -> &Key {
        &self.entry().0
    }

    fn value(&self) -> &[u8] {
        &self.entry().1
    }

    fn next(&mut self) -> Result<(), Infallible> {
        if self.valid() {
            if self.reverse {
                self.high -= 1;
            } else {
                self.low += 1;
            }
        }
        Ok(())
    }

    fn close(&mut self) {
        self.high = self.low;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> Key {
        Key::from_bytes(name.as_bytes().to_vec())
    }

    #[test]
    fn a_range_is_walked_in_either_direction_with_its_tombstones() {
        let snapshot = Arc::new(MemBufferSnapshot::new(
            [("d", "4"), ("a", "1"), ("c", ""), ("b", "2")]
                .map(|(name, value)| (key(name), value.as_bytes().to_vec()))
                .to_vec(),
        ));
        let walk = |start: &str, end: &str, reverse| {
            let mut iter = snapshot.snapshot_iter(&key(start), &key(end), reverse);
            let mut seen = Vec::new();
            while iter.valid() {
                seen.push((iter.key().clone(), iter.value().to_vec()));
                let Ok(()) = iter.next();
            }
            seen
        };
        let entry = |name: &str, value: &str| (key(name), value.as_bytes().to_vec());
        assert_eq!(walk("b", "d", false), [entry("b", "2"), entry("c", "")]);
        assert_eq!(walk("b", "d", true), [entry("c", ""), entry("b", "2")]);
        assert_eq!(walk("d", "b", false), []);
        assert_eq!(walk("e", "z", true), []);
        assert_eq!(snapshot.get(b"c"), Some(&b""[..]));
        assert_eq!(snapshot.get(b"cc"), None);
    }
}
