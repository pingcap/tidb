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

//! Direct source-behavior tests for `pkg/kv/{iter,utils}.go`.

use std::cell::Cell;
use std::rc::Rc;

use tidb_kv::{next_until, Key, KvIterator};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TestError {
    Next,
}

struct MockIterator {
    entries: Vec<(Key, Vec<u8>)>,
    index: usize,
    next_error_at: Option<usize>,
    next_calls: Rc<Cell<usize>>,
    close_calls: Rc<Cell<usize>>,
}

impl KvIterator for MockIterator {
    type Error = TestError;

    fn valid(&self) -> bool {
        self.index < self.entries.len()
    }

    fn key(&self) -> &Key {
        &self.entries[self.index].0
    }

    fn value(&self) -> &[u8] {
        &self.entries[self.index].1
    }

    fn next(&mut self) -> Result<(), Self::Error> {
        self.next_calls.set(self.next_calls.get() + 1);
        if self.next_error_at == Some(self.index) {
            return Err(TestError::Next);
        }
        self.index += 1;
        Ok(())
    }

    fn close(&mut self) {
        self.close_calls.set(self.close_calls.get() + 1);
    }
}

fn iterator(entries: &[(&[u8], &[u8])]) -> MockIterator {
    MockIterator {
        entries: entries.iter().map(|(key, value)| (Key::from_bytes(*key), value.to_vec())).collect(),
        index: 0,
        next_error_at: None,
        next_calls: Rc::new(Cell::new(0)),
        close_calls: Rc::new(Cell::new(0)),
    }
}

/// `NextUntil` tests the current key before advancing and leaves a match in place.
#[test]
fn test_next_until_stops_on_match() {
    let mut iterator = iterator(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]);
    next_until(&mut iterator, |key| key.as_bytes() == b"b").expect("match succeeds");
    assert_eq!(iterator.key().as_bytes(), b"b");
    assert_eq!(iterator.next_calls.get(), 1);
    assert_eq!(iterator.close_calls.get(), 0);
    iterator.close();
}

/// The source returns `Iterator.Next` errors unchanged and does not close here.
#[test]
fn test_next_until_propagates_iterator_error() {
    let mut iterator = iterator(&[(b"a", b"1"), (b"b", b"2")]);
    iterator.next_error_at = Some(0);
    assert_eq!(next_until(&mut iterator, |_| false), Err(TestError::Next));
    assert_eq!(iterator.close_calls.get(), 0);
    iterator.close();
}
