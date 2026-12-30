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

//! Go `kv.Iterator` and `NextUntil` (`pkg/kv/iter.go`).

use crate::Key;

/// Go `kv.Iterator`.
///
/// `key` and `value` borrow the current entry, as Go's iterator methods do.
/// `close` has no error result because the source `kv.Iterator.Close` contract
/// is likewise a best-effort cleanup operation.
pub trait KvIterator {
    /// The error returned by advancing this iterator.
    type Error;

    /// Returns whether the current position contains an entry.
    fn valid(&self) -> bool;

    /// Returns the key at the current position.
    fn key(&self) -> &Key;

    /// Returns the value at the current position.
    fn value(&self) -> &[u8];

    /// Advances to the next position, propagating the source iterator error.
    fn next(&mut self) -> Result<(), Self::Error>;

    /// Closes the iterator.
    fn close(&mut self);
}

/// Advances an iterator until `fn_key_cmp` matches or the iterator is invalid.
///
/// This is a direct translation of `pkg/kv/iter.go:19 NextUntil`: the current
/// key is tested before each call to `next`, a matching key is not consumed,
/// and no cleanup is performed because the Go caller owns the iterator.
pub fn next_until<I, F>(iterator: &mut I, mut fn_key_cmp: F) -> Result<(), I::Error>
where
    I: KvIterator,
    F: FnMut(&Key) -> bool,
{
    while iterator.valid() && !fn_key_cmp(iterator.key()) {
        iterator.next()?;
    }
    Ok(())
}
