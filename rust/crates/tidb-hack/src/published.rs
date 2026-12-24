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

//! [`Published`]: a value every statement reads and a setting change replaces,
//! read as Go reads its `atomic.Pointer[T]` and `atomic.Value`: one plain load.

use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The current version of a value that is read all the time and replaced
/// rarely (a configuration, a reloaded list).
///
/// Go's garbage collector frees a replaced version once its last reader is
/// done. Here a reader leaves no trace, so the cell keeps each version until
/// it is dropped itself, and an equal value published again is the version
/// already kept: the memory is bounded by the number of distinct values.
#[derive(Debug)]
pub struct Published<T> {
    /// Points into one of `versions`.
    current: AtomicPtr<T>,
    versions: Mutex<Vec<Arc<T>>>,
}

impl<T: PartialEq> Published<T> {
    /// A cell whose current version is `value`.
    pub fn new(value: T) -> Self {
        let value = Arc::new(value);
        Self {
            current: AtomicPtr::new(Arc::as_ptr(&value).cast_mut()),
            versions: Mutex::new(vec![value]),
        }
    }

    /// The current version.
    #[inline]
    pub fn load(&self) -> &T {
        // SAFETY: `current` only ever holds the address of a value owned by
        // an `Arc` in `versions`, from which nothing is removed or mutated
        // while the cell lives, so it outlives `&self`. `Acquire` pairs with
        // the `Release` in `replace`: the value's contents are visible.
        unsafe { &*self.current.load(Ordering::Acquire) }
    }

    /// The current version, kept by the caller beyond the cell's borrow.
    pub fn retain(&self) -> Arc<T> {
        self.retain_version(self.load())
    }

    /// The owner of `version`, which [`Self::load`] of this cell returned.
    ///
    /// # Panics
    ///
    /// When `version` is not one of this cell's.
    pub fn retain_version(&self, version: &T) -> Arc<T> {
        let versions = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
        let owner = versions.iter().find(|kept| std::ptr::eq(Arc::as_ptr(kept), version));
        Arc::clone(owner.expect("a version of this cell"))
    }

    /// Makes `value` the current version.
    pub fn store(&self, value: impl Into<Arc<T>>) {
        self.replace(|_| value.into());
    }

    /// Makes `next` of the current version the current one. Writers take
    /// turns, so none loses another's change; `next` must not publish into
    /// this cell itself.
    pub fn replace(&self, next: impl FnOnce(&T) -> Arc<T>) {
        let mut versions = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
        let value = next(self.load());
        let kept = versions.iter().position(|kept| Arc::ptr_eq(kept, &value) || **kept == *value);
        let index = kept.unwrap_or_else(|| {
            versions.push(value);
            versions.len() - 1
        });
        self.current.store(Arc::as_ptr(&versions[index]).cast_mut(), Ordering::Release);
    }
}

impl<T: PartialEq + Default> Default for Published<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

#[cfg(test)]
mod tests {
    use super::Published;
    use std::sync::Arc;

    /// A reader's version stays readable after others replace it, and a value
    /// published again takes no new memory.
    #[test]
    fn readers_keep_their_version_and_equal_values_share_one() {
        let cell = Published::new("a".to_owned());
        let first = cell.load();
        cell.store("b".to_owned());
        assert_eq!((first.as_str(), cell.load().as_str()), ("a", "b"));
        for _ in 0..3 {
            cell.store("a".to_owned());
            assert!(std::ptr::eq(cell.load(), first));
            cell.replace(|current| Arc::new(format!("{current}b")));
            assert_eq!(cell.load(), "ab");
        }
        assert_eq!(cell.versions.lock().unwrap().len(), 3);

        let kept = cell.retain();
        assert!(std::ptr::eq(Arc::as_ptr(&cell.retain_version(first)), first));
        drop(cell);
        assert_eq!(*kept, "ab");
    }

    /// Concurrent writers lose no change, and every read sees a whole value.
    #[test]
    fn concurrent_replacements_lose_nothing() {
        let cell = Published::new(vec![0_u32; 8]);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        cell.replace(|current| Arc::new(vec![current[0] + 1; 8]));
                    }
                });
                scope.spawn(|| {
                    for _ in 0..5_000 {
                        let seen = cell.load();
                        assert!(seen.iter().all(|value| *value == seen[0]));
                    }
                });
            }
        });
        assert_eq!(cell.load()[0], 200);
    }
}
