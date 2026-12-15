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

//! Values a statement is done with, freed once its response is written.
//!
//! Go never frees on a statement's path: its collector reclaims what a
//! statement dropped after the response is on the wire. A Rust drop runs
//! where the last owner lets go, which for a statement's snapshot or
//! executor tree is before the response is written. [`defer_drop`] hands
//! such a value to this thread's bin, and the connection empties the bin
//! ([`drain`]) after it flushes the response, before it reads the next
//! command. Only freeing moves: whatever a value's owner must do before the
//! response (close, release, record) it has done before handing it over.
//!
//! A thread whose goroutines never drain (a background worker) keeps at
//! most [`MAX_DEFERRED`] values; the oldest are freed as new ones arrive.

use std::any::Any;
use std::cell::RefCell;

/// The most values a thread holds before it frees the oldest itself.
pub const MAX_DEFERRED: usize = 64;

thread_local! {
    static BIN: RefCell<Vec<Box<dyn Any>>> = const { RefCell::new(Vec::new()) };
}

/// Frees `value` after the current response is written (on this thread's
/// next [`drain`]) instead of now.
pub fn defer_drop<T: 'static>(value: T) {
    let overflow = BIN
        .try_with(|bin| {
            let Ok(mut bin) = bin.try_borrow_mut() else {
                return Some(Box::new(value) as Box<dyn Any>);
            };
            let overflow = (bin.len() >= MAX_DEFERRED).then(|| bin.remove(0));
            bin.push(Box::new(value));
            overflow
        })
        .unwrap_or(None);
    drop(overflow);
}

/// Frees every value this thread deferred. The connection calls it once a
/// response is flushed.
pub fn drain() {
    let values = BIN
        .try_with(|bin| bin.try_borrow_mut().map(|mut bin| std::mem::take(&mut *bin)).unwrap_or_default())
        .unwrap_or_default();
    drop(values);
}

/// How many values this thread holds.
#[must_use]
pub fn pending() -> usize {
    BIN.try_with(|bin| bin.try_borrow().map_or(0, |bin| bin.len())).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct Counted(Arc<AtomicUsize>);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A deferred value is freed at the next drain, not when handed over;
    /// a thread that never drains holds at most `MAX_DEFERRED`, freeing the
    /// oldest first.
    #[test]
    fn a_deferred_value_is_freed_at_the_next_drain() {
        drain();
        let dropped = Arc::new(AtomicUsize::new(0));
        defer_drop(Counted(Arc::clone(&dropped)));
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        assert_eq!(pending(), 1);
        drain();
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert_eq!(pending(), 0);

        for _ in 0..MAX_DEFERRED + 3 {
            defer_drop(Counted(Arc::clone(&dropped)));
        }
        assert_eq!(pending(), MAX_DEFERRED);
        assert_eq!(dropped.load(Ordering::SeqCst), 1 + 3);
        drain();
        assert_eq!(dropped.load(Ordering::SeqCst), 1 + MAX_DEFERRED + 3);
    }

    /// A value whose drop defers another value does not deadlock the bin.
    #[test]
    fn a_drop_that_defers_during_drain_is_kept_for_the_next() {
        struct DefersOnDrop(Arc<AtomicUsize>);
        impl Drop for DefersOnDrop {
            fn drop(&mut self) {
                defer_drop(Counted(Arc::clone(&self.0)));
            }
        }
        drain();
        let dropped = Arc::new(AtomicUsize::new(0));
        defer_drop(DefersOnDrop(Arc::clone(&dropped)));
        drain();
        assert_eq!(pending(), 1);
        drain();
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }
}
