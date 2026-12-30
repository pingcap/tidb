// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go's `sync.Mutex` is a zero-value word: a value a request creates sets
//! up no lock. std's `Mutex` on Apple platforms boxes a pthread mutex on its
//! first lock and destroys it on drop, an allocation and an init for every
//! per-request value that holds one. This one is a parking lot word; `lock`
//! keeps std's signature, and never fails (no poisoning, as Go).

use std::convert::Infallible;
use std::fmt;

pub(crate) struct Mutex<T: ?Sized>(parking_lot::Mutex<T>);

pub(crate) type MutexGuard<'a, T> = parking_lot::MutexGuard<'a, T>;

impl<T> Mutex<T> {
    pub(crate) const fn new(value: T) -> Self {
        Self(parking_lot::Mutex::new(value))
    }

    #[allow(dead_code)]
    pub(crate) fn into_inner(self) -> Result<T, Infallible> {
        Ok(self.0.into_inner())
    }
}

impl<T: ?Sized> Mutex<T> {
    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, T>, Infallible> {
        Ok(self.0.lock())
    }

    #[allow(dead_code)]
    pub(crate) fn get_mut(&mut self) -> Result<&mut T, Infallible> {
        Ok(self.0.get_mut())
    }
}

impl<T: Default> Default for Mutex<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for Mutex<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Whether `arc` is its allocation's only reference, so that its holder may
/// write through it.
fn is_unique<T: ?Sized>(arc: &mut std::sync::Arc<T>) -> bool {
    let unique = std::sync::Arc::strong_count(arc) == 1 && std::sync::Arc::weak_count(arc) == 0;
    if unique {
        // The last other holder's drop (a release decrement) happens before
        // this holder's writes, as `Arc::get_mut`'s acquire orders it.
        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        debug_assert!(std::sync::Arc::get_mut(arc).is_some(), "a shared Arc counted as unique");
    }
    unique
}

/// `Arc::get_mut` decided by two loads: a holder of `&mut Arc<T>` whose
/// allocation has one strong reference and no `Weak` is its only holder, and
/// no other can appear (a clone or a downgrade needs a reference this one
/// excludes). `Arc::get_mut` proves the same with a compare-and-swap on the
/// weak count; allocations that do have a `Weak` take it.
pub(crate) fn unique_mut<T: ?Sized>(arc: &mut std::sync::Arc<T>) -> Option<&mut T> {
    if is_unique(arc) {
        // SAFETY: `is_unique` makes `arc` the allocation's only reference,
        // strong or weak, and the `&mut` borrow keeps it so.
        return Some(unsafe { &mut *std::sync::Arc::as_ptr(arc).cast_mut() });
    }
    std::sync::Arc::get_mut(arc)
}

/// `Arc::make_mut` decided by [`unique_mut`]'s two loads: a sole holder
/// writes in place with no compare-and-swap on the shared counts; a shared
/// value is cloned by `Arc::make_mut`.
pub(crate) fn make_mut<T: Clone>(arc: &mut std::sync::Arc<T>) -> &mut T {
    if is_unique(arc) {
        // SAFETY: as in `unique_mut`.
        return unsafe { &mut *std::sync::Arc::as_ptr(arc).cast_mut() };
    }
    std::sync::Arc::make_mut(arc)
}

#[cfg(test)]
mod unique_tests {
    use std::sync::Arc;

    /// A sole holder writes in place; a shared value is copied first (the
    /// other holder keeps the old one) and one with a `Weak` too, as std.
    #[test]
    fn writes_in_place_alone_and_copies_when_shared() {
        let mut only = Arc::new(vec![1]);
        let before = Arc::as_ptr(&only);
        super::make_mut(&mut only).push(2);
        assert_eq!(Arc::as_ptr(&only), before);
        let other = Arc::clone(&only);
        assert!(super::unique_mut(&mut only).is_none());
        super::make_mut(&mut only).push(3);
        assert_eq!(*other, vec![1, 2]);
        assert_eq!(*only, vec![1, 2, 3]);
        let weak = Arc::downgrade(&only);
        assert!(super::unique_mut(&mut only).is_none());
        super::make_mut(&mut only).push(4);
        assert!(weak.upgrade().is_none());
        assert!(super::unique_mut(&mut only).is_some());
    }
}
