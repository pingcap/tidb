//! A list a statement's goroutines append to and its session drains, nearly
//! always empty: its length is kept beside it, so finding it empty takes no
//! lock.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::PoisonError;

use tidb_goruntime::sync::Mutex;

/// A `Mutex<Vec<T>>` whose length is read without the lock.
#[derive(Debug)]
pub struct SharedList<T> {
    /// `items.len()`, written under the lock.
    len: AtomicUsize,
    items: Mutex<Vec<T>>,
}

impl<T> Default for SharedList<T> {
    fn default() -> Self {
        Self { len: AtomicUsize::new(0), items: Mutex::default() }
    }
}

impl<T> SharedList<T> {
    /// How many items the list has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// Whether the list has no items.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Runs `change` on the items under the lock.
    pub fn with<R>(&self, change: impl FnOnce(&mut Vec<T>) -> R) -> R {
        let mut items = self.items.lock().unwrap_or_else(PoisonError::into_inner);
        let result = change(&mut items);
        self.len.store(items.len(), Ordering::Release);
        result
    }

    /// Appends one item.
    pub fn push(&self, item: T) {
        self.with(|items| items.push(item));
    }

    /// Appends `extra`'s items.
    pub fn extend(&self, extra: Vec<T>) {
        if !extra.is_empty() {
            self.with(|items| items.extend(extra));
        }
    }

    /// Keeps the first `len` items.
    pub fn truncate(&self, len: usize) {
        if self.len() > len {
            self.with(|items| items.truncate(len));
        }
    }

    /// Removes and returns the items after the first `start`.
    #[must_use]
    pub fn split_off(&self, start: usize) -> Vec<T> {
        if self.len() <= start {
            return Vec::new();
        }
        self.with(|items| items.split_off(start.min(items.len())))
    }

    /// Removes and returns every item.
    #[must_use]
    pub fn take(&self) -> Vec<T> {
        if self.is_empty() {
            return Vec::new();
        }
        self.with(std::mem::take)
    }

    /// Empties a list this caller alone holds, keeping its allocation.
    pub fn clear(&mut self) {
        if *self.len.get_mut() != 0 {
            self.items.get_mut().unwrap_or_else(PoisonError::into_inner).clear();
            *self.len.get_mut() = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The length read without the lock follows every change.
    #[test]
    fn the_length_follows_the_items() {
        let mut list = SharedList::default();
        assert!(list.is_empty() && list.take().is_empty() && list.split_off(0).is_empty());
        list.extend((0..6).collect());
        list.push(6);
        assert_eq!(list.len(), 7);
        list.truncate(9);
        list.truncate(5);
        assert_eq!((list.len(), list.split_off(9)), (5, Vec::new()));
        assert_eq!((list.split_off(3), list.len()), (vec![3, 4], 3));
        assert_eq!((list.take(), list.len()), (vec![0, 1, 2], 0));
        list.push(1);
        list.clear();
        assert_eq!((list.len(), list.with(|items| items.len())), (0, 0));
    }
}
