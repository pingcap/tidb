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
