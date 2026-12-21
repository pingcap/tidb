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

//! [`GoPlain`]: Go's plain struct field on an object more than one goroutine
//! can reach (a statement's `StmtCtx`, which its executor workers read).
//!
//! Go reads and writes such a field with plain loads and stores: the
//! statement's goroutine writes it, and the goroutines it starts read it
//! after the write (`go`, a channel or a `WaitGroup` orders them). A Rust
//! port behind `Mutex` or an atomic read-modify-write pays an atomic
//! operation Go never pays, on every access. `GoPlain` keeps Go's plain
//! access: a load or a store, no lock.
//!
//! # Contract
//!
//! A write ([`GoPlain::set`], [`GoPlain::with_mut`], ...) never overlaps
//! another access to the same field from another goroutine, and a
//! goroutine that reads after another wrote is ordered after that write by
//! the runtime (spawn, channel, join): exactly the rule Go's race detector
//! enforces for the field. Debug builds check it: every access marks the
//! field, and an access that meets an overlapping write panics ("Go data
//! race"), so the gate's tests find a broken contract; release builds keep
//! the plain access.

use std::cell::UnsafeCell;

/// Go's plain field reachable from several goroutines; see the module doc
/// for the contract a caller keeps.
#[derive(Default)]
pub struct GoPlain<T> {
    value: UnsafeCell<T>,
    #[cfg(debug_assertions)]
    state: std::sync::atomic::AtomicUsize,
}

// SAFETY: the module contract (Go's): no write overlaps another access, and
// cross-goroutine reads are ordered after the write by the runtime. Debug
// builds check overlaps; a value moved or shared across threads must be
// `Send` (and `Sync` to be read from several).
unsafe impl<T: Send> Send for GoPlain<T> {}
// SAFETY: as above.
unsafe impl<T: Send + Sync> Sync for GoPlain<T> {}

// As the goroutine runtime's locks: a panic during an access leaves nothing
// visible that Go code would not also see (Go has no poisoning).
impl<T> std::panic::UnwindSafe for GoPlain<T> {}
impl<T> std::panic::RefUnwindSafe for GoPlain<T> {}

#[cfg(debug_assertions)]
const WRITING: usize = usize::MAX;

impl<T> GoPlain<T> {
    /// A field holding `value`.
    pub const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            #[cfg(debug_assertions)]
            state: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[cfg(debug_assertions)]
    fn begin_read(&self) {
        use std::sync::atomic::Ordering;
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            assert!(state != WRITING, "Go data race: a read overlaps a write of a GoPlain field");
            match self.state.compare_exchange_weak(state, state + 1, Ordering::Acquire, Ordering::Acquire) {
                Ok(_) => return,
                Err(current) => state = current,
            }
        }
    }

    #[cfg(debug_assertions)]
    fn end_read(&self) {
        self.state.fetch_sub(1, std::sync::atomic::Ordering::Release);
    }

    #[cfg(debug_assertions)]
    fn begin_write(&self) {
        use std::sync::atomic::Ordering;
        if let Err(state) = self.state.compare_exchange(0, WRITING, Ordering::Acquire, Ordering::Acquire) {
            panic!(
                "Go data race: a write of a GoPlain field overlaps {}",
                if state == WRITING { "a write" } else { "a read" }
            );
        }
    }

    #[cfg(debug_assertions)]
    fn end_write(&self) {
        self.state.store(0, std::sync::atomic::Ordering::Release);
    }

    /// Reads the field through `read` (Go: reading the field in place).
    #[inline]
    pub fn with<R>(&self, read: impl FnOnce(&T) -> R) -> R {
        #[cfg(debug_assertions)]
        struct End<'a, T>(&'a GoPlain<T>);
        #[cfg(debug_assertions)]
        impl<T> Drop for End<'_, T> {
            fn drop(&mut self) {
                self.0.end_read();
            }
        }
        #[cfg(debug_assertions)]
        self.begin_read();
        #[cfg(debug_assertions)]
        let _end = End(self);
        // SAFETY: the contract: no write overlaps this read.
        read(unsafe { &*self.value.get() })
    }

    /// Writes the field through `write` (Go: assigning the field or a part
    /// of it in place).
    #[inline]
    pub fn with_mut<R>(&self, write: impl FnOnce(&mut T) -> R) -> R {
        #[cfg(debug_assertions)]
        struct End<'a, T>(&'a GoPlain<T>);
        #[cfg(debug_assertions)]
        impl<T> Drop for End<'_, T> {
            fn drop(&mut self) {
                self.0.end_write();
            }
        }
        #[cfg(debug_assertions)]
        self.begin_write();
        #[cfg(debug_assertions)]
        let _end = End(self);
        // SAFETY: the contract: this write overlaps no other access.
        write(unsafe { &mut *self.value.get() })
    }

    /// Go `x.f = value`.
    #[inline]
    pub fn set(&self, value: T) {
        let old = self.replace(value);
        drop(old);
    }

    /// Stores `value` and returns the old value.
    #[inline]
    pub fn replace(&self, value: T) -> T {
        self.with_mut(|field| std::mem::replace(field, value))
    }

    /// Takes the value, leaving the zero value.
    #[inline]
    pub fn take(&self) -> T
    where
        T: Default,
    {
        self.replace(T::default())
    }

    /// The field through a unique reference (no other holder exists), in
    /// `std::sync::Mutex::get_mut`'s shape (never poisoned).
    ///
    /// # Errors
    ///
    /// Never.
    #[inline]
    pub fn get_mut(&mut self) -> std::sync::LockResult<&mut T> {
        Ok(self.value.get_mut())
    }

    /// The value, consuming the field.
    #[inline]
    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }
}

impl<T> GoPlain<T> {
    /// A read of the field for as long as the guard lives (Go: a pointer to
    /// the field, read in place).
    #[inline]
    pub fn read(&self) -> GoRef<'_, T> {
        #[cfg(debug_assertions)]
        self.begin_read();
        GoRef { field: self }
    }

    /// [`Self::read`], or `None` while a write is in progress (only a debug
    /// build can see one; a release build trusts the contract).
    #[inline]
    pub fn try_read(&self) -> Option<GoRef<'_, T>> {
        #[cfg(debug_assertions)]
        {
            use std::sync::atomic::Ordering;
            let mut state = self.state.load(Ordering::Acquire);
            loop {
                if state == WRITING {
                    return None;
                }
                match self.state.compare_exchange_weak(state, state + 1, Ordering::Acquire, Ordering::Acquire) {
                    Ok(_) => break,
                    Err(current) => state = current,
                }
            }
        }
        Some(GoRef { field: self })
    }

    /// A write of the field for as long as the guard lives (Go: assigning
    /// through a pointer to it).
    #[inline]
    pub fn write(&self) -> GoMut<'_, T> {
        #[cfg(debug_assertions)]
        self.begin_write();
        GoMut { field: self }
    }
}

impl<T> GoPlain<T> {
    /// [`Self::write`] in `std::sync::Mutex::lock`'s shape, so a field that
    /// Go keeps plain changes its type and nothing else: never poisoned
    /// (Go has no poisoning) and never waits.
    ///
    /// # Errors
    ///
    /// Never.
    #[inline]
    pub fn lock(&self) -> std::sync::LockResult<GoMut<'_, T>> {
        Ok(self.write())
    }

    /// `std::sync::Mutex::try_lock`'s shape: the write, or `WouldBlock`
    /// while a debug build sees another access.
    ///
    /// # Errors
    ///
    /// `WouldBlock` only in a debug build that sees an overlapping access.
    #[inline]
    pub fn try_lock(&self) -> std::sync::TryLockResult<GoMut<'_, T>> {
        #[cfg(debug_assertions)]
        {
            use std::sync::atomic::Ordering;
            if self.state.compare_exchange(0, WRITING, Ordering::Acquire, Ordering::Acquire).is_err() {
                return Err(std::sync::TryLockError::WouldBlock);
            }
        }
        Ok(GoMut { field: self })
    }

    /// `std::sync::Mutex::is_poisoned`: never.
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        false
    }
}

/// [`GoPlain::read`]'s guard.
pub struct GoRef<'a, T> {
    field: &'a GoPlain<T>,
}

impl<T> std::ops::Deref for GoRef<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the contract: no write overlaps this read, which the
        // guard marks in a debug build.
        unsafe { &*self.field.value.get() }
    }
}

#[cfg(debug_assertions)]
impl<T> Drop for GoRef<'_, T> {
    fn drop(&mut self) {
        self.field.end_read();
    }
}

/// [`GoPlain::write`]'s guard.
pub struct GoMut<'a, T> {
    field: &'a GoPlain<T>,
}

impl<T> std::ops::Deref for GoMut<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: this guard is the field's only access (the contract; a
        // debug build marks it).
        unsafe { &*self.field.value.get() }
    }
}

impl<T> std::ops::DerefMut for GoMut<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: as for `deref`.
        unsafe { &mut *self.field.value.get() }
    }
}

#[cfg(debug_assertions)]
impl<T> Drop for GoMut<'_, T> {
    fn drop(&mut self) {
        self.field.end_write();
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for GoRef<'_, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(formatter)
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for GoMut<'_, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(formatter)
    }
}

impl<T: Copy> GoPlain<T> {
    /// Go `x.f`.
    #[inline]
    pub fn get(&self) -> T {
        self.with(|field| *field)
    }
}

/// The atomic types' shape for a field Go keeps plain (an `int64` or a
/// `bool` the statement's goroutine owns): the type changes, its readers and
/// writers do not, and the ordering argument has nothing to order.
impl<T: Copy> GoPlain<T> {
    /// `Atomic*::load`: a plain load.
    #[inline]
    pub fn load(&self, _: std::sync::atomic::Ordering) -> T {
        self.get()
    }

    /// `Atomic*::store`: a plain store.
    #[inline]
    pub fn store(&self, value: T, _: std::sync::atomic::Ordering) {
        self.set(value);
    }

    /// `Atomic*::swap`: a plain exchange.
    #[inline]
    pub fn swap(&self, value: T, _: std::sync::atomic::Ordering) -> T {
        self.replace(value)
    }
}

macro_rules! go_plain_integer {
    ($($int:ty),*) => {$(
        impl GoPlain<$int> {
            /// `Atomic*::fetch_add` (wrapping, as the atomics are).
            #[inline]
            pub fn fetch_add(&self, delta: $int, _: std::sync::atomic::Ordering) -> $int {
                self.with_mut(|value| {
                    let old = *value;
                    *value = old.wrapping_add(delta);
                    old
                })
            }

            /// `Atomic*::fetch_sub` (wrapping, as the atomics are).
            #[inline]
            pub fn fetch_sub(&self, delta: $int, _: std::sync::atomic::Ordering) -> $int {
                self.with_mut(|value| {
                    let old = *value;
                    *value = old.wrapping_sub(delta);
                    old
                })
            }

            /// `Atomic*::fetch_max`.
            #[inline]
            pub fn fetch_max(&self, other: $int, _: std::sync::atomic::Ordering) -> $int {
                self.with_mut(|value| {
                    let old = *value;
                    *value = old.max(other);
                    old
                })
            }
        }
    )*};
}

go_plain_integer!(u8, u16, u32, u64, usize, i8, i16, i32, i64, isize);

impl<T: Clone> GoPlain<T> {
    /// A copy of the value (Go reading a value-typed field).
    #[inline]
    pub fn cloned(&self) -> T {
        self.with(T::clone)
    }
}

impl<T: Clone> Clone for GoPlain<T> {
    fn clone(&self) -> Self {
        Self::new(self.cloned())
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for GoPlain<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.with(|value| value.fmt(formatter))
    }
}

#[cfg(test)]
mod tests {
    use super::GoPlain;

    #[test]
    fn plain_reads_and_writes() {
        let field = GoPlain::new(1u64);
        field.set(2);
        assert_eq!(field.get(), 2);
        assert_eq!(field.replace(3), 2);
        field.with_mut(|value| *value += 1);
        assert_eq!(field.get(), 4);
        let list = GoPlain::new(vec![1]);
        list.with_mut(|values| values.push(2));
        assert_eq!(list.with(Vec::len), 2);
        assert_eq!(list.take(), vec![1, 2]);
        assert!(list.with(Vec::is_empty));
    }

    #[test]
    fn readers_overlap() {
        let field = GoPlain::new(5);
        field.with(|outer| field.with(|inner| assert_eq!(outer, inner)));
    }

    /// A write that meets another access is the Go data race the debug
    /// build reports.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "Go data race")]
    fn a_write_inside_a_read_is_reported() {
        let field = GoPlain::new(5);
        field.with(|_| field.set(6));
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "Go data race")]
    fn a_read_inside_a_write_is_reported() {
        let field = GoPlain::new(5);
        field.with_mut(|_| field.get());
    }

    #[test]
    fn readers_on_goroutines_started_after_the_write() {
        let field = std::sync::Arc::new(GoPlain::new(0));
        field.set(7);
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let field = std::sync::Arc::clone(&field);
                std::thread::spawn(move || field.get())
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.join().unwrap(), 7);
        }
    }
}
