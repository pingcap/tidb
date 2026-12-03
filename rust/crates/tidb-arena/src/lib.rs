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

//! Safe Rust implementation of Go `pkg/util/arena` (`arena.go`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::cell::Cell;
use std::rc::Rc;
use yoke::{either::EitherCart, Yoke};
use zerocopy::FromZeros;

/// A byte-slice descriptor over shared backing storage.
///
/// Cloning copies the descriptor while retaining the same backing allocation,
/// matching assignment of a Go byte slice.
#[derive(Clone)]
pub struct ArenaBytes {
    storage: Backing,
    start: usize,
    len: usize,
    capacity: usize,
}

impl ArenaBytes {
    fn fresh(length: usize, capacity: usize) -> Self {
        let storage = new_storage(capacity);
        let mut bytes = Self {
            storage,
            start: 0,
            len: 0,
            capacity,
        };
        bytes.set_len(length);
        bytes
    }

    fn shared(storage: Backing, start: usize, capacity: usize) -> Self {
        Self {
            storage,
            start,
            len: 0,
            capacity,
        }
    }

    fn backing(&self) -> &[Cell<u8>] {
        self.storage.get()
    }

    /// Reslices to `length` without clearing bytes newly brought into view.
    pub fn set_len(&mut self, length: usize) {
        assert!(
            length <= self.capacity,
            "allocation length {length} exceeds capacity {}",
            self.capacity
        );
        self.len = length;
    }

    /// Returns the logical slice length.
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Reports whether the logical slice is empty.
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the slice capacity.
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Reads a byte within the logical slice.
    pub fn get(&self, index: usize) -> Option<u8> {
        (index < self.len).then(|| self.backing()[self.start + index].get())
    }

    /// Replaces a byte within the logical slice.
    pub fn set(&self, index: usize, value: u8) {
        assert!(
            index < self.len,
            "index {index} exceeds length {}",
            self.len
        );
        self.backing()[self.start + index].set(value);
    }

    /// Copies the logical slice bytes into an owned vector.
    pub fn to_vec(&self) -> Vec<u8> {
        let source = &self.backing()[self.start..self.start + self.len];
        // For large snapshots, leave zero blocks to the allocator. Test short
        // groups so populated blocks can go straight to the copy.
        if source.len() < 8 * 1024 * 1024 {
            return source.iter().map(Cell::get).collect();
        }
        let mut result = vec![0; source.len()];
        for (from, to) in source.chunks(16 * 1024).zip(result.chunks_mut(16 * 1024)) {
            if from
                .chunks(256)
                .any(|group| group.iter().fold(0, |acc, b| acc | b.get()) != 0)
            {
                for (to, from) in to.iter_mut().zip(from) {
                    *to = from.get();
                }
            }
        }
        result
    }
}

// Keep a direct slice alongside its owner so a byte access does not need to
// follow an extra pointer through the box. Cloning keeps both views aliased.
type Owner = EitherCart<Rc<[Cell<u8>]>, Rc<Box<[Cell<u8>]>>>;
type Backing = Yoke<&'static [Cell<u8>], Option<Owner>>;

#[inline]
fn new_storage(capacity: usize) -> Backing {
    if capacity == 0 {
        Yoke::new_owned(&[])
    } else if capacity < 1024 * 1024 {
        // A single allocation holds both the reference count and the bytes.
        let bytes: Rc<[Cell<u8>]> = (0..capacity).map(|_| Cell::new(0)).collect();
        Yoke::<&'static [Cell<u8>], _>::attach_to_cart(bytes, |s| s)
            .wrap_cart_in_either_a()
            .wrap_cart_in_option()
    } else {
        // Ask for zeroed memory directly so untouched pages can stay lazy.
        let bytes =
            <[Cell<u8>]>::new_box_zeroed_with_elems(capacity).expect("arena allocation failed");
        Yoke::<&'static [Cell<u8>], _>::attach_to_cart(Rc::new(bytes), |s| s)
            .wrap_cart_in_either_b()
            .wrap_cart_in_option()
    }
}

/// Pre-allocates memory to reduce memory allocation cost. It is not
/// thread-safe.
pub trait Allocator {
    /// Allocates a buffer with length 0 and capacity `capacity`.
    fn alloc(&mut self, capacity: usize) -> ArenaBytes;

    /// Allocates a buffer with `length` and `capacity`.
    fn alloc_with_len(&mut self, length: usize, capacity: usize) -> ArenaBytes;

    /// Resets the arena offset. All previously allocated memory must no longer
    /// be in use.
    fn reset(&mut self);
}

/// A simple implementation of [`Allocator`].
pub struct SimpleAllocator {
    arena: Backing,
    off: usize,
}

impl SimpleAllocator {
    /// Creates a `SimpleAllocator` with a specified capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            // The strict fit check can only issue empty slices at capacities 0 and 1.
            arena: new_storage(if capacity == 1 { 0 } else { capacity }),
            off: 0,
        }
    }
}

impl Allocator for SimpleAllocator {
    #[inline]
    fn alloc(&mut self, capacity: usize) -> ArenaBytes {
        let end = self
            .off
            .checked_add(capacity)
            .expect("arena allocation offset overflow");
        if end < self.arena.get().len() {
            let bytes = ArenaBytes::shared(self.arena.clone(), self.off, capacity);
            self.off = end;
            return bytes;
        }
        ArenaBytes::fresh(0, capacity)
    }

    fn alloc_with_len(&mut self, length: usize, capacity: usize) -> ArenaBytes {
        let mut bytes = self.alloc(capacity);
        bytes.set_len(length);
        bytes
    }

    #[inline]
    fn reset(&mut self) {
        self.off = 0;
    }
}

/// Implements [`Allocator`] without pre-allocating memory. Go exposes the
/// singleton `StdAllocator`; this zero-sized type is its Rust equivalent.
pub struct StdAllocator;

impl Allocator for StdAllocator {
    #[inline]
    fn alloc(&mut self, capacity: usize) -> ArenaBytes {
        ArenaBytes::fresh(0, capacity)
    }

    fn alloc_with_len(&mut self, length: usize, capacity: usize) -> ArenaBytes {
        ArenaBytes::fresh(length, capacity)
    }

    fn reset(&mut self) {}
}

#[cfg(test)]
mod tests {
    #![allow(non_snake_case)]

    use super::{Allocator, SimpleAllocator, StdAllocator};

    const ARENA_CAP: usize = 1000;
    const ALLOC_CAP_SMALL: usize = 10;
    const ALLOC_CAP_MEDIUM: usize = 20;
    const ALLOC_CAP_OUT: usize = 1024;

    #[test]
    fn TestSimpleArenaAllocator() {
        let mut arena = SimpleAllocator::new(ARENA_CAP);
        let slice = arena.alloc(ALLOC_CAP_SMALL);
        assert_eq!(arena.off, ALLOC_CAP_SMALL);
        assert_eq!(slice.len(), 0);
        assert_eq!(slice.capacity(), ALLOC_CAP_SMALL);

        let slice = arena.alloc(ALLOC_CAP_MEDIUM);
        assert_eq!(arena.off, ALLOC_CAP_SMALL + ALLOC_CAP_MEDIUM);
        assert_eq!(slice.len(), 0);
        assert_eq!(slice.capacity(), ALLOC_CAP_MEDIUM);

        // Does not fit the arena: `off` is unchanged and the allocation falls
        // back to a fresh buffer of the requested capacity.
        let slice = arena.alloc(ALLOC_CAP_OUT);
        assert_eq!(arena.off, ALLOC_CAP_SMALL + ALLOC_CAP_MEDIUM);
        assert_eq!(slice.len(), 0);
        assert_eq!(slice.capacity(), ALLOC_CAP_OUT);

        let slice = arena.alloc_with_len(2, ALLOC_CAP_SMALL);
        assert_eq!(
            arena.off,
            ALLOC_CAP_SMALL + ALLOC_CAP_MEDIUM + ALLOC_CAP_SMALL
        );
        assert_eq!(slice.len(), 2);
        assert_eq!(slice.capacity(), ALLOC_CAP_SMALL);

        arena.reset();
        assert_eq!(arena.off, 0);
        assert_eq!(arena.arena.get().len(), ARENA_CAP);
    }

    #[test]
    fn TestStdAllocator() {
        let mut allocator = StdAllocator;
        let empty = allocator.alloc(0);
        assert_eq!(empty.capacity(), 0);
        assert!(empty.clone().to_vec().is_empty());

        let slice = allocator.alloc(ALLOC_CAP_MEDIUM);
        assert_eq!(slice.len(), 0);
        assert_eq!(slice.capacity(), ALLOC_CAP_MEDIUM);

        let slice = allocator.alloc_with_len(ALLOC_CAP_SMALL, ALLOC_CAP_MEDIUM);
        assert_eq!(slice.len(), ALLOC_CAP_SMALL);
        assert_eq!(slice.capacity(), ALLOC_CAP_MEDIUM);
    }

    #[test]
    fn copies_only_the_logical_slice_and_keeps_the_snapshot_independent() {
        let mut arena = SimpleAllocator::new(32);
        let prefix = arena.alloc_with_len(2, 2);
        prefix.set(0, b'p');
        let mut bytes = arena.alloc_with_len(3, 5);
        bytes.set(0, b'a');
        bytes.set(2, b'c');
        let alias = bytes.clone();
        alias.set(1, b'b');

        let snapshot = bytes.to_vec();
        bytes.set_len(1);
        alias.set(0, b'z');

        assert_eq!(snapshot, b"abc");
        assert_eq!(bytes.to_vec(), b"z");
        assert_eq!(alias.to_vec(), b"zbc");
        assert_eq!(prefix.to_vec(), b"p\0");
    }
    #[test]
    fn large_snapshot_keeps_offsets_aliases_and_zero_blocks() {
        const BLOCK: usize = 16 * 1024;
        let len = 8 * 1024 * 1024 + BLOCK + 3;
        let mut arena = SimpleAllocator::new(len + 4);
        let prefix = arena.alloc_with_len(3, 3);
        prefix.set(2, 99);
        let mut bytes = arena.alloc_with_len(len, len);
        let alias = bytes.clone();
        let mut expected = vec![0; len];
        for (index, value) in [
            (BLOCK - 1, 1),
            (BLOCK, 2),
            (3 * BLOCK + 255, 3),
            (len - 1, 4),
        ] {
            alias.set(index, value);
            expected[index] = value;
        }
        let snapshot = bytes.to_vec();
        assert_eq!(snapshot, expected);
        bytes.set_len(BLOCK);
        alias.set(BLOCK - 1, 5);
        assert_eq!(bytes.get(BLOCK - 1), Some(5));
        assert_eq!(snapshot[BLOCK - 1], 1);
        assert_eq!(prefix.get(2), Some(99));
        drop(arena);
        assert_eq!(alias.get(len - 1), Some(4));
    }
}
