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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `bytes.Equal` and `bytes.Buffer`'s writes and growth.
//!
//! The executor charges a buffer by its capacity (`GROUP_CONCAT`'s
//! `p.buffer.Cap()`), so the capacity follows Go's `grow`: a first small
//! write allocates `smallBufferSize`. Growth doubles through `growSlice`,
//! which rounds the allocation up to a size class.

use crate::go_runtime::{go_64_next_slice_capacity_for_element, GoSliceElementLayout};

/// Go `bytes.Equal` on two byte slices.
#[inline]
pub fn equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    if left.as_ptr() == right.as_ptr() {
        return true;
    }
    // Overlapping end words cover the whole of a short key.
    match left.len() {
        0..=3 => return left == right,
        4..=7 => return ends_equal::<4>(left, right),
        8..=16 => return ends_equal::<8>(left, right),
        17..=32 => return ends_equal::<16>(left, right),
        33..=64 => return ends_equal::<32>(left, right),
        _ if left.last_chunk::<32>() != right.last_chunk::<32>() => return false,
        _ => {}
    }
    if left.len() < 256 {
        return left == right;
    }
    equal_blocks(left, right)
}

#[inline]
fn ends_equal<const N: usize>(left: &[u8], right: &[u8]) -> bool {
    left.first_chunk::<N>() == right.first_chunk::<N>()
        && left.last_chunk::<N>() == right.last_chunk::<N>()
}

#[inline(never)]
fn equal_blocks(a: &[u8], b: &[u8]) -> bool {
    // Compare whole blocks so the reduction can be vectorized.
    let (left, tail) = a.as_chunks::<256>();
    let (right, rest) = b.as_chunks::<256>();
    for (a, b) in left.iter().zip(right) {
        let mut diff = 0u128;
        for (x, y) in a.as_chunks::<16>().0.iter().zip(b.as_chunks::<16>().0) {
            diff |= u128::from_ne_bytes(*x) ^ u128::from_ne_bytes(*y);
        }
        if diff != 0 {
            return false;
        }
    }
    tail == rest
}

/// Go `smallBufferSize`.
const SMALL_BUFFER_SIZE: usize = 64;

/// The write-only subset of Go `bytes.Buffer`. `cap` is Go's
/// `cap(b.buf)`, and `allocated` tells a nil `b.buf` (a first small write
/// takes `smallBufferSize`) from an empty non-nil one (it doubles).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Buffer {
    buf: Vec<u8>,
    cap: usize,
    allocated: bool,
}

impl Buffer {
    /// Go `&bytes.Buffer{}`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `bytes.NewBuffer(buf)` of a `make([]byte, len(buf))` copy: the
    /// capacity is the length.
    #[must_use]
    pub fn new_buffer(buf: Vec<u8>) -> Self {
        let cap = buf.len();
        Self {
            buf,
            cap,
            allocated: true,
        }
    }

    /// Go `Bytes`: the unread portion.
    #[inline]
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.buf
    }

    /// Go `Len`.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Go `b.Len() == 0`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `Cap`.
    #[inline]
    #[must_use]
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Go `Reset`.
    #[inline]
    pub fn reset(&mut self) {
        self.buf.clear();
    }

    /// Go `Truncate`: keeps the first `n` unread bytes.
    ///
    /// # Panics
    ///
    /// Go's "truncation out of range" past the unread length.
    #[inline]
    pub fn truncate(&mut self, n: usize) {
        assert!(n <= self.len(), "bytes.Buffer: truncation out of range");
        self.buf.truncate(n);
    }

    /// Go `tryGrowByReslice`.
    #[inline]
    fn try_grow_by_reslice(&self, n: usize) -> bool {
        n <= self.cap - self.buf.len()
    }

    /// Go `grow` after checking that the existing capacity is insufficient.
    #[cold]
    fn grow(&mut self, n: usize) {
        let wanted = self
            .len()
            .checked_add(n)
            .expect("bytes.Buffer: too large")
            .max(2 * self.cap);
        self.set_cap(go_64_next_slice_capacity_for_element(
            wanted,
            0,
            1,
            GoSliceElementLayout::NoPointers,
        ));
    }

    fn set_cap(&mut self, cap: usize) {
        if cap > self.buf.capacity() {
            self.buf.reserve_exact(cap - self.buf.len());
        }
        self.cap = cap;
        self.allocated = true;
    }

    /// Go `Grow`.
    #[inline]
    pub fn grow_by(&mut self, n: usize) {
        if self.try_grow_by_reslice(n) {
            return;
        }
        if !self.allocated && n <= SMALL_BUFFER_SIZE {
            self.buf = Vec::with_capacity(SMALL_BUFFER_SIZE);
            self.cap = SMALL_BUFFER_SIZE;
            self.allocated = true;
        } else {
            self.grow(n);
        }
    }

    /// Go `Write` / `WriteString`.
    #[inline]
    pub fn write(&mut self, p: &[u8]) {
        self.grow_by(p.len());
        self.buf.extend_from_slice(p);
    }

    /// Go `WriteByte`.
    #[inline]
    pub fn write_byte(&mut self, c: u8) {
        self.write(&[c]);
    }
}

#[cfg(test)]
mod tests {
    use super::{equal, Buffer};

    #[test]
    fn equality_checks_each_byte_of_blocks_and_tails() {
        for len in [0, 1, 4, 8, 16, 31, 32, 63, 64, 255, 256, 257, 511, 513] {
            let bytes = vec![0xa5; len];
            let mut copy = bytes.clone();
            assert!(equal(&bytes, &copy));
            for i in 0..len {
                copy[i] ^= 1;
                assert!(!equal(&bytes, &copy));
                copy[i] ^= 1;
            }
            copy.push(0);
            assert!(!equal(&bytes, &copy));
        }
    }

    /// Go 1.26 `bytes.Buffer` capacities (captured with `go run`): a first
    /// small write takes 64 bytes, a growth doubles through `growSlice`'s
    /// size-class rounding.
    #[test]
    fn capacities_grow_like_gos() {
        let mut b = Buffer::new();
        assert_eq!(b.cap(), 0);
        b.write(b"0");
        assert_eq!(b.cap(), 64);
        b.write(&[b'x'; 63]);
        assert_eq!(b.cap(), 64);
        b.write(b"y");
        assert_eq!(b.cap(), 128);
        b.write(&[b'z'; 200]);
        assert_eq!(b.cap(), 288);
        let mut big = Buffer::new();
        big.write(&[b'a'; 65]);
        assert_eq!(big.cap(), 80);
        big.truncate(10);
        assert_eq!((big.len(), big.cap()), (10, 80));
        big.reset();
        big.write(&[b'b'; 80]);
        assert_eq!(big.cap(), 80);
        assert_eq!(big.bytes(), &[b'b'; 80][..]);
        // `bytes.NewBuffer(make([]byte, 0))` doubles from nothing.
        let mut empty = Buffer::new_buffer(Vec::new());
        empty.write(b"0");
        assert_eq!(empty.cap(), 8);
        let mut three = Buffer::new_buffer(b"abc".to_vec());
        three.write(b"d");
        assert_eq!(three.cap(), 8);
    }

    #[test]
    fn failed_growth_preserves_buffer() {
        let mut b = Buffer::new();
        b.write(b"before");
        let cap = b.cap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            b.grow_by(isize::MAX as usize);
        }));
        assert!(result.is_err());
        b.write_byte(b'!');
        assert_eq!(b.bytes(), b"before!");
        assert_eq!(b.cap(), cap);
    }

    /// `GROUP_CONCAT`'s pattern -- the values 0..200 joined by "," -- leaves
    /// Go's capacities 64 (25 writes), 128 (21), 256 (43), 512 (66), 1024.
    #[test]
    fn a_joined_list_grows_like_gos() {
        let mut g = Buffer::new();
        let mut caps = Vec::new();
        for i in 0..200 {
            if !g.is_empty() {
                g.write(b",");
            }
            g.write(i.to_string().as_bytes());
            caps.push(g.cap());
        }
        let mut expected = Vec::new();
        for (cap, count) in [(64, 25), (128, 21), (256, 43), (512, 66), (1024, 45)] {
            expected.extend(std::iter::repeat_n(cap, count));
        }
        assert_eq!(caps, expected);
    }
}
