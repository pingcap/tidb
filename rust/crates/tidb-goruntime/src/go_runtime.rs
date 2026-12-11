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

//! Dependency-leaf representations of Go runtime slice state.
//!
//! A Go slice copies its `(data,len,cap)` header while retaining mutable
//! backing-array identity. Metadata types in both `tidb-datatype` and
//! higher-level crates need that representation, so it lives here rather than
//! in a model-specific crate. Persisted receiver codecs remain with the owning
//! metadata type and use the explicitly documented decoder plumbing below.

use std::sync::{Arc, RwLock};

// Go 1.25's 64-bit allocator size classes. TiDB's supported server targets
// are 64-bit; `growslice` rounding is defined by these byte classes and, for
// scanned allocations only, the runtime's 8-byte malloc-header threshold.
const GO_64_SIZE_CLASSES: &[usize] = &[
    8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256, 288, 320, 352,
    384, 416, 448, 480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536, 1792, 2048,
    2304, 2688, 3072, 3200, 3456, 4096, 4864, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728,
    10240, 10880, 12288, 13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576, 27264, 28672,
    32768,
];

const SMALL_SIZE_MAX: usize = 1_024;
const MAX_SMALL_SIZE: usize = 32_768;
const SMALL_SIZE_DIV: usize = 8;
const LARGE_SIZE_DIV: usize = 128;

const SIZE_CLASSES_BY_8: [u16; SMALL_SIZE_MAX / SMALL_SIZE_DIV + 1] =
    size_class_table(0, SMALL_SIZE_DIV);
const SIZE_CLASSES_BY_128: [u16; (MAX_SMALL_SIZE - SMALL_SIZE_MAX) / LARGE_SIZE_DIV + 1] =
    size_class_table(SMALL_SIZE_MAX, LARGE_SIZE_DIV);

/// Within each table's range the classes are aligned to its step, so a rounded
/// request selects the first class that fits.
const fn size_class_table<const N: usize>(start: usize, step: usize) -> [u16; N] {
    let mut result = [0; N];
    let mut bucket = 0;
    let mut class = 0;
    while bucket < N {
        let bytes = start + bucket * step;
        while GO_64_SIZE_CLASSES[class] < bytes {
            class += 1;
        }
        result[bucket] = GO_64_SIZE_CLASSES[class] as u16;
        bucket += 1;
    }
    result
}

/// Whether a Go slice's element type contains pointers and therefore uses a
/// scanned allocation. Above the malloc-header threshold, scanned and noscan
/// slices with the same element width can have different observable caps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GoSliceElementLayout {
    /// The element type contains no pointers.
    NoPointers,
    /// The element type contains at least one pointer.
    PointerBearing,
}

#[inline]
fn go_64_round_allocation(bytes: usize, layout: GoSliceElementLayout) -> usize {
    const MALLOC_HEADER: usize = 8;
    const MIN_HEADER_SIZE: usize = 8 * 64;
    const PAGE_SIZE: usize = 8_192;

    if bytes <= MAX_SMALL_SIZE - MALLOC_HEADER {
        let header =
            usize::from(layout == GoSliceElementLayout::PointerBearing && bytes > MIN_HEADER_SIZE)
                * MALLOC_HEADER;
        let requested = bytes + header;
        let class = if requested <= SMALL_SIZE_MAX {
            SIZE_CLASSES_BY_8[requested.div_ceil(SMALL_SIZE_DIV)]
        } else {
            SIZE_CLASSES_BY_128[(requested - SMALL_SIZE_MAX).div_ceil(LARGE_SIZE_DIV)]
        };
        return usize::from(class) - header;
    }
    bytes
        .checked_add(PAGE_SIZE - 1)
        .expect("Go slice allocation overflow")
        & !(PAGE_SIZE - 1)
}

#[cfg(test)]
mod tests {
    use super::{go_64_round_allocation, GoSliceElementLayout, GO_64_SIZE_CLASSES, MAX_SMALL_SIZE};

    #[test]
    fn equality_uses_visible_ranges_and_observes_shared_writes() {
        use super::GoSharedSlice;

        assert!(GoSharedSlice::<u8>::default().equal_elements(&GoSharedSlice::from_vec(vec![])));
        let whole = GoSharedSlice::from_vec(vec![1, 2, 1, 2]);
        let mut first = whole.clone();
        first.len = 2;
        let mut last = first.clone();
        last.start = 2;
        last.capacity = 2;
        assert!(first.equal_elements(&last));
        assert!(!first.equal_elements(&whole));
        let independent = GoSharedSlice::from_vec(vec![1, 2]);
        assert!(last.equal_elements(&independent));
        whole.set(3, 7);
        assert!(!first.equal_elements(&last));
        assert!(!last.equal_elements(&independent));
    }

    #[test]
    fn growing_a_uniquely_owned_slice_moves_existing_values() {
        let item = Box::new(42);
        let address = std::ptr::from_ref(item.as_ref());
        let mut slice = super::GoSharedSlice::from_vec(vec![Some(item)]);
        slice.push_go(None, 8, GoSliceElementLayout::PointerBearing);
        slice.with_visible(|values| {
            assert_eq!(std::ptr::from_ref(values[0].as_deref().unwrap()), address);
            assert!(values[1].is_none());
        });
    }

    #[test]
    fn delete_moves_retained_pointers_and_clears_the_shared_tail() {
        let mut values =
            super::GoSharedSlice::from_vec((0..4).map(|i| Some(Box::new(i))).collect());
        let old = values.clone();
        let last = old.with_visible(|s| std::ptr::from_ref(s[3].as_deref().unwrap()));
        values.delete_go(1, 3);
        assert_eq!(values.len(), 2);
        old.with_visible(|s| {
            assert_eq!(std::ptr::from_ref(s[1].as_deref().unwrap()), last);
            assert!(s[2..].iter().all(Option::is_none));
        });

        old.set(2, Some(Box::new(99)));
        values.delete_go(0, 1);
        old.with_visible(|s| {
            assert_eq!(std::ptr::from_ref(s[0].as_deref().unwrap()), last);
            assert!(s[1].is_none());
            assert_eq!(s[2].as_deref(), Some(&99));
        });
    }

    #[test]
    fn size_class_lookup_matches_search() {
        for bytes in 0..=2 * MAX_SMALL_SIZE {
            for layout in [
                GoSliceElementLayout::NoPointers,
                GoSliceElementLayout::PointerBearing,
            ] {
                let expected = if bytes <= MAX_SMALL_SIZE - 8 {
                    let header = if layout == GoSliceElementLayout::PointerBearing && bytes > 512 {
                        8
                    } else {
                        0
                    };
                    GO_64_SIZE_CLASSES
                        .iter()
                        .copied()
                        .find(|&class| class >= bytes + header)
                        .unwrap()
                        - header
                } else {
                    bytes.div_ceil(8192) * 8192
                };
                assert_eq!(go_64_round_allocation(bytes, layout), expected);
            }
        }
    }
}

/// Computes Go 1.25's next 64-bit slice capacity for a concrete element
/// width/layout. This is public so higher-level source-shaped codecs can use
/// the same allocator rule rather than duplicating it.
#[doc(hidden)]
#[inline]
pub fn go_64_next_slice_capacity_for_element(
    new_len: usize,
    old_capacity: usize,
    element_size: usize,
    layout: GoSliceElementLayout,
) -> usize {
    let double_capacity = old_capacity
        .checked_mul(2)
        .expect("Go slice capacity overflow");
    let mut candidate = if new_len > double_capacity {
        new_len
    } else if old_capacity < 256 {
        double_capacity
    } else {
        let mut grown = old_capacity;
        loop {
            grown = grown
                .checked_add((grown + 3 * 256) >> 2)
                .expect("Go slice capacity overflow");
            if grown >= new_len {
                break grown;
            }
        }
    };
    if candidate < new_len {
        candidate = new_len;
    }
    let bytes = candidate
        .checked_mul(element_size)
        .expect("Go slice allocation overflow");
    go_64_round_allocation(bytes, layout) / element_size
}

/// Computes the capacity reached while Go's array decoder exposes elements
/// one at a time.
#[doc(hidden)]
pub fn go_64_slice_decode_capacity(
    mut capacity: usize,
    decoded_len: usize,
    element_size: usize,
    layout: GoSliceElementLayout,
) -> usize {
    while capacity < decoded_len {
        capacity =
            go_64_next_slice_capacity_for_element(capacity + 1, capacity, element_size, layout);
    }
    capacity
}

/// A Go slice header with a shared mutable backing array.
///
/// Cloning copies only `(data,len,cap)`, so element replacement is visible
/// through sibling headers while changing one header's length is not.
pub struct GoSharedSlice<T> {
    backing: Option<Arc<RwLock<Vec<T>>>>,
    start: usize,
    len: usize,
    capacity: usize,
}

impl<T> GoSharedSlice<T> {
    /// Constructs an allocated slice, retaining only initialized capacity.
    #[must_use]
    pub fn from_vec(values: Vec<T>) -> Self {
        let len = values.len();
        Self {
            backing: Some(Arc::new(RwLock::new(values))),
            start: 0,
            len,
            // Rust Vec spare slots are uninitialized. A Go slice's capacity
            // is fully initialized and resliceable, so the ordinary
            // conversion exposes only the initialized range.
            capacity: len,
        }
    }

    /// Constructs a source slice with a larger, fully initialized capacity.
    #[must_use]
    pub fn from_vec_with_capacity(mut values: Vec<T>, capacity: usize) -> Self
    where
        T: Default,
    {
        assert!(capacity >= values.len(), "Go slice cap is smaller than len");
        let len = values.len();
        values.resize_with(capacity, T::default);
        Self {
            backing: Some(Arc::new(RwLock::new(values))),
            start: 0,
            len,
            capacity,
        }
    }

    /// Returns whether the Go slice is non-nil.
    #[must_use]
    pub fn is_allocated(&self) -> bool {
        self.backing.is_some()
    }

    /// Returns the source slice length (nil and allocated-empty are both 0).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns whether the source length is zero.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the source slice capacity.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Reports whether two headers point into the same backing array.
    #[must_use]
    pub fn backing_ptr_eq(&self, other: &Self) -> bool {
        match (&self.backing, &other.backing) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    /// Compares the visible elements as Go's slices.Equal does, including
    /// equal nil and allocated-empty slices. Element equality runs under read
    /// guards and must not re-enter either backing.
    pub fn equal_elements(&self, other: &Self) -> bool
    where
        T: Clone + Eq,
    {
        if self.len != other.len {
            return false;
        }
        if self.len == 0 {
            return true;
        }
        if self.backing_ptr_eq(other) {
            if self.start == other.start {
                return true;
            }
            let backing = self.backing.as_ref().unwrap();
            let values = backing.read().unwrap_or_else(|e| e.into_inner());
            return values[self.start..self.start + self.len]
                == values[other.start..other.start + other.len];
        }
        let right = other.backing.as_ref().unwrap();
        let equal = self.with_visible(|left| {
            let values = match right.try_read() {
                Ok(values) => values,
                Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => return None,
            };
            let right = &values[other.start..other.start + other.len];
            // A change to the final ENUM or SET member need not scan every
            // preceding member. Still reject a changed first member first.
            Some(if left.len() > 2 {
                let end = left.len() - 1;
                left[0] == right[0] && left[end] == right[end] && left[1..end] == right[1..end]
            } else {
                left == right
            })
        });
        equal.unwrap_or_else(|| {
            // Never wait for the other backing while holding a read guard.
            let left = self.snapshot();
            other.with_visible(|right| left == right)
        })
    }

    /// Copies the visible elements into a fresh outer backing array.
    #[must_use]
    pub fn copy_outer(&self) -> Self
    where
        T: Clone,
    {
        Self::from_vec(self.snapshot())
    }

    /// Go `slices.Clone` for a source element size on the supported 64-bit
    /// runtime. Nil remains nil; allocated-empty gets a fresh allocated cap-0
    /// backing; non-empty inputs allocate through `append`/`growslice`.
    #[must_use]
    pub fn slices_clone(&self, element_size: usize, layout: GoSliceElementLayout) -> Self
    where
        T: Clone + Default,
    {
        if !self.is_allocated() {
            return Self::default();
        }
        let values = self.snapshot();
        if values.is_empty() {
            // Go 1.25 uses append(S{}, s...), not s[:0:0], specifically so a
            // zero-length Clone does not keep the source backing alive.
            return Self::from_vec(Vec::new());
        }
        let capacity = go_64_next_slice_capacity_for_element(values.len(), 0, element_size, layout);
        Self::from_vec_with_capacity(values, capacity)
    }

    /// Appends one element using Go 1.25's 64-bit growslice capacity rule.
    /// Writes within capacity stay visible through sibling headers; growth
    /// detaches only this header.
    pub fn push_go(&mut self, value: T, element_size: usize, layout: GoSliceElementLayout)
    where
        T: Clone + Default,
    {
        let index = self.len;
        if index == self.capacity {
            let capacity =
                go_64_next_slice_capacity_for_element(index + 1, index, element_size, layout);
            self.grow_backing(capacity);
        }
        self.with_mut_backing(|slots| slots[index] = value);
        self.len = index + 1;
    }

    #[inline]
    fn with_mut_backing<R>(&mut self, write: impl FnOnce(&mut [T]) -> R) -> R {
        let range = self.start..self.start + self.capacity;
        let backing = self
            .backing
            .as_mut()
            .expect("write requires allocated capacity");
        if let Some(lock) = Arc::get_mut(backing) {
            let slots = lock
                .get_mut()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            write(&mut slots[range])
        } else {
            let mut slots = backing
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            write(&mut slots[range])
        }
    }

    /// Go 1.25 `slices.Delete`: shift the retained tail in the same backing,
    /// clear the vacated visible slots to their zero value, and shorten only
    /// this header. Sibling headers therefore observe both the shift and clear
    /// while retaining their own length and capacity.
    pub fn delete_go(&mut self, start: usize, end: usize)
    where
        T: Default,
    {
        assert!(start <= end, "invalid Go slice delete range");
        assert!(end <= self.len, "slice bounds out of range in Go delete");
        if start == end {
            return;
        }

        let old_len = self.len;
        let removed = end - start;
        let new_len = old_len - removed;
        let mut values = self
            .backing
            .as_ref()
            .expect("delete from nil Go slice")
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let tail = &mut values[self.start + start..self.start + old_len];
        tail.rotate_left(removed);
        tail[new_len - start..].fill_with(T::default);
        self.len = new_len;
    }

    /// Clones the visible element values. Pointer handles contained in `T`
    /// retain their own pointee identity.
    #[must_use]
    pub fn snapshot(&self) -> Vec<T>
    where
        T: Clone,
    {
        let Some(backing) = &self.backing else {
            return Vec::new();
        };
        let values = backing
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start..self.start + self.len].to_vec()
    }

    /// Maps the visible elements while holding one read guard. The callback
    /// must not re-enter this same backing.
    #[must_use]
    pub fn map_visible<U>(&self, mut map: impl FnMut(&T) -> U) -> Vec<U> {
        let Some(backing) = &self.backing else {
            return Vec::new();
        };
        let values = backing
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start..self.start + self.len]
            .iter()
            .map(&mut map)
            .collect()
    }

    /// Borrows the visible elements without allocating or cloning them.
    ///
    /// The callback runs while the backing read lock is held and therefore
    /// must not re-enter this same backing through another shallow header.
    /// Nil and allocated-empty slices both pass an empty slice; callers that
    /// need allocation identity inspect [`Self::is_allocated`] separately.
    pub fn with_visible<R>(&self, read: impl FnOnce(&[T]) -> R) -> R {
        let Some(backing) = &self.backing else {
            return read(&[]);
        };
        let values = backing
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        read(&values[self.start..self.start + self.len])
    }

    /// Mutates the visible elements together. Sibling headers observe the writes.
    /// The callback must not re-enter this backing.
    pub fn with_visible_mut<R>(&mut self, write: impl FnOnce(&mut [T]) -> R) -> R {
        let len = self.len;
        if len == 0 {
            return write(&mut []);
        }
        self.with_mut_backing(|slots| write(&mut slots[..len]))
    }

    /// Mutates one visible element in place through every shared header. The
    /// callback must not re-enter this same backing.
    pub fn update(&self, index: usize, update: impl FnOnce(&mut T)) {
        assert!(index < self.len, "index out of Go slice bounds");
        let mut values = self
            .backing
            .as_ref()
            .expect("index of nil Go slice")
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        update(&mut values[self.start + index]);
    }

    /// Clones one visible element.
    #[must_use]
    pub fn get(&self, index: usize) -> T
    where
        T: Clone,
    {
        assert!(index < self.len, "index out of Go slice bounds");
        let values = self
            .backing
            .as_ref()
            .expect("index of nil Go slice")
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start + index].clone()
    }

    /// Replaces one visible element in the shared backing array.
    pub fn set(&self, index: usize, value: T) {
        assert!(index < self.len, "index out of Go slice bounds");
        let mut values = self
            .backing
            .as_ref()
            .expect("index of nil Go slice")
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start + index] = value;
    }

    /// Reslices this header to zero length without changing sibling headers
    /// or destroying the backing array.
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Replaces this header as `encoding/json` replaces a decoded Go slice.
    ///
    /// This is public only for source-shaped receiver codecs in dependent
    /// crates; ordinary model APIs should use the semantic slice operations.
    #[doc(hidden)]
    pub fn replace_decoded(&mut self, values: Vec<T>, grown_capacity: usize)
    where
        T: Default,
    {
        if values.is_empty() {
            *self = Self::from_vec(Vec::new());
            return;
        }
        let new_len = values.len();
        if let Some(backing) = &self.backing {
            if new_len <= self.capacity {
                let mut destination = backing
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for (offset, value) in values.into_iter().enumerate() {
                    destination[self.start + offset] = value;
                }
                self.len = new_len;
                return;
            }
        }
        *self = Self::from_vec_with_capacity(values, grown_capacity);
    }

    /// Applies a decoded array of scalars. Null and invalid elements keep
    /// their old values, including initialized slots beyond the old length.
    #[doc(hidden)]
    pub fn merge_decoded_slots(
        &mut self,
        updates: Vec<Option<T>>,
        element_size: usize,
        layout: GoSliceElementLayout,
    ) where
        T: Clone + Default,
    {
        let len = updates.len();
        if len == 0 {
            self.finish_decode(0);
            return;
        }
        let grown_capacity = go_64_slice_decode_capacity(self.capacity, len, element_size, layout);
        if self.capacity == 0 {
            let values = updates.into_iter().map(Option::unwrap_or_default).collect();
            *self = Self::from_vec_with_capacity(values, grown_capacity);
            return;
        }
        let mut updates = updates.into_iter();
        let mut apply = |slots: &mut [T]| {
            for (slot, update) in slots.iter_mut().zip(&mut updates) {
                if let Some(value) = update {
                    *slot = value;
                }
            }
        };
        // Write through the original backing until Go's first growth. Any
        // further growth is private, so allocate the final capacity once.
        let prefix = len.min(self.capacity);
        self.with_mut_backing(|slots| apply(&mut slots[..prefix]));
        self.len = prefix;
        if prefix < len {
            self.grow_backing(grown_capacity);
            self.with_mut_backing(|slots| apply(&mut slots[prefix..len]));
            self.len = len;
        }
    }

    /// Makes a sequential decoder slot visible, growing exactly when Go's
    /// decoder detaches the destination header from its old backing.
    #[doc(hidden)]
    pub fn prepare_decode_slot(&mut self, index: usize, grown_capacity: usize)
    where
        T: Clone + Default,
    {
        if index >= self.capacity {
            assert!(
                grown_capacity > self.capacity && grown_capacity > index,
                "Go slice decoder did not grow enough for its next slot"
            );
            self.grow_backing(grown_capacity);
        }
        if index >= self.len {
            self.len = index + 1;
        }
    }

    fn grow_backing(&mut self, capacity: usize)
    where
        T: Clone + Default,
    {
        // With no sibling header, moving the original elements preserves their
        // contents without cloning owned strings or incrementing shared pointers.
        if self.start == 0 && self.len == self.capacity {
            if let Some(lock) = self.backing.as_mut().and_then(Arc::get_mut) {
                let values = lock
                    .get_mut()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                values.resize_with(capacity, T::default);
                self.capacity = capacity;
                return;
            }
        }

        // A sibling must keep its old backing. Allocate the final size before
        // copying the visible prefix, leaving spare slots initialized to zero.
        let mut values = Vec::with_capacity(capacity);
        self.with_visible(|old| values.extend_from_slice(old));
        *self = Self::from_vec_with_capacity(values, capacity);
    }

    /// Clones an initialized slot anywhere through the header's capacity.
    #[doc(hidden)]
    pub fn decode_slot(&self, index: usize) -> T
    where
        T: Clone,
    {
        assert!(index < self.capacity, "decode slot exceeds Go slice cap");
        let values = self
            .backing
            .as_ref()
            .expect("decode slot of nil Go slice")
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start + index].clone()
    }

    /// Replaces a decoder-visible slot after `prepare_decode_slot` exposes it.
    #[doc(hidden)]
    pub fn set_decode_slot(&self, index: usize, value: T) {
        assert!(index < self.len, "decode slot is not visible");
        let mut values = self
            .backing
            .as_ref()
            .expect("decode slot of nil Go slice")
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        values[self.start + index] = value;
    }

    /// Applies Go's successful end-of-array truncation.
    #[doc(hidden)]
    pub fn finish_decode(&mut self, decoded_len: usize) {
        if decoded_len == 0 {
            *self = Self::from_vec(Vec::new());
        } else {
            assert!(decoded_len <= self.len, "decoder length was not exposed");
            self.len = decoded_len;
        }
    }
}

impl<T> Clone for GoSharedSlice<T> {
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.as_ref().map(Arc::clone),
            start: self.start,
            len: self.len,
            capacity: self.capacity,
        }
    }
}

impl<T> From<Vec<T>> for GoSharedSlice<T> {
    fn from(values: Vec<T>) -> Self {
        Self::from_vec(values)
    }
}

impl<T> From<Option<Vec<T>>> for GoSharedSlice<T> {
    fn from(values: Option<Vec<T>>) -> Self {
        values.map_or_else(Self::default, Self::from_vec)
    }
}

impl<T> Default for GoSharedSlice<T> {
    fn default() -> Self {
        Self {
            backing: None,
            start: 0,
            len: 0,
            capacity: 0,
        }
    }
}

impl<T: Clone + std::fmt::Debug> std::fmt::Debug for GoSharedSlice<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_allocated() {
            formatter
                .debug_struct("GoSharedSlice")
                .field("values", &self.snapshot())
                .field("capacity", &self.capacity)
                .finish()
        } else {
            formatter.write_str("GoSharedSlice(nil)")
        }
    }
}

impl<T: Clone + serde::Serialize> serde::Serialize for GoSharedSlice<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(backing) = &self.backing else {
            return serializer.serialize_none();
        };
        let snapshot = {
            let values = backing
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            values[self.start..self.start + self.len].to_vec()
        };
        serde::Serialize::serialize(&snapshot, serializer)
    }
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for GoSharedSlice<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <Option<Vec<T>> as serde::Deserialize>::deserialize(deserializer)
            .map(|values| values.map_or_else(Self::default, Self::from_vec))
    }
}
