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

//! [`Shared`]: the planner's one copy-on-write handle for data that crosses a
//! phase boundary (logical plan, access path, physical operator, executor,
//! explain). Go hands the same pointer down that chain; a clone here copies
//! the pointer, and the first write through a shared handle copies the value
//! so no other holder sees it change.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// A copy-on-write shared value: [`Clone`] copies a pointer, [`DerefMut`]
/// copies the value first when another holder shares it.
#[derive(Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Shared<T>(Arc<T>);

impl<T> Shared<T> {
    /// Shares `value`.
    pub fn new(value: T) -> Self {
        Self(Arc::new(value))
    }

    /// Whether both handles hold the same value.
    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<T: Clone> Shared<T> {
    /// Takes the value out, copying it only when another holder shares it.
    #[must_use]
    pub fn into_inner(self) -> T {
        Arc::unwrap_or_clone(self.0)
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::borrow::Borrow<T> for Shared<T> {
    fn borrow(&self) -> &T {
        self
    }
}

impl<T: Clone> DerefMut for Shared<T> {
    fn deref_mut(&mut self) -> &mut T {
        make_mut(&mut self.0)
    }
}

impl<T> From<T> for Shared<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: Clone> From<Shared<Vec<T>>> for Vec<T> {
    fn from(shared: Shared<Vec<T>>) -> Self {
        shared.into_inner()
    }
}

impl<T> FromIterator<T> for Shared<Vec<T>> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        Self::new(values.into_iter().collect())
    }
}

impl<'a, T> IntoIterator for &'a Shared<Vec<T>> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a, T: Clone> IntoIterator for &'a mut Shared<Vec<T>> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        make_mut(&mut self.0).iter_mut()
    }
}

impl<T: Clone> IntoIterator for Shared<Vec<T>> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.into_inner().into_iter()
    }
}

impl<T: PartialEq> PartialEq<Vec<T>> for Shared<Vec<T>> {
    fn eq(&self, other: &Vec<T>) -> bool {
        *self.0 == *other
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// The items of a [`SharedList`]: one lies in the list's own allocation.
pub type ListItems<T> = smallvec::SmallVec<[T; 1]>;

/// [`Shared`] for a list: an empty list holds no allocation, so the many
/// plan fields that are usually empty cost nothing to build, clone or drop,
/// and a list of one item holds one.
pub struct SharedList<T>(Option<Arc<ListItems<T>>>);

impl<T> SharedList<T> {
    /// The empty list.
    #[must_use]
    pub const fn new() -> Self {
        Self(None)
    }

    /// Empties this holder's list; the others keep theirs.
    pub fn clear(&mut self) {
        self.0 = None;
    }

    /// The list's items.
    #[must_use]
    pub fn as_slice(&self) -> &[T] {
        self
    }

    /// Whether both handles hold the same list.
    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(mine), Some(theirs)) => Arc::ptr_eq(mine, theirs),
            (None, None) => true,
            _ => false,
        }
    }
}

impl<T: Clone> SharedList<T> {
    /// The list for a change of its length, copied first when another holder
    /// shares it.
    pub fn items_mut(&mut self) -> &mut ListItems<T> {
        make_mut(self.0.get_or_insert_default())
    }

    /// Appends `item`.
    pub fn push(&mut self, item: T) {
        self.items_mut().push(item);
    }

    /// Takes the list out, copying it only when another holder shares it.
    #[must_use]
    pub fn into_inner(self) -> Vec<T> {
        self.0.map_or_else(Vec::new, |list| Arc::unwrap_or_clone(list).into_vec())
    }
}

impl<T> Default for SharedList<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for SharedList<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Deref for SharedList<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        self.0.as_deref().map_or(&[], ListItems::as_slice)
    }
}

impl<T: Clone> DerefMut for SharedList<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        self.0.as_mut().map_or(&mut [], |list| make_mut(list).as_mut_slice())
    }
}

impl<T> From<Vec<T>> for SharedList<T> {
    fn from(mut list: Vec<T>) -> Self {
        match list.len() {
            0 => Self(None),
            1 => Self(list.pop().map(|item| Arc::new(ListItems::from_buf([item])))),
            _ => Self(Some(Arc::new(list.into()))),
        }
    }
}

impl<T> From<ListItems<T>> for SharedList<T> {
    fn from(list: ListItems<T>) -> Self {
        Self((!list.is_empty()).then(|| Arc::new(list)))
    }
}

impl<T, const N: usize> From<[T; N]> for SharedList<T> {
    fn from(list: [T; N]) -> Self {
        Self::from_iter(list)
    }
}

impl<T: Clone> From<SharedList<T>> for Vec<T> {
    fn from(shared: SharedList<T>) -> Self {
        shared.into_inner()
    }
}

impl<T> FromIterator<T> for SharedList<T> {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        ListItems::from_iter(values).into()
    }
}

impl<'a, T> IntoIterator for &'a SharedList<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T: Clone> IntoIterator for &'a mut SharedList<T> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        // An empty list stays unallocated.
        self.0.as_mut().map_or_else(Default::default, |list| make_mut(list).iter_mut())
    }
}

impl<T: Clone> IntoIterator for SharedList<T> {
    type Item = T;
    type IntoIter = smallvec::IntoIter<[T; 1]>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.map_or_else(ListItems::new, Arc::unwrap_or_clone).into_iter()
    }
}

impl<T: PartialEq> PartialEq for SharedList<T> {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl<T: Clone> Extend<T> for SharedList<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, items: I) {
        self.items_mut().extend(items);
    }
}

impl<T: PartialEq> PartialEq<Vec<T>> for SharedList<T> {
    fn eq(&self, other: &Vec<T>) -> bool {
        **self == **other
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for SharedList<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(f)
    }
}

#[cfg(test)]
mod tests {
    /// `unique_mut` writes through a sole holder, refuses while another
    /// strong or weak reference exists, and allows again once it is gone.
    #[test]
    fn unique_mut_is_get_mut_without_its_swap() {
        let mut only = std::sync::Arc::new(1);
        *super::unique_mut(&mut only).unwrap() += 1;
        assert_eq!(*only, 2);
        let other = std::sync::Arc::clone(&only);
        assert!(super::unique_mut(&mut only).is_none());
        drop(other);
        let weak = std::sync::Arc::downgrade(&only);
        assert!(super::unique_mut(&mut only).is_none());
        drop(weak);
        *super::unique_mut(&mut only).unwrap() += 1;
        assert_eq!(*only, 3);
        // Another thread's last clone dropped: its writes are seen.
        let shared = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut mine = std::sync::Arc::clone(&shared);
        std::thread::spawn(move || shared.lock().unwrap().push(7)).join().unwrap();
        assert_eq!(super::unique_mut(&mut mine).unwrap().get_mut().unwrap(), &[7]);
    }
    use super::{Shared, SharedList};

    #[test]
    fn an_empty_list_is_unallocated_and_a_write_copies_a_shared_one() {
        let mut list = SharedList::from(Vec::<i32>::new());
        assert!(list.0.is_none());
        assert!(list.is_empty());
        for item in &mut list {
            *item += 1;
        }
        assert!(list.0.is_none(), "walking an empty list allocates nothing");
        list.push(1);
        let other = list.clone();
        assert!(list.ptr_eq(&other));
        list.push(2);
        assert_eq!(list, vec![1, 2]);
        assert_eq!(other.into_inner(), vec![1]);
        list.clear();
        assert!(list.0.is_none());
        assert_eq!([3].into_iter().collect::<SharedList<_>>().into_iter().next(), Some(3));
    }

    #[test]
    fn clones_share_until_a_write_copies() {
        let first = Shared::new(vec![1, 2, 3]);
        let mut second = first.clone();
        assert!(first.ptr_eq(&second));
        second.push(4);
        assert!(!first.ptr_eq(&second));
        assert_eq!(*first, vec![1, 2, 3]);
        assert_eq!(*second, vec![1, 2, 3, 4]);
        let mut only = Shared::new(vec![1]);
        let before = std::ptr::from_ref(&*only);
        only.push(2);
        assert_eq!(std::ptr::from_ref(&*only), before, "a sole holder writes in place");
    }
}

/// `Arc::get_mut` decided by two loads: a holder of `&mut Arc<T>` whose
/// allocation has one strong reference and no `Weak` is its only holder, and
/// no other can appear (a clone or a downgrade needs a reference this one
/// excludes). `Arc::get_mut` proves the same with a compare-and-swap on the
/// weak count, which a statement context paid once per reused cell.
/// Allocations that do have a `Weak` take `Arc::get_mut`.
pub fn unique_mut<T: ?Sized>(arc: &mut Arc<T>) -> Option<&mut T> {
    if Arc::strong_count(arc) == 1 && Arc::weak_count(arc) == 0 {
        // The last other holder's drop (a release decrement) happens before
        // this holder's writes, as `Arc::get_mut`'s acquire orders it.
        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        debug_assert!(Arc::get_mut(arc).is_some(), "unique_mut on a shared Arc");
        // SAFETY: the counts above make `arc` the allocation's only
        // reference, strong or weak, and the `&mut` borrow keeps it so for the
        // returned borrow's lifetime: no other thread can read or write `T`.
        Some(unsafe { &mut *Arc::as_ptr(arc).cast_mut() })
    } else {
        Arc::get_mut(arc)
    }
}

/// `Arc::make_mut` decided by [`unique_mut`]'s two loads: a sole holder
/// writes in place with no compare-and-swap on the shared counts (std's
/// `make_mut` swaps the strong count to zero and back on every call); a
/// shared value is cloned by `Arc::make_mut` as before.
pub fn make_mut<T: Clone>(arc: &mut Arc<T>) -> &mut T {
    if Arc::strong_count(arc) == 1 && Arc::weak_count(arc) == 0 {
        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        debug_assert!(Arc::get_mut(arc).is_some(), "make_mut on a shared Arc");
        // SAFETY: as in `unique_mut`: `arc` is the allocation's only
        // reference and the `&mut` borrow keeps it so.
        return unsafe { &mut *Arc::as_ptr(arc).cast_mut() };
    }
    make_mut_shared(arc)
}

/// [`make_mut`] of a value with another holder. Its own function, so the
/// copy of `T` is compiled once instead of into every writer.
#[cold]
#[inline(never)]
fn make_mut_shared<T: Clone>(arc: &mut Arc<T>) -> &mut T {
    Arc::make_mut(arc)
}

#[cfg(test)]
mod make_mut_tests {
    use std::sync::Arc;

    /// A sole holder writes in place; a shared value is copied first and
    /// the other holder keeps the old one, as `Arc::make_mut`.
    #[test]
    fn writes_in_place_alone_and_copies_when_shared() {
        let mut only = Arc::new(vec![1]);
        let before = Arc::as_ptr(&only);
        super::make_mut(&mut only).push(2);
        assert_eq!(Arc::as_ptr(&only), before);
        let other = Arc::clone(&only);
        super::make_mut(&mut only).push(3);
        assert!(!Arc::ptr_eq(&only, &other));
        assert_eq!(*other, vec![1, 2]);
        assert_eq!(*only, vec![1, 2, 3]);
        let weak = Arc::downgrade(&only);
        super::make_mut(&mut only).push(4);
        assert!(weak.upgrade().is_none(), "a value with a Weak is copied, as std does");
    }
}

/// `items` moved into a shared slice allocated once at its final length:
/// `Arc::from(vec)` would allocate the list first and copy it, and
/// `Arc::from_iter` does the same for an iterator std cannot trust with its
/// length. Panics, without reading an unwritten slot, if `items` yields
/// fewer than its `len()`; extra items are dropped unread.
pub fn shared_slice<T, I>(items: I) -> Arc<[T]>
where
    I: IntoIterator<Item = T>,
    I::IntoIter: ExactSizeIterator,
{
    let items = items.into_iter();
    let len = items.len();
    let mut shared = Arc::<[T]>::new_uninit_slice(len);
    let slots = Arc::get_mut(&mut shared).expect("a new slice has one owner");
    let mut written = 0;
    for (slot, item) in slots.iter_mut().zip(items) {
        slot.write(item);
        written += 1;
    }
    // A short iterator leaves slots unwritten: stop before they are read
    // (the written items leak; nothing uninitialized is read or dropped).
    assert_eq!(written, len, "an exact-size iterator yielded fewer items than its length");
    // SAFETY: each of the `len` slots was written in the loop above.
    unsafe { shared.assume_init() }
}

#[cfg(test)]
mod shared_slice_tests {
    use super::shared_slice;

    /// The items, in order, in one slice of their length.
    #[test]
    fn a_shared_slice_holds_its_items_in_order() {
        let shared = shared_slice(["a", "b", "c"].into_iter().map(String::from));
        assert_eq!(&*shared, ["a", "b", "c"]);
        assert!(shared_slice(Vec::<String>::new()).is_empty());
    }

    struct Short(usize);
    impl Iterator for Short {
        type Item = String;
        fn next(&mut self) -> Option<String> {
            (self.0 > 0).then(|| { self.0 -= 1; String::from("x") })
        }
    }
    impl ExactSizeIterator for Short {
        fn len(&self) -> usize {
            self.0 + 1
        }
    }

    /// An iterator that lies about its length is caught before any
    /// unwritten slot could be read.
    #[test]
    #[should_panic(expected = "fewer items than its length")]
    fn a_short_iterator_panics_instead_of_reading_unwritten_slots() {
        let _ = shared_slice(Short(2));
    }
}

thread_local! {
    static EMPTY_STR: Arc<str> = Arc::from("");
}

/// An empty `Arc<str>` from this thread's own allocation.
/// `Arc::<str>::default()` (like `Arc::<[T]>::default()`) clones one
/// process-wide static, whose count every core writes on each clone and
/// drop; a value made per statement takes this one instead.
#[must_use]
pub fn empty_str() -> Arc<str> {
    EMPTY_STR.try_with(Arc::clone).unwrap_or_else(|_| Arc::from(""))
}

#[cfg(test)]
mod empty_str_tests {
    use std::sync::Arc;

    /// One allocation per thread, never the process-wide static that
    /// `Arc::<str>::default()` counts on.
    #[test]
    fn empty_str_is_this_threads_own() {
        let first = super::empty_str();
        assert!(first.is_empty());
        assert!(Arc::ptr_eq(&first, &super::empty_str()));
        assert!(!Arc::ptr_eq(&first, &Arc::<str>::default()));
        let other = std::thread::spawn(super::empty_str).join().unwrap();
        assert!(!Arc::ptr_eq(&first, &other));
    }
}
