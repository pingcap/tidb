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

use std::collections::{vec_deque, VecDeque};
use std::iter::Peekable;

// The Go spill set uses 256-bit blocks. Keep the blocks ordered by signed
// offset so membership can use binary search and set operations can merge.
const BLOCK_SIZE: i64 = 256;
const WORD_SIZE: usize = u64::BITS as usize;
const WORDS_PER_BLOCK: usize = BLOCK_SIZE as usize / WORD_SIZE;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Block {
    start: i64,
    words: [u64; WORDS_PER_BLOCK],
}

impl Block {
    fn overlaps(&self, other: &Self) -> bool {
        self.words
            .iter()
            .zip(other.words)
            .any(|(left, right)| left & right != 0)
    }

    fn contains_bits(&self, other: &Self) -> bool {
        self.words
            .iter()
            .zip(other.words)
            .all(|(left, right)| !left & right == 0)
    }

    fn include(&mut self, other: &Self) -> usize {
        self.toggle(std::array::from_fn(|i| other.words[i] & !self.words[i]))
    }

    fn exclude(&mut self, other: &Self) -> usize {
        self.toggle(std::array::from_fn(|i| other.words[i] & self.words[i]))
    }

    // The caller selects only newly set or only newly cleared bits, so the
    // population of this mask is the exact cardinality change.
    fn toggle(&mut self, changed: [u64; WORDS_PER_BLOCK]) -> usize {
        if changed == [0; WORDS_PER_BLOCK] {
            return 0;
        }
        for (word, mask) in self.words.iter_mut().zip(changed) {
            *word ^= mask;
        }
        changed.iter().map(|word| word.count_ones() as usize).sum()
    }

    fn first_at(&self, bit: usize) -> Option<i64> {
        let first_word = bit / WORD_SIZE;
        for (index, &word) in self.words.iter().enumerate().skip(first_word) {
            let word = if index == first_word {
                word & (u64::MAX << (bit % WORD_SIZE))
            } else {
                word
            };
            if word != 0 {
                return Some(
                    self.start + (index * WORD_SIZE) as i64 + i64::from(word.trailing_zeros()),
                );
            }
        }
        None
    }

    fn len(&self) -> usize {
        self.words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }
}

fn block_start(value: i64) -> i64 {
    value & !(BLOCK_SIZE - 1)
}

/// Bits in the inclusive range within one word.
pub(super) fn word_mask(first: usize, last: usize) -> u64 {
    (u64::MAX << first) & (u64::MAX >> (WORD_SIZE - 1 - last))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct SparseSet {
    blocks: VecDeque<Block>,
    len: usize,
}

impl Clone for SparseSet {
    fn clone(&self) -> Self {
        let (first, second) = self.blocks.as_slices();
        let mut blocks = Vec::with_capacity(self.blocks.len());
        blocks.extend_from_slice(first);
        blocks.extend_from_slice(second);
        Self {
            blocks: blocks.into(),
            len: self.len,
        }
    }
}

impl SparseSet {
    pub(super) fn from_small(small: u64) -> Self {
        let mut set = Self::default();
        set.insert_small(small);
        set
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.blocks.clear();
        self.len = 0;
    }

    pub(super) fn copy_from(&mut self, source: &Self) {
        self.blocks.clone_from(&source.blocks);
        self.len = source.len;
    }

    pub(super) fn has_outside_small(&self) -> bool {
        match self.blocks.front() {
            None => false,
            Some(block) if self.blocks.len() == 1 && block.start == 0 => {
                block.words[1..].iter().any(|&word| word != 0)
            }
            _ => true,
        }
    }

    fn block_index(&self, start: i64) -> Result<usize, usize> {
        // Ordered insertions and removals usually touch one of the ends.
        if let Some(last) = self.blocks.back() {
            match start.cmp(&last.start) {
                std::cmp::Ordering::Equal => return Ok(self.blocks.len() - 1),
                std::cmp::Ordering::Greater => return Err(self.blocks.len()),
                std::cmp::Ordering::Less => {}
            }
        }
        if let Some(first) = self.blocks.front() {
            match start.cmp(&first.start) {
                std::cmp::Ordering::Equal => return Ok(0),
                std::cmp::Ordering::Less => return Err(0),
                std::cmp::Ordering::Greater => {}
            }
        }
        let (front, back) = self.blocks.as_slices();
        if back.first().is_some_and(|block| start >= block.start) {
            back.binary_search_by_key(&start, |block| block.start)
                .map(|i| front.len() + i)
                .map_err(|i| front.len() + i)
        } else {
            front.binary_search_by_key(&start, |block| block.start)
        }
    }

    pub(super) fn insert(&mut self, value: i64) {
        let start = block_start(value);
        let bit = (value - start) as usize;
        self.insert_word(start, bit / WORD_SIZE, 1 << (bit % WORD_SIZE));
    }

    fn insert_word(&mut self, start: i64, word: usize, mask: u64) {
        match self.block_index(start) {
            Ok(index) => {
                let stored = &mut self.blocks[index].words[word];
                self.len += (!*stored & mask).count_ones() as usize;
                *stored |= mask;
            }
            Err(index) => {
                let mut words = [0; WORDS_PER_BLOCK];
                words[word] = mask;
                let block = Block { start, words };
                if index == self.blocks.len() {
                    self.blocks.push_back(block);
                } else if index == 0 {
                    self.blocks.push_front(block);
                } else {
                    self.blocks.insert(index, block);
                }
                self.len += mask.count_ones() as usize;
            }
        }
    }

    pub(super) fn remove(&mut self, value: i64) {
        let start = block_start(value);
        if let Ok(index) = self.block_index(start) {
            let bit = (value - start) as usize;
            let block = &mut self.blocks[index];
            let mask = 1 << (bit % WORD_SIZE);
            let word = &mut block.words[bit / WORD_SIZE];
            self.len -= usize::from(*word & mask != 0);
            *word &= !mask;
            if block.words == [0; WORDS_PER_BLOCK] {
                self.blocks.remove(index);
            }
        }
    }

    pub(super) fn contains(&self, value: i64) -> bool {
        let start = block_start(value);
        self.block_index(start).is_ok_and(|index| {
            let bit = (value - start) as usize;
            self.blocks[index].words[bit / WORD_SIZE] & (1 << (bit % WORD_SIZE)) != 0
        })
    }

    pub(super) fn next(&self, value: i64) -> Option<i64> {
        let start = block_start(value);
        match self.block_index(start) {
            Ok(index) => self.blocks[index]
                .first_at((value - start) as usize)
                .or_else(|| self.blocks.get(index + 1)?.first_at(0)),
            Err(index) => self.blocks.get(index)?.first_at(0),
        }
    }

    pub(super) fn for_each(&self, mut visit: impl FnMut(i64)) {
        for block in &self.blocks {
            for (index, mut word) in block.words.iter().copied().enumerate() {
                let start = block.start + (index * WORD_SIZE) as i64;
                while word != 0 {
                    visit(start + i64::from(word.trailing_zeros()));
                    word &= word - 1;
                }
            }
        }
    }

    pub(super) fn insert_small(&mut self, small: u64) {
        if small != 0 {
            self.insert_word(0, 0, small);
        }
    }

    pub(super) fn remove_small(&mut self, small: u64) {
        if small == 0 {
            return;
        }
        if let Ok(index) = self.block_index(0) {
            let block = &mut self.blocks[index];
            let word = &mut block.words[0];
            self.len -= (*word & small).count_ones() as usize;
            *word &= !small;
            if block.words == [0; WORDS_PER_BLOCK] {
                self.blocks.remove(index);
            }
        }
    }

    pub(super) fn add_range(&mut self, from: i64, to: i64) {
        let first = block_start(from);
        let last = block_start(to);
        if from.div_euclid(WORD_SIZE as i64) == to.div_euclid(WORD_SIZE as i64) {
            let first_bit = (from - first) as usize;
            let last_bit = (to - first) as usize;
            self.insert_word(
                first,
                first_bit / WORD_SIZE,
                word_mask(first_bit % WORD_SIZE, last_bit % WORD_SIZE),
            );
            return;
        }
        let begin = self.blocks.partition_point(|block| block.start < first);
        let end = self.blocks.partition_point(|block| block.start <= last);
        let mut replaced = self.blocks.range(begin..end);
        self.len -= replaced.clone().map(Block::len).sum::<usize>();
        let boundary_words = |block: Option<&Block>, start| {
            block
                .filter(|block| block.start == start)
                .map_or([0; WORDS_PER_BLOCK], |block| block.words)
        };
        // Interior blocks become full. Preserve unmodified bits at either end.
        let first_words = boundary_words(replaced.clone().next(), first);
        let last_words = boundary_words(replaced.next_back(), last);
        let mut added = 0;
        let mut blocks = (first..=last).step_by(BLOCK_SIZE as usize).map(|start| {
            let first_bit = (from.max(start) - start) as usize;
            let last_bit = (to.min(start + (BLOCK_SIZE - 1)) - start) as usize;
            let previous = if start == first {
                first_words
            } else if start == last {
                last_words
            } else {
                [0; WORDS_PER_BLOCK]
            };
            let words = std::array::from_fn(|index| {
                let word_start = index * WORD_SIZE;
                let word_end = word_start + WORD_SIZE - 1;
                let mask = if first_bit > word_end || last_bit < word_start {
                    0
                } else {
                    word_mask(
                        first_bit.saturating_sub(word_start),
                        last_bit.min(word_end) - word_start,
                    )
                };
                mask | previous[index]
            });
            let block = Block { start, words };
            added += block.len();
            block
        });
        for slot in self.blocks.range_mut(begin..end) {
            *slot = blocks.next().expect("range covers existing blocks");
        }
        if let Some(extra) = blocks.next() {
            // Put the suffix at the front while appending the missing blocks.
            let suffix_len = self.blocks.len() - end;
            self.blocks.rotate_right(suffix_len);
            self.blocks.push_back(extra);
            self.blocks.extend(blocks);
            self.blocks.rotate_left(suffix_len);
        }
        self.len += added;
    }

    pub(super) fn union(&self, other: &Self) -> Self {
        if self.is_empty() {
            return other.clone();
        }
        if other.is_empty() {
            return self.clone();
        }
        let mut blocks = VecDeque::with_capacity(self.blocks.len() + other.blocks.len());
        let mut right = other.blocks.iter().peekable();
        let mut len = self.len + other.len;
        for &left in &self.blocks {
            while let Some(block) = right.next_if(|block| block.start < left.start) {
                blocks.push_back(*block);
            }
            match right.next_if(|block| block.start == left.start) {
                Some(block) => {
                    let mut merged = left;
                    for (word, &mask) in merged.words.iter_mut().zip(&block.words) {
                        len -= (*word & mask).count_ones() as usize;
                        *word |= mask;
                    }
                    blocks.push_back(merged);
                }
                None => blocks.push_back(left),
            }
        }
        blocks.extend(right.copied());
        Self { blocks, len }
    }

    // A few lookups avoid scanning or copying an entire much larger receiver.
    // Retain the linear merge for similarly sized sets.
    fn probe_blocks(&self, other: &Self) -> bool {
        other.blocks.len() <= 1 || other.blocks.len() <= self.blocks.len() / 16
    }

    // A block insertion or removal can shift its neighbours in the deque.
    // Limit separate updates so many such shifts cannot become quadratic.
    fn probe_updates(&self, other: &Self) -> bool {
        let count = other.blocks.len();
        count == 1 || (count <= 8 && count <= self.blocks.len() / 4)
    }

    fn lower_bound(&self, start: i64) -> usize {
        self.block_index(start).unwrap_or_else(|index| index)
    }

    fn find_block(&self, start: i64) -> Option<&Block> {
        let first = self.blocks.front()?;
        if start <= first.start {
            return (start == first.start).then_some(first);
        }
        self.block_index(start)
            .ok()
            .map(|index| &self.blocks[index])
    }

    pub(super) fn union_with(&mut self, other: &Self) {
        if self.probe_updates(other) {
            for &right in &other.blocks {
                if let Some(first) = self
                    .blocks
                    .front_mut()
                    .filter(|block| block.start == right.start)
                {
                    self.len += first.include(&right);
                    continue;
                }
                match self.block_index(right.start) {
                    Ok(index) => self.len += self.blocks[index].include(&right),
                    Err(index) => {
                        self.blocks.insert(index, right);
                        self.len += right.len();
                    }
                }
            }
            return;
        }
        // Closures often revisit blocks already in the receiver. Update those
        // in place. A missing block needs the ordered merge for the full union.
        let Some(first) = other.blocks.front() else {
            return;
        };
        let start = self.lower_bound(first.start);
        let mut left = self.blocks.range_mut(start..).peekable();
        for right in &other.blocks {
            while left.next_if(|block| block.start < right.start).is_some() {}
            if let Some(block) = left.next_if(|block| block.start == right.start) {
                self.len += block.include(right);
            } else {
                *self = self.union(other);
                return;
            }
        }
    }

    pub(super) fn difference_with(&mut self, other: &Self) {
        if self.is_empty() || other.is_empty() {
            return;
        }
        if self.probe_updates(other) {
            for right in &other.blocks {
                if let Ok(index) = self.block_index(right.start) {
                    let block = &mut self.blocks[index];
                    self.len -= block.exclude(right);
                    if block.words == [0; WORDS_PER_BLOCK] {
                        self.blocks.remove(index);
                    }
                }
            }
            return;
        }
        if self.blocks.back().unwrap().start < other.blocks[0].start
            || other.blocks.back().unwrap().start < self.blocks[0].start
        {
            return;
        }
        let (front, back) = self.blocks.as_mut_slices();
        let (first, second) = other.blocks.as_slices();
        let mut emptied = false;
        for blocks in [front, back] {
            if !blocks.is_empty() {
                for masks in [first, second] {
                    if !masks.is_empty() {
                        let (removed, empty) = subtract_blocks(blocks, masks);
                        self.len -= removed;
                        emptied |= empty;
                    }
                }
            }
        }
        if emptied {
            if self.len == 0 {
                self.blocks.clear();
            } else {
                self.blocks
                    .retain(|block| block.words != [0; WORDS_PER_BLOCK]);
            }
        }
    }

    pub(super) fn intersection_with(&mut self, other: &Self) {
        if other.is_empty() {
            self.clear();
            return;
        }
        let mut right = other.blocks.iter().peekable();
        self.len = 0;
        self.blocks.retain_mut(|block| {
            let mask =
                align(&mut right, block.start).map_or([0; WORDS_PER_BLOCK], |right| right.words);
            for (word, mask) in block.words.iter_mut().zip(mask) {
                *word &= mask;
            }
            let len = block.len();
            self.len += len;
            len != 0
        });
    }

    pub(super) fn intersects(&self, other: &Self) -> bool {
        let (Some(first), Some(other_first)) = (self.blocks.front(), other.blocks.front()) else {
            return false;
        };
        if first.start == other_first.start {
            if first.overlaps(other_first) {
                return true;
            }
            if self.blocks.len() == 1 || other.blocks.len() == 1 {
                return false;
            }
        }
        let (small, large) = if self.blocks.len() <= other.blocks.len() {
            (self, other)
        } else {
            (other, self)
        };
        if small.blocks.len() == 1 {
            let probe = &small.blocks[0];
            return large
                .find_block(probe.start)
                .is_some_and(|block| block.overlaps(probe));
        }
        if large.probe_blocks(small) {
            return small.blocks.iter().any(|probe| {
                large
                    .find_block(probe.start)
                    .is_some_and(|block| block.overlaps(probe))
            });
        }
        // Seek to the first block that can overlap, then walk both in order.
        let start = first.start.max(other_first.start);
        let mut right = other.blocks_from(start).peekable();
        for left in self.blocks_from(start) {
            if right.peek().is_none() {
                break;
            }
            if align(&mut right, left.start).is_some_and(|block| left.overlaps(block)) {
                return true;
            }
        }
        false
    }

    fn blocks_from(&self, start: i64) -> vec_deque::Iter<'_, Block> {
        self.blocks.range(self.lower_bound(start)..)
    }

    pub(super) fn subset_of(&self, other: &Self) -> bool {
        if self.len > other.len {
            return false;
        }
        if other.probe_blocks(self) {
            return self.blocks.iter().all(|left| {
                other
                    .find_block(left.start)
                    .is_some_and(|block| block.contains_bits(left))
            });
        }
        let mut right = other.blocks.iter().peekable();
        self.blocks.iter().all(|left| {
            align(&mut right, left.start).is_some_and(|right| right.contains_bits(left))
        })
    }
}

// Each nonempty slice is one contiguous part of its deque. Seek past long
// disjoint prefixes, then visit only blocks where the two ranges overlap.
#[inline]
fn subtract_blocks(blocks: &mut [Block], masks: &[Block]) -> (usize, bool) {
    let left_start = blocks[0].start;
    let right_start = masks[0].start;
    let skip = |slice: &[Block], start: i64| {
        if slice.get(16).is_some_and(|block| block.start < start) {
            slice.partition_point(|block| block.start < start)
        } else {
            0
        }
    };
    let begin = skip(blocks, right_start);
    let mut masks = masks[skip(masks, left_start)..].iter();
    let Some(mut mask) = masks.next() else {
        return (0, false);
    };
    let mut removed = 0;
    let mut emptied = false;
    for block in &mut blocks[begin..] {
        while mask.start < block.start {
            let Some(next) = masks.next() else {
                return (removed, emptied);
            };
            mask = next;
        }
        if block.start == mask.start {
            removed += block.exclude(mask);
            emptied |= block.words == [0; WORDS_PER_BLOCK];
            let Some(next) = masks.next() else { break };
            mask = next;
        }
    }
    (removed, emptied)
}

fn align<'a>(blocks: &mut Peekable<vec_deque::Iter<'a, Block>>, start: i64) -> Option<&'a Block> {
    while blocks.next_if(|block| block.start < start).is_some() {}
    blocks.next_if(|block| block.start == start)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn difference_across_wrapped_slices() {
        let mut left = SparseSet::default();
        let mut right = SparseSet::default();
        // Insert the suffix first, then prepend the prefix. With spare capacity
        // the physical split stays at the first block we inserted.
        for (set, pivot, is_right) in [(&mut left, -10, false), (&mut right, 7, true)] {
            set.blocks.reserve(64);
            for i in (pivot..=27).chain((-27..pivot).rev()) {
                set.insert(i * BLOCK_SIZE);
                if !is_right || i % 3 == 0 {
                    set.insert(i * BLOCK_SIZE + 65);
                }
            }
        }
        assert_eq!(left.blocks.as_slices().1[0].start, -10 * BLOCK_SIZE);
        assert_eq!(right.blocks.as_slices().1[0].start, 7 * BLOCK_SIZE);
        let expected: Vec<_> = (-27..=27)
            .filter(|i| i % 3 != 0)
            .map(|i| i * BLOCK_SIZE + 65)
            .collect();
        for _ in 0..2 {
            left.difference_with(&right);
            let mut actual = Vec::new();
            left.for_each(|value| actual.push(value));
            assert_eq!(actual, expected);
            assert_eq!(left.len(), expected.len());
            assert!(left.blocks.iter().all(|block| block.len() > 0));
        }
        left.difference_with(&left.clone());
        assert!(left.is_empty());
        assert_eq!(left.len(), 0);
    }
}
