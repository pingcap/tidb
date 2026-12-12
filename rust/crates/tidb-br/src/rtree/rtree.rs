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

//! Go `br/pkg/rtree/rtree.go`: the range trees themselves.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};

use tidb_tablecodec::table_key::decode_key_head;
use tidb_proto::{backup::File, kvrpcpb};

/// Go `rtree.KeyRange`: an origin key range.
///
/// This is its own Go type, distinct from `kv.KeyRange`, so it stays its own
/// type here too.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyRange {
    /// Inclusive lower bound.
    pub start_key: Vec<u8>,
    /// Exclusive upper bound; empty means "no upper bound".
    pub end_key: Vec<u8>,
}

impl KeyRange {
    /// Builds a range from two byte sequences.
    #[must_use]
    pub fn new(start_key: impl Into<Vec<u8>>, end_key: impl Into<Vec<u8>>) -> Self {
        Self {
            start_key: start_key.into(),
            end_key: end_key.into(),
        }
    }

    /// Go `(*KeyRange).Contains`: whether `[start, end)` contains `key`.
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start_key.as_slice()
            && (self.end_key.is_empty() || key < self.end_key.as_slice())
    }

    /// Go `(*KeyRange).ContainsRange`: whether this range contains a region's
    /// key range.
    pub fn contains_range(&self, start_key: &[u8], end_key: &[u8]) -> bool {
        start_key >= self.start_key.as_slice()
            && (self.end_key.is_empty() || end_key <= self.end_key.as_slice())
    }

    /// Go `(*KeyRange).Intersect`: the intersection with `[start, end)`.
    ///
    /// Returns `None` when the two do not intersect, mirroring Go's
    /// `isIntersect == false` (in which case Go also leaves both returned
    /// slices `nil`).
    #[must_use]
    pub fn intersect(&self, start: &[u8], end: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
        intersect_bounds(&self.start_key, &self.end_key, start, end)
    }
}

fn intersect_bounds(
    lower: &[u8],
    upper: &[u8],
    start: &[u8],
    end: &[u8],
) -> Option<(Vec<u8>, Vec<u8>)> {
    if (!upper.is_empty() && start >= upper) || (!end.is_empty() && end <= lower) {
        return None;
    }
    let first = lower.max(start);
    let last = if upper.is_empty() || (!end.is_empty() && end < upper) {
        end
    } else {
        upper
    };
    Some((first.to_vec(), last.to_vec()))
}

/// Go `rtree.Range`: a backup response.
#[derive(Clone, Debug, PartialEq)]
pub struct Range {
    /// Go's embedded `KeyRange`.
    pub key_range: KeyRange,
    /// Go `Range.Files`: shared complete protobuf payloads.
    pub files: Vec<Arc<File>>,
}

impl Range {
    /// Builds a range with no payload.
    #[must_use]
    pub fn new(start_key: impl Into<Vec<u8>>, end_key: impl Into<Vec<u8>>) -> Self {
        Self {
            key_range: KeyRange::new(start_key, end_key),
            files: Vec::new(),
        }
    }

    /// Builds a range with a payload.
    #[must_use]
    pub fn with_files(
        start_key: impl Into<Vec<u8>>,
        end_key: impl Into<Vec<u8>>,
        files: Vec<Arc<File>>,
    ) -> Self {
        Self {
            key_range: KeyRange::new(start_key, end_key),
            files,
        }
    }

    /// Go's promoted `Range.StartKey`.
    #[must_use]
    pub fn start_key(&self) -> &[u8] {
        &self.key_range.start_key
    }

    /// Go's promoted `Range.EndKey`.
    #[must_use]
    pub fn end_key(&self) -> &[u8] {
        &self.key_range.end_key
    }

    /// Go `(*Range).BytesAndKeys`: total bytes and keys in a range.
    pub fn bytes_and_keys(&self) -> (u64, u64) {
        let mut bytes = 0u64;
        let mut keys = 0u64;
        for file in &self.files {
            bytes = bytes.wrapping_add(file.total_bytes);
            keys = keys.wrapping_add(file.total_kvs);
        }
        (bytes, keys)
    }
}

/// Go `rtree.RangeStats`: a restore merge result.
#[derive(Clone, Debug, PartialEq)]
pub struct RangeStats {
    /// Go's embedded `Range`.
    pub range: Range,
    /// Go `RangeStats.Size`.
    pub size: u64,
    /// Go `RangeStats.Count`.
    pub count: u64,
}

impl RangeStats {
    /// Go's promoted `RangeStats.StartKey`.
    #[must_use]
    pub fn start_key(&self) -> &[u8] {
        self.range.start_key()
    }

    /// Go's promoted `RangeStats.EndKey`.
    #[must_use]
    pub fn end_key(&self) -> &[u8] {
        self.range.end_key()
    }

    /// Go's promoted `RangeStats.Files`.
    #[must_use]
    pub fn files(&self) -> &[Arc<File>] {
        &self.range.files
    }
}

/// Go `rtree.RangeStatsTree`.
#[derive(Clone, Debug)]
pub struct RangeStatsTree {
    tree: BTreeMap<Vec<u8>, RangeStats>,
}

impl Default for RangeStatsTree {
    fn default() -> Self {
        Self {
            tree: BTreeMap::new(),
        }
    }
}

impl RangeStatsTree {
    /// Go `NewRangeStatsTree`.
    pub fn new() -> Self {
        Self {
            tree: BTreeMap::new(),
        }
    }

    /// Go's promoted `Len`.
    pub fn len(&self) -> usize {
        self.tree.len()
    }

    /// Whether the tree holds no ranges.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }

    /// Go `(*RangeStatsTree).InsertRange`: returns the displaced range when the
    /// insert overlapped an existing one.
    pub fn insert_range(
        &mut self,
        rg: &Range,
        range_size: u64,
        range_count: u64,
    ) -> Option<RangeStats> {
        self.tree.insert(
            rg.key_range.start_key.clone(),
            RangeStats {
                range: rg.clone(),
                size: range_size,
                count: range_count,
            },
        )
    }

    /// Go `(*RangeStatsTree).MergedRanges`: the sorted ranges after merging
    /// according to `split_size_bytes` and `split_key_count`.
    #[must_use]
    pub fn merged_ranges(&self, split_size_bytes: u64, split_key_count: u64) -> Vec<RangeStats> {
        merge_sorted_ranges(
            self.tree.values().map(Cow::Borrowed),
            split_size_bytes,
            split_key_count,
        )
    }
}

pub(crate) fn merge_sorted_ranges<'a>(
    ranges: impl ExactSizeIterator<Item = Cow<'a, RangeStats>>,
    split_size_bytes: u64,
    split_key_count: u64,
) -> Vec<RangeStats> {
    let mut result = Vec::with_capacity(ranges.len());
    // Split limits use file totals. The caller-supplied RangeStats size and count can differ.
    let mut ranges = ranges
        .map(|range| {
            let totals = range.range.bytes_and_keys();
            (range, totals)
        })
        .peekable();
    while let Some((first, mut totals)) = ranges.next() {
        let mut group = first.into_owned();
        // Materialize the final endpoint once for the whole group.
        let mut last_end = None;
        while let Some((right, right_totals)) = ranges.next_if(|(right, right_totals)| {
            ranges_can_merge(
                group.start_key(),
                totals,
                right.start_key(),
                *right_totals,
                split_size_bytes,
                split_key_count,
            )
        }) {
            totals.0 = totals.0.wrapping_add(right_totals.0);
            totals.1 = totals.1.wrapping_add(right_totals.1);
            group.size = group.size.wrapping_add(right.size);
            group.count = group.count.wrapping_add(right.count);
            last_end = Some(match right {
                Cow::Borrowed(right) => {
                    group.range.files.extend_from_slice(right.files());
                    Cow::Borrowed(right.end_key())
                }
                Cow::Owned(right) => {
                    group.range.files.extend(right.range.files);
                    Cow::Owned(right.range.key_range.end_key)
                }
            });
        }
        if let Some(end) = last_end {
            group.range.key_range.end_key = end.into_owned();
        }
        result.push(group);
    }
    result
}

/// Go `tikv.DecodeKey(key, kvrpcpb.APIVersion_V2)`, narrowed to the split it
/// performs: an API-V2 key is a four-byte `mode + 3-byte keyspace id` prefix
/// followed by the inner key. `None` is Go's error return, which
/// [`needs_merge`] treats as "not a V2 (keyspaced) key".
fn decode_keyspace_key(key: &[u8]) -> Option<&[u8]> {
    const KEYSPACE_PREFIX_LEN: usize = 4;
    const TXN_MODE_PREFIX: u8 = b'x';
    const RAW_MODE_PREFIX: u8 = b'r';
    if key.len() < KEYSPACE_PREFIX_LEN {
        return None;
    }
    if key[0] != TXN_MODE_PREFIX && key[0] != RAW_MODE_PREFIX {
        return None;
    }
    Some(&key[KEYSPACE_PREFIX_LEN..])
}

/// Go `NeedsMerge`: whether two adjacent ranges may be fused.
pub fn needs_merge(
    left: &RangeStats,
    right: &RangeStats,
    split_size_bytes: u64,
    split_key_count: u64,
) -> bool {
    let right_totals = right.range.bytes_and_keys();
    right_totals.0 == 0
        || ranges_can_merge(
            left.start_key(),
            left.range.bytes_and_keys(),
            right.start_key(),
            right_totals,
            split_size_bytes,
            split_key_count,
        )
}

fn ranges_can_merge(
    left_start: &[u8],
    (left_bytes, left_keys): (u64, u64),
    right_start: &[u8],
    (right_bytes, right_keys): (u64, u64),
    split_size_bytes: u64,
    split_key_count: u64,
) -> bool {
    if right_bytes == 0 {
        return true;
    }
    if left_bytes.wrapping_add(right_bytes) > split_size_bytes
        || left_keys.wrapping_add(right_keys) > split_key_count
    {
        return false;
    }

    // Trim the keyspace prefix when the key carries one.
    let parse_inner_key = |key: &[u8]| {
        let inner = decode_keyspace_key(key).unwrap_or(key);
        decode_key_head(inner)
    };

    matches!(
        (parse_inner_key(left_start), parse_inner_key(right_start)),
        (Ok(left), Ok(right)) if left == right
    )
}

/// Go `rtree.RangeTree`: a sorted tree of non-overlapping [`Range`]s.
#[derive(Debug)]
pub struct RangeTree {
    tree: BTreeMap<Vec<u8>, Range>,
    /// Go `RangeTree.PhysicalID`.
    pub physical_id: i64,
}

impl Default for RangeTree {
    fn default() -> Self {
        Self {
            tree: BTreeMap::new(),
            physical_id: 0,
        }
    }
}

impl Default for ProgressRange {
    fn default() -> Self {
        Self {
            res: RangeTree::default(),
            origin: KeyRange::default(),
        }
    }
}

impl RangeTree {
    /// Go `NewRangeTree`.
    pub fn new() -> Self {
        Self {
            tree: BTreeMap::new(),
            physical_id: 0,
        }
    }

    /// Go `NewRangeTreeWithFreeListG`.
    ///
    /// `FreeListG` is a Go allocation-reuse knob with no observable behavior,
    /// so only the physical ID survives the crossing.
    pub fn new_range_tree_with_free_list_g(physical_id: i64) -> Self {
        Self {
            tree: BTreeMap::new(),
            physical_id,
        }
    }

    /// Go's promoted `Len`.
    pub fn len(&self) -> usize {
        self.tree.len()
    }

    /// Whether the tree holds no ranges.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }

    /// Go's promoted `Get`: the range whose start key equals `start_key`.
    #[must_use]
    pub fn get(&self, start_key: &[u8]) -> Option<&Range> {
        self.tree.get(start_key)
    }

    /// Go's promoted `Ascend`.
    pub fn ascend(&self, mut visit: impl FnMut(&Range) -> bool) {
        for item in self.tree.values() {
            if !visit(item) {
                return;
            }
        }
    }

    /// Go `(*RangeTree).Find`: the item containing the range's start key.
    #[must_use]
    pub fn find(&self, rg: &Range) -> Option<&Range> {
        let key = rg.start_key();
        let (last_start, last) = self.tree.last_key_value()?;
        if last_start.as_slice() <= key {
            return (last.end_key().is_empty() || key < last.end_key()).then_some(last);
        }
        self.find_start(key)
    }

    fn find_start(&self, key: &[u8]) -> Option<&Range> {
        let (_, item) = self
            .tree
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()?;
        // The predecessor search already checked the inclusive start.
        (item.end_key().is_empty() || key < item.end_key()).then_some(item)
    }

    fn first_overlap(&self, start: &[u8], end: &[u8]) -> Option<&Vec<u8>> {
        let first = match self.find_start(start) {
            Some(item) => &item.key_range.start_key,
            None => {
                self.tree
                    .range::<[u8], _>((Included(start), Unbounded))
                    .next()?
                    .0
            }
        };
        (end.is_empty() || first.as_slice() < end).then_some(first)
    }

    /// Go `(*RangeTree).Update`: inserts a range and deletes overlapping ones.
    pub fn update(&mut self, rg: Range) -> bool {
        if let Some(first) = self.first_overlap(rg.start_key(), rg.end_key()).cloned() {
            let end = if rg.end_key().is_empty() {
                Unbounded
            } else {
                Excluded(&rg.key_range.end_key)
            };
            self.tree
                .extract_if((Included(&first), end), |_, _| true)
                .for_each(drop);
        }
        self.insert_range(rg);
        true
    }

    /// Go `(*RangeTree).Put`: forms a range and inserts it into the tree.
    pub fn put(&mut self, start_key: &[u8], end_key: &[u8], files: Vec<Arc<File>>) {
        self.update(Range::with_files(start_key, end_key, files));
    }

    /// Go `(*RangeTree).PutForce`.
    pub fn put_force(
        &mut self,
        start_key: &[u8],
        end_key: &[u8],
        files: Vec<Arc<File>>,
        force: bool,
    ) -> bool {
        if force {
            return self.update(Range::with_files(start_key, end_key, files));
        }
        if self.first_overlap(start_key, end_key).is_some() {
            return false;
        }
        self.insert_range(Range::with_files(start_key, end_key, files));
        true
    }

    /// Go `(*RangeTree).InsertRange`: returns the displaced range, if any.
    pub fn insert_range(&mut self, rg: Range) -> Option<Range> {
        self.tree.insert(rg.key_range.start_key.clone(), rg)
    }

    /// Go `(*RangeTree).GetIncompleteRange`: the ranges within
    /// `[start_key, end_key)` that this tree does not yet cover.
    #[must_use]
    pub fn get_incomplete_range(&self, start_key: &[u8], end_key: &[u8]) -> Vec<kvrpcpb::KeyRange> {
        let mut incomplete = Vec::new();
        self.append_incomplete_range(start_key, end_key, &mut incomplete);
        incomplete
    }

    fn append_incomplete_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        incomplete: &mut Vec<kvrpcpb::KeyRange>,
    ) {
        if !start_key.is_empty() && start_key == end_key {
            return;
        }
        let tail = match self.tree.last_key_value() {
            None => start_key,
            // Only the suffix after the final interval can still be missing.
            Some((last_start, last)) if last_start.as_slice() <= start_key => {
                if last.end_key().is_empty() {
                    return;
                }
                start_key.max(last.end_key())
            }
            Some(_) => {
                let mut last_end = start_key;
                let lower = match self.find_start(start_key) {
                    Some(first) => {
                        last_end = first.end_key();
                        if !end_key.is_empty() && last_end >= end_key {
                            return;
                        }
                        Excluded(first.start_key())
                    }
                    None => Included(start_key),
                };
                for (_, rg) in self.tree.range::<[u8], _>((lower, Unbounded)) {
                    if last_end < rg.start_key() {
                        if let Some((start_key, end_key)) =
                            intersect_bounds(start_key, end_key, last_end, rg.start_key())
                        {
                            incomplete.push(kvrpcpb::KeyRange { start_key, end_key });
                        }
                    }
                    last_end = rg.end_key();
                    if !end_key.is_empty() && last_end >= end_key {
                        return;
                    }
                }
                if last_end.is_empty() {
                    return;
                }
                start_key.max(last_end)
            }
        };
        if end_key.is_empty() || tail < end_key {
            incomplete.push(kvrpcpb::KeyRange {
                start_key: tail.to_vec(),
                end_key: end_key.to_vec(),
            });
        }
    }
}

/// Go `metautil.ChecksumStats`.
///
/// boundary: a flat three-`uint64` struct in a package whose real subject is
/// object-storage metafile serialization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChecksumStats {
    /// Go `ChecksumStats.Crc64Xor`.
    pub crc64_xor: u64,
    /// Go `ChecksumStats.TotalKvs`.
    pub total_kvs: u64,
    /// Go `ChecksumStats.TotalBytes`.
    pub total_bytes: u64,
}

/// Go's `metautil.MetaWriter`, narrowed to the one call this package makes:
/// `metaWriter.Send(files, metautil.AppendDataFile)`.
pub trait MetaWriter {
    /// Go `(*MetaWriter).Send(files, AppendDataFile)`.
    ///
    /// # Errors
    ///
    /// Returns the error that aborts the enclosing tree walk, exactly as Go's
    /// `rangeAscendErr` does.
    fn send(&mut self, files: &[Arc<File>]) -> Result<(), RtreeError>;
}

/// The errors `br/pkg/rtree` raises through `errors.Errorf`/`errors.Trace`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RtreeError {
    /// Go `(*ProgressRangeTree).Insert`'s overlapping-range error.
    OverlappingRange(String),
    /// Go `(*ProgressRangeTree).FindContained`'s not-contained error.
    NotContained(String),
    /// An error surfaced by the [`MetaWriter`].
    Meta(String),
}

impl std::fmt::Display for RtreeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OverlappingRange(message) | Self::NotContained(message) | Self::Meta(message) => {
                formatter.write_str(message)
            }
        }
    }
}

impl std::error::Error for RtreeError {}

/// Go `rtree.ProgressRange`.
#[derive(Debug)]
pub struct ProgressRange {
    /// Go `ProgressRange.Res`.
    pub res: RangeTree,
    /// Go `ProgressRange.Origin`.
    pub origin: KeyRange,
}

/// Shared Go `*ProgressRange` identity, retained independently of tree membership.
///
/// Callers lock only while accessing the record, then release the guard before
/// calling tree methods. The start key must stay fixed while the record is in
/// the tree, as required by Go's B-tree ordering.
pub type ProgressRangeRef = Arc<Mutex<ProgressRange>>;

/// Go `rtree.ProgressRangeTree`: a sorted tree of non-overlapping
/// [`ProgressRange`]s.
pub struct ProgressRangeTree {
    tree: BTreeMap<Vec<u8>, ProgressRangeRef>,
    checksum_map: BTreeMap<i64, ChecksumStats>,
    skip_checksum: bool,
    meta_writer: Option<Box<dyn MetaWriter>>,
    complete_call_back: Box<dyn FnMut()>,
}

impl ProgressRangeTree {
    /// Go `NewProgressRangeTree`.
    pub fn new(meta_writer: Option<Box<dyn MetaWriter>>, skip_checksum: bool) -> Self {
        Self {
            tree: BTreeMap::new(),
            checksum_map: BTreeMap::new(),
            skip_checksum,
            meta_writer,
            complete_call_back: Box::new(|| {}),
        }
    }

    /// Go's promoted `Len`.
    pub fn len(&self) -> usize {
        self.tree.len()
    }

    /// Whether the tree holds no progress ranges.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }

    /// Go `(*ProgressRangeTree).SetCallBack`.
    pub fn set_call_back(&mut self, callback: impl FnMut() + 'static) {
        self.complete_call_back = Box::new(callback);
    }

    /// Go `(*ProgressRangeTree).GetChecksumMap`.
    pub fn get_checksum_map(&self) -> &BTreeMap<i64, ChecksumStats> {
        &self.checksum_map
    }

    /// Go `(*ProgressRangeTree).find`: the item containing the range.
    fn find(&self, key: &[u8]) -> Option<(&ProgressRangeRef, MutexGuard<'_, ProgressRange>)> {
        let (_, entry) = self
            .tree
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()?;
        let range = entry.lock().unwrap();
        range.origin.contains(key).then_some((entry, range))
    }

    /// Go `(*ProgressRangeTree).Insert`.
    ///
    /// # Errors
    ///
    /// Returns [`RtreeError::OverlappingRange`] when an existing range already
    /// contains the new range's start key.
    pub fn insert(&mut self, pr: ProgressRangeRef) -> Result<(), RtreeError> {
        let start_key = pr.lock().unwrap().origin.start_key.clone();
        if let Some((_, overlap)) = self.find(&start_key) {
            return Err(RtreeError::OverlappingRange(format!(
                "failed to insert the progress range into range tree, because there is a \
                 overlapping range. The insert item start key: {}; The overlapped item start \
                 key: {}, end key: {}.",
                tidb_redact::key(&start_key),
                tidb_redact::key(&overlap.origin.start_key),
                tidb_redact::key(&overlap.origin.end_key),
            )));
        }
        self.tree.insert(start_key, pr);
        Ok(())
    }

    /// Go `(*ProgressRangeTree).FindContained`: the progress range containing
    /// `[start_key, end_key)`.
    ///
    /// `Ok(None)` is Go's `(nil, nil)` return for "maybe a duplicated
    /// response".
    ///
    /// # Errors
    ///
    /// Returns [`RtreeError::NotContained`] when a progress range was found by
    /// start key but does not contain the whole region.
    pub fn find_contained(
        &self,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<Option<ProgressRangeRef>, RtreeError> {
        let Some((entry, ret)) = self.find(start_key) else {
            // Go logs "Cannot find progress range that contains the start key,
            // maybe the duplicated response" and returns no error.
            return Ok(None);
        };

        if !ret.origin.contains_range(start_key, end_key) {
            return Err(RtreeError::NotContained(format!(
                "The given region is not contained in the found progress range. The region start \
                 key is {}; The progress range start key is {}, end key is {}.",
                String::from_utf8_lossy(start_key),
                tidb_redact::key(&ret.origin.start_key),
                tidb_redact::key(&ret.origin.end_key),
            )));
        }

        Ok(Some(Arc::clone(entry)))
    }

    /// Go `(*ProgressRangeTree).GetIncompleteRanges`.
    ///
    /// # Errors
    ///
    /// Propagates the first [`MetaWriter`] failure, as Go propagates
    /// `rangeAscendErr`.
    pub fn get_incomplete_ranges(&mut self) -> Result<Vec<kvrpcpb::KeyRange>, RtreeError> {
        // About 64 MB of memory if there are one million ranges.
        let mut incomplete_ranges = Vec::with_capacity(self.tree.len());
        // Retain the actual records through the walk, callbacks and deletion.
        // On a send error, Go leaves every record and checksum unpublished.
        let mut deleted_ranges = Vec::new();

        for item in self.tree.values() {
            let before = incomplete_ranges.len();
            {
                let record = item.lock().unwrap();
                record.res.append_incomplete_range(
                    &record.origin.start_key,
                    &record.origin.end_key,
                    &mut incomplete_ranges,
                );
            }
            if incomplete_ranges.len() == before {
                let checksum = collect_range_files(self.meta_writer.as_deref_mut(), item)?;
                deleted_ranges.push((Arc::clone(item), checksum));
                // Go invokes the callback before deleting completed records.
                // It can access retained handles, so no record guard survives here.
                (self.complete_call_back)();
            }
        }

        for (item, checksum) in deleted_ranges {
            let item = item.lock().unwrap();
            self.tree.remove(&item.origin.start_key);
            if !self.skip_checksum {
                self.update_checksum(
                    item.res.physical_id,
                    checksum.crc64_xor,
                    checksum.total_kvs,
                    checksum.total_bytes,
                );
            }
        }
        Ok(incomplete_ranges)
    }

    /// Go `(*ProgressRangeTree).UpdateChecksum`.
    pub fn update_checksum(&mut self, physical_id: i64, crc: u64, kvs: u64, bytes: u64) {
        let ckm = self.checksum_map.entry(physical_id).or_default();
        ckm.crc64_xor ^= crc;
        ckm.total_kvs += kvs;
        ckm.total_bytes += bytes;
    }
}

/// Go `utils.SummaryFiles`: the XOR'd CRC and the summed KV and byte counts.
///
/// Go additionally feeds `br/pkg/summary`'s global collectors here; that is
/// process-wide CLI reporting, not part of this package's contract.
fn summary_files(files: &[Arc<File>]) -> (u64, u64, u64) {
    let mut crc = 0u64;
    let mut kvs = 0u64;
    let mut bytes = 0u64;
    for f in files {
        crc ^= f.crc64xor;
        kvs += f.total_kvs;
        bytes += f.total_bytes;
    }
    (crc, kvs, bytes)
}

/// Go `(*ProgressRangeTree).collectRangeFiles`.
fn collect_range_files(
    meta_writer: Option<&mut (dyn MetaWriter + 'static)>,
    item: &ProgressRangeRef,
) -> Result<ChecksumStats, RtreeError> {
    let mut checksum = ChecksumStats::default();
    let Some(writer) = meta_writer else {
        return Ok(checksum);
    };
    // Retain only shared file references across external metadata delivery.
    // Never hold a record lock while calling a sink that can inspect it.
    let files: Vec<_> = {
        let item = item.lock().unwrap();
        item.res
            .tree
            .values()
            .map(|range| range.files.clone())
            .collect()
    };
    for files in files {
        let (crc, kvs, bytes) = summary_files(&files);
        writer.send(&files)?;
        checksum.crc64_xor ^= crc;
        checksum.total_kvs += kvs;
        checksum.total_bytes += bytes;
    }
    Ok(checksum)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use tidb_tablecodec::table_key::{encode_index_seek_key, encode_record_key, RecordHandle};
    use tidb_codec::encode_int;
    use tidb_tablecodec::table_key::gen_table_record_prefix;

    use super::*;

    #[test]
    fn retained_progress_observes_updates_before_completion() {
        let mut tree = ProgressRangeTree::new(None, false);
        let inserted = build_progress_range("a", "d");
        tree.insert(Arc::clone(&inserted)).unwrap();
        let retained = tree.find_contained(b"a", b"d").unwrap().unwrap();
        assert!(Arc::ptr_eq(&inserted, &retained));
        assert!(tree.insert(Arc::clone(&inserted)).is_err());
        assert!(tree.find_contained(b"a", b"e").is_err());
        assert!(tree.find_contained(b"d", b"e").unwrap().is_none());
        tree.find_contained(b"a", b"d")
            .unwrap()
            .unwrap()
            .lock()
            .unwrap()
            .res
            .put(b"a", b"c", Vec::new());
        assert_eq!(
            tree.get_incomplete_ranges().unwrap(),
            vec![rpc_range(b"c", b"d")]
        );
        assert_eq!(
            retained
                .lock()
                .unwrap()
                .res
                .get_incomplete_range(b"a", b"d"),
            vec![rpc_range(b"c", b"d")],
            "a retained Go progress pointer observes later responses"
        );
    }

    #[test]
    fn retained_progress_survives_callbacks_completion_and_replacement() {
        struct InspectSink {
            record: ProgressRangeRef,
            expected: Arc<File>,
        }
        impl MetaWriter for InspectSink {
            fn send(&mut self, files: &[Arc<File>]) -> Result<(), RtreeError> {
                let record = self
                    .record
                    .try_lock()
                    .expect("metadata delivery holds no record lock");
                assert_eq!(record.res.len(), 1);
                assert_eq!(files.len(), 1);
                assert!(Arc::ptr_eq(&files[0], &self.expected));
                Ok(())
            }
        }

        let inserted = build_progress_range_with_physical_id("a", "d", 7);
        let file = get_files(b"a", b"d", &[[3, 5, 11]]).remove(0);
        inserted
            .lock()
            .unwrap()
            .res
            .put(b"a", b"d", vec![Arc::clone(&file)]);
        let mut tree = ProgressRangeTree::new(
            Some(Box::new(InspectSink {
                record: Arc::clone(&inserted),
                expected: file,
            })),
            false,
        );
        tree.insert(Arc::clone(&inserted)).unwrap();
        let retained = tree.find_contained(b"b", b"c").unwrap().unwrap();
        assert!(Arc::ptr_eq(&inserted, &retained));
        let callback_record = Arc::clone(&retained);
        let callbacks = Rc::new(RefCell::new(0));
        let count = Rc::clone(&callbacks);
        tree.set_call_back(move || {
            let mut record = callback_record
                .try_lock()
                .expect("callback holds no record lock");
            // Go reads PhysicalID during deferred deletion, after the callback.
            record.res.physical_id = 8;
            *count.borrow_mut() += 1;
        });
        assert!(tree.get_incomplete_ranges().unwrap().is_empty());
        assert_eq!(*callbacks.borrow(), 1);
        assert!(tree.is_empty());
        assert!(tree.find_contained(b"a", b"d").unwrap().is_none());
        assert_eq!(tree.get_checksum_map().len(), 1);
        assert_eq!(
            tree.get_checksum_map()[&8],
            ChecksumStats {
                crc64_xor: 3,
                total_kvs: 5,
                total_bytes: 11,
            }
        );
        assert_eq!(inserted.lock().unwrap().res.physical_id, 8);

        // A late response still reaches the removed object, never a replacement
        // inserted at the same start key, and cannot publish a second checksum.
        tree.insert(build_progress_range("a", "d")).unwrap();
        let replacement = tree.find_contained(b"a", b"d").unwrap().unwrap();
        assert!(!Arc::ptr_eq(&retained, &replacement));
        retained.lock().unwrap().res.put(b"a", b"b", Vec::new());
        assert_eq!(
            inserted
                .lock()
                .unwrap()
                .res
                .get_incomplete_range(b"a", b"d"),
            vec![rpc_range(b"b", b"d")]
        );
        assert_eq!(
            tree.get_incomplete_ranges().unwrap(),
            vec![rpc_range(b"a", b"d")]
        );
        assert_eq!(*callbacks.borrow(), 1);
        assert_eq!(tree.get_checksum_map()[&8].total_kvs, 5);
        assert!(replacement.lock().unwrap().res.is_empty());
        let alive = Arc::downgrade(&retained);
        drop(retained);
        drop(inserted);
        assert!(alive.upgrade().is_some()); // callback and sink retain the original
        drop(tree);
        assert!(alive.upgrade().is_none());
    }

    #[test]
    fn missing_ranges_are_generated_rpc_messages() {
        let mut tree: RangeTree = RangeTree::new();
        tree.put(b"b", b"c", Vec::new());
        let ranges: Vec<tidb_proto::kvrpcpb::KeyRange> = tree.get_incomplete_range(b"a", b"d");
        let expected = vec![
            tidb_proto::kvrpcpb::KeyRange {
                start_key: b"a".to_vec(),
                end_key: b"b".to_vec(),
            },
            tidb_proto::kvrpcpb::KeyRange {
                start_key: b"c".to_vec(),
                end_key: b"d".to_vec(),
            },
        ];
        assert_eq!(ranges, expected);

        let mut progress = ProgressRangeTree::new(None, false);
        progress
            .insert(Arc::new(Mutex::new(ProgressRange {
                res: tree,
                origin: KeyRange::new(b"a", b"d"),
            })))
            .unwrap();
        let ranges: Vec<tidb_proto::kvrpcpb::KeyRange> = progress.get_incomplete_ranges().unwrap();
        assert_eq!(ranges, expected);
    }

    #[test]
    fn complete_files_survive_shared_ranges_and_failed_metadata_delivery() {
        use tidb_proto::backup::TableMeta;

        struct FailSecondSend {
            sent: Rc<RefCell<Vec<Arc<File>>>>,
        }
        impl MetaWriter for FailSecondSend {
            fn send(&mut self, files: &[Arc<File>]) -> Result<(), RtreeError> {
                let mut sent = self.sent.borrow_mut();
                sent.extend_from_slice(files);
                if sent.len() == 2 {
                    return Err(RtreeError::Meta("send failed".into()));
                }
                Ok(())
            }
        }

        for skip_checksum in [false, true] {
            let sent = Rc::new(RefCell::new(Vec::new()));
            let callbacks = Rc::new(RefCell::new(0));
            let mut progress = ProgressRangeTree::new(
                Some(Box::new(FailSecondSend { sent: sent.clone() })),
                skip_checksum,
            );
            let counter = callbacks.clone();
            progress.set_call_back(move || *counter.borrow_mut() += 1);
            let mut files = Vec::new();
            let mut stats = RangeStatsTree::new();
            for index in 0..2 {
                let file = Arc::new(File {
                    name: format!("{index}_write.sst"),
                    sha256: vec![index as u8; 32],
                    start_key: encode_record_key(
                        &gen_table_record_prefix(1),
                        &RecordHandle::Int(index),
                    ),
                    end_key: encode_record_key(
                        &gen_table_record_prefix(1),
                        &RecordHandle::Int(index + 1),
                    ),
                    start_version: 17,
                    end_version: 23,
                    crc64xor: 7 + index as u64,
                    total_kvs: 11,
                    total_bytes: 13,
                    cf: "write".into(),
                    size: 101,
                    cipher_iv: vec![index as u8; 16],
                    table_metas: vec![TableMeta {
                        physical_id: 1,
                        ..Default::default()
                    }],
                });
                let range =
                    Range::with_files(&file.start_key[..], &file.end_key[..], vec![file.clone()]);
                let mut tree = RangeTree::new_range_tree_with_free_list_g(1);
                assert!(tree.update(range.clone()));
                assert!(Arc::ptr_eq(
                    &tree.get(&file.start_key).unwrap().files[0],
                    &file
                ));
                assert!(stats.insert_range(&range, 13, 11).is_none());
                progress
                    .insert(Arc::new(Mutex::new(ProgressRange {
                        res: tree,
                        origin: range.key_range,
                    })))
                    .unwrap();
                files.push(file);
            }
            let merged = stats.merged_ranges(100, 100);
            assert_eq!(merged.len(), 1);
            assert_eq!(merged[0].range.bytes_and_keys(), (26, 22));
            assert_eq!((merged[0].size, merged[0].count), (26, 22));
            for (actual, expected) in merged[0].files().iter().zip(&files) {
                assert!(Arc::ptr_eq(actual, expected));
            }

            assert_eq!(
                progress.get_incomplete_ranges(),
                Err(RtreeError::Meta("send failed".into()))
            );
            assert_eq!(progress.len(), 2);
            assert!(progress.get_checksum_map().is_empty());
            // Go calls back after each successful range, before committing
            // any deletion/checksum; a later failure retains all ranges.
            assert_eq!(*callbacks.borrow(), 1);
            assert!(progress.get_incomplete_ranges().unwrap().is_empty());
            assert!(progress.is_empty());
            assert_eq!(*callbacks.borrow(), 3);
            let sent = sent.borrow();
            assert_eq!(sent.len(), 4);
            for (index, actual) in sent.iter().enumerate() {
                assert!(Arc::ptr_eq(actual, &files[index % 2]));
            }
            if skip_checksum {
                assert!(progress.get_checksum_map().is_empty());
            } else {
                assert_eq!(
                    progress.get_checksum_map()[&1],
                    ChecksumStats {
                        crc64_xor: 7 ^ 8,
                        total_kvs: 22,
                        total_bytes: 26,
                    }
                );
            }
        }
    }

    fn named(name: &str) -> Vec<Arc<File>> {
        vec![Arc::new(File {
            name: name.to_owned(),
            ..File::default()
        })]
    }

    fn new_range(start: &[u8], end: &[u8]) -> Range {
        Range::new(start, end)
    }

    /// Go `TestRangeTree` (`rtree_test.go`).
    #[test]
    fn range_tree() {
        let mut range_tree: RangeTree = RangeTree::new();
        assert!(range_tree.get(b"").is_none());

        fn assert_incomplete(
            tree: &RangeTree,
            start_key: &[u8],
            end_key: &[u8],
            ranges: &[KeyRange],
        ) {
            let incomplete = tree.get_incomplete_range(start_key, end_key);
            assert_eq!(
                ranges.len(),
                incomplete.len(),
                "{incomplete:?} vs {ranges:?}"
            );
            for (idx, rg) in incomplete.iter().enumerate() {
                assert_eq!(ranges[idx].start_key, rg.start_key, "idx={idx}");
                assert_eq!(ranges[idx].end_key, rg.end_key, "idx={idx}");
            }
        }

        fn assert_all_complete(tree: &RangeTree) {
            for s in 0u16..0xfe {
                for e in (s + 1)..0xff {
                    let start = [u8::try_from(s).expect("in range")];
                    let end = [u8::try_from(e).expect("in range")];
                    assert_incomplete(tree, &start, &end, &[]);
                }
            }
        }

        assert_incomplete(
            &range_tree,
            b"",
            b"b",
            &[KeyRange::new(b"".to_vec(), b"b".to_vec())],
        );
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[KeyRange::new(b"".to_vec(), b"".to_vec())],
        );
        assert_incomplete(
            &range_tree,
            b"b",
            b"",
            &[KeyRange::new(b"b".to_vec(), b"".to_vec())],
        );

        let range0 = new_range(b"", b"a");
        let range_a = new_range(b"a", b"b");
        let range_b = new_range(b"b", b"c");
        let range_c = new_range(b"c", b"d");
        let range_d = new_range(b"d", b"");

        range_tree.update(range_a.clone());
        assert_eq!(1, range_tree.len());
        assert_incomplete(&range_tree, b"a", b"b", &[]);
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[
                KeyRange::new(b"".to_vec(), b"a".to_vec()),
                KeyRange::new(b"b".to_vec(), b"".to_vec()),
            ],
        );
        assert_incomplete(
            &range_tree,
            b"b",
            b"",
            &[KeyRange::new(b"b".to_vec(), b"".to_vec())],
        );

        range_tree.update(range_c.clone());
        assert_eq!(2, range_tree.len());
        assert_incomplete(
            &range_tree,
            b"a",
            b"c",
            &[KeyRange::new(b"b".to_vec(), b"c".to_vec())],
        );
        assert_incomplete(
            &range_tree,
            b"b",
            b"c",
            &[KeyRange::new(b"b".to_vec(), b"c".to_vec())],
        );
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[
                KeyRange::new(b"".to_vec(), b"a".to_vec()),
                KeyRange::new(b"b".to_vec(), b"c".to_vec()),
                KeyRange::new(b"d".to_vec(), b"".to_vec()),
            ],
        );

        assert!(range_tree.get(b"").is_none());
        assert_eq!(Some(&range_a), range_tree.get(b"a"));
        assert!(range_tree.get(b"b").is_none());
        assert_eq!(Some(&range_c), range_tree.get(b"c"));
        assert!(range_tree.get(b"d").is_none());

        range_tree.update(range_b.clone());
        assert_eq!(3, range_tree.len());
        assert_eq!(Some(&range_b), range_tree.get(b"b"));
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[
                KeyRange::new(b"".to_vec(), b"a".to_vec()),
                KeyRange::new(b"d".to_vec(), b"".to_vec()),
            ],
        );

        range_tree.update(range_d.clone());
        assert_eq!(4, range_tree.len());
        assert_eq!(Some(&range_d), range_tree.get(b"d"));
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[KeyRange::new(b"".to_vec(), b"a".to_vec())],
        );

        // No incomplete range at all after inserting range 0.
        range_tree.update(range0);
        assert_eq!(5, range_tree.len());

        // Overwrite range B and C.
        let range_bd = new_range(b"b", b"d");
        range_tree.update(range_bd);
        assert_eq!(4, range_tree.len());
        assert_all_complete(&range_tree);

        // Overwrite range BD; c-d should be empty.
        range_tree.update(range_b);
        assert_eq!(4, range_tree.len());
        assert_incomplete(
            &range_tree,
            b"",
            b"",
            &[KeyRange::new(b"c".to_vec(), b"d".to_vec())],
        );

        range_tree.update(range_c);
        assert_eq!(5, range_tree.len());
        assert_all_complete(&range_tree);
    }

    /// Go `TestRangeTreePutForce` (`rtree_test.go`).
    #[test]
    fn range_tree_put_force() {
        fn check(tree: &RangeTree, expected: &[(&[u8], &[u8], &str)]) {
            assert_eq!(tree.len(), expected.len());
            let mut i = 0;
            tree.ascend(|item| {
                assert_eq!(expected[i].0, item.start_key());
                assert_eq!(expected[i].1, item.end_key());
                assert_eq!(expected[i].2, item.files[0].name);
                i += 1;
                true
            });
        }

        let mut tree: RangeTree = RangeTree::new();
        assert!(tree.put_force(b"aa", b"bb", named("1.sst"), true));
        assert!(tree.put_force(b"ff", b"hh", named("2.sst"), false));
        check(&tree, &[(b"aa", b"bb", "1.sst"), (b"ff", b"hh", "2.sst")]);

        // Put with force.
        assert!(tree.put_force(b"a", b"ab", named("3.sst"), true));
        check(&tree, &[(b"a", b"ab", "3.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(tree.put_force(b"aaa", b"abc", named("4.sst"), true));
        check(&tree, &[(b"aaa", b"abc", "4.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(tree.put_force(b"aaaa", b"aaab", named("5.sst"), true));
        check(
            &tree,
            &[(b"aaaa", b"aaab", "5.sst"), (b"ff", b"hh", "2.sst")],
        );
        assert!(tree.put_force(b"aa", b"bb", named("6.sst"), true));
        check(&tree, &[(b"aa", b"bb", "6.sst"), (b"ff", b"hh", "2.sst")]);

        // Put without force.
        assert!(!tree.put_force(b"f", b"fh", named("7.sst"), false));
        check(&tree, &[(b"aa", b"bb", "6.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(!tree.put_force(b"fff", b"fhi", named("8.sst"), false));
        check(&tree, &[(b"aa", b"bb", "6.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(!tree.put_force(b"ffff", b"fffh", named("9.sst"), false));
        check(&tree, &[(b"aa", b"bb", "6.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(!tree.put_force(b"ff", b"hh", named("10.sst"), false));
        check(&tree, &[(b"aa", b"bb", "6.sst"), (b"ff", b"hh", "2.sst")]);

        // Put with force bound.
        assert!(tree.put_force(b"aa", b"ab", named("11.sst"), true));
        check(&tree, &[(b"aa", b"ab", "11.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(tree.put_force(b"aaa", b"ab", named("12.sst"), true));
        check(&tree, &[(b"aaa", b"ab", "12.sst"), (b"ff", b"hh", "2.sst")]);

        // Put without force bound.
        assert!(!tree.put_force(b"ff", b"fh", named("13.sst"), false));
        check(&tree, &[(b"aaa", b"ab", "12.sst"), (b"ff", b"hh", "2.sst")]);
        assert!(!tree.put_force(b"fh", b"hh", named("14.sst"), false));
        check(&tree, &[(b"aaa", b"ab", "12.sst"), (b"ff", b"hh", "2.sst")]);

        // Put outside the bound.
        assert!(tree.put_force(b"ab", b"abc", named("15.sst"), true));
        check(
            &tree,
            &[
                (b"aaa", b"ab", "12.sst"),
                (b"ab", b"abc", "15.sst"),
                (b"ff", b"hh", "2.sst"),
            ],
        );
        assert!(tree.put_force(b"aa", b"aaa", named("16.sst"), true));
        check(
            &tree,
            &[
                (b"aa", b"aaa", "16.sst"),
                (b"aaa", b"ab", "12.sst"),
                (b"ab", b"abc", "15.sst"),
                (b"ff", b"hh", "2.sst"),
            ],
        );
        assert!(tree.put_force(b"hh", b"hi", named("17.sst"), false));
        check(
            &tree,
            &[
                (b"aa", b"aaa", "16.sst"),
                (b"aaa", b"ab", "12.sst"),
                (b"ab", b"abc", "15.sst"),
                (b"ff", b"hh", "2.sst"),
                (b"hh", b"hi", "17.sst"),
            ],
        );
        assert!(tree.put_force(b"ef", b"ff", named("18.sst"), false));
        check(
            &tree,
            &[
                (b"aa", b"aaa", "16.sst"),
                (b"aaa", b"ab", "12.sst"),
                (b"ab", b"abc", "15.sst"),
                (b"ef", b"ff", "18.sst"),
                (b"ff", b"hh", "2.sst"),
                (b"hh", b"hi", "17.sst"),
            ],
        );
    }

    /// Go `TestRangeIntersect` (`rtree_test.go`).
    #[test]
    fn range_intersect() {
        let rg = new_range(b"a", b"c");

        assert_eq!(
            Some((b"a".to_vec(), b"c".to_vec())),
            rg.key_range.intersect(b"", b"")
        );
        assert_eq!(None, rg.key_range.intersect(b"", b"a"));
        assert_eq!(
            Some((b"a".to_vec(), b"b".to_vec())),
            rg.key_range.intersect(b"", b"b")
        );
        assert_eq!(
            Some((b"a".to_vec(), b"b".to_vec())),
            rg.key_range.intersect(b"a", b"b")
        );
        assert_eq!(
            Some((b"aa".to_vec(), b"b".to_vec())),
            rg.key_range.intersect(b"aa", b"b")
        );
        assert_eq!(
            Some((b"b".to_vec(), b"c".to_vec())),
            rg.key_range.intersect(b"b", b"c")
        );
        assert_eq!(None, rg.key_range.intersect(b"", &[1]));
        assert_eq!(None, rg.key_range.intersect(b"c", b""));
    }

    /// Go `BenchmarkRangeTreeUpdate`, executed for a fixed iteration count.
    #[test]
    #[ignore = "Go BenchmarkRangeTreeUpdate workload; run explicitly"]
    fn benchmark_range_tree_update() {
        let mut tree = RangeTree::new();
        for i in 0..100_000 {
            assert!(tree.update(Range::new(
                format!("{i:20}").into_bytes(),
                format!("{:20}", i + 1).into_bytes()
            )));
        }
        assert_eq!(tree.len(), 100_000);
        assert!(tree
            .get_incomplete_range(
                format!("{:20}", 0).as_bytes(),
                format!("{:20}", 100_000).as_bytes()
            )
            .is_empty());
    }

    fn encode_table_record(prefix: &[u8], row_id: u64) -> Vec<u8> {
        encode_record_key(
            prefix,
            &RecordHandle::Int(i64::try_from(row_id).expect("row id fits")),
        )
    }

    /// Go `makeEncodeKeyspacedTableRecord(1)`: `tikv.NewCodecV2(ModeTxn,
    /// KeyspaceMeta{Id: 1}).EncodeKey(...)` prefixes the key with the txn mode
    /// byte and the three-byte big-endian keyspace id.
    fn encode_keyspaced_table_record(prefix: &[u8], row_id: u64) -> Vec<u8> {
        let mut key = vec![b'x', 0, 0, 1];
        key.extend_from_slice(&encode_table_record(prefix, row_id));
        key
    }

    /// Go `TestRangeTreeMerge` (`rtree_test.go`), both sub-tests.
    #[test]
    fn range_tree_merge() {
        for encode in [
            encode_table_record as fn(&[u8], u64) -> Vec<u8>,
            encode_keyspaced_table_record,
        ] {
            let mut range_tree: RangeStatsTree = RangeStatsTree::new();
            let table_prefix = gen_table_record_prefix(1);
            for i in 0u64..10000 {
                range_tree.insert_range(
                    &Range::with_files(
                        encode(&table_prefix, i),
                        encode(&table_prefix, i + 1),
                        vec![Arc::new(File {
                            name: format!("{i:20}"),
                            total_kvs: 1,
                            total_bytes: 1,
                            ..File::default()
                        })],
                    ),
                    i,
                    0,
                );
            }
            let sorted_ranges = range_tree.merged_ranges(10, 10);
            assert_eq!(1000, sorted_ranges.len());
            for (i, rg) in sorted_ranges.iter().enumerate() {
                let i = u64::try_from(i).expect("index fits");
                assert_eq!(encode(&table_prefix, i * 10), rg.start_key());
                assert_eq!(encode(&table_prefix, (i + 1) * 10), rg.end_key());
                assert_eq!(i * 10 * 10 + 45, rg.size);
                assert_eq!(10, rg.files().len());
                for (j, file) in rg.files().iter().enumerate() {
                    let j = u64::try_from(j).expect("index fits");
                    assert_eq!(format!("{:20}", i * 10 + j), file.name);
                    assert_eq!(1, file.total_kvs);
                    assert_eq!(1, file.total_bytes);
                }
            }
        }
    }

    #[test]
    fn merged_file_counters_wrap_like_go_uint64() {
        let prefix = gen_table_record_prefix(1);
        let mut tree = RangeStatsTree::new();
        for (index, amount) in [u64::MAX, 2].into_iter().enumerate() {
            let index = index as u64;
            let range = Range::with_files(
                encode_table_record(&prefix, index),
                encode_table_record(&prefix, index + 1),
                vec![Arc::new(File {
                    total_bytes: amount,
                    total_kvs: amount,
                    ..Default::default()
                })],
            );
            tree.insert_range(&range, amount, amount);
        }
        let merged = tree.merged_ranges(1, 1);
        assert_eq!(merged.len(), 1);
        assert_eq!((merged[0].size, merged[0].count), (1, 1));
        assert_eq!(merged[0].range.bytes_and_keys(), (1, 1));
    }

    /// Go `FuzzMerge` (`merge_fuzz_test.go`), driven by its seed corpus.
    ///
    /// The Go fuzz target has no assertion beyond "does not panic"; the seed
    /// corpus is the single `f.Add` pair in the source (there is no checked-in
    /// `testdata/fuzz` directory for this target).
    #[test]
    fn fuzz_merge_seed_corpus() {
        let base_key_a = encode_index_seek_key(42, 1, &[]);
        let base_key_b = encode_index_seek_key(42, 1, &[]);
        let seed_corpus = vec![(base_key_a, base_key_b)];
        for (a, b) in seed_corpus {
            let one = vec![Arc::new(File {
                total_kvs: 1,
                total_bytes: 1,
                ..File::default()
            })];
            let left = RangeStats {
                range: Range::with_files(a, Vec::<u8>::new(), one.clone()),
                size: 0,
                count: 0,
            };
            let right = RangeStats {
                range: Range::with_files(b, Vec::<u8>::new(), one),
                size: 0,
                count: 0,
            };
            // Both keys address index 1 of table 42, so the merge is allowed.
            assert!(needs_merge(&left, &right, 42, 42));
        }
    }

    fn rpc_range(start: &[u8], end: &[u8]) -> kvrpcpb::KeyRange {
        kvrpcpb::KeyRange {
            start_key: start.to_vec(),
            end_key: end.to_vec(),
        }
    }

    fn build_progress_range(start_key: &str, end_key: &str) -> ProgressRangeRef {
        Arc::new(Mutex::new(ProgressRange {
            res: RangeTree::new(),
            origin: KeyRange::new(start_key.as_bytes(), end_key.as_bytes()),
        }))
    }

    fn build_progress_range_with_physical_id(
        start_key: &str,
        end_key: &str,
        physical_id: i64,
    ) -> ProgressRangeRef {
        let pr = build_progress_range(start_key, end_key);
        pr.lock().unwrap().res.physical_id = physical_id;
        pr
    }

    /// Go `TestProgressRangeTree` (`rtree_test.go`).
    #[test]
    fn progress_range_tree() {
        let mut pr_tree: ProgressRangeTree = ProgressRangeTree::new(None, false);

        assert!(pr_tree.insert(build_progress_range("aa", "cc")).is_ok());
        assert!(pr_tree.insert(build_progress_range("bb", "cc")).is_err());
        assert!(pr_tree.insert(build_progress_range("bb", "dd")).is_err());
        assert!(pr_tree.insert(build_progress_range("cc", "dd")).is_ok());
        assert!(pr_tree.insert(build_progress_range("ee", "ff")).is_ok());

        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(rpc_range(b"aa", b"cc"), ranges[0]);
        assert_eq!(rpc_range(b"cc", b"dd"), ranges[1]);
        assert_eq!(rpc_range(b"ee", b"ff"), ranges[2]);

        let put = |tree: &mut ProgressRangeTree, s: &[u8], e: &[u8]| {
            let pr = tree
                .find_contained(s, e)
                .expect("contained")
                .expect("found");
            pr.lock().unwrap().res.put(s, e, Vec::new());
        };

        put(&mut pr_tree, b"aaa", b"b");
        put(&mut pr_tree, b"cc", b"dd");

        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(rpc_range(b"aa", b"aaa"), ranges[0]);
        assert_eq!(rpc_range(b"b", b"cc"), ranges[1]);
        assert_eq!(rpc_range(b"ee", b"ff"), ranges[2]);

        put(&mut pr_tree, b"aa", b"aaa");
        put(&mut pr_tree, b"b", b"cc");
        put(&mut pr_tree, b"ee", b"ff");

        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(0, ranges.len());
    }

    /// Go `TestProgreeRangeTreeCallBack` (`rtree_test.go`).
    ///
    /// Go keeps `pr` as a pointer across the tree deletion that completes it,
    /// so the last two `Put`s land on an object the tree no longer holds.
    /// The retained shared handle keeps that same object alive in Rust.
    #[test]
    fn progress_range_tree_call_back() {
        let mut pr_tree: ProgressRangeTree = ProgressRangeTree::new(None, false);

        assert!(pr_tree.insert(build_progress_range("a", "b")).is_ok());
        assert!(pr_tree.insert(build_progress_range("c", "d")).is_ok());
        assert!(pr_tree.insert(build_progress_range("e", "f")).is_ok());

        let complete_count = Rc::new(RefCell::new(0usize));
        let counter = Rc::clone(&complete_count);
        pr_tree.set_call_back(move || *counter.borrow_mut() += 1);

        let pr = pr_tree
            .find_contained(b"a", b"b")
            .expect("contained")
            .expect("found");
        pr.lock().unwrap().res.put(b"a", b"aa", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(0, *complete_count.borrow());
        assert_eq!(rpc_range(b"aa", b"b"), ranges[0]);
        assert_eq!(rpc_range(b"c", b"d"), ranges[1]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[2]);

        pr.lock().unwrap().res.put(b"a", b"ab", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(0, *complete_count.borrow());
        assert_eq!(rpc_range(b"ab", b"b"), ranges[0]);
        assert_eq!(rpc_range(b"c", b"d"), ranges[1]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[2]);

        // Completion drops the tree's reference; `pr` still owns the same record.
        pr.lock().unwrap().res.put(b"ab", b"b", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);

        pr.lock().unwrap().res.put(b"a", b"abc", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);

        pr.lock().unwrap().res.put(b"cc", b"cd", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("no meta writer");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);
    }

    /// A [`MetaWriter`] that records what a real `metautil.MetaWriter` would have
    /// serialized into object storage.
    #[derive(Default)]
    struct RecordingSink {
        sent: Rc<RefCell<Vec<Vec<Arc<File>>>>>,
    }

    impl MetaWriter for RecordingSink {
        fn send(&mut self, files: &[Arc<File>]) -> Result<(), RtreeError> {
            self.sent.borrow_mut().push(files.to_vec());
            Ok(())
        }
    }

    fn get_files(start_key: &[u8], end_key: &[u8], checksums: &[[u64; 3]]) -> Vec<Arc<File>> {
        checksums
            .iter()
            .map(|checksum| {
                Arc::new(File {
                    start_key: start_key.to_vec(),
                    end_key: end_key.to_vec(),
                    crc64xor: checksum[0],
                    total_kvs: checksum[1],
                    total_bytes: checksum[2],
                    ..File::default()
                })
            })
            .collect()
    }

    /// Go `TestProgreeRangeTreeCallBack2` (`rtree_test.go`).
    ///
    /// Go drives a real `metautil.MetaWriter` over a local-storage backend; the
    /// [`MetaWriter`] narrowing replaces it with a recorder. Every assertion the
    /// Go test makes is about the checksum map, which is unaffected.
    #[test]
    fn progress_range_tree_call_back2() {
        let sent = Rc::new(RefCell::new(Vec::new()));
        let sink = RecordingSink {
            sent: Rc::clone(&sent),
        };
        let mut pr_tree: ProgressRangeTree = ProgressRangeTree::new(Some(Box::new(sink)), false);

        assert!(pr_tree
            .insert(build_progress_range_with_physical_id("a", "b", 1))
            .is_ok());
        assert!(pr_tree
            .insert(build_progress_range_with_physical_id("c", "d", 2))
            .is_ok());
        assert!(pr_tree
            .insert(build_progress_range_with_physical_id("e", "f", 3))
            .is_ok());

        let complete_count = Rc::new(RefCell::new(0usize));
        let counter = Rc::clone(&complete_count);
        pr_tree.set_call_back(move || *counter.borrow_mut() += 1);

        let pr = pr_tree
            .find_contained(b"a", b"b")
            .expect("contained")
            .expect("found");
        pr.lock()
            .unwrap()
            .res
            .put(b"a", b"aa", get_files(b"a", b"aa", &[[1, 1, 1], [2, 2, 2]]));
        let ranges = pr_tree.get_incomplete_ranges().expect("recording sink");
        assert_eq!(0, *complete_count.borrow());
        assert_eq!(rpc_range(b"aa", b"b"), ranges[0]);
        assert_eq!(rpc_range(b"c", b"d"), ranges[1]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[2]);

        pr.lock()
            .unwrap()
            .res
            .put(b"a", b"ab", get_files(b"a", b"ab", &[[3, 3, 3], [4, 4, 4]]));
        let ranges = pr_tree.get_incomplete_ranges().expect("recording sink");
        assert_eq!(0, *complete_count.borrow());
        assert_eq!(rpc_range(b"ab", b"b"), ranges[0]);
        assert_eq!(rpc_range(b"c", b"d"), ranges[1]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[2]);

        pr.lock()
            .unwrap()
            .res
            .put(b"ab", b"b", get_files(b"ab", b"b", &[[5, 5, 5], [6, 6, 6]]));
        let ranges = pr_tree.get_incomplete_ranges().expect("recording sink");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);
        let cksm = pr_tree.get_checksum_map();
        assert_eq!(1, cksm.len());
        let checksum = cksm[&1];
        assert_eq!(3 ^ 4 ^ 5 ^ 6, checksum.crc64_xor);
        assert_eq!(3 + 4 + 5 + 6, checksum.total_kvs);
        assert_eq!(3 + 4 + 5 + 6, checksum.total_bytes);
        assert_eq!(2, sent.borrow().len());

        pr.lock().unwrap().res.put(b"a", b"abc", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("recording sink");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);

        pr.lock().unwrap().res.put(b"cc", b"cd", Vec::new());
        let ranges = pr_tree.get_incomplete_ranges().expect("recording sink");
        assert_eq!(1, *complete_count.borrow());
        assert_eq!(rpc_range(b"c", b"d"), ranges[0]);
        assert_eq!(rpc_range(b"e", b"f"), ranges[1]);
    }

    /// Go's `encodeTableRecord` helper leans on `codec.EncodeInt`; this keeps
    /// the import honest when the record encoder changes shape.
    #[test]
    fn table_record_prefix_is_encode_int_framed() {
        let mut expect = vec![b't'];
        encode_int(&mut expect, 1);
        expect.extend_from_slice(b"_r");
        assert_eq!(expect, gen_table_record_prefix(1));
    }
}
