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

//! Go `pkg/statistics/histogram.go`'s `MergePartTopNAndHistToGlobal`
//! (a17d9ca1220): the combined TopN + histogram merge of partition stats
//! into global stats.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;

use chrono::TimeZone;
use tidb_charset::Collation;
use tidb_datatype::{Datum, DatumValueError, FieldType, FieldTypeCode};
use tidb_generic::BoundedMinHeap;
use tidb_sqlkiller::SqlKiller;

use super::{compare_histogram_bound, Histogram};
use crate::cmsketch::{TopN, TopNEntry};
use crate::cmsketch_util::{top_n_meta_to_datum, TopNDecodeError};
use crate::scalar_geometry::calc_fraction_from_datums;

/// Why [`merge_part_top_n_and_hist_to_global`] failed.
#[derive(Debug)]
pub enum GlobalMergeError {
    /// Go `killer.HandleSignal()`.
    Killed(tidb_terror::TerrorError),
    /// A datum comparison failed.
    Datum(DatumValueError),
    /// A TopN value did not decode.
    Decode(TopNDecodeError),
    /// Go `codec.EncodeKey` of a bound failed.
    Encode(tidb_codec::CodecError),
    /// Go's `errors.Errorf` guards.
    Other(String),
}

impl fmt::Display for GlobalMergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Killed(error) => error.fmt(f),
            Self::Datum(error) => error.fmt(f),
            Self::Decode(error) => error.fmt(f),
            Self::Encode(error) => error.fmt(f),
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for GlobalMergeError {}

impl From<DatumValueError> for GlobalMergeError {
    fn from(error: DatumValueError) -> Self {
        Self::Datum(error)
    }
}

impl From<TopNDecodeError> for GlobalMergeError {
    fn from(error: TopNDecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<tidb_codec::CodecError> for GlobalMergeError {
    fn from(error: tidb_codec::CodecError) -> Self {
        Self::Encode(error)
    }
}

/// Go `Datum.Compare(tc, other, collate.GetBinaryCollator())`.
fn cmp_bounds(a: &Datum, b: &Datum) -> Result<Ordering, GlobalMergeError> {
    Ok(compare_histogram_bound(a, b, Collation::Binary)?)
}

fn handle_signal(killer: &SqlKiller) -> Result<(), GlobalMergeError> {
    killer
        .handle_signal()
        .map_or(Ok(()), |error| Err(GlobalMergeError::Killed(error)))
}

/// Go `codec.EncodeKey(tz, buf, d)`.
fn encode_key<TZ: TimeZone + 'static>(
    timezone: Option<&TZ>,
    datum: &Datum,
) -> Result<Vec<u8>, GlobalMergeError> {
    let encoder = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled());
    Ok(match timezone {
        Some(timezone) => encoder.encode_key_in_timezone(timezone, std::slice::from_ref(datum))?,
        None => encoder.encode_key(std::slice::from_ref(datum))?,
    })
}

/// Go `bucketRef`: one partition bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BucketRef {
    hist_idx: u16,
    bucket_idx: u16,
}

/// Go `bucketMergeEntry`: one partition's current head in the k-way merge,
/// its upper bound cached.
#[derive(Clone, Debug)]
struct BucketMergeEntry {
    upper: Datum,
    hist_idx: u16,
    bucket_idx: u16,
}

/// Go `bucketMergeHeap`: a min-heap over the heads keyed by upper bound,
/// sifted exactly as Go's so equal uppers surface in Go's order.
struct BucketMergeHeap {
    entries: Vec<BucketMergeEntry>,
}

impl BucketMergeHeap {
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn less(&self, i: usize, j: usize) -> Result<bool, GlobalMergeError> {
        Ok(cmp_bounds(&self.entries[i].upper, &self.entries[j].upper)? == Ordering::Less)
    }

    fn up(&mut self, mut j: usize) -> Result<(), GlobalMergeError> {
        loop {
            // Go `i := (j - 1) / 2` truncates toward zero, so the root is
            // its own parent.
            let i = j.saturating_sub(1) / 2;
            if i == j || !self.less(j, i)? {
                break;
            }
            self.entries.swap(i, j);
            j = i;
        }
        Ok(())
    }

    fn down(&mut self, i0: usize, n: usize) -> Result<(), GlobalMergeError> {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(j2, j1)? {
                j = j2;
            }
            if !self.less(j, i)? {
                break;
            }
            self.entries.swap(i, j);
            i = j;
        }
        Ok(())
    }

    fn push_entry(&mut self, entry: BucketMergeEntry) -> Result<(), GlobalMergeError> {
        self.entries.push(entry);
        self.up(self.entries.len() - 1)
    }

    fn pop_min(&mut self) -> Result<BucketMergeEntry, GlobalMergeError> {
        let n = self.entries.len() - 1;
        self.entries.swap(0, n);
        self.down(0, n)?;
        Ok(self.entries.pop().expect("a non-empty heap"))
    }

    fn init_heap(&mut self) -> Result<(), GlobalMergeError> {
        let n = self.entries.len();
        for i in (0..n / 2).rev() {
            self.down(i, n)?;
        }
        Ok(())
    }

    fn peek(&self) -> Option<&BucketMergeEntry> {
        self.entries.first()
    }
}

/// Go `topNCursor`: the compacted partition TopN entries.
struct TopNCursor {
    entries: Vec<TopNEntry>,
    i: usize,
}

impl TopNCursor {
    fn valid(&self) -> bool {
        self.i < self.entries.len()
    }

    fn peek_encoded(&self) -> &[u8] {
        &self.entries[self.i].encoded
    }

    fn next(&mut self) -> TopNEntry {
        let entry = self.entries[self.i].clone();
        self.i += 1;
        entry
    }
}

/// Go `bucketGroupCursor`: the partition buckets in upper-bound order, one
/// same-upper group at a time; every popped ref lands in `sorted_refs`.
struct BucketGroupCursor<'h, TZ> {
    heap: BucketMergeHeap,
    hists: &'h [Option<&'h Histogram>],
    timezone: Option<&'h TZ>,
    sorted_refs: Vec<BucketRef>,
    is_index: bool,
}

impl<'h, TZ: TimeZone + 'static> BucketGroupCursor<'h, TZ> {
    /// Go `newBucketGroupCursor`.
    fn new(
        timezone: Option<&'h TZ>,
        hists: &'h [Option<&'h Histogram>],
        total_buckets: usize,
        is_index: bool,
    ) -> Result<Self, GlobalMergeError> {
        let mut cursor = Self {
            heap: BucketMergeHeap {
                entries: Vec::with_capacity(hists.len()),
            },
            hists,
            timezone,
            sorted_refs: Vec::with_capacity(total_buckets),
            is_index,
        };
        for (hi, hist) in hists.iter().enumerate() {
            if hist.is_none() {
                continue;
            }
            if let Some(entry) = cursor.first_non_empty_bucket(hi as u16, 0) {
                cursor.heap.entries.push(entry);
            }
        }
        cursor.heap.init_heap()?;
        Ok(cursor)
    }

    fn valid(&self) -> bool {
        self.heap.len() > 0
    }

    fn peek_upper(&self) -> &Datum {
        &self.heap.peek().expect("a valid cursor").upper
    }

    /// Go `firstNonEmptyBucket`: the first bucket from `start_idx` with a
    /// positive mass.
    fn first_non_empty_bucket(&self, hist_idx: u16, start_idx: usize) -> Option<BucketMergeEntry> {
        let h = self.hists[hist_idx as usize].expect("a present histogram");
        for bi in start_idx..h.len() {
            let mut count = h.buckets[bi].count;
            if bi > 0 {
                count -= h.buckets[bi - 1].count;
            }
            if count > 0 {
                return Some(BucketMergeEntry {
                    hist_idx,
                    bucket_idx: bi as u16,
                    upper: h.buckets[bi].upper_bound.clone(),
                });
            }
        }
        None
    }

    /// Go `advance`.
    fn advance(&mut self) -> Result<BucketMergeEntry, GlobalMergeError> {
        let entry = self.heap.pop_min()?;
        self.sorted_refs.push(BucketRef {
            hist_idx: entry.hist_idx,
            bucket_idx: entry.bucket_idx,
        });
        if let Some(next) =
            self.first_non_empty_bucket(entry.hist_idx, entry.bucket_idx as usize + 1)
        {
            self.heap.push_entry(next)?;
        }
        Ok(entry)
    }

    /// Go `nextGroup`: consumes every bucket at the current minimum upper,
    /// answering their summed Repeat and, when asked, the upper's TopN
    /// encoding.
    fn next_group(
        &mut self,
        need_encoded: bool,
    ) -> Result<(Option<Vec<u8>>, u64), GlobalMergeError> {
        let first = self.advance()?;
        let mut sum_repeat = self.hists[first.hist_idx as usize]
            .expect("present")
            .buckets[first.bucket_idx as usize]
            .repeat as u64;
        while let Some(head) = self.heap.peek() {
            if cmp_bounds(&head.upper, &first.upper)? != Ordering::Equal {
                break;
            }
            let entry = self.advance()?;
            sum_repeat = sum_repeat.wrapping_add(
                self.hists[entry.hist_idx as usize]
                    .expect("present")
                    .buckets[entry.bucket_idx as usize]
                    .repeat as u64,
            );
        }
        if !need_encoded {
            return Ok((None, sum_repeat));
        }
        if self.is_index {
            return Ok((Some(super::datum_bytes(&first.upper).to_vec()), sum_repeat));
        }
        Ok((Some(encode_key(self.timezone, &first.upper)?), sum_repeat))
    }
}

/// Go `topNCandidate`.
#[derive(Clone, Debug)]
struct TopNCandidate {
    encoded: Vec<u8>,
    total_count: u64,
    repeat_count: u64,
}

/// Go `flattenSortedTopN` (step 1a): every partition TopN entry, sorted the
/// way Pass 1 walks them and compacted to one entry per value with the
/// counts summed.
fn flatten_sorted_top_n<TZ: TimeZone + 'static>(
    timezone: Option<&TZ>,
    top_ns: &[Option<&TopN>],
    field_type: &FieldType,
    is_index: bool,
) -> Result<Vec<TopNEntry>, GlobalMergeError> {
    let mut all_top_n = Vec::new();
    for top_n in top_ns.iter().flatten() {
        for entry in top_n.entries() {
            all_top_n.push(TopNEntry {
                encoded: entry.encoded.clone(),
                count: entry.count,
            });
        }
    }
    sort_top_n_entries(timezone, &mut all_top_n, field_type, is_index)?;
    let mut compacted: Vec<TopNEntry> = Vec::with_capacity(all_top_n.len());
    for entry in all_top_n {
        match compacted.last_mut() {
            Some(last) if last.encoded == entry.encoded => {
                last.count = last.count.wrapping_add(entry.count)
            }
            _ => compacted.push(entry),
        }
    }
    Ok(compacted)
}

/// Go `sortTopNEntries`: encoded byte order, except ENUM, SET and BIT
/// columns, which encode numerically but compare otherwise and so sort by
/// their decoded values with the encoded key as the tie-break.
fn sort_top_n_entries<TZ: TimeZone + 'static>(
    timezone: Option<&TZ>,
    all_top_n: &mut [TopNEntry],
    field_type: &FieldType,
    is_index: bool,
) -> Result<(), GlobalMergeError> {
    let byte_ordered = is_index
        || !matches!(
            field_type.code(),
            FieldTypeCode::Enum | FieldTypeCode::Set | FieldTypeCode::Bit
        );
    if byte_ordered {
        all_top_n.sort_by(|a, b| a.encoded.cmp(&b.encoded));
        return Ok(());
    }
    let mut datums: HashMap<Vec<u8>, Datum> = HashMap::with_capacity(all_top_n.len());
    for entry in all_top_n.iter() {
        if datums.contains_key(&entry.encoded) {
            continue;
        }
        let datum = top_n_meta_to_datum(&entry.encoded, field_type, false, timezone)?;
        datums.insert(entry.encoded.clone(), datum);
    }
    let mut cmp_err = None;
    all_top_n.sort_by(|a, b| {
        let (da, db) = (&datums[&a.encoded], &datums[&b.encoded]);
        match cmp_bounds(da, db) {
            Ok(Ordering::Equal) => a.encoded.cmp(&b.encoded),
            Ok(ordering) => ordering,
            Err(error) => {
                cmp_err = Some(error);
                Ordering::Equal
            }
        }
    });
    cmp_err.map_or(Ok(()), Err)
}

/// Go `sumPartitionTotals` (step 1b).
fn sum_partition_totals(hists: &[Option<&Histogram>]) -> (i64, i64, i64, usize) {
    let (mut tot_hist_count, mut tot_null, mut tot_col_size, mut total_buckets) =
        (0_i64, 0_i64, 0_i64, 0_usize);
    for hist in hists.iter().flatten() {
        tot_col_size = tot_col_size.wrapping_add(hist.tot_col_size);
        tot_null = tot_null.wrapping_add(hist.null_count);
        let hist_len = hist.len();
        total_buckets += hist_len;
        if hist_len > 0 {
            tot_hist_count = tot_hist_count.wrapping_add(hist.buckets[hist_len - 1].count);
        }
    }
    (tot_hist_count, tot_null, tot_col_size, total_buckets)
}

/// Go `selectGlobalTopN` (step 1d): the global TopN (dropping singletons
/// when more candidates competed than slots and the size is the analyze
/// default), the promoted values, and their summed bucket Repeats.
fn select_global_top_n<F: Fn(&TopNCandidate, &TopNCandidate) -> isize>(
    top_n_heap: &BoundedMinHeap<TopNCandidate, F>,
    num_top_n: u32,
    num_candidates: usize,
) -> (Option<TopN>, HashSet<Vec<u8>>, i64) {
    let mut top_n_slice = top_n_heap.to_sorted_slice();
    let default_num_top_n =
        tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.load(std::sync::atomic::Ordering::SeqCst);
    if u64::from(num_top_n) == default_num_top_n && num_candidates > num_top_n as usize {
        top_n_slice.retain(|entry| entry.total_count >= 2);
    }
    let mut global_top_n_map = HashSet::new();
    let mut promoted_repeats = 0_i64;
    if top_n_slice.is_empty() {
        return (None, global_top_n_map, promoted_repeats);
    }
    let mut global_top_n = TopN::new(num_top_n as usize);
    for entry in &top_n_slice {
        global_top_n.append(&entry.encoded, entry.total_count);
        global_top_n_map.insert(entry.encoded.clone());
        promoted_repeats = promoted_repeats.wrapping_add(entry.repeat_count as i64);
    }
    // The heap orders by count, but TopN's consumers assume encoded order.
    global_top_n.sort();
    (Some(global_top_n), global_top_n_map, promoted_repeats)
}

/// Go `collectVirtualTopN` (step 1e): the TopN values left out of the
/// global TopN, and their total count.
fn collect_virtual_top_n(
    all_top_n: Vec<TopNEntry>,
    global_top_n_map: &HashSet<Vec<u8>>,
) -> (Vec<TopNEntry>, i64) {
    let mut total_count = 0_i64;
    let virtual_hist_top_n: Vec<TopNEntry> = all_top_n
        .into_iter()
        .filter(|entry| !global_top_n_map.contains(&entry.encoded) && entry.count != 0)
        .inspect(|entry| total_count = total_count.wrapping_add(entry.count as i64))
        .collect();
    (virtual_hist_top_n, total_count)
}

/// Go `MergePartTopNAndHistToGlobal`: merges partition TopN lists and
/// histograms into one global TopN and histogram with two sorted
/// merge-walks.
///
/// Pass 1 walks the compacted partition TopN entries against the partition
/// buckets k-way-merged by upper bound; each unique value's TopN counts plus
/// bucket Repeats compete for the global TopN. Pass 2 walks the bucket refs
/// plus the non-promoted TopN values (as virtual single-value buckets) into
/// an equi-depth global histogram; a group whose upper is a global TopN
/// value has its Repeat owned by the TopN.
///
/// # Errors
///
/// The statement was killed, a bound did not compare or encode, a TopN
/// value did not decode, or Go's size guards.
#[allow(clippy::too_many_arguments)]
pub fn merge_part_top_n_and_hist_to_global<TZ: TimeZone + 'static>(
    timezone: Option<&TZ>,
    killer: &SqlKiller,
    top_ns: &[Option<&TopN>],
    hists: &[Option<&Histogram>],
    field_type: &FieldType,
    num_top_n: u32,
    exp_bucket_number: i64,
    is_index: bool,
) -> Result<(Option<TopN>, Histogram), GlobalMergeError> {
    debug_assert!(exp_bucket_number > 0, "expBucketNumber must be positive");
    if hists.len() > usize::from(u16::MAX) {
        return Err(GlobalMergeError::Other(format!(
            "MergePartTopNAndHistToGlobal: too many partition histograms ({} > {})",
            hists.len(),
            u16::MAX
        )));
    }
    let mut first_hist = None;
    for hist in hists.iter().flatten() {
        if hist.len() > usize::from(u16::MAX) {
            return Err(GlobalMergeError::Other(format!(
                "MergePartTopNAndHistToGlobal: partition histogram has too many buckets ({} > {})",
                hist.len(),
                u16::MAX
            )));
        }
        if first_hist.is_none() {
            first_hist = Some(*hist);
        }
    }
    let Some(first_hist) = first_hist else {
        return Err(GlobalMergeError::Other(
            "MergePartTopNAndHistToGlobal: no partition histograms provided".into(),
        ));
    };

    // Pass 1. 1a: the compacted partition TopN entries.
    let all_top_n = flatten_sorted_top_n(timezone, top_ns, field_type, is_index)?;
    // 1b: partition totals and the bucket-group cursor.
    let (mut tot_hist_count, tot_null, tot_col_size, total_buckets) = sum_partition_totals(hists);
    let mut bucket_cur = BucketGroupCursor::new(timezone, hists, total_buckets, is_index)?;
    let mut top_n_cur = TopNCursor {
        entries: all_top_n,
        i: 0,
    };

    if !top_n_cur.valid() && !bucket_cur.valid() {
        return Ok((
            None,
            Histogram::with_bound_type_size(
                first_hist.id,
                0,
                tot_null,
                first_hist.last_update_version,
                first_hist.bound_type_size(),
                0,
                tot_col_size,
            ),
        ));
    }

    // 1c: merge-walk both cursors; each unique value is one candidate with
    // its TopN counts plus the bucket Repeats at that upper.
    let mut top_n_heap = BoundedMinHeap::new(
        num_top_n as isize,
        Some(
            |a: &TopNCandidate, b: &TopNCandidate| match a.total_count.cmp(&b.total_count) {
                Ordering::Less => -1,
                Ordering::Equal => 0,
                Ordering::Greater => 1,
            },
        ),
    );
    let mut check_kill_count = 0_u32;
    let mut num_candidates = 0_usize;
    while top_n_cur.valid() || bucket_cur.valid() {
        if check_kill_count & 1023 == 0 {
            handle_signal(killer)?;
        }
        check_kill_count = check_kill_count.wrapping_add(1);

        let (consume_top_n, consume_buckets) = if !top_n_cur.valid() {
            (false, true)
        } else if !bucket_cur.valid() {
            (true, false)
        } else {
            let datum =
                top_n_meta_to_datum(top_n_cur.peek_encoded(), field_type, is_index, timezone)?;
            let ord = cmp_bounds(&datum, bucket_cur.peek_upper())?;
            (ord != Ordering::Greater, ord != Ordering::Less)
        };

        let mut encoded = None;
        let mut total_count = 0_u64;
        let mut repeat_count = 0_u64;
        if consume_top_n {
            let entry = top_n_cur.next();
            encoded = Some(entry.encoded);
            total_count = entry.count;
        }
        if consume_buckets {
            let (group_encoded, sum_repeat) = bucket_cur.next_group(encoded.is_none())?;
            if encoded.is_none() {
                encoded = group_encoded;
            }
            repeat_count = sum_repeat;
            total_count = total_count.wrapping_add(sum_repeat);
        }
        if total_count > 0 {
            num_candidates += 1;
            top_n_heap.add(TopNCandidate {
                encoded: encoded.expect("a consumed value"),
                total_count,
                repeat_count,
            });
        }
    }
    let sorted_refs = std::mem::take(&mut bucket_cur.sorted_refs);
    let all_top_n = std::mem::take(&mut top_n_cur.entries);

    // 1d: the global TopN; its values' Repeats leave the histogram.
    let (global_top_n, global_top_n_map, promoted_repeats) =
        select_global_top_n(&top_n_heap, num_top_n, num_candidates);
    tot_hist_count = tot_hist_count.wrapping_sub(promoted_repeats);

    // 1e: the non-promoted TopN values enter the histogram.
    let (virtual_hist_top_n, virtual_top_n_count) =
        collect_virtual_top_n(all_top_n, &global_top_n_map);
    tot_hist_count = tot_hist_count.wrapping_add(virtual_top_n_count);

    let mut merged = GlobalMergeRefs::new(timezone, sorted_refs, hists, global_top_n_map, is_index);
    if !virtual_hist_top_n.is_empty() {
        merged.merge_virtual_top_n(&virtual_hist_top_n, first_hist, field_type)?;
    }
    let global_hist = build_global_histogram(
        killer,
        &mut merged,
        tot_hist_count,
        tot_null,
        tot_col_size,
        exp_bucket_number,
        first_hist,
    )?;
    Ok((global_top_n, global_hist))
}

/// Go `globalMergeRefs`: the ref stream Pass 2 walks, with bound access,
/// global-TopN Repeat ownership and split residue behind it.
struct GlobalMergeRefs<'h, TZ> {
    global_top_n_map: HashSet<Vec<u8>>,
    remaining_mass: HashMap<BucketRef, i64>,
    split_effective_upper: HashMap<BucketRef, Datum>,
    timezone: Option<&'h TZ>,
    refs: Vec<BucketRef>,
    hists: Vec<std::borrow::Cow<'h, Histogram>>,
    is_index: bool,
}

impl<'h, TZ: TimeZone + 'static> GlobalMergeRefs<'h, TZ> {
    /// Go `newGlobalMergeRefs`. An absent partition histogram keeps its slot
    /// (an empty histogram) so refs keep Go's indexes.
    fn new(
        timezone: Option<&'h TZ>,
        refs: Vec<BucketRef>,
        hists: &'h [Option<&'h Histogram>],
        global_top_n_map: HashSet<Vec<u8>>,
        is_index: bool,
    ) -> Self {
        Self {
            refs,
            hists: hists
                .iter()
                .map(|hist| match hist {
                    Some(hist) => std::borrow::Cow::Borrowed(*hist),
                    None => std::borrow::Cow::Owned(Histogram::with_bound_type_size(
                        0, 0, 0, 0, 0, 0, 0,
                    )),
                })
                .collect(),
            global_top_n_map,
            remaining_mass: HashMap::new(),
            split_effective_upper: HashMap::new(),
            timezone,
            is_index,
        }
    }

    fn num_refs(&self) -> usize {
        self.refs.len()
    }

    fn bucket(&self, r: BucketRef) -> &super::Bucket {
        &self.hists[r.hist_idx as usize].buckets[r.bucket_idx as usize]
    }

    /// Go `upperOf`.
    fn upper_of(&self, r: BucketRef) -> &Datum {
        &self.bucket(r).upper_bound
    }

    /// Go `upper`.
    fn upper(&self, i: usize) -> &Datum {
        self.upper_of(self.refs[i])
    }

    /// Go `lower`.
    fn lower(&self, i: usize) -> &Datum {
        &self.bucket(self.refs[i]).lower_bound
    }

    /// Go `effectiveUpper`: the recorded cut for a split ref, the actual
    /// upper otherwise.
    fn effective_upper(&self, i: usize) -> &Datum {
        self.split_effective_upper
            .get(&self.refs[i])
            .unwrap_or_else(|| self.upper(i))
    }

    /// Go `isGlobalTopNVal`: whether an actual upper is a global TopN value.
    fn is_global_top_n_val(&self, up: &Datum) -> Result<bool, GlobalMergeError> {
        if self.is_index {
            return Ok(self.global_top_n_map.contains(super::datum_bytes(up)));
        }
        Ok(self
            .global_top_n_map
            .contains(&encode_key(self.timezone, up)?))
    }

    /// Go `massAndRepeat`: ref i's contribution; split residue is not fresh
    /// and carries no Repeat; a global TopN upper's Repeat is owned by the
    /// TopN.
    fn mass_and_repeat(&self, i: usize) -> Result<(i64, i64, bool), GlobalMergeError> {
        let r = self.refs[i];
        if let Some(&rem) = self.remaining_mass.get(&r) {
            return Ok((rem, 0, false));
        }
        let h = &self.hists[r.hist_idx as usize];
        let mut mass = h.buckets[r.bucket_idx as usize].count;
        if r.bucket_idx > 0 {
            mass -= h.buckets[r.bucket_idx as usize - 1].count;
        }
        let mut repeat = h.buckets[r.bucket_idx as usize].repeat;
        if self.is_global_top_n_val(self.upper(i))? {
            mass -= repeat;
            repeat = 0;
        }
        Ok((mass, repeat, true))
    }

    /// Go `markConsumed`.
    fn mark_consumed(&mut self, i: usize) {
        self.remaining_mass.insert(self.refs[i], 0);
    }

    /// Go `recordSplit`.
    fn record_split(&mut self, i: usize, left_mass: i64, cut: &Datum) {
        self.remaining_mass.insert(self.refs[i], left_mass);
        self.split_effective_upper.insert(self.refs[i], cut.clone());
    }

    /// Go `mergeVirtualTopN`: the non-promoted TopN values as virtual
    /// histograms of single-value buckets (chunked to `u16::MAX`), merged
    /// into the refs by upper bound.
    fn merge_virtual_top_n(
        &mut self,
        virtual_hist_top_n: &[TopNEntry],
        first_hist: &Histogram,
        field_type: &FieldType,
    ) -> Result<(), GlobalMergeError> {
        const CHUNK_SIZE: usize = u16::MAX as usize;
        let num_chunks = virtual_hist_top_n.len().div_ceil(CHUNK_SIZE);
        if self.hists.len() as u64 + num_chunks as u64 > u64::from(u16::MAX) {
            return Err(GlobalMergeError::Other(format!(
                "MergePartTopNAndHistToGlobal: too many virtual histograms ({} partitions + {} virtual chunks > {})",
                self.hists.len(),
                num_chunks,
                u16::MAX
            )));
        }
        let mut virtual_hist_idxs = Vec::with_capacity(num_chunks);
        for k in 0..num_chunks {
            let start = k * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(virtual_hist_top_n.len());
            let mut chunk = Histogram::with_bound_type_size(
                first_hist.id,
                0,
                0,
                0,
                first_hist.bound_type_size(),
                end - start,
                0,
            );
            let mut chunk_cum = 0_i64;
            for entry in &virtual_hist_top_n[start..end] {
                let d = if self.is_index {
                    Datum::Bytes(entry.encoded.clone())
                } else {
                    top_n_meta_to_datum(&entry.encoded, field_type, self.is_index, self.timezone)?
                };
                chunk_cum = chunk_cum.wrapping_add(entry.count as i64);
                chunk.append_bucket_with_ndv(d.clone(), d, chunk_cum, entry.count as i64, 0);
            }
            virtual_hist_idxs.push(self.hists.len() as u16);
            self.hists.push(std::borrow::Cow::Owned(chunk));
        }

        let virtual_ref = |vi: usize| BucketRef {
            hist_idx: virtual_hist_idxs[vi / CHUNK_SIZE],
            bucket_idx: (vi % CHUNK_SIZE) as u16,
        };
        let sorted_refs = std::mem::take(&mut self.refs);
        let mut unified_refs = Vec::with_capacity(sorted_refs.len() + virtual_hist_top_n.len());
        let (mut si, mut vi) = (0, 0);
        while si < sorted_refs.len() && vi < virtual_hist_top_n.len() {
            let v_ref = virtual_ref(vi);
            if cmp_bounds(self.upper_of(sorted_refs[si]), self.upper_of(v_ref))?
                != Ordering::Greater
            {
                unified_refs.push(sorted_refs[si]);
                si += 1;
            } else {
                unified_refs.push(v_ref);
                vi += 1;
            }
        }
        unified_refs.extend_from_slice(&sorted_refs[si..]);
        for vi in vi..virtual_hist_top_n.len() {
            unified_refs.push(virtual_ref(vi));
        }
        self.refs = unified_refs;
        Ok(())
    }
}

/// Go `buildGlobalHistogram` (Pass 2): an equi-depth merge over the refs,
/// right to left. Each merged bucket accumulates refs until the depth gate
/// fires (and it holds at least ~80% of the target), keeps a same-upper
/// group whole, then takes the mass of further-left refs that cross its
/// lower bound -- wholly when inside, proportionally (plus the Repeat) when
/// overlapping, leaving the left residue for later buckets.
fn build_global_histogram<TZ: TimeZone + 'static>(
    killer: &SqlKiller,
    refs: &mut GlobalMergeRefs<'_, TZ>,
    tot_hist_count: i64,
    tot_null: i64,
    tot_col_size: i64,
    exp_bucket_number: i64,
    first_hist: &Histogram,
) -> Result<Histogram, GlobalMergeError> {
    let mut global_hist = Histogram::with_bound_type_size(
        first_hist.id,
        0,
        tot_null,
        first_hist.last_update_version,
        first_hist.bound_type_size(),
        exp_bucket_number as usize,
        tot_col_size,
    );
    if tot_hist_count <= 0 || refs.num_refs() == 0 {
        return Ok(global_hist);
    }

    let target = (tot_hist_count / exp_bucket_number).max(1);

    struct MergedBucket {
        lower: Datum,
        upper: Datum,
        mass: i64,
        repeat: i64,
    }
    let mut global_buckets_rtl: Vec<MergedBucket> = Vec::with_capacity(exp_bucket_number as usize);

    let (mut sum, mut prev_sum) = (0_i64, 0_i64);
    let mut bucket_count = 1_i64;
    let mut current_left_most: Option<Datum> = None;
    let mut merged_upper: Option<Datum> = None;
    let mut merged_repeat = 0_i64;

    // Checkpoint before the current same-upper group.
    let mut group_upper: Option<Datum> = None;
    let mut group_start = 0_usize;
    let mut group_start_sum = 0_i64;
    let mut group_start_lower: Option<Datum> = None;

    fn update_left_most(current: &mut Option<Datum>, d: &Datum) -> Result<(), GlobalMergeError> {
        match current {
            None => *current = Some(d.clone()),
            Some(left_most) => {
                if cmp_bounds(d, left_most)? == Ordering::Less {
                    *current = Some(d.clone());
                }
            }
        }
        Ok(())
    }

    let mut check_kill_count = 0_u32;
    let mut i = refs.num_refs() as isize - 1;
    while i >= 0 {
        if check_kill_count & 1023 == 0 {
            handle_signal(killer)?;
        }
        check_kill_count = check_kill_count.wrapping_add(1);

        let idx = i as usize;
        let (mass, repeat, fresh) = refs.mass_and_repeat(idx)?;
        if mass <= 0 {
            // Fully consumed by an earlier overlap scan, or a bucket fully
            // owned by the global TopN.
            i -= 1;
            continue;
        }

        let ref_upper = refs.effective_upper(idx).clone();
        let new_group = match (&merged_upper, &group_upper) {
            (None, _) | (_, None) => true,
            (Some(_), Some(group)) => cmp_bounds(&ref_upper, group)? != Ordering::Equal,
        };
        if new_group {
            group_upper = Some(ref_upper.clone());
            group_start = idx;
            group_start_sum = sum;
            group_start_lower = current_left_most.clone();
        }
        if merged_upper.is_none() {
            merged_upper = Some(ref_upper.clone());
        }

        let ref_lower = refs.lower(idx).clone();
        update_left_most(&mut current_left_most, &ref_lower)?;

        sum = sum.wrapping_add(mass);

        if fresh
            && repeat > 0
            && cmp_bounds(&ref_upper, merged_upper.as_ref().expect("set above"))? == Ordering::Equal
        {
            merged_repeat = merged_repeat.wrapping_add(repeat);
        }

        // Floor division, not cross-multiplication.
        if sum < tot_hist_count.wrapping_mul(bucket_count) / exp_bucket_number {
            i -= 1;
            continue;
        }
        // sum-prevSum >= 80% of target without a division.
        if (sum - prev_sum) * 5 < target * 4 {
            i -= 1;
            continue;
        }
        // Reserve the leftmost slot for the trailing merged bucket.
        if global_buckets_rtl.len() as i64 >= exp_bucket_number - 1 {
            i -= 1;
            continue;
        }

        // Do not split the current same-upper group at the size gate.
        let mut cur = idx;
        let group = group_upper.clone().expect("a group is open");
        while cur > 0 {
            let ahead = cur - 1;
            let (mass2, repeat2, fresh2) = refs.mass_and_repeat(ahead)?;
            if mass2 <= 0 {
                cur = ahead;
                continue;
            }
            if cmp_bounds(refs.effective_upper(ahead), &group)? != Ordering::Equal {
                break;
            }
            if group_start_sum > prev_sum {
                // This group's upper is below mergedUpper: return the
                // already consumed refs as well, so no partial Repeat lands
                // on the next bucket.
                sum = group_start_sum;
                current_left_most = group_start_lower.clone();
                // The overlap scan starts at groupStart; the outer loop
                // revisits it after decrementing.
                cur = group_start + 1;
                break;
            }
            cur = ahead;
            sum = sum.wrapping_add(mass2);
            if fresh2 && repeat2 > 0 {
                merged_repeat = merged_repeat.wrapping_add(repeat2);
            }
            let lower = refs.lower(cur).clone();
            update_left_most(&mut current_left_most, &lower)?;
        }

        // Overlap scan: walks its own index leftward and never moves cur.
        let left_most = current_left_most.clone().expect("a bucket is open");
        for j in (0..cur).rev() {
            let (mass2, repeat2, _) = refs.mass_and_repeat(j)?;
            if mass2 <= 0 {
                continue;
            }
            let scan_upper = refs.effective_upper(j).clone();
            // scanUpper <= currentLeftMost: the ref belongs further left; on
            // equality its Repeat must stay at a bucket whose upper is the
            // value.
            if cmp_bounds(&scan_upper, &left_most)? != Ordering::Greater {
                break;
            }
            let scan_lower = refs.lower(j).clone();
            if cmp_bounds(&scan_lower, &left_most)? != Ordering::Less {
                // Totally inside.
                sum = sum.wrapping_add(mass2);
                refs.mark_consumed(j);
                continue;
            }
            // Overlapping: split the uniform non-Repeat mass at the cut; the
            // Repeat stays right of it.
            let splittable = mass2 - repeat2;
            if splittable <= 0 {
                sum = sum.wrapping_add(mass2);
                refs.mark_consumed(j);
                continue;
            }
            let right_frac = 1.0 - calc_fraction_from_datums(&scan_lower, &scan_upper, &left_most);
            let right_mass = (splittable as f64 * right_frac) as i64 + repeat2;
            sum = sum.wrapping_add(right_mass);
            refs.record_split(j, mass2 - right_mass, &left_most);
        }

        global_buckets_rtl.push(MergedBucket {
            lower: left_most,
            upper: merged_upper.take().expect("a bucket is open"),
            mass: sum - prev_sum,
            repeat: merged_repeat,
        });

        bucket_count += 1;
        prev_sum = sum;
        current_left_most = None;
        merged_repeat = 0;
        i = cur as isize - 1;
    }

    // Trailing merged bucket: in-progress data that didn't fire the gate.
    if let (Some(lower), Some(upper)) = (current_left_most, merged_upper) {
        if sum > prev_sum {
            global_buckets_rtl.push(MergedBucket {
                lower,
                upper,
                mass: sum - prev_sum,
                repeat: merged_repeat,
            });
        }
    }

    let mut cum = 0_i64;
    for bucket in global_buckets_rtl.into_iter().rev() {
        cum = cum.wrapping_add(bucket.mass);
        global_hist.append_bucket_with_ndv(bucket.lower, bucket.upper, cum, bucket.repeat, 0);
    }
    Ok(global_hist)
}
