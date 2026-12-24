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

//! Safe, closed Handle representations translated from `pkg/kv/key.go`.

use crate::Key;
use hashbrown::{DefaultHashBuilder, HashMap, HashTable};
use std::borrow::{Borrow, Cow};
use std::cmp::Ordering;
use std::fmt;
use std::hash::BuildHasher;
use tidb_codec::{CodecError, cut_one, decode_one, encode_int};
use tidb_datatype::Datum;

/// A complete TiDB row-handle value without open trait objects or layout aliases.
#[derive(Debug, Clone)]
pub enum Handle {
    /// A signed integer row handle.
    Int(IntHandle),
    /// A codec-delimited multi-column row handle.
    Common(CommonHandle),
    /// A physical partition id paired with an underlying row handle.
    Partition(PartitionHandle),
}

/// TiDB's signed integer row handle.
#[derive(Debug, Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct IntHandle(i64);

/// TiDB's encoded multi-column row handle.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CommonHandle {
    encoded: Key,
    column_ends: Vec<u16>,
}

/// A physical partition id paired with an underlying Handle.
#[derive(Debug, Clone)]
pub struct PartitionHandle {
    partition_id: i64,
    handle: Option<Box<Handle>>,
}

/// A typed replacement for Go's cross-kind `Handle.Compare` panics.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum HandleCompareError {
    /// Integer and common handles do not share a comparison domain.
    KindMismatch,
    /// Partition ordering requires partition handles on both sides.
    PartitionMismatch,
}

impl fmt::Display for HandleCompareError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KindMismatch => {
                formatter.write_str("integer and common handles cannot be compared")
            }
            Self::PartitionMismatch => {
                formatter.write_str("partition handle requires another partition handle")
            }
        }
    }
}

impl std::error::Error for HandleCompareError {}

impl IntHandle {
    /// Creates an integer handle.
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    /// Returns the signed handle value.
    pub const fn value(self) -> i64 {
        self.0
    }

    /// Integer handles always occupy the integer Handle domain.
    pub const fn is_int(self) -> bool {
        true
    }

    /// Returns the source successor, including two's-complement overflow behavior.
    pub const fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }

    /// Returns the fixed encoded width.
    pub const fn len(self) -> usize {
        8
    }

    /// Integer handles are never empty.
    pub const fn is_empty(self) -> bool {
        false
    }

    /// Returns TiDB's eight-byte mem-comparable encoding.
    pub fn encoded(self) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(8);
        encode_int(&mut encoded, self.0);
        encoded
    }

    /// Returns this handle as its one-column datum representation.
    pub fn data(self) -> Vec<Datum> {
        vec![Datum::new_int(self.0)]
    }

    /// Compares source Handle equality, delegating through a partition wrapper.
    pub fn equal(self, other: &Handle) -> bool {
        other.int_value() == Some(self.0)
    }

    /// Compares another integer-domain handle.
    pub fn compare(self, other: &Handle) -> Result<Ordering, HandleCompareError> {
        other
            .int_value()
            .map(|value| self.0.cmp(&value))
            .ok_or(HandleCompareError::KindMismatch)
    }
}

impl fmt::Display for IntHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl CommonHandle {
    const MIN_ENCODED_LEN: usize = 9;

    /// Parses a complete comparable datum key and records exact column bounds.
    ///
    /// Inputs shorter than nine bytes are zero-padded only after parsing, as in
    /// Go. A padded handle can be parsed again because a leading zero is the
    /// padding/NULL terminator in this specific source contract.
    pub fn new(encoded: impl Into<Vec<u8>>) -> Result<Self, CodecError> {
        let mut encoded = encoded.into();
        let mut column_ends = Vec::new();
        let mut end = 0_u16;
        Self::scan_encoded_columns(&encoded, |column| {
            end = end.wrapping_add(column.len() as u16);
            column_ends.push(end);
        })?;
        encoded.resize(encoded.len().max(Self::MIN_ENCODED_LEN), 0);
        Ok(Self {
            encoded: Key::from_bytes(encoded),
            column_ends,
        })
    }

    /// Validates and pads common-handle bytes for callers that only need the encoding.
    pub fn normalize_encoding(mut encoded: Cow<'_, [u8]>) -> Result<Cow<'_, [u8]>, CodecError> {
        Self::scan_encoded_columns(&encoded, |_| {})?;
        if encoded.len() < Self::MIN_ENCODED_LEN {
            encoded.to_mut().resize(Self::MIN_ENCODED_LEN, 0);
        }
        Ok(encoded)
    }

    /// Visits the encoded columns of a common handle, stopping at its padding.
    pub fn scan_encoded_columns<'a>(
        mut remain: &'a [u8],
        mut visit_column: impl FnMut(&'a [u8]),
    ) -> Result<(), CodecError> {
        while remain.first().is_some_and(|&flag| flag != 0) {
            let (column, next) = cut_one(remain)?;
            visit_column(column);
            remain = next;
        }
        Ok(())
    }

    /// Common handles never occupy the integer Handle domain.
    pub const fn is_int(&self) -> bool {
        false
    }

    /// Returns the stored, possibly padded encoding.
    pub fn encoded(&self) -> &[u8] {
        self.encoded.as_bytes()
    }

    /// Returns the stored encoded length.
    pub fn len(&self) -> usize {
        self.encoded.as_bytes().len()
    }

    /// Returns whether the stored encoding is empty.
    pub fn is_empty(&self) -> bool {
        self.encoded.as_bytes().is_empty()
    }

    /// Returns the number of parsed columns.
    pub fn num_columns(&self) -> usize {
        self.column_ends.len()
    }

    /// Returns one exact encoded column, or `None` for an invalid index.
    pub fn encoded_column(&self, index: usize) -> Option<&[u8]> {
        let end = usize::from(*self.column_ends.get(index)?);
        let start = index
            .checked_sub(1)
            .map_or(0, |previous| usize::from(self.column_ends[previous]));
        self.encoded.as_bytes().get(start..end)
    }

    /// Decodes every parsed column through the production datum codec.
    pub fn data(&self) -> Result<Vec<Datum>, CodecError> {
        (0..self.num_columns())
            .map(|index| {
                let encoded = self
                    .encoded_column(index)
                    .expect("index comes from the recorded column count");
                let (remain, datum) = decode_one(encoded)?;
                if !remain.is_empty() {
                    return Err(CodecError::InvalidEncoding("column decoder left bytes"));
                }
                Ok(datum)
            })
            .collect()
    }

    /// Returns the first byte key after the stored prefix.
    ///
    /// As in Go, the successor retains offsets but is not guaranteed to remain
    /// a decodable datum sequence.
    pub fn next(&self) -> Self {
        Self {
            encoded: self.encoded.prefix_next(),
            column_ends: self.column_ends.clone(),
        }
    }

    /// Compares common handles by their stored unsigned bytes.
    pub fn compare(&self, other: &Self) -> Ordering {
        self.encoded.compare(&other.encoded)
    }

    /// Compares source Handle equality, delegating through a partition wrapper.
    pub fn equal(&self, other: &Handle) -> bool {
        other
            .as_common_handle()
            .is_some_and(|other| self.encoded() == other.encoded())
    }

    /// Compares another common-domain handle.
    pub fn compare_handle(&self, other: &Handle) -> Result<Ordering, HandleCompareError> {
        other
            .as_common_handle()
            .map(|other| self.compare(other))
            .ok_or(HandleCompareError::KindMismatch)
    }

    /// Returns Go's source-shaped total memory usage.
    #[must_use]
    pub fn mem_usage(&self) -> u64 {
        48_u64.saturating_add(self.extra_mem_size())
    }

    /// Returns allocation bytes behind the two source slices.
    #[must_use]
    pub fn extra_mem_size(&self) -> u64 {
        let encoded = u64::try_from(self.encoded.capacity()).unwrap_or(u64::MAX);
        let offsets = u64::try_from(self.column_ends.capacity())
            .unwrap_or(u64::MAX)
            .saturating_mul(2);
        encoded.saturating_add(offsets)
    }
}

impl fmt::Display for CommonHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let data = match self.data() {
            Ok(data) => data,
            Err(error) => return error.fmt(formatter),
        };
        formatter.write_str("{")?;
        for (index, datum) in data.iter().enumerate() {
            if index != 0 {
                formatter.write_str(", ")?;
            }
            match datum.sql_string() {
                Ok(value) => formatter.write_str(&value)?,
                Err(error) => return error.fmt(formatter),
            }
        }
        formatter.write_str("}")
    }
}

impl PartitionHandle {
    /// Creates a partition handle without changing the underlying handle.
    pub fn new(partition_id: i64, handle: Option<Handle>) -> Self {
        Self {
            partition_id,
            handle: handle.map(Box::new),
        }
    }

    /// Returns the physical partition id.
    pub const fn partition_id(&self) -> i64 {
        self.partition_id
    }

    /// Borrows the underlying logical handle.
    pub fn inner(&self) -> &Handle {
        self.handle
            .as_deref()
            .expect("nil embedded PartitionHandle.Handle")
    }

    /// Returns whether the underlying logical handle is an integer.
    pub fn is_int(&self) -> bool {
        self.inner().is_int()
    }

    /// Returns the delegated integer value.
    pub fn int_value(&self) -> Option<i64> {
        self.inner().int_value()
    }

    /// Returns the delegated encoded bytes.
    pub fn encoded(&self) -> Vec<u8> {
        self.inner().encoded()
    }

    /// Returns the delegated encoded length.
    pub fn len(&self) -> usize {
        self.inner().len()
    }

    /// Returns whether the delegated encoding is empty.
    pub fn is_empty(&self) -> bool {
        self.inner().is_empty()
    }

    /// Returns the delegated common-handle column count.
    pub fn num_columns(&self) -> Option<usize> {
        self.inner().num_columns()
    }

    /// Returns a delegated encoded common-handle column.
    pub fn encoded_column(&self, index: usize) -> Option<&[u8]> {
        self.inner().encoded_column(index)
    }

    /// Decodes the delegated logical handle data.
    pub fn data(&self) -> Result<Vec<Datum>, CodecError> {
        self.inner().data()
    }

    /// Delegates source `Next`, which intentionally drops the partition wrapper.
    pub fn next(&self) -> Handle {
        self.inner().next()
    }

    /// Compares partition id first, then the underlying handle.
    pub fn compare(&self, other: &Self) -> Result<Ordering, HandleCompareError> {
        match self.partition_id.cmp(&other.partition_id) {
            Ordering::Equal => self.inner().compare(other.inner()),
            ordering => Ok(ordering),
        }
    }

    /// Returns source equality, including partition ids only when both sides
    /// are partition handles.
    pub fn equal(&self, other: &Handle) -> bool {
        match other {
            Handle::Partition(right) => {
                self.partition_id == right.partition_id && self.inner().equal(right.inner())
            }
            handle => self.inner().equal(handle),
        }
    }

    /// Returns Go's source-shaped total memory usage.
    #[must_use]
    pub fn mem_usage(&self) -> u64 {
        self.inner().mem_usage().saturating_add(24)
    }

    /// Returns allocation bytes owned by the underlying handle.
    #[must_use]
    pub fn extra_mem_size(&self) -> u64 {
        self.inner().extra_mem_size()
    }
}

impl fmt::Display for PartitionHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner().fmt(formatter)
    }
}

impl Handle {
    fn as_common_handle(&self) -> Option<&CommonHandle> {
        match self {
            Self::Int(_) => None,
            Self::Common(handle) => Some(handle),
            Self::Partition(partition) => partition.inner().as_common_handle(),
        }
    }

    /// Returns whether the underlying logical handle is an integer.
    pub fn is_int(&self) -> bool {
        match self {
            Self::Int(_) => true,
            Self::Common(_) => false,
            Self::Partition(partition) => partition.inner().is_int(),
        }
    }

    /// The physical partition a partition handle names.
    pub fn partition_id(&self) -> Option<i64> {
        match self {
            Self::Int(_) | Self::Common(_) => None,
            Self::Partition(partition) => Some(partition.partition_id()),
        }
    }

    /// Returns the delegated integer value.
    pub fn int_value(&self) -> Option<i64> {
        match self {
            Self::Int(handle) => Some(handle.value()),
            Self::Common(_) => None,
            Self::Partition(partition) => partition.inner().int_value(),
        }
    }

    /// Returns the delegated encoded handle bytes.
    pub fn encoded(&self) -> Vec<u8> {
        match self {
            Self::Int(handle) => handle.encoded(),
            Self::Common(handle) => handle.encoded().to_vec(),
            Self::Partition(partition) => partition.inner().encoded(),
        }
    }

    /// Returns the delegated encoded length.
    pub fn len(&self) -> usize {
        match self {
            Self::Int(_) => 8,
            Self::Common(handle) => handle.len(),
            Self::Partition(partition) => partition.inner().len(),
        }
    }

    /// Returns whether the delegated encoding is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns a successor. Partition embedding follows Go and delegates to
    /// the inner handle, so the returned value is not partition-wrapped.
    pub fn next(&self) -> Self {
        match self {
            Self::Int(handle) => Self::Int(handle.next()),
            Self::Common(handle) => Self::Common(handle.next()),
            Self::Partition(partition) => partition.inner().next(),
        }
    }

    /// Returns source Handle equality, including partition/non-partition delegation.
    pub fn equal(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Partition(left), Self::Partition(right)) => {
                left.partition_id == right.partition_id && left.inner().equal(right.inner())
            }
            (Self::Partition(left), right) => left.inner().equal(right),
            (left, Self::Partition(right)) => left.equal(right.inner()),
            (Self::Int(left), Self::Int(right)) => left == right,
            (Self::Common(left), Self::Common(right)) => left.encoded() == right.encoded(),
            _ => false,
        }
    }

    /// Returns source ordering with typed errors in place of Go panics.
    pub fn compare(&self, other: &Self) -> Result<Ordering, HandleCompareError> {
        match self {
            Self::Partition(left) => match other {
                Self::Partition(right) => left.compare(right),
                _ => Err(HandleCompareError::PartitionMismatch),
            },
            Self::Int(left) => other
                .int_value()
                .map(|right| left.value().cmp(&right))
                .ok_or(HandleCompareError::KindMismatch),
            Self::Common(left) => left.compare_handle(other),
        }
    }

    /// Returns the delegated typed data columns.
    pub fn data(&self) -> Result<Vec<Datum>, CodecError> {
        match self {
            Self::Int(handle) => Ok(handle.data()),
            Self::Common(handle) => handle.data(),
            Self::Partition(partition) => partition.inner().data(),
        }
    }

    /// Returns the common-handle column count; integer handles return `None`.
    pub fn num_columns(&self) -> Option<usize> {
        match self {
            Self::Int(_) => None,
            Self::Common(handle) => Some(handle.num_columns()),
            Self::Partition(partition) => partition.inner().num_columns(),
        }
    }

    /// Returns a common-handle encoded column; integer handles return `None`.
    pub fn encoded_column(&self, index: usize) -> Option<&[u8]> {
        match self {
            Self::Int(_) => None,
            Self::Common(handle) => handle.encoded_column(index),
            Self::Partition(partition) => partition.inner().encoded_column(index),
        }
    }

    /// Returns Go's source-shaped total memory usage.
    #[must_use]
    pub fn mem_usage(&self) -> u64 {
        match self {
            Self::Int(_) => 8,
            Self::Common(handle) => handle.mem_usage(),
            Self::Partition(handle) => handle.mem_usage(),
        }
    }

    /// Returns source allocation bytes outside the handle value itself.
    #[must_use]
    pub fn extra_mem_size(&self) -> u64 {
        match self {
            Self::Int(_) => 0,
            Self::Common(handle) => handle.extra_mem_size(),
            Self::Partition(handle) => handle.extra_mem_size(),
        }
    }
}

impl fmt::Display for Handle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(handle) => handle.fmt(formatter),
            Self::Common(handle) => handle.fmt(formatter),
            Self::Partition(partition) => partition.inner().fmt(formatter),
        }
    }
}

impl From<IntHandle> for Handle {
    fn from(handle: IntHandle) -> Self {
        Self::Int(handle)
    }
}

impl From<CommonHandle> for Handle {
    fn from(handle: CommonHandle) -> Self {
        Self::Common(handle)
    }
}

impl From<PartitionHandle> for Handle {
    fn from(handle: PartitionHandle) -> Self {
        Self::Partition(handle)
    }
}

enum MapKey<'a> {
    Int(i64),
    Common(&'a [u8]),
}

impl<'a> MapKey<'a> {
    fn from_handle(handle: &'a Handle) -> (Option<i64>, Self) {
        let partition_id = match handle {
            Handle::Partition(partition) => Some(partition.partition_id()),
            _ => None,
        };
        let mut inner = handle;
        while let Handle::Partition(partition) = inner {
            inner = partition.inner();
        }
        let key = match inner {
            Handle::Int(handle) => Self::Int(handle.value()),
            Handle::Common(handle) => Self::Common(handle.encoded()),
            Handle::Partition(_) => unreachable!("partition wrappers removed"),
        };
        (partition_id, key)
    }
}

type HandleValues<K, V> = HashMap<K, (Handle, V)>;
type PartitionHandleValues<K, V> = HashMap<i64, HandleValues<K, V>>;

/// Common keys are already owned by the retained handle. Use a bounded byte
/// sample for long keys, then check the complete encoding for equality.
#[derive(Clone, Debug)]
struct CommonHandleValues<V> {
    entries: HashTable<(Handle, V)>,
    state: DefaultHashBuilder,
    hash: CommonHash,
    // A missing bit rules out a length. Deletions can leave harmless stale bits.
    lengths: u64,
}

impl<V> Default for CommonHandleValues<V> {
    fn default() -> Self {
        Self {
            entries: HashTable::new(),
            state: DefaultHashBuilder::default(),
            hash: CommonHash::Prefix,
            lengths: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum CommonHash {
    Prefix,
    Word(usize),
    Full,
}

impl CommonHash {
    fn hash(self, state: &DefaultHashBuilder, key: &[u8]) -> u64 {
        if key.len() <= 16 {
            return state.hash_one(key);
        }
        let word = match self {
            Self::Prefix => key.first_chunk().unwrap(),
            Self::Word(offset) => key[offset.min(key.len() - 8)..].first_chunk().unwrap(),
            Self::Full => return state.hash_one(key),
        };
        state.hash_one(u64::from_ne_bytes(*word) ^ (key.len() as u64).rotate_left(23))
    }

    fn after_collision(self, left: &[u8], right: &[u8]) -> Self {
        if matches!(self, Self::Prefix) && left.len() == right.len() {
            let offset = left.iter().zip(right).position(|(a, b)| a != b).unwrap();
            return Self::Word((offset & !7).min(left.len() - 8));
        }
        Self::Full
    }
}

impl<V> CommonHandleValues<V> {
    fn key(entry: &(Handle, V)) -> &[u8] {
        entry
            .0
            .as_common_handle()
            .expect("common-handle table")
            .encoded()
    }

    fn get(&self, key: &[u8]) -> Option<&V> {
        if self.lengths & (1u64 << (key.len() % 64)) == 0 {
            return None;
        }
        let hash = self.hash.hash(&self.state, key);
        self.entries
            .find(hash, |entry| {
                tidb_goruntime::go_bytes::equal(Self::key(entry), key)
            })
            .map(|entry| &entry.1)
    }

    fn set(&mut self, handle: Handle, value: V) -> Option<(Handle, V)> {
        let key = handle
            .as_common_handle()
            .expect("common-handle table")
            .encoded();
        let state = &self.state;
        let mut hash = self.hash.hash(state, key);
        let mut next = None;
        if let Some(entry) = self.entries.find_mut(hash, |entry| {
            let stored = Self::key(entry);
            if tidb_goruntime::go_bytes::equal(stored, key) {
                return true;
            }
            if !matches!(self.hash, CommonHash::Full)
                && key.len() > 16
                && self.hash.hash(state, stored) == hash
            {
                next = Some(self.hash.after_collision(stored, key));
            }
            false
        }) {
            return Some(std::mem::replace(entry, (handle, value)));
        }
        self.lengths |= 1u64 << (key.len() % 64);
        if let Some(next) = next {
            // Learn one distinguishing word. Further collisions switch this map
            // to full hashes, bounding the number of table rebuilds.
            let mut entries = HashTable::with_capacity(self.entries.len() + 1);
            for entry in self.entries.drain() {
                entries.insert_unique(next.hash(state, Self::key(&entry)), entry, |e| {
                    next.hash(state, Self::key(e))
                });
            }
            self.entries = entries;
            self.hash = next;
            hash = next.hash(state, key);
        }
        self.entries.insert_unique(hash, (handle, value), |entry| {
            self.hash.hash(state, Self::key(entry))
        });
        None
    }

    fn remove(&mut self, key: &[u8]) -> Option<(Handle, V)> {
        if self.lengths & (1u64 << (key.len() % 64)) == 0 {
            return None;
        }
        let hash = self.hash.hash(&self.state, key);
        self.entries
            .find_entry(hash, |entry| {
                tidb_goruntime::go_bytes::equal(Self::key(entry), key)
            })
            .ok()
            .map(|entry| entry.remove().0)
    }
}

/// A generic map keyed by source Handle identity.
///
/// As in Go, integer and common handles have separate maps, with one
/// map per domain and physical partition for partition handles.
#[derive(Debug, Clone)]
pub struct HandleMap<V> {
    ints: HandleValues<i64, V>,
    common: CommonHandleValues<V>,
    partition_ints: PartitionHandleValues<i64, V>,
    partition_common: HashMap<i64, CommonHandleValues<V>>,
    len: usize,
    common_extra_bytes: usize,
}

impl<V> Default for HandleMap<V> {
    fn default() -> Self {
        Self {
            ints: HashMap::new(),
            common: CommonHandleValues::default(),
            partition_ints: HashMap::new(),
            partition_common: HashMap::new(),
            len: 0,
            common_extra_bytes: 0,
        }
    }
}

impl<V> HandleMap<V> {
    /// Creates an empty map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the value having the same source Handle identity.
    pub fn get(&self, handle: &Handle) -> Option<&V> {
        match MapKey::from_handle(handle) {
            (None, MapKey::Int(key)) => self.ints.get(&key).map(|entry| &entry.1),
            (None, MapKey::Common(key)) => self.common.get(key),
            (Some(id), MapKey::Int(key)) => self
                .partition_ints
                .get(&id)?
                .get(&key)
                .map(|entry| &entry.1),
            (Some(id), MapKey::Common(key)) => self.partition_common.get(&id)?.get(key),
        }
    }

    /// Inserts or overwrites a Handle value and returns the previous value.
    pub fn set(&mut self, handle: impl Into<Handle>, value: V) -> Option<V> {
        let handle = handle.into();
        let old = match MapKey::from_handle(&handle) {
            (None, MapKey::Int(key)) => self.ints.insert(key, (handle, value)),
            (Some(id), MapKey::Int(key)) => self
                .partition_ints
                .entry(id)
                .or_default()
                .insert(key, (handle, value)),
            (partition, MapKey::Common(key)) => {
                let map = match partition {
                    Some(id) => self.partition_common.entry(id).or_default(),
                    None => &mut self.common,
                };
                let bytes = key.len();
                let old = map.set(handle, value);
                if old.is_none() {
                    self.common_extra_bytes += Self::COMMON_EXTRA + bytes;
                }
                old
            }
        };
        self.len += usize::from(old.is_none());
        old.map(|(_, value)| value)
    }

    /// Deletes a Handle value and returns it when present.
    pub fn delete(&mut self, handle: &Handle) -> Option<V> {
        let (removed, value) = match MapKey::from_handle(handle) {
            (None, MapKey::Int(key)) => self.ints.remove(&key),
            (None, MapKey::Common(key)) => self.common.remove(key),
            (Some(id), MapKey::Int(key)) => self.partition_ints.get_mut(&id)?.remove(&key),
            (Some(id), MapKey::Common(key)) => self.partition_common.get_mut(&id)?.remove(key),
        }?;
        if let Some(common) = removed.as_common_handle() {
            self.common_extra_bytes -= Self::COMMON_EXTRA + common.len();
        }
        self.len -= 1;
        Some(value)
    }

    /// Returns the number of logical Handle entries.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns whether no Handle entries exist.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Iterates entries until `visit` returns false.
    pub fn range(&self, mut visit: impl FnMut(&Handle, &V) -> bool) {
        let entries = self
            .ints
            .values()
            .chain(self.common.entries.iter())
            .chain(self.partition_ints.values().flat_map(HashMap::values))
            .chain(
                self.partition_common
                    .values()
                    .flat_map(|map| map.entries.iter()),
            );
        for (handle, value) in entries {
            if !visit(handle, value) {
                return;
            }
        }
    }

    /// Returns the source Go map's shallow memory-accounting value.
    #[must_use]
    pub fn mem_usage(&self) -> i64 {
        let partitions = self.partition_ints.len() + self.partition_common.len();
        let bytes = 32usize
            .saturating_add(self.len.saturating_mul(Self::INT_ENTRY))
            .saturating_add(self.common_extra_bytes)
            .saturating_add(partitions.saturating_mul(16));
        i64::try_from(bytes).unwrap_or(i64::MAX)
    }

    // Go counts int64 + interface for integer entries and string +
    // strHandleVal plus encoded bytes for common entries.
    const INT_ENTRY: usize = 8 + 16;
    const COMMON_EXTRA: usize = 16 + 32 - Self::INT_ENTRY;
}

// Go uses arbitrary encoded bytes in a string key, not a []byte key.
#[derive(Debug, Clone, Eq, Hash, PartialEq)]
struct EncodedHandleKey(Vec<u8>);

impl From<&[u8]> for EncodedHandleKey {
    fn from(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl Borrow<[u8]> for EncodedHandleKey {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

impl tidb_hack::MapValueLayout for EncodedHandleKey {
    const SOURCE_SIZE: usize = 16;
    const SOURCE_ALIGN: usize = 8;
}

struct StrHandleValue<V> {
    handle: Handle,
    value: V,
}

impl<V: tidb_hack::MapValueLayout> tidb_hack::MapValueLayout for StrHandleValue<V> {
    const SOURCE_ALIGN: usize = if V::SOURCE_ALIGN > 8 {
        V::SOURCE_ALIGN
    } else {
        8
    };
    const SOURCE_SIZE: usize = {
        let value_offset = (16 + V::SOURCE_ALIGN - 1) / V::SOURCE_ALIGN * V::SOURCE_ALIGN;
        // Go pads a trailing zero-sized field in a nonempty struct.
        let value_size = if V::SOURCE_SIZE == 0 {
            1
        } else {
            V::SOURCE_SIZE
        };
        (value_offset + value_size + Self::SOURCE_ALIGN - 1) / Self::SOURCE_ALIGN
            * Self::SOURCE_ALIGN
    };
}

/// Go's handle map with independent checkpointed allocation accounting for
/// integer/common handles and each physical partition. Referenced payloads
/// remain the caller's accounting responsibility.
pub struct MemAwareHandleMap<V> {
    ints: tidb_hack::MemAwareMap<i64, V>,
    strs: tidb_hack::MemAwareMap<EncodedHandleKey, StrHandleValue<V>>,
    partition_ints: HashMap<i64, tidb_hack::MemAwareMap<i64, V>>,
    partition_strs: HashMap<i64, tidb_hack::MemAwareMap<EncodedHandleKey, StrHandleValue<V>>>,
    accounted_bytes: i64,
}

impl<V: tidb_hack::MapValueLayout> Default for MemAwareHandleMap<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: tidb_hack::MapValueLayout + Clone> Clone for MemAwareHandleMap<V> {
    fn clone(&self) -> Self {
        let mut copy = Self::new();
        self.range(|handle, value| {
            copy.set(handle.clone(), value.clone());
            true
        });
        copy.accounted_bytes = self.accounted_bytes;
        copy
    }
}

impl<V: tidb_hack::MapValueLayout + fmt::Debug> fmt::Debug for MemAwareHandleMap<V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = formatter.debug_map();
        self.range(|handle, value| {
            map.entry(handle, value);
            true
        });
        map.finish()
    }
}

impl<V: tidb_hack::MapValueLayout> MemAwareHandleMap<V> {
    /// Creates an empty map. V describes its Go size/alignment, as it does
    /// for the shared MemAwareMap; Rust container layout is not substituted.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ints: tidb_hack::MemAwareMap::new(0),
            strs: tidb_hack::MemAwareMap::new(0),
            partition_ints: HashMap::new(),
            partition_strs: HashMap::new(),
            accounted_bytes: 0,
        }
    }

    /// Returns a value by source handle identity.
    #[must_use]
    pub fn get(&self, handle: &Handle) -> Option<&V> {
        match MapKey::from_handle(handle) {
            (None, MapKey::Int(key)) => self.ints.get(&key),
            (Some(id), MapKey::Int(key)) => self.partition_ints.get(&id)?.get(&key),
            (None, MapKey::Common(key)) => self.strs.get(key).map(|entry| &entry.value),
            (Some(id), MapKey::Common(key)) => self
                .partition_strs
                .get(&id)?
                .get(key)
                .map(|entry| &entry.value),
        }
    }

    /// Inserts or replaces a value and returns Go's checkpointed allocation
    /// delta. No existing entries are traversed to account for an insertion.
    pub fn set(&mut self, handle: impl Into<Handle>, value: V) -> i64 {
        let handle = handle.into();
        let partition = match &handle {
            Handle::Partition(partition) => Some(partition.partition_id()),
            _ => None,
        };
        let delta = if let Some(key) = handle.int_value() {
            let map = match partition {
                Some(id) => self
                    .partition_ints
                    .entry(id)
                    .or_insert_with(|| tidb_hack::MemAwareMap::new(0)),
                None => &mut self.ints,
            };
            map.set(key, value)
        } else {
            let map = match partition {
                Some(id) => self
                    .partition_strs
                    .entry(id)
                    .or_insert_with(|| tidb_hack::MemAwareMap::new(0)),
                None => &mut self.strs,
            };
            map.set_with_borrowed_key(StrHandleValue { handle, value }, |entry| {
                let (_, MapKey::Common(key)) = MapKey::from_handle(&entry.handle) else {
                    unreachable!("integer handles use a separate map");
                };
                key
            })
        };
        self.accounted_bytes = self.accounted_bytes.saturating_add(delta);
        delta
    }

    /// Iterates until the callback returns false. Like Go, each handle domain
    /// has its own traversal; no cross-domain ordering is promised.
    pub fn range(&self, mut visit: impl FnMut(&Handle, &V) -> bool) {
        for (key, value) in self.ints.iter() {
            if !visit(&Handle::from(IntHandle::new(*key)), value) {
                return;
            }
        }
        for (_, entry) in self.strs.iter() {
            if !visit(&entry.handle, &entry.value) {
                return;
            }
        }
        for (id, map) in &self.partition_ints {
            for (key, value) in map.iter() {
                if !visit(
                    &Handle::from(PartitionHandle::new(
                        *id,
                        Some(Handle::from(IntHandle::new(*key))),
                    )),
                    value,
                ) {
                    return;
                }
            }
        }
        for map in self.partition_strs.values() {
            for (_, entry) in map.iter() {
                if !visit(&entry.handle, &entry.value) {
                    return;
                }
            }
        }
    }

    /// Returns the sum of insertion deltas.
    #[must_use]
    pub const fn accounted_bytes(&self) -> i64 {
        self.accounted_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_codec::encode_key;

    #[test]
    fn mem_aware_handle_map_accounts_at_source_checkpoints_per_partition() {
        let mut map = MemAwareHandleMap::new();
        let mut total = 0;
        for common in [false, true] {
            for partition in [None, Some(41), Some(42)] {
                for index in 0..32 {
                    let handle = if common {
                        Handle::from(
                            CommonHandle::new(encode_key(&[Datum::Int(index)]).unwrap()).unwrap(),
                        )
                    } else {
                        Handle::from(IntHandle::new(index))
                    };
                    let handle = partition.map_or(handle.clone(), |id| {
                        Handle::from(PartitionHandle::new(id, Some(handle)))
                    });
                    let delta = map.set(handle.clone(), index);
                    // Exact Go-master oracle for MemAwareHandleMap[int64].
                    let expected = match (common, index) {
                        (false, 15) => 259,
                        (false, 31) => 444,
                        (true, 15) => 694,
                        (true, 31) => 1071,
                        _ => 0,
                    };
                    assert_eq!(delta, expected);
                    total += delta;
                    assert_eq!(map.set(handle.clone(), index + 1), 0);
                    assert_eq!(map.get(&handle), Some(&(index + 1)));
                }
            }
        }
        assert_eq!(map.accounted_bytes(), total);
        let mut copy = map.clone();
        assert_eq!(copy.accounted_bytes(), total);
        let mut visited = 0;
        map.range(|handle, value| {
            assert_eq!(copy.get(handle), Some(value));
            visited += 1;
            true
        });
        assert_eq!(visited, 192);
        assert_eq!(copy.set(IntHandle::new(0), 99), 0);
        assert_eq!(map.get(&Handle::from(IntHandle::new(0))), Some(&1));
        let mut stopped = 0;
        map.range(|_, _| {
            stopped += 1;
            false
        });
        assert_eq!(stopped, 1);

        let mut empty_values = MemAwareHandleMap::new();
        for index in 0..16 {
            let handle = CommonHandle::new(encode_key(&[Datum::Int(index)]).unwrap()).unwrap();
            assert_eq!(
                empty_values.set(handle, ()),
                if index == 15 { 694 } else { 0 }
            );
        }
    }

    #[test]
    fn handle_semantics_are_source_complete_without_panics() {
        let int = Handle::from(IntHandle::new(100));
        assert!(int.is_int());
        assert_eq!(int.int_value(), Some(100));
        assert_eq!(int.next().int_value(), Some(101));
        assert_eq!(int.to_string(), "100");

        let encoded = encode_key(&[Datum::new_int(100), Datum::new_string_datum("abc")]).unwrap();
        let common = CommonHandle::new(encoded).unwrap();
        assert_eq!(common.num_columns(), 2);
        assert_eq!(common.to_string(), "{100, abc}");
        assert_eq!(common.compare(&common.next()), Ordering::Less);

        let partition_int = Handle::from(PartitionHandle::new(2, Some(int.clone())));
        assert!(partition_int.equal(&int));
        assert!(int.equal(&partition_int));
        let common_handle = Handle::from(common.clone());
        let partition_common = Handle::from(PartitionHandle::new(1, Some(common_handle.clone())));
        assert!(partition_common.equal(&common_handle));
        assert!(common_handle.equal(&partition_common));
        assert!(common.equal(&partition_common));
        assert_eq!(common_handle.compare(&partition_common), Ok(Ordering::Equal));
        assert_eq!(
            partition_common.compare(&common_handle),
            Err(HandleCompareError::PartitionMismatch)
        );
        assert_eq!(
            int.compare(&common_handle),
            Err(HandleCompareError::KindMismatch)
        );
    }

    #[test]
    fn short_decimal_handle_padding_reparses() {
        let encoded =
            encode_key(&[Datum::new_decimal(tidb_datatype::Decimal::from_int(1))]).unwrap();
        assert!(encoded.len() < 9);
        let handle = CommonHandle::new(encoded.clone()).unwrap();
        assert_eq!(handle.len(), 9);
        assert_eq!(handle.encoded_column(0), Some(encoded.as_slice()));
        let reparsed = CommonHandle::new(handle.encoded().to_vec()).unwrap();
        assert_eq!(reparsed.encoded_column(0), handle.encoded_column(0));
    }
}
