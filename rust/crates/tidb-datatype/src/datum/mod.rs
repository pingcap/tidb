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

//! The `Datum` value domain: kinds, payloads, constructors, and accessors.
//!
//! Mirrors the storage half of `pkg/types/datum.go` -- the `Datum` struct's
//! kind tag and payload slots, its `NewXxxDatum` constructors, `GetXxx`
//! accessors, `SetXxx` setters, charset/encoding views, `MemUsage`, and the
//! whole-row helpers `CloneRow`, `DatumsContainNull`, and `SortDatums`.
//! Behavior that is large enough to stand on its own lives beside this file:
//! comparison in [`compare`], scalar conversion in [`convert`], text
//! rendering in [`stringify`], and the persistence envelope in
//! [`json_envelope`].

use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use tidb_goruntime::go_pdqsort::go_sort_func_by;
use tidb_goruntime::GoString;

use crate::{
    BinaryJSON, BinaryJSONError, BinaryLiteral, Charset, Collation, CollationCollator,
    ConversionFlags, Converted, Decimal, Encoding, EncodingResult, EncodingType, MySqlDuration,
    MysqlEnum, MysqlSet, Time, TransformOp, VectorFloat32,
};

mod compare;
mod convert;
mod json_envelope;
mod stringify;

pub use stringify::{
    datums_to_bytes, datums_to_string, datums_to_str_no_err, datums_to_str_no_err_smart, is_printable,
    unwrap_from_single_quotes, unwrap_from_single_quotes_ref, wrap_in_single_quotes, wrap_str_in_single_quotes,
};

/// Go TiDB's complete datum-kind domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatumKind {
    /// SQL NULL.
    Null,
    /// The range sentinel below every non-NULL datum (`KindMinNotNull`).
    MinNotNull,
    /// The range sentinel above every other datum (`KindMaxValue`).
    MaxValue,
    /// A signed 64-bit integer.
    Int,
    /// An unsigned 64-bit integer.
    UInt,
    /// An exact fixed-point decimal.
    Decimal,
    /// A double-precision binary floating-point number.
    Real,
    /// A source `KindFloat32` value, stored through a float64 bit payload in Go.
    Float32,
    /// Raw string bytes with a registered collation.
    String,
    /// Raw bytes with binary semantics.
    Bytes,
    /// A bit/hex literal.
    BinaryLiteral,
    /// A MySQL `TIME` duration.
    Duration,
    /// A MySQL ENUM plus collation metadata.
    Enum,
    /// A MySQL BIT column value.
    Bit,
    /// A MySQL SET plus collation metadata.
    Set,
    /// A MySQL date/datetime/timestamp.
    Time,
    /// A MySQL binary JSON value.
    Json,
    /// Raw internal bytes.
    Raw,
    /// A TiDB float32 vector.
    VectorFloat32,
}

impl DatumKind {
    /// Go `types.KindStr`, used in invalid-conversion diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::MinNotNull => "min_not_null",
            Self::MaxValue => "max_value",
            Self::Int => "bigint",
            Self::UInt => "unsigned bigint",
            Self::Decimal => "decimal",
            Self::Real => "double",
            Self::Float32 => "float",
            Self::String => "char",
            Self::Bytes => "bytes",
            Self::BinaryLiteral => "bit/hex literal",
            Self::Duration => "time",
            Self::Enum => "enum",
            Self::Bit => "bit",
            Self::Set => "set",
            Self::Time => "datetime",
            Self::Json => "json",
            Self::Raw => "raw",
            Self::VectorFloat32 => "vector",
        }
    }
}

/// A byte-preserving SQL string and its registered collation.
///
/// Go strings can contain arbitrary bytes. Consequently the payload is not a
/// Rust `String` and no UTF-8 validity is assumed here. Decoding belongs to a
/// charset-aware expression operation with an explicit error policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StringDatum {
    bytes: StringBytes,
    collation: Collation,
}

#[derive(Clone)]
enum StringBytes {
    Inline {
        bytes: [u8; StringDatum::INLINE_CAPACITY],
        len: u8,
    },
    Owned(Vec<u8>),
    Snapshot(StringSnapshot),
    Shared(bytes::Bytes),
    Vector(Arc<Vec<u8>>, std::ops::Range<usize>),
    Retained(GoString),
}

// Keep one allocation per power-of-two size class and thread. A checked-out
// buffer holds at most twice the requested length. Live datums can move freely
// between threads because they exclusively own their bytes.
const MIN_CACHED_STRING_BYTES: usize = 64;
const MAX_CACHED_STRING_BYTES: usize = 4096;
const STRING_BUFFER_SLOTS: usize =
    (MAX_CACHED_STRING_BYTES.ilog2() - MIN_CACHED_STRING_BYTES.ilog2() + 1) as usize;

thread_local! {
    static STRING_SNAPSHOT_BUFFERS: [Cell<Vec<u8>>; STRING_BUFFER_SLOTS] =
        const { [const { Cell::new(Vec::new()) }; STRING_BUFFER_SLOTS] };
}

#[derive(Clone)]
struct StringSnapshot(Vec<u8>);

impl StringSnapshot {
    fn slot(size: usize) -> usize {
        let log2_rounded_up = usize::BITS - (size - 1).leading_zeros();
        (log2_rounded_up - MIN_CACHED_STRING_BYTES.ilog2()) as usize
    }

    fn copy_from(source: &[u8]) -> Self {
        let mut bytes = STRING_SNAPSHOT_BUFFERS
            .try_with(|buffers| buffers[Self::slot(source.len())].take())
            .unwrap_or_default();
        if bytes.capacity() < source.len() {
            bytes = source.to_vec();
        } else if bytes.len() >= source.len() {
            bytes.truncate(source.len());
            bytes.copy_from_slice(source);
        } else {
            bytes.clear();
            bytes.extend_from_slice(source);
        }
        Self(bytes)
    }
}

impl Drop for StringSnapshot {
    fn drop(&mut self) {
        let capacity = self.0.capacity();
        if (MIN_CACHED_STRING_BYTES..=MAX_CACHED_STRING_BYTES).contains(&capacity) {
            let _ = STRING_SNAPSHOT_BUFFERS.try_with(|buffers| {
                let slot = &buffers[Self::slot(capacity)];
                let previous = slot.replace(std::mem::take(&mut self.0));
                if previous.capacity() > capacity {
                    slot.set(previous);
                }
            });
        }
    }
}

impl AsRef<[u8]> for StringBytes {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Inline { bytes, len } => &bytes[..usize::from(*len)],
            Self::Owned(bytes) => bytes,
            Self::Snapshot(bytes) => &bytes.0,
            Self::Shared(bytes) => bytes,
            Self::Vector(owner, range) => &owner[range.clone()],
            Self::Retained(bytes) => bytes.as_bytes(),
        }
    }
}

impl PartialEq for StringBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for StringBytes {}

impl fmt::Debug for StringBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_ref().fmt(formatter)
    }
}

/// Failure at a Rust textual projection of Go `Datum.ToString` bytes, or at
/// one of Go's non-string range sentinel branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatumStringError {
    /// Byte-authoritative source output is not valid Rust UTF-8.
    InvalidUtf8(std::str::Utf8Error),
    /// Range sentinels are bounds, not SQL scalar strings. Go stores no
    /// interface payload for either sentinel, so both produce the same exact
    /// `Datum.ToString` error.
    RangeSentinel(DatumKind),
}

impl fmt::Display for DatumStringError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUtf8(error) => error.fmt(formatter),
            Self::RangeSentinel(_) => {
                formatter.write_str("cannot convert <nil>(type <nil>) to string")
            }
        }
    }
}

impl std::error::Error for DatumStringError {}

/// Failure to convert a datum to another scalar domain.
#[derive(Debug, Clone, PartialEq)]
pub enum DatumValueError {
    /// The datum kind has no source conversion for the requested target.
    Unsupported(DatumKind, &'static str),
    /// A byte-backed string is not UTF-8.
    InvalidUtf8(std::str::Utf8Error),
    /// Binary JSON construction failed.
    Json(BinaryJSONError),
    /// Go ErrInvalidJSONCharset: a binary literal cannot be a JSON document.
    InvalidJsonCharset,
    /// A source comparison conversion failed.
    Comparison(String),
    /// A DATE/DATETIME/TIMESTAMP source did not form a value the target
    /// accepts -- Go `types.ErrWrongValue`, MySQL 1292.
    ///
    /// It carries the value Go returns BESIDE the error: `convertToMysqlTime`
    /// and `convertToMysqlTimestamp` both do `ret.SetMysqlTime(t)` before
    /// returning, and `table.CastValue`'s `handleZeroDatetime` reads that
    /// datum on the very path where the error is downgraded to a warning. An
    /// error with no value would leave the non-strict write path with nothing
    /// to store; every caller that only wants the failure can still ignore
    /// the payload.
    IncorrectTemporal(Time),
}

impl fmt::Display for DatumValueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(kind, target) => {
                write!(formatter, "cannot convert {kind:?} to {target}")
            }
            Self::InvalidUtf8(error) => error.fmt(formatter),
            Self::Json(error) => error.fmt(formatter),
            Self::InvalidJsonCharset => formatter
                .write_str("Cannot create a JSON value from a string with CHARACTER SET 'binary'."),
            Self::Comparison(error) => formatter.write_str(error),
            Self::IncorrectTemporal(_) => formatter.write_str("incorrect temporal value"),
        }
    }
}

impl std::error::Error for DatumValueError {}

impl From<std::str::Utf8Error> for DatumValueError {
    fn from(error: std::str::Utf8Error) -> Self {
        Self::InvalidUtf8(error)
    }
}

impl From<BinaryJSONError> for DatumValueError {
    fn from(error: BinaryJSONError) -> Self {
        Self::Json(error)
    }
}

impl StringDatum {
    /// Maximum length of a copied string stored directly in its datum.
    pub const INLINE_CAPACITY: usize = 32;

    /// Creates a string payload from raw bytes and a registered collation.
    pub fn new(bytes: impl Into<Vec<u8>>, collation: Collation) -> Self {
        Self {
            bytes: StringBytes::Owned(bytes.into()),
            collation,
        }
    }

    /// Copies raw bytes with the given collation.
    #[inline]
    pub fn from_slice(bytes: &[u8], collation: Collation) -> Self {
        if (MIN_CACHED_STRING_BYTES..MAX_CACHED_STRING_BYTES).contains(&bytes.len()) {
            return Self {
                bytes: StringBytes::Snapshot(StringSnapshot::copy_from(bytes)),
                collation,
            };
        }
        if bytes.len() > Self::INLINE_CAPACITY {
            return Self::new(bytes.to_vec(), collation);
        }
        let mut inline = [0; Self::INLINE_CAPACITY];
        inline[..bytes.len()].copy_from_slice(bytes);
        Self {
            bytes: StringBytes::Inline {
                bytes: inline,
                len: bytes.len() as u8,
            },
            collation,
        }
    }

    /// Retains an immutable byte view as a string with the given collation.
    pub fn from_shared_bytes(bytes: bytes::Bytes, collation: Collation) -> Self {
        Self {
            bytes: StringBytes::Shared(bytes),
            collation,
        }
    }

    /// Retains a Go string's immutable backing with the given collation.
    #[inline]
    pub fn from_go_string(bytes: GoString, collation: Collation) -> Self {
        Self {
            bytes: StringBytes::Retained(bytes),
            collation,
        }
    }

    /// Retains a string view into an immutable vector. `bytes` must be a
    /// subslice of `owner`.
    #[inline]
    pub fn from_shared_subslice(owner: &Arc<Vec<u8>>, bytes: &[u8], collation: Collation) -> Self {
        Self::from_go_string(GoString::from_shared_subslice(owner, bytes), collation)
    }

    /// Returns the unchanged stored byte sequence.
    pub fn bytes(&self) -> &[u8] {
        self.bytes.as_ref()
    }

    /// Decodes the payload as UTF-8 without replacement.
    ///
    /// The datum remains byte-preserving when this fails. Callers that need
    /// character semantics must choose how the resulting error or warning is
    /// exposed; this representation layer never silently changes octets.
    pub fn as_utf8(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(self.bytes())
    }

    /// Consumes the string payload and returns its unchanged bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        match self.bytes {
            StringBytes::Inline { bytes, len } => bytes[..usize::from(len)].to_vec(),
            StringBytes::Owned(bytes) => bytes,
            StringBytes::Snapshot(mut bytes) => std::mem::take(&mut bytes.0),
            StringBytes::Shared(bytes) => bytes.into(),
            StringBytes::Vector(owner, range) => owner[range].to_vec(),
            StringBytes::Retained(bytes) => bytes.as_bytes().to_vec(),
        }
    }

    /// Returns the string's registered collation.
    pub const fn collation(&self) -> Collation {
        self.collation
    }

    /// Changes the collation without changing the stored bytes.
    pub fn set_collation(&mut self, collation: Collation) {
        self.collation = collation;
    }

    /// Derives the string's character set from the collation registry.
    pub fn charset(&self) -> Charset {
        self.collation.charset()
    }
}

/// A byte-preserving `pkg/types/datum.go::Datum` value.
///
/// Unlike Go's tagged storage box, the enum makes kind/payload disagreement
/// impossible.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Datum {
    /// SQL NULL and the zero/default datum state.
    #[default]
    Null,
    /// The range sentinel below every non-NULL datum (`KindMinNotNull`).
    MinNotNull,
    /// The range sentinel above every other datum (`KindMaxValue`).
    MaxValue,
    /// A signed 64-bit integer (`KindInt64`).
    Int(i64),
    /// An unsigned 64-bit integer (`KindUint64`).
    UInt(u64),
    /// An exact fixed-point decimal (`KindMysqlDecimal`).
    Decimal(Decimal),
    /// A double-precision floating-point number (`KindFloat64`).
    Real(f64),
    /// A single-precision value retaining Go's distinct `KindFloat32`.
    Float32(f64),
    /// Byte-preserving string data (`KindString`).
    String(StringDatum),
    /// Arbitrary octets with binary semantics (`KindBytes`).
    Bytes(Vec<u8>),
    /// Bit/hex literal (`KindBinaryLiteral`).
    BinaryLiteral(BinaryLiteral),
    /// MySQL duration (`KindMysqlDuration`).
    Duration(MySqlDuration),
    /// MySQL ENUM and its collation.
    Enum(MysqlEnum, Collation),
    /// MySQL BIT column value (`KindMysqlBit`).
    Bit(BinaryLiteral),
    /// MySQL SET and its collation.
    Set(MysqlSet, Collation),
    /// MySQL date/datetime/timestamp (`KindMysqlTime`).
    Time(Time),
    /// MySQL binary JSON (`KindMysqlJSON`).
    Json(BinaryJSON),
    /// Internal raw bytes (`KindRaw`).
    Raw(Vec<u8>),
    /// TiDB vector (`KindVectorFloat32`).
    VectorFloat32(VectorFloat32),
}

impl Datum {
    /// Go `Datum.Equals`: the same kind, bytes and collation; floats by their
    /// bits, decimals and times by value.
    #[must_use]
    pub fn equals(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Real(left), Self::Real(right)) | (Self::Float32(left), Self::Float32(right)) => {
                left.to_bits() == right.to_bits()
            }
            (Self::Time(left), Self::Time(right)) => left.compare(*right) == std::cmp::Ordering::Equal,
            _ => self == other,
        }
    }

    /// Equivalent to Go `MinNotNullDatum`.
    pub const fn min_not_null_datum() -> Self {
        Self::MinNotNull
    }

    /// Equivalent to Go `MaxValueDatum`.
    pub const fn max_value() -> Self {
        Self::MaxValue
    }

    /// Creates a signed integer datum.
    pub fn new_int(value: i64) -> Self {
        Self::Int(value)
    }

    /// Creates an unsigned integer datum without narrowing through `i64`.
    pub fn new_uint(value: u64) -> Self {
        Self::UInt(value)
    }

    /// Creates an exact decimal datum.
    pub fn new_decimal(value: Decimal) -> Self {
        Self::Decimal(value)
    }

    /// Creates a double-precision real datum.
    pub fn new_real(value: f64) -> Self {
        Self::Real(value)
    }

    /// Creates a source `KindFloat32`, preserving the supplied float64 payload.
    pub fn new_float32_from_f64(value: f64) -> Self {
        Self::Float32(value)
    }

    /// Creates a binary literal datum.
    pub fn new_binary_literal(value: BinaryLiteral) -> Self {
        Self::BinaryLiteral(value)
    }

    /// Creates a MySQL BIT datum.
    pub fn new_mysql_bit(value: BinaryLiteral) -> Self {
        Self::Bit(value)
    }

    /// Creates a MySQL duration datum.
    pub fn new_duration(value: MySqlDuration) -> Self {
        Self::Duration(value)
    }

    /// Creates a MySQL ENUM datum.
    pub fn new_enum(value: MysqlEnum, collation: Collation) -> Self {
        Self::Enum(value, collation)
    }

    /// Creates a MySQL SET datum.
    pub fn new_set(value: MysqlSet, collation: Collation) -> Self {
        Self::Set(value, collation)
    }

    /// Creates a MySQL temporal datum.
    pub fn new_time(value: Time) -> Self {
        Self::Time(value)
    }

    /// Creates a MySQL binary JSON datum.
    pub fn new_json(value: BinaryJSON) -> Self {
        Self::Json(value)
    }

    /// Creates internal raw bytes.
    pub fn new_raw(value: impl Into<Vec<u8>>) -> Self {
        Self::Raw(value.into())
    }

    /// Creates a vector datum.
    pub fn new_vector_float32(value: VectorFloat32) -> Self {
        Self::VectorFloat32(value)
    }

    /// Equivalent to Go `NewStringDatum`: the payload uses TiDB's default
    /// collation. `Into<Vec<u8>>` deliberately accepts raw bytes as well as
    /// Rust strings because a Go string is not required to be valid UTF-8.
    pub fn new_string_datum(bytes: impl Into<Vec<u8>>) -> Self {
        Self::new_collation_string_datum(bytes, Collation::DEFAULT)
    }

    /// Equivalent to Go `NewCollationStringDatum` / `SetString`, except the
    /// typed collation makes an unregistered name impossible.
    pub fn new_collation_string_datum(bytes: impl Into<Vec<u8>>, collation: Collation) -> Self {
        Self::String(StringDatum::new(bytes, collation))
    }

    /// Copies a string into this datum, reusing inline space or a same-sized
    /// owned buffer when available.
    #[inline]
    pub fn set_copied_string(&mut self, bytes: &[u8], collation: Collation) {
        // A string this datum alone owns is overwritten in place.
        if bytes.len() > StringDatum::INLINE_CAPACITY {
            if let Self::String(StringDatum {
                bytes: StringBytes::Retained(retained),
                collation: previous_collation,
            }) = self
            {
                if retained.overwrite_unique(bytes) {
                    *previous_collation = collation;
                    return;
                }
            }
        }
        match self {
            Self::String(StringDatum {
                bytes: StringBytes::Inline { bytes: buffer, len },
                collation: previous_collation,
            }) if bytes.len() <= StringDatum::INLINE_CAPACITY => {
                buffer[..bytes.len()].copy_from_slice(bytes);
                *len = bytes.len() as u8;
                *previous_collation = collation;
            }
            Self::String(StringDatum {
                bytes: StringBytes::Owned(buffer) | StringBytes::Snapshot(StringSnapshot(buffer)),
                collation: previous_collation,
            }) if bytes.len() > StringDatum::INLINE_CAPACITY && buffer.len() == bytes.len() => {
                buffer.copy_from_slice(bytes);
                *previous_collation = collation;
            }
            _ => *self = Self::String(StringDatum::from_slice(bytes, collation)),
        }
    }

    /// Whether [`Self::set_copied_string`] of `len` bytes overwrites this
    /// datum's own string buffer in place (Go `DatumWithBuffer`'s reuse).
    #[doc(hidden)]
    #[inline]
    pub fn reuses_string_buffer(&mut self, len: usize) -> bool {
        match self {
            Self::String(StringDatum {
                bytes: StringBytes::Owned(buffer) | StringBytes::Snapshot(StringSnapshot(buffer)),
                ..
            }) => len > StringDatum::INLINE_CAPACITY && buffer.len() == len,
            Self::String(StringDatum {
                bytes: StringBytes::Retained(bytes),
                ..
            }) => len > StringDatum::INLINE_CAPACITY && bytes.can_overwrite(len),
            _ => false,
        }
    }

    /// Sets a string view, reusing the held reference when reading from the
    /// same immutable vector.
    #[doc(hidden)]
    #[inline]
    pub fn set_retained_string(
        &mut self,
        bytes: &Arc<Vec<u8>>,
        range: std::ops::Range<usize>,
        collation: Collation,
    ) {
        assert!(range.start <= range.end && range.end <= bytes.len());
        if let Self::String(StringDatum {
            bytes: StringBytes::Vector(owner, previous_range),
            collation: previous_collation,
        }) = self
        {
            if Arc::ptr_eq(owner, bytes) {
                *previous_range = range;
                *previous_collation = collation;
                return;
            }
        }
        *self = Self::String(StringDatum {
            bytes: StringBytes::Vector(Arc::clone(bytes), range),
            collation,
        });
    }

    /// Equivalent to Go `NewBytesDatum` / `SetBytes`. A byte datum always has
    /// the binary collation; there is no metadata field that can contradict
    /// that invariant.
    pub fn new_bytes_datum(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes(bytes.into())
    }

    /// Returns the datum's source-level kind.
    pub const fn kind(&self) -> DatumKind {
        match self {
            Self::Null => DatumKind::Null,
            Self::MinNotNull => DatumKind::MinNotNull,
            Self::MaxValue => DatumKind::MaxValue,
            Self::Int(_) => DatumKind::Int,
            Self::UInt(_) => DatumKind::UInt,
            Self::Decimal(_) => DatumKind::Decimal,
            Self::Real(_) => DatumKind::Real,
            Self::Float32(_) => DatumKind::Float32,
            Self::String(_) => DatumKind::String,
            Self::Bytes(_) => DatumKind::Bytes,
            Self::BinaryLiteral(_) => DatumKind::BinaryLiteral,
            Self::Duration(_) => DatumKind::Duration,
            Self::Enum(_, _) => DatumKind::Enum,
            Self::Bit(_) => DatumKind::Bit,
            Self::Set(_, _) => DatumKind::Set,
            Self::Time(_) => DatumKind::Time,
            Self::Json(_) => DatumKind::Json,
            Self::Raw(_) => DatumKind::Raw,
            Self::VectorFloat32(_) => DatumKind::VectorFloat32,
        }
    }

    /// Returns whether this datum is SQL NULL.
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Returns whether this datum is Go TiDB's minimum non-NULL range sentinel.
    pub const fn is_min_not_null(&self) -> bool {
        matches!(self, Self::MinNotNull)
    }

    /// Returns whether this datum is Go TiDB's maximum range sentinel.
    pub const fn is_max_value(&self) -> bool {
        matches!(self, Self::MaxValue)
    }

    /// Returns whether this datum is a non-scalar range endpoint.
    pub const fn is_range_sentinel(&self) -> bool {
        matches!(self, Self::MinNotNull | Self::MaxValue)
    }
    /// Returns the signed payload when this is [`Datum::Int`].
    pub const fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    /// Go Datum.GetInt64 reads the numeric carrier without converting the kind.
    /// Variants with no integer carrier have zero, as in a newly constructed Go datum.
    pub fn get_int64(&self) -> i64 {
        match self {
            Self::Int(value) => *value,
            Self::UInt(value) => *value as i64,
            Self::Real(value) | Self::Float32(value) => value.to_bits() as i64,
            Self::Duration(value) => value.nanoseconds(),
            Self::Enum(value, _) => value.value() as i64,
            Self::Set(value, _) => value.value() as i64,
            Self::Json(value) => i64::from(value.type_code()),
            _ => 0,
        }
    }

    /// [`Self::get_int64`] of an integer, `None` for every other kind.
    pub const fn int_bits(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::UInt(value) => Some(*value as i64),
            _ => None,
        }
    }

    /// [`Self::get_uint64`] of an integer, `None` for every other kind.
    pub fn uint_bits(&self) -> Option<u64> {
        self.int_bits().map(|value| value as u64)
    }

    /// Go `Datum.GetUint64`: the same carrier, unsigned.
    pub fn get_uint64(&self) -> u64 {
        self.get_int64() as u64
    }

    /// Go `Datum.GetFloat64`: the same carrier read as the bits of a double.
    pub fn get_float64(&self) -> f64 {
        f64::from_bits(self.get_uint64())
    }

    /// Go `Datum.GetFloat32`.
    pub fn get_float32(&self) -> f32 {
        self.get_float64() as f32
    }

    /// Returns the unsigned payload when this is [`Datum::UInt`].
    pub const fn as_uint(&self) -> Option<u64> {
        match self {
            Self::UInt(value) => Some(*value),
            _ => None,
        }
    }

    /// Borrows the decimal payload when this is [`Datum::Decimal`].
    pub const fn as_decimal(&self) -> Option<&Decimal> {
        match self {
            Self::Decimal(value) => Some(value),
            _ => None,
        }
    }

    /// Returns the floating-point payload when this is [`Datum::Real`].
    pub const fn as_real(&self) -> Option<f64> {
        match self {
            Self::Real(value) | Self::Float32(value) => Some(*value),
            _ => None,
        }
    }

    /// Borrows the binary JSON payload when this is [`Datum::Json`].
    pub const fn as_json(&self) -> Option<&BinaryJSON> {
        match self {
            Self::Json(value) => Some(value),
            _ => None,
        }
    }

    /// Borrows the string payload and its collation metadata.
    pub const fn as_string(&self) -> Option<&StringDatum> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    /// Mirrors the byte-level behavior shared by Go `GetString` and
    /// `GetBytes`: string, bytes, and internal raw datums expose the stored
    /// payload without validating, replacing, or truncating it.
    pub fn as_raw_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::String(value) => Some(value.bytes()),
            Self::Bytes(value) | Self::Raw(value) => Some(value),
            _ => None,
        }
    }

    /// Source `Datum.GetBytes`, which reads the datum's `b` field whatever the
    /// kind is and answers an empty slice when nothing was stored there. Every
    /// setter that writes `b` is covered: `SetString`/`SetBytes`/`SetRaw`,
    /// `SetBinaryLiteral`/`SetMysqlBit`, and `SetMysqlEnum`/`SetMysqlSet`,
    /// which both store the member NAME.
    ///
    /// `as_raw_bytes` is the narrower accessor for callers that must
    /// distinguish "no payload" from "empty payload"; anything transcreating a
    /// Go function whose body says `d.GetBytes()` wants this one, because
    /// Go has no such distinction to make.
    pub fn go_bytes(&self) -> &[u8] {
        match self {
            Self::String(value) => value.bytes(),
            Self::Bytes(value) | Self::Raw(value) => value,
            Self::BinaryLiteral(value) | Self::Bit(value) => value.as_bytes(),
            Self::Enum(value, _) => value.name().as_bytes(),
            Self::Set(value, _) => value.name().as_bytes(),
            _ => &[],
        }
    }

    /// Go `Datum.GetString`: [`Self::go_bytes`] as text, a byte that is not
    /// UTF-8 as U+FFFD.
    pub fn get_string(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(self.go_bytes())
    }

    /// Go `Datum.GetBytes` of every kind: a JSON or vector datum holds its
    /// value typed here, and answers the bytes Go keeps in `b`.
    pub fn get_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::Json(value) => std::borrow::Cow::Borrowed(value.value()),
            Self::VectorFloat32(value) => std::borrow::Cow::Owned(value.serialize()),
            _ => std::borrow::Cow::Borrowed(self.go_bytes()),
        }
    }

    /// Consumes a string, bytes, or raw datum and returns its unchanged payload.
    pub fn into_raw_bytes(self) -> Option<Vec<u8>> {
        match self {
            Self::String(value) => Some(value.into_bytes()),
            Self::Bytes(value) | Self::Raw(value) => Some(value),
            _ => None,
        }
    }

    /// Go `SetBytes` records `charset.CollationBin`; string collation is kept
    /// on its payload. Numeric and NULL datums have no string collation.
    pub const fn collation(&self) -> Option<Collation> {
        match self {
            Self::String(value) => Some(value.collation()),
            Self::Bytes(_) => Some(Collation::Binary),
            Self::Enum(_, collation) | Self::Set(_, collation) => Some(*collation),
            _ => None,
        }
    }

    /// Derives the string datum's character set from its collation.
    pub fn charset(&self) -> Option<Charset> {
        self.collation().map(Collation::charset)
    }

    /// Source `Datum.GetBinaryStringEncoded`.
    pub fn get_binary_string_encoded(&self) -> Option<Vec<u8>> {
        let bytes = self.as_raw_bytes()?;
        let charset = self.charset()?;
        Some(
            crate::find_encoding_take_utf8_as_noop(charset.name())
                .transform(bytes, TransformOp::ENCODE_NO_ERR)
                .into_parts()
                .0,
        )
    }

    /// Source `Datum.GetBinaryStringDecoded`, which reads `GetBytes` and so
    /// applies to every kind that stores a payload -- including the
    /// `BinaryLiteral` and `Bit` kinds that are the ONLY ones Go's
    /// `convertToString` and `pkg/ddl`'s `getDefaultValue` call it on.
    pub fn binary_string_decoded(&self, flags: ConversionFlags, charset: &str) -> EncodingResult {
        let bytes = self.go_bytes();
        let Some(encoding) = datum_encoding(flags, charset) else {
            return Encoding::Binary.transform(bytes, TransformOp::DECODE);
        };
        encoding.transform(bytes, TransformOp::DECODE)
    }

    /// Source `Datum.GetStringWithCheck`.
    pub fn get_string_with_check(
        &self,
        flags: ConversionFlags,
        charset: &str,
    ) -> Option<EncodingResult> {
        let bytes = self.as_raw_bytes()?;
        let Some(encoding) = datum_encoding(flags, charset) else {
            return Some(Encoding::Binary.transform(bytes, TransformOp::REPLACE));
        };
        if encoding.is_valid(bytes) {
            Some(Encoding::Binary.transform(bytes, TransformOp::REPLACE))
        } else {
            Some(encoding.transform(bytes, TransformOp::REPLACE))
        }
    }

    /// Replaces the datum with SQL NULL.
    pub fn set_null(&mut self) {
        *self = Self::Null;
    }

    /// Equivalent to Go `Datum.SetMinNotNull`.
    pub fn set_min_not_null(&mut self) {
        *self = Self::MinNotNull;
    }

    /// Replaces the datum with raw string bytes and a registered collation.
    pub fn set_string(&mut self, bytes: impl Into<Vec<u8>>, collation: Collation) {
        *self = Self::new_collation_string_datum(bytes, collation);
    }

    /// Replaces the datum with arbitrary binary bytes.
    pub fn set_bytes(&mut self, bytes: impl Into<Vec<u8>>) {
        *self = Self::new_bytes_datum(bytes);
    }
    /// Go `Datum.String`: the kind's name and the value (`%v %v`).
    #[must_use]
    pub fn string(&self) -> String {
        let kind = match self {
            Self::Null => "KindNull",
            Self::Int(_) => "KindInt64",
            Self::UInt(_) => "KindUint64",
            Self::Real(_) => "KindFloat64",
            Self::Float32(_) => "KindFloat32",
            Self::String(_) => "KindString",
            Self::Bytes(_) => "KindBytes",
            Self::BinaryLiteral(_) => "KindBinaryLiteral",
            Self::Decimal(_) => "KindMysqlDecimal",
            Self::Duration(_) => "KindMysqlDuration",
            Self::Enum(_, _) => "KindMysqlEnum",
            Self::Bit(_) => "KindMysqlBit",
            Self::Set(_, _) => "KindMysqlSet",
            Self::Time(_) => "KindMysqlTime",
            Self::MinNotNull => "KindMinNotNull",
            Self::MaxValue => "KindMaxValue",
            Self::Raw(_) => "KindRaw",
            Self::Json(_) => "KindMysqlJSON",
            Self::VectorFloat32(_) => "KindVectorFloat32",
        };
        // `%v` of `GetValue()`; a string or byte slice is `%q` without its
        // quotes.
        let unquoted = |bytes: &[u8]| {
            let quoted = tidb_go_strconv::quote_bytes(bytes);
            quoted[1..quoted.len() - 1].to_owned()
        };
        let value = match self {
            Self::Null => "<nil>".to_owned(),
            Self::Int(value) => value.to_string(),
            Self::UInt(value) => value.to_string(),
            Self::Real(value) => tidb_go_strconv::format_float(*value, b'g', -1, 64),
            Self::Float32(value) => {
                tidb_go_strconv::format_float(f64::from(*value), b'g', -1, 32)
            }
            Self::String(value) => unquoted(value.bytes()),
            Self::Bytes(value) | Self::Raw(value) => unquoted(value),
            _ => self.sql_string().unwrap_or_else(|_| self.label()),
        };
        format!("{kind} {value}")
    }

    /// Go `Datum.MemUsage`: `EmptyDatumSize + cap(d.b) + len(d.collation)`.
    ///
    /// Go keeps every variable-length payload in the single `d.b` byte slice
    /// and every fixed-width one (int, real, decimal, time, duration) inline or
    /// behind `d.x`, which this does not count either. The collation term is
    /// the one Go's setters store: `binary` for `SetBytes` and
    /// `SetBinaryLiteral`, none for a bit value. One named departure: the
    /// payload term is a LENGTH where Go reads a capacity -- every payload here
    /// is built exactly-sized, so a datum whose buffer was over-reserved and
    /// then shortened is under-reported by the slack.
    #[must_use]
    pub fn mem_usage(&self) -> i64 {
        let (payload, collation) = match self {
            Self::String(value) => (value.bytes().len(), value.collation().name().len()),
            Self::Bytes(value) => (value.len(), Collation::Binary.name().len()),
            Self::BinaryLiteral(value) => (value.as_bytes().len(), Collation::Binary.name().len()),
            Self::Bit(value) => (value.as_bytes().len(), 0),
            Self::Raw(value) => (value.len(), 0),
            Self::Json(value) => (value.value().len(), 0),
            Self::VectorFloat32(value) => (value.serialized_size(), 0),
            Self::Enum(value, collation) => (value.name().len(), collation.name().len()),
            Self::Set(value, collation) => (value.name().len(), collation.name().len()),
            _ => (0, 0),
        };
        EMPTY_DATUM_SIZE + (payload + collation) as i64
    }

    /// Go `Datum.EstimatedMemUsage`: `sizeOfEmptyDatum` plus the decimal or
    /// time struct, the vector, or the `d.b` payload.
    #[must_use]
    pub fn estimated_mem_usage(&self) -> i64 {
        let payload = match self {
            Self::Decimal(_) => SIZE_OF_MY_DECIMAL,
            Self::Time(_) => SIZE_OF_MYSQL_TIME,
            Self::VectorFloat32(value) => value.estimated_mem_usage(),
            Self::String(value) => value.bytes().len(),
            Self::Bytes(value) | Self::Raw(value) => value.len(),
            Self::BinaryLiteral(value) | Self::Bit(value) => value.as_bytes().len(),
            Self::Json(value) => value.value().len(),
            Self::Enum(value, _) => value.name().len(),
            Self::Set(value, _) => value.name().len(),
            _ => 0,
        };
        EMPTY_DATUM_SIZE + payload as i64
    }
}

/// Go `types.EmptyDatumSize` (`datum.go:82`): `unsafe.Sizeof(Datum{})` on
/// 64-bit, the constant every Go memory estimate charges per datum, so a
/// tracker is charged what Go charges rather than this enum's own layout.
pub const EMPTY_DATUM_SIZE: i64 = 72;
/// Go `sizeOfMyDecimal`: `MyDecimalStructSize`.
const SIZE_OF_MY_DECIMAL: usize = 40;
/// Go `sizeOfMysqlTime`: `unsafe.Sizeof(ZeroTime)`, one packed `uint64`.
const SIZE_OF_MYSQL_TIME: usize = 8;

fn datum_encoding(flags: ConversionFlags, charset: &str) -> Option<Encoding> {
    let mut encoding = crate::find_encoding(charset);
    if (encoding.encoding_type() == EncodingType::Utf8 && flags.skip_utf8_check())
        || (encoding.encoding_type() == EncodingType::Ascii && flags.skip_ascii_check())
    {
        return None;
    }
    if charset == "utf8" && !flags.skip_utf8mb4_check() {
        encoding = Encoding::Utf8Mb3Strict;
    }
    Some(encoding)
}

pub(super) fn decimal_from_bytes(bytes: &[u8]) -> Result<Converted<Decimal>, DatumValueError> {
    // Go's `MyDecimal.FromString` scans a byte string and stops at the first
    // non-numeric byte; it does not require the source `string` to be UTF-8.
    // Decimal comparison/conversion therefore keeps the best-effort zero (or
    // numeric prefix) and its truncation event for arbitrary octets.
    Ok(crate::convert::decimal_from_text(bytes))
}

/// Deep-copies a datum row.
pub fn clone_row(row: &[Datum]) -> Vec<Datum> {
    row.to_vec()
}

/// Returns whether any datum is SQL NULL.
pub fn datums_contain_null(datums: &[Datum]) -> bool {
    datums.iter().any(Datum::is_null)
}

/// Source `SortDatums`, using each right-hand datum's collation.
/// A failed comparison counts as a tie. The final comparison's error
/// determines the return value.
pub fn sort_datums(datums: &mut [Datum]) -> Result<(), DatumValueError> {
    if datums.len() < 2 {
        return Ok(());
    }

    let mut last_error = None;
    go_sort_func_by(datums, |left, right| {
        let collation = right.collation().unwrap_or(Collation::Utf8Mb4Bin);
        let (order, error) = match (left, right) {
            (Datum::Int(left), Datum::Int(right)) => (left.cmp(right), None),
            (Datum::String(left), Datum::String(right)) => {
                (collation.compare(left.bytes(), right.bytes()), None)
            }
            (Datum::Decimal(left), Datum::Decimal(right)) => (left.cmp(right), None),
            _ => left.compare_with_error(right, collation),
        };
        last_error = error;
        if last_error.is_some() {
            Ordering::Equal
        } else {
            order
        }
    });
    last_error.map_or(Ok(()), Err)
}

/// Go `types.EstimatedMemUsage`: one row's datums, as many times as there
/// are rows.
#[must_use]
pub fn estimated_mem_usage(array: &[Datum], num_of_rows: usize) -> i64 {
    if num_of_rows == 0 {
        return 0;
    }
    array.iter().map(Datum::estimated_mem_usage).sum::<i64>() * num_of_rows as i64
}

#[cfg(test)]
mod tests {
    use super::{
        clone_row, datums_contain_null, datums_to_string, datums_to_str_no_err,
        datums_to_str_no_err_smart, estimated_mem_usage, is_printable, sort_datums, Datum,
        DatumKind, StringDatum,
    };
    use crate::{
        parse_datetime, parse_enum_value, BinaryJSON, BinaryLiteral, Charset, Collation,
        ConversionFlags, Decimal, MySqlDuration,
    };

    /// Source: `pkg/types/datum.go` (`NewStringDatum`,
    /// `NewCollationStringDatum`, `GetString`, `GetBytes`, and `SetBytes`).
    #[test]
    fn go_string_and_bytes_contract_keeps_arbitrary_octets() {
        let raw = vec![b'a', 0, 0xff, 0xfe, b'z'];

        let string = Datum::new_collation_string_datum(raw.clone(), Collation::Utf8Mb4Bin);
        assert_eq!(string.kind(), DatumKind::String);
        assert_eq!(string.as_raw_bytes(), Some(raw.as_slice()));
        assert_eq!(string.collation(), Some(Collation::Utf8Mb4Bin));
        assert_eq!(string.charset(), Some(Charset::Utf8Mb4));
        assert!(std::str::from_utf8(string.as_raw_bytes().unwrap()).is_err());

        let bytes = Datum::new_bytes_datum(raw.clone());
        assert_eq!(bytes.kind(), DatumKind::Bytes);
        assert_eq!(bytes.as_raw_bytes(), Some(raw.as_slice()));
        assert_eq!(bytes.collation(), Some(Collation::Binary));
        assert_eq!(bytes.charset(), Some(Charset::Binary));
    }

    #[test]
    fn copied_string_datum_preserves_bytes_at_inline_limit() {
        let max = StringDatum::INLINE_CAPACITY;
        for len in [0, 1, max, max + 1] {
            let bytes: Vec<_> = (0..len).map(|i| (0xff ^ i) as u8).collect();
            let datum = StringDatum::from_slice(&bytes, Collation::Utf8Mb4Bin);
            assert_eq!(datum.collation(), Collation::Utf8Mb4Bin);
            assert_eq!(datum, StringDatum::new(bytes.clone(), Collation::Utf8Mb4Bin));
            assert_eq!(datum.clone().into_bytes(), bytes);
        }
    }

    #[test]
    fn copied_string_buffer_recycles_only_after_drop() {
        std::thread::spawn(|| {
            let bytes = [0xff; 1024];
            let first = StringDatum::from_slice(&bytes, Collation::Binary);
            let first_ptr = first.bytes().as_ptr();
            let second = StringDatum::from_slice(&[b's'; 256], Collation::Utf8Mb4Bin);
            assert_ne!(first_ptr, second.bytes().as_ptr());
            let second = second.into_bytes();

            drop(first);
            let slot = super::StringSnapshot::slot(bytes.len());
            let buffer = super::STRING_SNAPSHOT_BUFFERS.with(|buffers| buffers[slot].take());
            assert_eq!(buffer.as_ptr(), first_ptr);
            super::STRING_SNAPSHOT_BUFFERS.with(|buffers| buffers[slot].set(buffer));

            let replacement = StringDatum::from_slice(&[b'r'; 768], Collation::Utf8Mb4Bin);
            assert_eq!(replacement.bytes().as_ptr(), first_ptr);
            assert_eq!(replacement.bytes(), &[b'r'; 768]);
            assert_eq!(replacement.collation(), Collation::Utf8Mb4Bin);
            assert_eq!(second, [b's'; 256]);

            drop(replacement);
            let small = StringDatum::from_slice(&[b't'; 64], Collation::Binary).into_bytes();
            assert_eq!(small, [b't'; 64]);
            assert!(small.capacity() <= 128);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn source_binary_string_encoding_and_validation_rows() {
        let utf8 = "你好".as_bytes();
        let gbk = [0xC4, 0xE3, 0xBA, 0xC3];

        for (datum, expected) in [
            (
                Datum::new_collation_string_datum(utf8, Collation::Utf8Bin),
                utf8.to_vec(),
            ),
            (
                Datum::new_collation_string_datum(utf8, Collation::Utf8Mb4Bin),
                utf8.to_vec(),
            ),
            (
                Datum::new_collation_string_datum(utf8, Collation::GbkBin),
                gbk.to_vec(),
            ),
            (Datum::new_bytes_datum(gbk), gbk.to_vec()),
        ] {
            assert_eq!(datum.get_binary_string_encoded().unwrap(), expected);
        }

        let decoded =
            Datum::new_bytes_datum(gbk).binary_string_decoded(ConversionFlags::default(), "gbk");
        assert_eq!(decoded.bytes(), utf8);
        assert!(decoded.error().is_none());

        let invalid_utf8 = Datum::new_string_datum([utf8, &[0x81]].concat());
        let checked = invalid_utf8
            .get_string_with_check(ConversionFlags::default(), "utf8mb4")
            .unwrap();
        assert!(checked.error().is_some());
        assert_eq!(checked.bytes(), [utf8, b"?"].concat());

        let skipped = invalid_utf8
            .get_string_with_check(
                ConversionFlags::default().with_skip_utf8_check(true),
                "utf8mb4",
            )
            .unwrap();
        assert!(skipped.error().is_none());
        assert_eq!(skipped.bytes(), [utf8, &[0x81]].concat());

        let utf8mb4 = Datum::new_string_datum("𠆢");
        assert!(utf8mb4
            .get_string_with_check(ConversionFlags::default(), "utf8")
            .unwrap()
            .error()
            .is_some());
        assert!(utf8mb4
            .get_string_with_check(
                ConversionFlags::default().with_skip_utf8mb4_check(true),
                "utf8",
            )
            .unwrap()
            .error()
            .is_none());
    }

    /// Source: `pkg/types/convert_test.go::TestConvertToStringWithCheck`.
    #[test]
    fn test_convert_to_string_with_check() {
        let utf8 = "你好".as_bytes();
        let utf8mb4 = "你好👋".as_bytes();
        let invalid_utf8 = [utf8, &[0x81]].concat();
        for (input, charset, flags, valid) in [
            (utf8, "utf8mb4", ConversionFlags::default(), true),
            (utf8mb4, "utf8mb4", ConversionFlags::default(), true),
            (
                utf8,
                "utf8mb4",
                ConversionFlags::default().with_skip_utf8_check(true),
                true,
            ),
            (
                utf8mb4,
                "utf8mb4",
                ConversionFlags::default().with_skip_utf8_check(true),
                true,
            ),
            (
                invalid_utf8.as_slice(),
                "utf8mb4",
                ConversionFlags::default().with_skip_utf8_check(true),
                true,
            ),
            (
                invalid_utf8.as_slice(),
                "utf8mb4",
                ConversionFlags::default(),
                false,
            ),
            (
                invalid_utf8.as_slice(),
                "ascii",
                ConversionFlags::default(),
                false,
            ),
            (
                invalid_utf8.as_slice(),
                "ascii",
                ConversionFlags::default().with_skip_ascii_check(true),
                true,
            ),
            (utf8mb4, "utf8", ConversionFlags::default(), false),
            (
                utf8mb4,
                "utf8",
                ConversionFlags::default().with_skip_utf8mb4_check(true),
                true,
            ),
        ] {
            let checked = Datum::new_string_datum(input)
                .get_string_with_check(flags, charset)
                .unwrap();
            assert_eq!(checked.error().is_none(), valid, "{charset} {input:?}");
            if valid {
                assert_eq!(checked.bytes(), input, "{charset} {input:?}");
            }
        }
    }

    /// Complete typed translation of `pkg/types/datum_test.go::TestDatum`.
    ///
    /// Go's sixth row, `[]int{1}`, exercises `KindInterface`. Rust's closed
    /// [`Datum`] domain deliberately has no interface payload, so that row is
    /// unrepresentable rather than silently mapped to a different SQL kind.
    #[test]
    fn test_datum() {
        let rows = [
            (Datum::Int(1), DatumKind::Int, "1"),
            (Datum::UInt(1), DatumKind::UInt, "1"),
            (Datum::Real(1.1), DatumKind::Real, "1.1"),
            (Datum::new_string_datum("abc"), DatumKind::String, "abc"),
            (Datum::new_bytes_datum("abc"), DatumKind::Bytes, "abc"),
        ];
        assert_eq!(rows.len(), 5, "all representable Go source rows");
        for (datum, kind, text) in rows {
            assert_eq!(datum.kind(), kind);
            assert_eq!(datum.clone(), datum);
            assert_eq!(datum.sql_string().unwrap(), text);
            if matches!(kind, DatumKind::String | DatumKind::Bytes) {
                assert_eq!(datum.as_raw_bytes().unwrap().len(), 3);
            }
        }
    }

    #[test]
    fn scalar_constructor_supplemental() {
        assert!(Datum::default().is_null());
        assert_eq!(Datum::new_int(-1).as_int(), Some(-1));
        assert_eq!(Datum::new_uint(u64::MAX).as_uint(), Some(u64::MAX));
        assert_eq!(Datum::new_real(1.25).as_real(), Some(1.25));

        let decimal = Decimal::from_literal("72.5");
        assert_eq!(
            Datum::new_decimal(decimal.clone()).as_decimal(),
            Some(&decimal)
        );

        let string = Datum::new_string_datum("abc");
        assert_eq!(string.as_raw_bytes(), Some(&b"abc"[..]));
        assert_eq!(string.collation(), Some(Collation::DEFAULT));
    }

    #[test]
    fn test_is_null() {
        for (datum, expected) in [
            (Datum::Null, true),
            (Datum::Int(0), false),
            (Datum::Int(1), false),
            (Datum::Real(1.1), false),
            (Datum::new_string_datum("string"), false),
            (Datum::new_string_datum(""), false),
        ] {
            assert_eq!(datum.is_null(), expected, "{datum:?}");
        }
    }

    /// Replacing a datum through Go's setters must replace kind-specific
    /// metadata as well. The enum assignment makes that transition atomic.
    #[test]
    fn setters_replace_kind_and_string_metadata_together() {
        let mut datum = Datum::new_bytes_datum(vec![0xff, 0]);
        datum.set_string(vec![0xfe, 0], Collation::Utf8Mb4Bin);
        assert_eq!(datum.kind(), DatumKind::String);
        assert_eq!(datum.collation(), Some(Collation::Utf8Mb4Bin));

        datum.set_bytes(vec![0xfd, 0]);
        assert_eq!(datum.kind(), DatumKind::Bytes);
        assert_eq!(datum.collation(), Some(Collation::Binary));

        datum.set_null();
        assert!(datum.is_null());
        assert_eq!(datum.as_raw_bytes(), None);
        assert_eq!(datum.collation(), None);
    }

    #[test]
    fn test_clone_datum() {
        let row = vec![
            Datum::Int(72),
            Datum::UInt(72),
            Datum::new_string_datum("abcd"),
            Datum::new_bytes_datum(b"abcd"),
            Datum::new_raw(b"raw"),
        ];
        let cloned = clone_row(&row);
        assert_eq!(cloned, row);
        assert_ne!(
            cloned[2].as_raw_bytes().unwrap().as_ptr(),
            row[2].as_raw_bytes().unwrap().as_ptr()
        );
        assert_ne!(
            cloned[3].as_raw_bytes().unwrap().as_ptr(),
            row[3].as_raw_bytes().unwrap().as_ptr()
        );
        assert_ne!(
            cloned[4].as_raw_bytes().unwrap().as_ptr(),
            row[4].as_raw_bytes().unwrap().as_ptr()
        );
    }

    #[test]
    fn test_estimated_mem_usage() {
        // Go `TestEstimatedMemUsage`.
        let bytes = b"abcd";
        let enum_value = parse_enum_value(&["a"], 1).unwrap();
        let row = vec![
            Datum::Int(1),
            Datum::Real(1.0),
            Datum::Float32(1.0),
            Datum::new_string_datum(bytes),
            Datum::new_bytes_datum(bytes),
            Datum::new_decimal(Decimal::from_literal("1234.1234")),
            Datum::new_enum(enum_value, Collation::Binary),
        ];
        // Go's sizes on 64-bit: a 72-byte Datum and a 40-byte MyDecimal.
        let bytes_consumed = 10 * (row.len() as i64 * 72 + 40 + bytes.len() as i64 * 2 + "a".len() as i64);
        assert_eq!(bytes_consumed, 5_530);
        assert_eq!(estimated_mem_usage(&row, 10), bytes_consumed);
        assert_eq!(estimated_mem_usage(&row, 0), 0);
    }

    /// Go `Datum.String`: `%v %v` of the kind and `GetValue()`, a string
    /// or byte slice `%q`-escaped without its quotes.
    #[test]
    fn datum_string_is_gos_kind_and_value() {
        assert_eq!(Datum::Null.string(), "KindNull <nil>");
        assert_eq!(Datum::Int(-7).string(), "KindInt64 -7");
        assert_eq!(Datum::UInt(7).string(), "KindUint64 7");
        assert_eq!(Datum::Real(1e21).string(), "KindFloat64 1e+21");
        assert_eq!(Datum::Real(0.5).string(), "KindFloat64 0.5");
        assert_eq!(Datum::new_string_datum("a\"b\n").string(), "KindString a\\\"b\\n");
        assert_eq!(Datum::new_bytes_datum(b"\xff\x01".to_vec()).string(), "KindBytes \\xff\\x01");
    }

    #[test]
    fn test_datums_to_string() {
        let zero_time = Datum::new_time(
            parse_datetime("0000-00-00 00:00:00", &tidb_go_zoneinfo::Location::UTC, true, false)
                .unwrap()
                .time,
        );
        let datums = [
            Datum::Int(1),
            Datum::UInt(2),
            Datum::Float32(-3.1111111),
            Datum::Real(4.123),
            Datum::Real(f64::INFINITY),
            Datum::new_decimal(Decimal::from_literal("6.6")),
            Datum::new_string_datum("abc"),
            Datum::new_collation_string_datum("", Collation::Binary),
            Datum::new_duration(MySqlDuration::from_nanoseconds(11_111, 0).unwrap()),
            zero_time,
            Datum::new_bytes_datum(b"xxx"),
            Datum::new_binary_literal(BinaryLiteral::from(Vec::<u8>::new())),
            Datum::new_json(BinaryJSON::parse("null").unwrap()),
            Datum::MinNotNull,
            Datum::MaxValue,
        ];
        assert_eq!(
            datums_to_string(&datums, true, false).unwrap(),
            "(1, 2, -3.1111112, 4.123, +Inf, 6.6, \"abc\", \"\", 00:00:00, \
             0000-00-00 00:00:00, xxx, , null, -inf, +inf)"
        );
    }

    #[test]
    fn datum_row_helpers() {
        assert!(datums_contain_null(&[Datum::Int(1), Datum::Null]));
        assert!(!datums_contain_null(&[Datum::Int(1), Datum::UInt(2)]));

        let mut sortable = vec![Datum::Int(3), Datum::Int(-1), Datum::Int(2)];
        sort_datums(&mut sortable).unwrap();
        assert_eq!(sortable, vec![Datum::Int(-1), Datum::Int(2), Datum::Int(3)]);
        assert_eq!(
            datums_to_str_no_err(&[Datum::Int(1), Datum::UInt(2)]),
            "(1, 2)"
        );
        assert_eq!(
            datums_to_str_no_err_smart(&[Datum::new_string_datum("a\0b")]),
            "0x610062"
        );
    }

    #[test]
    fn sort_datums_uses_right_collation_and_last_comparison_error() {
        let mut strings = [
            Datum::new_collation_string_datum("a", Collation::Binary),
            Datum::new_collation_string_datum("Z", Collation::Utf8Mb4GeneralCi),
        ];
        sort_datums(&mut strings).unwrap();
        assert_eq!(strings[0].as_raw_bytes(), Some(b"Z".as_slice()));

        let original = [
            Datum::Int(2),
            Datum::new_collation_string_datum("bad", Collation::Binary),
            Datum::Int(1),
            Datum::Int(3),
        ];
        let mut values = original.clone();
        assert!(sort_datums(&mut values[..3]).is_err());
        assert_eq!(values, original);
        sort_datums(&mut values).unwrap();
        assert_eq!(values, original);
    }

    #[test]
    fn test_is_printable() {
        for (input, expected) in [
            (b"abc".as_slice(), true),
            (b"a\0bc".as_slice(), false),
            ("abcé".as_bytes(), true),
            (&[b'a', b'b', b'c', 0xc3], false),
        ] {
            assert_eq!(is_printable(input), expected, "{input:?}");
        }
    }
}
