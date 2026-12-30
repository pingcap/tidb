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

//! Go `pkg/executor/aggfuncs` helpers shared by the `func_*` ports.

use tidb_driver_error::ExecError;

use tidb_charset::Collation;
use tidb_datatype::CollationCollator;
use tidb_codec::encode_compact_bytes;
use tidb_datatype::{Datum, TimeType};
use tidb_expr::expression::Expression;
use tidb_exprctx::Columns;

/// The derived collation of a group-by expression.
pub fn expr_collation(expr: &Expression) -> tidb_charset::Collation {
    tidb_expr::collation_derive::collation_of_node(expr)
}

/// Go `SessionVars.GroupConcatMaxLen` as this statement sees it.
pub fn group_concat_max_len<C: Columns + ?Sized>(ctx: &C) -> u64 {
    match ctx.sysvar(None, "group_concat_max_len") {
        Some(Datum::UInt(value)) => value,
        Some(Datum::Int(value)) if value >= 0 => value as u64,
        // Go `DefGroupConcatMaxLen`.
        _ => 1024,
    }
}

/// Go `builtinGroupConcat.writeValue`: the bytes `value` adds to a
/// `GROUP_CONCAT`.
pub fn group_concat_bytes(value: &Datum) -> Result<Vec<u8>, ExecError> {
    // Go's `builtinGroupConcat.writeValue` formats every non-`KindBytes`
    // value through its datum value (`fmt %v`), covering temporal, duration,
    // ENUM/SET, BIT, JSON, and vector values in addition to scalar/string
    // cases. Reuse the shared byte-authoritative conversion for those textual
    // forms so binary string values keep their original octets.
    // Go's `writeValue` formats `KindBinaryLiteral`/`KindMysqlBit` through
    // `fmt %v` on `BinaryLiteral`, whose String method emits the `0x...`
    // spelling (it is not the decimal value used by numeric coercion).
    if let Datum::BinaryLiteral(value) | Datum::Bit(value) = value {
        return Ok(value.to_string().into_bytes());
    }
    value.to_bytes().map_err(|_| {
        ExecError::unsupported("GROUP_CONCAT over this datum kind is not yet supported")
    })
}

/// One argument's contribution to the hashed tuple of `APPROX_COUNT_DISTINCT`
/// and of the generic `COUNT(DISTINCT ...)` (Go `countOriginalWithDistinct`),
/// Go `func_count_distinct.go`'s `evalAndEncode`: each argument type has its
/// own raw encoding (a fixed-width native-endian copy of the scalar for
/// `INT`/`REAL`, `MyDecimal.ToHashKey` for `DECIMAL`, a collation sort key
/// wrapped in `codec.EncodeCompactBytes` for `STRING`/`BINARY`, the vector's
/// wire serialization for `VECTOR`). The sketch's bytes feed FarmHash
/// directly, so it only matches Go's numbers if the hash INPUT matches too.
///
/// `TIME` encodes as Go's `appendTime`/`WriteTime`: a 16-byte struct-style
/// layout (year as big-endian u16, then month/day/hour/minute/second as raw
/// bytes, a zero pad byte, microsecond as big-endian u32, the MySQL type
/// code, the fsp, and two zero pad bytes) rather than the datum's generic
/// hash key, so large-cardinality sketches over DATE/DATETIME/TIMESTAMP
/// columns extrapolate identically to Go's.
///
/// `DURATION` encodes as Go's `appendDuration`: a raw 16-byte copy of the
/// Go `Duration` struct, which is `{ Duration int64 /* ns */; Fsp int }` --
/// two 8-byte little-endian fields with no padding, because Go's `int` is
/// 8 bytes on every platform TiDB ships.
///
/// `JSON` encodes via `BinaryJSON.HashValue`, a recursive type-tagged
/// traversal that folds integers into doubles when no precision is lost (so
/// `3` and `3.0` collide) and recurses into arrays/objects so structurally
/// equal values hash equal. String and byte values use the aggregate
/// expression's collator, matching Go's per-argument `evalAndEncode` input;
/// the caller must not infer it from the materialized datum alone.
pub fn approx_count_distinct_encode(
    datum: &Datum,
    collation: Collation,
) -> Result<Vec<u8>, ExecError> {
    let unsupported = || ExecError::unsupported("APPROX_COUNT_DISTINCT over this datum kind");
    Ok(match datum {
        Datum::Int(value) => value.to_le_bytes().to_vec(),
        // Go's `arg.EvalInt` returns the column's stored int64 bit pattern
        // regardless of signedness, so an unsigned argument encodes to the
        // same 8 raw bytes as a signed one with that bit pattern.
        Datum::UInt(value) => value.to_le_bytes().to_vec(),
        Datum::Real(value) | Datum::Float32(value) => value.to_le_bytes().to_vec(),
        Datum::Decimal(value) => value.to_hash_key()?.into_vec(),
        Datum::String(text) => {
            let key = collation.immutable_key(text.bytes());
            let mut encoded = Vec::new();
            encode_compact_bytes(&mut encoded, &key);
            encoded
        }
        Datum::Bytes(bytes) => {
            let key = collation.immutable_key(bytes);
            let mut encoded = Vec::new();
            encode_compact_bytes(&mut encoded, &key);
            encoded
        }
        Datum::VectorFloat32(vector) => {
            let mut encoded = Vec::new();
            vector.serialize_to(&mut encoded);
            encoded
        }
        Datum::Time(time) => {
            let core = time.core_time();
            let mut encoded = [0u8; 16];
            encoded[0..2].copy_from_slice(&(core.year() as u16).to_be_bytes());
            encoded[2] = core.month();
            encoded[3] = core.day();
            encoded[4] = core.hour();
            encoded[5] = core.minute();
            encoded[6] = core.second();
            // encoded[7] is Go's struct padding byte, left zero.
            encoded[8..12].copy_from_slice(&core.microsecond().to_be_bytes());
            encoded[12] = match time.kind() {
                TimeType::Date => mysql_type::DATE,
                TimeType::DateTime => mysql_type::DATETIME,
                TimeType::Timestamp => mysql_type::TIMESTAMP,
            };
            encoded[13] = time.fsp();
            // encoded[14..16] are Go's trailing struct padding bytes, left zero.
            encoded.to_vec()
        }
        Datum::Duration(duration) => {
            let mut encoded = Vec::with_capacity(16);
            encoded.extend_from_slice(&duration.nanoseconds().to_le_bytes());
            encoded.extend_from_slice(&duration.fsp().to_le_bytes());
            encoded
        }
        Datum::Json(json) => json.hash_value().map_err(|_| unsupported())?,
        other => other.to_hash_key().map_err(|_| unsupported())?,
    })
}

/// MySQL column type codes as embedded in the encoded TIME/DATETIME/
/// TIMESTAMP byte tuple above (`pkg/parser/mysql/type.go`).
mod mysql_type {
    pub const TIMESTAMP: u8 = 7;
    pub const DATE: u8 = 10;
    pub const DATETIME: u8 = 12;
}
