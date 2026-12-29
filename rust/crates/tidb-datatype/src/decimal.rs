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

use std::cmp::Ordering;
use std::ops::Deref;

use crate::mydecimal::{
    decimal_add, decimal_div, decimal_mod, decimal_mul, decimal_neg, decimal_sub, DecimalError,
    MyDecimal, RoundMode,
};

/// A datum's decimal: Go's `*MyDecimal` with the `Datum.length` and
/// `Datum.decimal` that lie beside it.
///
/// All arithmetic is [`MyDecimal`]'s. A result has no declared shape, as a new
/// Go datum has length 0.
#[derive(Clone, Copy)]
pub struct Decimal {
    value: MyDecimal,
    /// The `DECIMAL(M, D)` of the column the value was converted for, which
    /// Go's `convertToMysqlDecimal` sets. Storage bytes use this shape, not
    /// the value's own: `11.99` in a `DECIMAL(10, 4)` column takes 7 bytes, in
    /// its own `(4, 2)` it would take 3, and row checksums cover the bytes.
    declared_shape: Option<(i32, i16)>,
}

impl std::fmt::Debug for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl Deref for Decimal {
    type Target = MyDecimal;

    fn deref(&self) -> &MyDecimal {
        &self.value
    }
}

impl From<MyDecimal> for Decimal {
    fn from(value: MyDecimal) -> Self {
        Self { value, declared_shape: None }
    }
}

impl Decimal {
    /// The datum of a chunk's decimal.
    #[must_use]
    pub fn from_my_decimal(value: &MyDecimal) -> Self {
        (*value).into()
    }

    /// Go's `*MyDecimal` alone.
    #[must_use]
    pub fn to_my_decimal(&self) -> MyDecimal {
        self.value
    }

    /// Go `NewDecFromStringForTest`, which leaves out the error.
    #[must_use]
    pub fn from_literal(text: &str) -> Self {
        Self::from_string(text).0
    }

    /// Go `FromString`.
    pub fn from_string(text: impl AsRef<[u8]>) -> (Self, Option<DecimalError>) {
        let (value, error) = MyDecimal::from_string(text.as_ref());
        (value.into(), error)
    }

    /// Go `NewDecFromInt`.
    #[must_use]
    pub fn from_int(value: i64) -> Self {
        MyDecimal::from_int(value).into()
    }

    /// Go `NewDecFromUint`.
    #[must_use]
    pub fn from_uint(value: u64) -> Self {
        MyDecimal::from_uint(value).into()
    }

    /// Go `FromFloat64`; `None` for a value that is no number.
    #[must_use]
    pub fn from_f64(value: f64) -> Option<Self> {
        value.is_finite().then(|| MyDecimal::from_float64(value).0.into())
    }

    /// The value `value * 10^-scale`, for a fixed-scale aggregate's result.
    #[must_use]
    pub fn from_scaled_i128(value: i128, scale: u32) -> Self {
        MyDecimal::from_scaled_i128(value, scale, scale).map_or_else(
            || {
                let sign = if value < 0 { "-" } else { "" };
                Self::from_literal(&format!("{sign}0.{:0>width$}", value.unsigned_abs(), width = scale as usize))
            },
            Self::from,
        )
    }

    /// Go `NewMaxOrMinDec`.
    #[must_use]
    pub fn new_max_or_min_dec(negative: bool, precision: i32, frac: i32) -> Self {
        MyDecimal::new_max_or_min_dec(negative, precision, frac).into()
    }

    /// Go `resultFrac`: the fraction digits SQL shows.
    #[must_use]
    pub fn scale(&self) -> u32 {
        self.value.result_frac() as u32
    }

    /// Go `digitsFrac`: the fraction digits stored, which a division makes
    /// more than [`Self::scale`].
    #[must_use]
    pub fn storage_scale(&self) -> u32 {
        self.value.digits_frac() as u32
    }

    /// Go `FromUint(0)` on a value in use, which keeps its sign and
    /// `resultFrac`. An unsigned column's negative value becomes this.
    pub(crate) fn unsigned_production_zero(&self) -> Self {
        let mut value = self.value;
        value.set_from_uint(0);
        value.into()
    }

    /// Go `Datum.SetLength` and `SetFrac` from a column's type.
    #[must_use]
    pub fn with_declared_shape(mut self, flen: i64, decimal: i64) -> Self {
        self.declared_shape = Some((flen as i32, decimal as i16));
        self
    }

    /// The declared column shape, or `None` for a value no column produced.
    #[must_use]
    pub fn declared_shape(&self) -> Option<(i64, i64)> {
        self.declared_shape.map(|(flen, decimal)| (flen.into(), decimal.into()))
    }

    /// Go `Datum.Length` and `Datum.Frac`, which storage encodes under.
    /// `(0, 0)` makes `EncodeDecimal` take [`MyDecimal::precision_and_frac`].
    #[must_use]
    pub fn storage_shape(&self) -> (i64, i64) {
        self.declared_shape().unwrap_or((0, 0))
    }

    /// Go `DecimalNeg`.
    #[must_use]
    pub fn negate(&self) -> Self {
        decimal_neg(&self.value).into()
    }

    /// The magnitude.
    #[must_use]
    pub fn abs(&self) -> Self {
        if self.is_negative() {
            self.negate()
        } else {
            self.value.into()
        }
    }

    /// `-1`, `0` or `1`, for `SIGN`.
    #[must_use]
    pub fn signum(&self) -> i64 {
        match (self.is_zero(), self.is_negative()) {
            (true, _) => 0,
            (_, true) => -1,
            (_, false) => 1,
        }
    }

    /// [`Self::decimal_add`] without its error.
    #[must_use]
    pub fn add(&self, other: &Self) -> Self {
        self.decimal_add(other).0
    }

    /// Go `DecimalAdd`.
    pub fn decimal_add(&self, other: &Self) -> (Self, Option<DecimalError>) {
        let mut to = MyDecimal::default();
        let error = decimal_add(self, other, &mut to);
        (to.into(), error)
    }

    /// Go `DecimalSub`.
    pub fn decimal_sub(&self, other: &Self) -> (Self, Option<DecimalError>) {
        let mut to = MyDecimal::default();
        let error = decimal_sub(self, other, &mut to);
        (to.into(), error)
    }

    /// Go `DecimalMul`.
    pub fn decimal_mul(&self, other: &Self) -> (Self, Option<DecimalError>) {
        let mut to = MyDecimal::default();
        let error = decimal_mul(self, other, &mut to);
        (to.into(), error)
    }

    /// Go `DecimalDiv`; `None` is `ErrDivByZero`.
    pub fn decimal_div(&self, other: &Self, frac_incr: u32) -> Option<(Self, Option<DecimalError>)> {
        let mut to = MyDecimal::default();
        let error = decimal_div(self, other, &mut to, frac_incr as i32);
        (error != Some(DecimalError::DivByZero)).then(|| (to.into(), error))
    }

    /// Go `DecimalMod`; `None` is `ErrDivByZero`.
    pub fn decimal_mod(&self, other: &Self) -> Option<(Self, Option<DecimalError>)> {
        let mut to = MyDecimal::default();
        let error = decimal_mod(self, other, &mut to);
        (error != Some(DecimalError::DivByZero)).then(|| (to.into(), error))
    }

    /// Go `Shift`.
    pub fn shift(&self, shift: i32) -> (Self, Option<DecimalError>) {
        let mut to = self.value;
        let error = to.shift(shift);
        (to.into(), error)
    }

    /// Go `Round`: the value Go leaves in `to`, and its error.
    pub fn round(&self, frac: i32, mode: RoundMode) -> (Self, Option<DecimalError>) {
        let mut to = self.value;
        let error = to.round_in_place(frac, mode);
        (to.into(), error)
    }

    /// Go `Round` with `ModeHalfUp`, without its error.
    #[must_use]
    pub fn round_to_scale(&self, frac: i32) -> Self {
        self.round(frac, RoundMode::HalfUp).0
    }
    /// Go `builtinCeilDecToDecSig` and `builtinFloorDecToDecSig`: only the
    /// side that moves away from zero uses `ModeCeiling`.
    #[must_use]
    pub fn ceil_floor(&self, ceiling: bool) -> Self {
        let away = ceiling != self.is_negative();
        self.round(0, if away { RoundMode::Ceiling } else { RoundMode::Truncate }).0
    }

    /// Go `Round(&to, 0, ModeHalfUp)` and `to.ToInt()`: the nearest integer
    /// and, outside BIGINT, the bound with `Overflow`.
    #[must_use]
    pub fn round_to_int(&self) -> (i64, Option<DecimalError>) {
        self.round_to_scale(0).to_int()
    }

    /// Go `ToFloat64`, without its error.
    #[must_use]
    pub fn to_f64(&self) -> f64 {
        self.to_float64().0
    }
    /// Go `ToString`: every stored fraction digit, where `String` stops at
    /// `resultFrac`.
    #[must_use]
    pub fn storage_string(&self) -> String {
        ascii(self.to_string_bytes())
    }
}

fn ascii(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).expect("a decimal is ASCII text")
}

/// Go `String`: rounded to `resultFrac`.
impl std::fmt::Display for Decimal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&ascii(self.to_result_string_bytes()))
    }
}

/// Go `Compare`: `1.5` equals `1.50`.
impl Ord for Decimal {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.value.compare(&other.value)
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}
