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

//! `pkg/types/mydecimal.go` `MyDecimal`: the fixed-point decimal in Go's exact
//! in-memory layout.
//!
//! The layout is load-bearing: a chunk `NewDecimal` cell is the raw 40-byte
//! struct (`digitsInt`/`digitsFrac`/`resultFrac`/`negative` + 9 base-1e9
//! `int32` words), written through `unsafe.Pointer` in Go. `#[repr(C)]` with
//! the same field order reproduces it byte-for-byte on the same endianness,
//! verified by a size/round-trip test.

use smallvec::SmallVec;

use tidb_goruntime::go_unicode::trim_space;

use serde::Deserialize;

/// Go `maxWordBufLen`: a `MyDecimal` holds 9 words.
pub const MAX_WORD_BUF_LEN: usize = 9;
/// Go `digitsPerWord`: one word holds 9 decimal digits.
const DIGITS_PER_WORD: i32 = 9;
/// `mysql.MaxDecimalScale`.
const MAX_DECIMAL_SCALE: i32 = 30;
/// Go `notFixedDec`: the most fraction digits `DecimalMul` counts.
const NOT_FIXED_DEC: i8 = 31;

/// Go `wordBufLen`: the words a value may use. It is a constant outside the
/// tests; Go's tests lower it.
#[cfg(not(test))]
const fn word_buf_len() -> i32 {
    MAX_WORD_BUF_LEN as i32
}
#[cfg(test)]
thread_local! {
    pub(crate) static WORD_BUF_LEN: std::cell::Cell<i32> = const { std::cell::Cell::new(MAX_WORD_BUF_LEN as i32) };
}
#[cfg(test)]
fn word_buf_len() -> i32 {
    WORD_BUF_LEN.get()
}
/// Go `wordBase` (`ten9`).
const WORD_BASE: u64 = 1_000_000_000;
/// Go `digMask` (`ten8`).
const DIG_MASK: i32 = 100_000_000;
/// Go `powers10[0..=9]`.
const POWERS10: [i32; 10] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
];

/// Go `MyDecimal`: sign + digit counts + base-1e9 word buffer, in Go's exact
/// field order and layout (40 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MyDecimal {
    /// Go `digitsInt`: decimal digits before the point.
    digits_int: i8,
    /// Go `digitsFrac`: decimal digits after the point.
    digits_frac: i8,
    /// Go `resultFrac`: result fraction digits.
    result_frac: i8,
    /// Go `negative`.
    negative: bool,
    /// Go `wordBuf`: base-1e9 words (`0 <= word < wordBase`).
    word_buf: [i32; MAX_WORD_BUF_LEN],
}

/// The Go struct size (`types.MyDecimalStructSize` = 40); chunk cells store
/// exactly these bytes.
pub const MYDECIMAL_STRUCT_SIZE: usize = 40;
const _: () = assert!(std::mem::size_of::<MyDecimal>() == MYDECIMAL_STRUCT_SIZE);

/// Go `digitsToWords` (the plain formula; `div9` is its lookup twin).
fn digits_to_words(digits: i32) -> i32 {
    (digits + DIGITS_PER_WORD - 1) / DIGITS_PER_WORD
}

/// Go `countLeadingZeroes`: leading zero digits in `word`, whose digit count
/// is `i + 1`.
fn count_leading_zeroes(mut i: i32, word: i32) -> i32 {
    let mut leading = 0;
    while word < POWERS10[i as usize] {
        i -= 1;
        leading += 1;
    }
    leading
}

/// Go `wordMax`.
const WORD_MAX: i32 = (WORD_BASE as i32) - 1;

/// Go `fracMax`.
const FRAC_MAX: [i32; 8] = [
    900_000_000,
    990_000_000,
    999_000_000,
    999_900_000,
    999_990_000,
    999_999_000,
    999_999_900,
    999_999_990,
];

/// Go `RoundMode`. The values are Go's, because `Round` compares the mode's
/// numeric value against the digit after the scale (`roundDigit`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum RoundMode {
    /// Go `ModeCeiling` (no full support in Go either; see `Round`).
    Ceiling = 0,
    /// Go `ModeHalfUp`: round normally.
    HalfUp = 5,
    /// Go `ModeTruncate`: never round, just cut.
    Truncate = 10,
}

/// The decimal errors Go's `mydecimal.go` returns (`ErrTruncated`,
/// `ErrOverflow`, `ErrBadNumber`). Go returns them alongside a written result,
/// so the Rust ports return `(value, Option<DecimalError>)` shapes rather than
/// discarding the value on error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecimalError {
    /// Go `ErrTruncated`: the value did not fit and digits were dropped.
    Truncated,
    /// Go `ErrTruncatedWrongVal("DECIMAL", ...)`: no numeric digit was
    /// present after optional whitespace and sign handling.
    TruncatedWrongValue,
    /// Go `ErrOverflow`: the value did not fit at all.
    Overflow,
    /// Go `ErrBadNumber`: the text was not a well-formed number.
    BadNumber,
    /// Go `ErrDivByZero`.
    DivByZero,
}

impl DecimalError {
    /// Go's error value. `ErrTruncatedWrongVal` has no arguments here.
    #[cold]
    #[must_use]
    pub fn to_error(self) -> tidb_terror::TerrorError {
        use crate::types_errors::{ERR_BAD_NUMBER, ERR_DIV_BY_ZERO, ERR_OVERFLOW, ERR_TRUNCATED, ERR_TRUNCATED_WRONG_VAL};
        let error: &tidb_terror::TerrorError = match self {
            Self::Truncated => &ERR_TRUNCATED,
            Self::TruncatedWrongValue => &ERR_TRUNCATED_WRONG_VAL,
            Self::Overflow => &ERR_OVERFLOW,
            Self::BadNumber => &ERR_BAD_NUMBER,
            Self::DivByZero => &ERR_DIV_BY_ZERO,
        };
        error.clone()
    }
}

/// Go's pow10off81 literals preserve the nearest binary64 value of each
/// decimal power, including the negative exponents used by ToFloat64.
const DECIMAL_POWERS_OF_TEN: [f64; 163] = [
    1e-81, 1e-80, 1e-79, 1e-78, 1e-77, 1e-76, 1e-75, 1e-74, 1e-73, 1e-72, 1e-71,
    1e-70, 1e-69, 1e-68, 1e-67, 1e-66, 1e-65, 1e-64, 1e-63, 1e-62, 1e-61, 1e-60,
    1e-59, 1e-58, 1e-57, 1e-56, 1e-55, 1e-54, 1e-53, 1e-52, 1e-51, 1e-50, 1e-49,
    1e-48, 1e-47, 1e-46, 1e-45, 1e-44, 1e-43, 1e-42, 1e-41, 1e-40, 1e-39, 1e-38,
    1e-37, 1e-36, 1e-35, 1e-34, 1e-33, 1e-32, 1e-31, 1e-30, 1e-29, 1e-28, 1e-27,
    1e-26, 1e-25, 1e-24, 1e-23, 1e-22, 1e-21, 1e-20, 1e-19, 1e-18, 1e-17, 1e-16,
    1e-15, 1e-14, 1e-13, 1e-12, 1e-11, 1e-10, 1e-9, 1e-8, 1e-7, 1e-6, 1e-5,
    1e-4, 1e-3, 1e-2, 1e-1, 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6,
    1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17,
    1e18, 1e19, 1e20, 1e21, 1e22, 1e23, 1e24, 1e25, 1e26, 1e27, 1e28,
    1e29, 1e30, 1e31, 1e32, 1e33, 1e34, 1e35, 1e36, 1e37, 1e38, 1e39,
    1e40, 1e41, 1e42, 1e43, 1e44, 1e45, 1e46, 1e47, 1e48, 1e49, 1e50,
    1e51, 1e52, 1e53, 1e54, 1e55, 1e56, 1e57, 1e58, 1e59, 1e60, 1e61,
    1e62, 1e63, 1e64, 1e65, 1e66, 1e67, 1e68, 1e69, 1e70, 1e71, 1e72,
    1e73, 1e74, 1e75, 1e76, 1e77, 1e78, 1e79, 1e80, 1e81,
];

fn pow10(exp: i32) -> f64 {
    DECIMAL_POWERS_OF_TEN
        .get((exp + 81) as usize)
        .copied()
        .unwrap_or_else(|| {
            format!("1e{exp}")
                .parse::<f64>()
                .expect("decimal power literal is parsable")
        })
}

/// Go `strconv.FormatFloat(f, 'g', -1, 64)`, which is also what `%v` prints
/// for a `float64` -- the spelling every `constant %v overflows bigint`
/// diagnostic carries.
#[must_use]
pub fn format_float_g_shortest(f: f64) -> String {
    tidb_go_strconv::format_float(f, b'g', -1, 64)
}

/// Go `isSpace` (`helper.go`): only a space or a tab.
fn is_space(c: u8) -> bool {
    c == b' ' || c == b'\t'
}

/// Go `countTrailingZeroes`: trailing zero digits in `word`, starting at
/// position `i`.
fn count_trailing_zeroes(mut i: i32, word: i32) -> i32 {
    let mut trailing = 0;
    while word % POWERS10[i as usize] == 0 {
        i += 1;
        trailing += 1;
    }
    trailing
}

/// Go `fixWordCntError`: limits the word counts to `wordBufLen`.
fn fix_word_cnt_error(words_int: i32, words_frac: i32) -> (i32, i32, Option<DecimalError>) {
    let buf_len = word_buf_len();
    if words_int + words_frac > buf_len {
        if words_int > buf_len {
            return (buf_len, 0, Some(DecimalError::Overflow));
        }
        return (
            words_int,
            buf_len - words_int,
            Some(DecimalError::Truncated),
        );
    }
    (words_int, words_frac, None)
}

/// Go `add`: `a + b + carry` in base `wordBase`.
fn add_word(a: i32, b: i32, carry: i32) -> (i32, i32) {
    let sum = a + b + carry;
    if sum >= WORD_BASE as i32 {
        (sum - WORD_BASE as i32, 1)
    } else {
        (sum, 0)
    }
}

/// Go `maxDecimal`: writes the largest value of the given precision/scale.
fn max_decimal(precision: i32, frac: i32, to: &mut MyDecimal) {
    let mut digits_int = precision - frac;
    to.negative = false;
    to.digits_int = digits_int as i8;
    let mut idx = 0usize;
    if digits_int > 0 {
        let first_word_digits = digits_int % DIGITS_PER_WORD;
        if first_word_digits > 0 {
            to.word_buf[idx] = POWERS10[first_word_digits as usize] - 1; /* 9 99 999 ... */
            idx += 1;
        }
        digits_int /= DIGITS_PER_WORD;
        while digits_int > 0 {
            to.word_buf[idx] = WORD_MAX;
            idx += 1;
            digits_int -= 1;
        }
    }
    to.digits_frac = frac as i8;
    let mut frac = frac;
    if frac > 0 {
        let last_digits = frac % DIGITS_PER_WORD;
        frac /= DIGITS_PER_WORD;
        while frac > 0 {
            to.word_buf[idx] = WORD_MAX;
            idx += 1;
            frac -= 1;
        }
        if last_digits > 0 {
            to.word_buf[idx] = FRAC_MAX[(last_digits - 1) as usize];
        }
    }
}

/// Go `types.strToInt` (`helper.go`): the exponent parser `FromString` uses.
/// Returns Go's value-and-error pair; Go keeps the clamped value on
/// `ErrBadNumber`.
fn str_to_int(str: &[u8]) -> (i64, Option<DecimalError>) {
    const MAX_UINT: u64 = u64::MAX;
    const UINT_CUT_OFF: u64 = MAX_UINT / 10 + 1;
    const INT_CUT_OFF: u64 = (i64::MAX as u64) + 1;

    let trimmed = trim_space(str);
    if trimmed.is_empty() {
        return (0, Some(DecimalError::Truncated));
    }
    let mut negative = false;
    let mut i = 0usize;
    if trimmed[0] == b'-' {
        negative = true;
        i = 1;
    } else if trimmed[0] == b'+' {
        i = 1;
    }

    let mut err = None;
    let mut has_num = false;
    let mut r: u64 = 0;
    while i < trimmed.len() {
        if !trimmed[i].is_ascii_digit() {
            err = Some(DecimalError::Truncated);
            break;
        }
        has_num = true;
        if r >= UINT_CUT_OFF {
            r = 0;
            err = Some(DecimalError::BadNumber);
            break;
        }
        r *= 10;
        let r1 = r.wrapping_add(u64::from(trimmed[i] - b'0'));
        if r1 < r {
            r = 0;
            err = Some(DecimalError::BadNumber);
            break;
        }
        r = r1;
        i += 1;
    }
    if !has_num {
        err = Some(DecimalError::Truncated);
    }
    if !negative && r >= INT_CUT_OFF {
        return (i64::MAX, Some(DecimalError::BadNumber));
    }
    if negative && r > INT_CUT_OFF {
        return (i64::MIN, Some(DecimalError::BadNumber));
    }
    if negative {
        r = r.wrapping_neg();
    }
    (r as i64, err)
}

impl MyDecimal {
    /// Builds the value of a signed `i128` coefficient whose last
    /// `storage_scale` digits are fractional, with at least one integer digit. `None` when the words do not fit the nine-word buffer or the
    /// scales are inconsistent.
    #[must_use]
    pub fn from_scaled_i128(
        value: i128,
        storage_scale: u32,
        result_frac: u32,
    ) -> Option<MyDecimal> {
        if result_frac > storage_scale || storage_scale > 38 {
            return None;
        }
        let magnitude = value.unsigned_abs();
        // The common aggregate cell -- a coefficient that fits a machine word
        // at a short scale, every DECIMAL(15,2) sum of TPC-H -- splits and
        // packs with 64-bit arithmetic. The general path below issues a
        // 128-bit division per digit and per word, tens of nanoseconds each,
        // for every finalized group.
        if storage_scale <= 18 {
            if let Ok(magnitude) = u64::try_from(magnitude) {
                return Self::from_scaled_u64(magnitude, value < 0, storage_scale, result_frac);
            }
        }
        let scale_pow = 10u128.checked_pow(storage_scale)?;
        let mut integer_part = magnitude / scale_pow;
        let fraction_part = magnitude % scale_pow;
        let mut digits_int = 1usize;
        let mut probe = integer_part;
        while probe >= 10 {
            probe /= 10;
            digits_int += 1;
        }
        let words_int = digits_to_words(digits_int as i32) as usize;
        let words_frac = digits_to_words(storage_scale as i32) as usize;
        if words_int + words_frac > MAX_WORD_BUF_LEN {
            return None;
        }
        let mut result = MyDecimal {
            digits_int: digits_int as i8,
            digits_frac: storage_scale as i8,
            result_frac: result_frac as i8,
            negative: value < 0,
            word_buf: [0; MAX_WORD_BUF_LEN],
        };
        // Integer words are big-endian: the least significant word lands
        // last.
        for word_idx in (0..words_int).rev() {
            result.word_buf[word_idx] = (integer_part % u128::from(WORD_BASE)) as i32;
            integer_part /= u128::from(WORD_BASE);
        }
        // Fraction words are left-aligned within each base-1e9 group; the
        // final partial group is padded with zeroes on the right.
        let padding = words_frac * DIGITS_PER_WORD as usize - storage_scale as usize;
        let mut fraction_padded = fraction_part.checked_mul(10u128.checked_pow(padding as u32)?)?;
        for word_idx in (words_int..words_int + words_frac).rev() {
            result.word_buf[word_idx] = (fraction_padded % u128::from(WORD_BASE)) as i32;
            fraction_padded /= u128::from(WORD_BASE);
        }
        Some(result)
    }

    /// [`Self::from_scaled_i128`] for a coefficient that fits a `u64` at a
    /// scale of at most 18 digits: the same words, from 64-bit arithmetic.
    fn from_scaled_u64(
        magnitude: u64,
        negative: bool,
        storage_scale: u32,
        result_frac: u32,
    ) -> Option<MyDecimal> {
        debug_assert!(storage_scale <= 18);
        let scale_pow = 10u64.pow(storage_scale);
        let mut integer_part = magnitude / scale_pow;
        let fraction_part = magnitude % scale_pow;
        let digits_int = integer_part
            .checked_ilog10()
            .map_or(1, |log| log as usize + 1);
        let words_int = digits_to_words(digits_int as i32) as usize;
        let words_frac = digits_to_words(storage_scale as i32) as usize;
        if words_int + words_frac > MAX_WORD_BUF_LEN {
            return None;
        }
        let mut result = MyDecimal {
            digits_int: digits_int as i8,
            digits_frac: storage_scale as i8,
            result_frac: result_frac as i8,
            negative,
            word_buf: [0; MAX_WORD_BUF_LEN],
        };
        let word_base = WORD_BASE;
        for word_idx in (0..words_int).rev() {
            result.word_buf[word_idx] = (integer_part % word_base) as i32;
            integer_part /= word_base;
        }
        // At most two fraction words at this scale, so the padded fraction
        // stays under 10^18.
        let padding = words_frac * DIGITS_PER_WORD as usize - storage_scale as usize;
        let mut fraction_padded = fraction_part * 10u64.pow(padding as u32);
        for word_idx in (words_int..words_int + words_frac).rev() {
            result.word_buf[word_idx] = (fraction_padded % word_base) as i32;
            fraction_padded /= word_base;
        }
        Some(result)
    }

    /// Go `digitBounds`: `(start, end)` indexes of the first non-zero decimal
    /// digit and of the position just after the last one.
    fn digit_bounds(&self) -> (i32, i32) {
        let buf_len = digits_to_words(i32::from(self.digits_int))
            + digits_to_words(i32::from(self.digits_frac));
        let mut buf_beg = 0i32;
        let mut buf_end = buf_len - 1;

        /* find non-zero digit from number beginning */
        while buf_beg < buf_len && self.word_buf[buf_beg as usize] == 0 {
            buf_beg += 1;
        }
        if buf_beg >= buf_len {
            return (0, 0);
        }

        /* find non-zero decimal digit from number beginning */
        let mut i;
        let mut start;
        if buf_beg == 0 && self.digits_int > 0 {
            i = (i32::from(self.digits_int) - 1) % DIGITS_PER_WORD;
            start = DIGITS_PER_WORD - i - 1;
        } else {
            i = DIGITS_PER_WORD - 1;
            start = buf_beg * DIGITS_PER_WORD;
        }
        if buf_beg < buf_len {
            start += count_leading_zeroes(i, self.word_buf[buf_beg as usize]);
        }

        /* find non-zero digit at the end */
        while buf_end > buf_beg && self.word_buf[buf_end as usize] == 0 {
            buf_end -= 1;
        }
        /* find non-zero decimal digit from the end */
        let mut end;
        if buf_end == buf_len - 1 && self.digits_frac > 0 {
            i = (i32::from(self.digits_frac) - 1) % DIGITS_PER_WORD + 1;
            end = buf_end * DIGITS_PER_WORD + i;
            i = DIGITS_PER_WORD - i + 1;
        } else {
            end = (buf_end + 1) * DIGITS_PER_WORD;
            i = 1;
        }
        end -= count_trailing_zeroes(i, self.word_buf[buf_end as usize]);
        (start, end)
    }

    /// Go `doMiniLeftShift`: aligns the digits left inside the word buffer.
    /// `shift` is 1..=`digitsPerWord`-1 and the result is guaranteed to fit.
    fn do_mini_left_shift(&mut self, shift: i32, beg: i32, end: i32) {
        let mut buf_from = (beg / DIGITS_PER_WORD) as usize;
        let buf_end = ((end - 1) / DIGITS_PER_WORD) as usize;
        let c_shift = (DIGITS_PER_WORD - shift) as usize;
        if beg % DIGITS_PER_WORD < shift {
            self.word_buf[buf_from - 1] = self.word_buf[buf_from] / POWERS10[c_shift];
        }
        while buf_from < buf_end {
            self.word_buf[buf_from] = (self.word_buf[buf_from] % POWERS10[c_shift])
                * POWERS10[shift as usize]
                + self.word_buf[buf_from + 1] / POWERS10[c_shift];
            buf_from += 1;
        }
        self.word_buf[buf_from] =
            (self.word_buf[buf_from] % POWERS10[c_shift]) * POWERS10[shift as usize];
    }

    /// Go `doMiniRightShift`: aligns the digits right inside the word buffer.
    fn do_mini_right_shift(&mut self, shift: i32, beg: i32, end: i32) {
        let mut buf_from = ((end - 1) / DIGITS_PER_WORD) as usize;
        let buf_end = (beg / DIGITS_PER_WORD) as usize;
        let c_shift = (DIGITS_PER_WORD - shift) as usize;
        if DIGITS_PER_WORD - ((end - 1) % DIGITS_PER_WORD + 1) < shift {
            self.word_buf[buf_from + 1] =
                (self.word_buf[buf_from] % POWERS10[shift as usize]) * POWERS10[c_shift];
        }
        while buf_from > buf_end {
            self.word_buf[buf_from] = self.word_buf[buf_from] / POWERS10[shift as usize]
                + (self.word_buf[buf_from - 1] % POWERS10[shift as usize]) * POWERS10[c_shift];
            buf_from -= 1;
        }
        self.word_buf[buf_from] /= POWERS10[shift as usize];
    }

    /// Go `Round`: rounds `self` to `frac` digits into `to` (`frac` may be
    /// negative). Returns Go's error alongside the written result.
    ///
    /// Go allows `to == d`; the Rust signature takes `to` by value-out
    /// instead, and the in-place case is [`MyDecimal::round_in_place`].
    pub fn round(
        &self,
        to: &mut MyDecimal,
        frac: i32,
        round_mode: RoundMode,
    ) -> Option<DecimalError> {
        let same = std::ptr::eq(self, to);
        debug_assert!(!same, "use round_in_place for the aliasing case");
        to.round_from(self, frac, round_mode)
    }

    /// Go `d.Round(d, frac, mode)`: the aliasing (in-place) call.
    #[inline]
    pub fn round_in_place(&mut self, frac: i32, round_mode: RoundMode) -> Option<DecimalError> {
        let digits_int = i32::from(self.digits_int);
        if frac == i32::from(self.digits_frac)
            && frac >= 0
            && digits_int >= 0
            && digits_to_words(digits_int) + digits_to_words(frac) <= word_buf_len()
        {
            self.result_frac = self.digits_frac;
            return None;
        }
        let source = *self;
        self.round_from_aliased(&source, frac, round_mode, true)
    }

    fn round_from(
        &mut self,
        d: &MyDecimal,
        frac: i32,
        round_mode: RoundMode,
    ) -> Option<DecimalError> {
        self.round_from_aliased(d, frac, round_mode, false)
    }

    /// The body of Go `Round`. `aliased` reproduces Go's `to != d` test: when
    /// the caller passed `d` as `to`, Go skips the copy-in step.
    fn round_from_aliased(
        &mut self,
        d: &MyDecimal,
        frac: i32,
        round_mode: RoundMode,
        aliased: bool,
    ) -> Option<DecimalError> {
        let buf_len = word_buf_len();
        let mut frac = frac;
        let mut err = None;
        // wordsFracTo is the number of fraction words in buffer.
        let mut words_frac_to = (frac + 1) / DIGITS_PER_WORD;
        if frac > 0 {
            words_frac_to = digits_to_words(frac);
        }
        let words_frac = digits_to_words(i32::from(d.digits_frac));
        let words_int = digits_to_words(i32::from(d.digits_int));
        let round_digit = round_mode as i32;
        if words_int + words_frac_to > buf_len {
            words_frac_to = buf_len - words_int;
            frac = words_frac_to * DIGITS_PER_WORD;
            err = Some(DecimalError::Truncated);
        }
        if i32::from(d.digits_int) + frac < 0 {
            *self = MyDecimal::default();
            return None;
        }
        if !aliased {
            self.word_buf = d.word_buf;
            self.negative = d.negative;
            self.digits_int = (words_int.min(buf_len) * DIGITS_PER_WORD) as i8;
        }
        if words_frac_to > words_frac {
            let mut idx = (words_int + words_frac) as usize;
            while words_frac_to > words_frac {
                words_frac_to -= 1;
                self.word_buf[idx] = 0;
                idx += 1;
            }
            self.digits_frac = frac as i8;
            self.result_frac = self.digits_frac;
            return err;
        }
        if frac >= i32::from(d.digits_frac) {
            self.digits_frac = frac as i8;
            self.result_frac = self.digits_frac;
            return err;
        }

        // Do increment.
        let mut to_idx = words_int + words_frac_to - 1;
        if frac == words_frac_to * DIGITS_PER_WORD {
            let do_inc = match round_mode {
                // Notice: No support for ceiling mode now.
                RoundMode::Ceiling => {
                    // If any word after scale is not zero, do increment.
                    // e.g ceiling 3.0001 to scale 1, gets 3.1
                    let mut idx = to_idx + (words_frac - words_frac_to);
                    let mut inc = false;
                    while idx > to_idx {
                        if d.word_buf[idx as usize] != 0 {
                            inc = true;
                            break;
                        }
                        idx -= 1;
                    }
                    inc
                }
                RoundMode::HalfUp => {
                    // the first digit after scale; increment when it is >= 5.
                    d.word_buf[(to_idx + 1) as usize] / DIG_MASK >= 5
                }
                // Never round, just truncate.
                RoundMode::Truncate => false,
            };
            if do_inc {
                if to_idx >= 0 {
                    self.word_buf[to_idx as usize] += 1;
                } else {
                    to_idx += 1;
                    self.word_buf[to_idx as usize] = WORD_BASE as i32;
                }
            } else if words_int + words_frac_to == 0 {
                *self = MyDecimal::default();
                return None;
            }
        } else {
            let pos = (words_frac_to * DIGITS_PER_WORD - frac - 1) as usize;
            let mut shifted_number = self.word_buf[to_idx as usize] / POWERS10[pos];
            let dig_after_scale = shifted_number % 10;
            // As in Go, a ceiling looks at this one digit only.
            if dig_after_scale > round_digit || (round_digit == 5 && dig_after_scale == 5) {
                shifted_number += 10;
            }
            self.word_buf[to_idx as usize] = POWERS10[pos] * (shifted_number - dig_after_scale);
        }
        /*
           In case we're rounding e.g. 1.5e9 to 2.0e9, the decimal words inside
           the buffer are as follows.

           Before <1, 5e8>
           After  <2, 5e8>

           Hence we need to set the 2nd field to 0.
           The same holds if we round 1.5e-9 to 2e-9.
        */
        if words_frac_to < words_frac {
            let mut idx = words_int + words_frac_to;
            if frac == 0 && words_int == 0 {
                idx = 1;
            }
            while idx < buf_len {
                self.word_buf[idx as usize] = 0;
                idx += 1;
            }
        }

        // Handle carry.
        if self.word_buf[to_idx as usize] >= WORD_BASE as i32 {
            let mut carry = 1;
            self.word_buf[to_idx as usize] -= WORD_BASE as i32;
            while carry == 1 && to_idx > 0 {
                to_idx -= 1;
                let (sum, new_carry) = add_word(self.word_buf[to_idx as usize], 0, carry);
                self.word_buf[to_idx as usize] = sum;
                carry = new_carry;
            }
            if carry > 0 {
                if words_int + words_frac_to >= buf_len {
                    words_frac_to -= 1;
                    frac = words_frac_to * DIGITS_PER_WORD;
                    err = Some(DecimalError::Truncated);
                }
                to_idx = words_int + words_frac_to.max(0);
                while to_idx > 0 {
                    if to_idx < buf_len {
                        self.word_buf[to_idx as usize] = self.word_buf[(to_idx - 1) as usize];
                    } else {
                        err = Some(DecimalError::Overflow);
                    }
                    to_idx -= 1;
                }
                self.word_buf[to_idx as usize] = 1;
                /* We cannot have more than 9 * 9 = 81 digits. */
                if i32::from(self.digits_int) < DIGITS_PER_WORD * buf_len {
                    self.digits_int += 1;
                } else {
                    err = Some(DecimalError::Overflow);
                }
            }
        } else {
            loop {
                if self.word_buf[to_idx as usize] != 0 {
                    break;
                }
                if to_idx == 0 {
                    /* making 'zero' with the proper scale */
                    let idx = words_frac_to + 1;
                    self.digits_int = 1;
                    self.digits_frac = frac.max(0) as i8;
                    self.negative = false;
                    while to_idx < idx {
                        self.word_buf[to_idx as usize] = 0;
                        to_idx += 1;
                    }
                    self.result_frac = self.digits_frac;
                    return None;
                }
                to_idx -= 1;
            }
        }
        /* Here we check 999.9 -> 1000 case when we need to increase intDigCnt */
        let first_dig = i32::from(self.digits_int) % DIGITS_PER_WORD;
        if first_dig > 0 && self.word_buf[to_idx as usize] >= POWERS10[first_dig as usize] {
            self.digits_int += 1;
        }
        if frac < 0 {
            frac = 0;
        }
        self.digits_frac = frac as i8;
        self.result_frac = self.digits_frac;
        err
    }

    /// Go `Shift`: shifts the decimal digits by `shift` places, i.e. multiplies
    /// by `10^shift` (with rounding if needed). Negative shifts move right.
    pub fn shift(&mut self, shift: i32) -> Option<DecimalError> {
        let buf_len = word_buf_len();
        let mut err = None;
        if shift == 0 {
            return None;
        }
        // point is the index of the digit position just after the point.
        let point = digits_to_words(i32::from(self.digits_int)) * DIGITS_PER_WORD;
        // new point position.
        let mut new_point = point + shift;
        let (mut digit_begin, mut digit_end) = self.digit_bounds();
        if digit_begin == digit_end {
            *self = MyDecimal::default();
            return None;
        }

        let digits_int = (new_point - digit_begin).max(0);
        let mut digits_frac = (digit_end - new_point).max(0);
        let words_int = digits_to_words(digits_int);
        let mut words_frac = digits_to_words(digits_frac);
        let new_len = words_int + words_frac;
        if new_len > buf_len {
            let lack = new_len - buf_len;
            if words_frac < lack {
                return Some(DecimalError::Overflow);
            }
            /* cut off fraction part to allow new number to fit in our buffer */
            err = Some(DecimalError::Truncated);
            words_frac -= lack;
            let diff = digits_frac - words_frac * DIGITS_PER_WORD;
            if let Some(err1) = self.round_in_place(digit_end - point - diff, RoundMode::HalfUp) {
                return Some(err1);
            }
            digit_end -= diff;
            digits_frac = words_frac * DIGITS_PER_WORD;
            if digit_end <= digit_begin {
                /*
                   We lost all digits (they will be shifted out of buffer), so we
                   can just return 0.
                */
                *self = MyDecimal::default();
                return Some(DecimalError::Truncated);
            }
        }

        if shift % DIGITS_PER_WORD != 0 {
            /*
               Calculate left/right shift to align decimal digits inside our big
               digits correctly.
            */
            let l_mini_shift;
            let r_mini_shift;
            let do_left;
            if shift > 0 {
                l_mini_shift = shift % DIGITS_PER_WORD;
                r_mini_shift = DIGITS_PER_WORD - l_mini_shift;
                do_left = l_mini_shift <= digit_begin;
            } else {
                r_mini_shift = (-shift) % DIGITS_PER_WORD;
                l_mini_shift = DIGITS_PER_WORD - r_mini_shift;
                do_left = (DIGITS_PER_WORD * buf_len - digit_end) < r_mini_shift;
            }
            let mini_shift = if do_left {
                self.do_mini_left_shift(l_mini_shift, digit_begin, digit_end);
                -l_mini_shift
            } else {
                self.do_mini_right_shift(r_mini_shift, digit_begin, digit_end);
                r_mini_shift
            };
            new_point += mini_shift;
            /*
               If number is shifted and correctly aligned in buffer we can finish.
            */
            if shift + mini_shift == 0 && (new_point - digits_int) < DIGITS_PER_WORD {
                self.digits_int = digits_int as i8;
                self.digits_frac = digits_frac as i8;
                return err; /* already shifted as it should be */
            }
            digit_begin += mini_shift;
            digit_end += mini_shift;
        }

        /* if new 'decimal front' is in first digit, we do not need move digits */
        let new_front = new_point - digits_int;
        if !(0..DIGITS_PER_WORD).contains(&new_front) {
            /* need to move digits */
            let mut word_shift;
            if new_front > 0 {
                /* move left */
                word_shift = new_front / DIGITS_PER_WORD;
                let mut to = digit_begin / DIGITS_PER_WORD - word_shift;
                let mut barier = (digit_end - 1) / DIGITS_PER_WORD - word_shift;
                while to <= barier {
                    self.word_buf[to as usize] = self.word_buf[(to + word_shift) as usize];
                    to += 1;
                }
                barier += word_shift;
                while to <= barier {
                    self.word_buf[to as usize] = 0;
                    to += 1;
                }
                word_shift = -word_shift;
            } else {
                /* move right */
                word_shift = (1 - new_front) / DIGITS_PER_WORD;
                let mut to = (digit_end - 1) / DIGITS_PER_WORD + word_shift;
                let mut barier = digit_begin / DIGITS_PER_WORD + word_shift;
                while to >= barier {
                    self.word_buf[to as usize] = self.word_buf[(to - word_shift) as usize];
                    to -= 1;
                }
                barier -= word_shift;
                while to >= barier {
                    self.word_buf[to as usize] = 0;
                    to -= 1;
                }
            }
            let digit_shift = word_shift * DIGITS_PER_WORD;
            digit_begin += digit_shift;
            digit_end += digit_shift;
            new_point += digit_shift;
        }
        /*
           If there are gaps then fill them with 0.

           Only one of following loops will work because wordIdxBegin <= wordIdxEnd.
        */
        let word_idx_begin = digit_begin / DIGITS_PER_WORD;
        let word_idx_end = (digit_end - 1) / DIGITS_PER_WORD;
        /* We don't want negative new_point below */
        let mut word_idx_new_point = 0;
        if new_point != 0 {
            word_idx_new_point = (new_point - 1) / DIGITS_PER_WORD;
        }
        if word_idx_new_point > word_idx_end {
            while word_idx_new_point > word_idx_end {
                self.word_buf[word_idx_new_point as usize] = 0;
                word_idx_new_point -= 1;
            }
        } else {
            while word_idx_new_point < word_idx_begin {
                self.word_buf[word_idx_new_point as usize] = 0;
                word_idx_new_point += 1;
            }
        }
        self.digits_int = digits_int as i8;
        self.digits_frac = digits_frac as i8;
        err
    }

    /// Go `FromString`: parses MySQL decimal text (optional sign, digits, an
    /// optional `.` fraction, an optional `e`/`E` exponent). Returns Go's
    /// error alongside the parsed value -- Go writes a result even when it
    /// reports truncation or overflow.
    ///
    /// Go's `ErrTruncatedWrongVal.FastGenByArgs("DECIMAL", str)` for empty or
    /// digit-less input becomes [`DecimalError::TruncatedWrongValue`]; the
    /// wrapped warning text belongs to the statement-context tier, not here.
    pub fn from_string(str: &[u8]) -> (MyDecimal, Option<DecimalError>) {
        let mut d = MyDecimal::default();
        let err = d.set_from_string(str);
        (d, err)
    }

    fn set_from_string(&mut self, str: &[u8]) -> Option<DecimalError> {
        let buf_len = word_buf_len();
        let mut str = str;
        for i in 0..str.len() {
            if !is_space(str[i]) {
                str = &str[i..];
                break;
            }
        }
        if str.is_empty() {
            *self = MyDecimal::default();
            return Some(DecimalError::TruncatedWrongValue);
        }
        match str[0] {
            b'-' => {
                self.negative = true;
                str = &str[1..];
            }
            b'+' => str = &str[1..],
            _ => {}
        }
        let mut str_idx = 0usize;
        while str_idx < str.len() && str[str_idx].is_ascii_digit() {
            str_idx += 1;
        }
        let mut digits_int = str_idx as i32;
        let mut digits_frac;
        let end_idx;
        if str_idx < str.len() && str[str_idx] == b'.' {
            let mut e = str_idx + 1;
            while e < str.len() && str[e].is_ascii_digit() {
                e += 1;
            }
            digits_frac = (e - str_idx - 1) as i32;
            end_idx = e;
        } else {
            digits_frac = 0;
            end_idx = str_idx;
        }
        if digits_int + digits_frac == 0 {
            *self = MyDecimal::default();
            return Some(DecimalError::TruncatedWrongValue);
        }
        let words_int_raw = digits_to_words(digits_int);
        let words_frac_raw = digits_to_words(digits_frac);
        let (words_int, words_frac, mut err) = fix_word_cnt_error(words_int_raw, words_frac_raw);
        if err.is_some() {
            digits_frac = words_frac * DIGITS_PER_WORD;
            if err == Some(DecimalError::Overflow) {
                digits_int = words_int * DIGITS_PER_WORD;
            }
        }
        self.digits_int = digits_int as i8;
        self.digits_frac = digits_frac as i8;
        let mut word_idx = words_int;
        let str_idx_tmp = str_idx;
        let mut word: i32 = 0;
        let mut inner_idx = 0i32;
        while digits_int > 0 {
            digits_int -= 1;
            str_idx -= 1;
            word += i32::from(str[str_idx] - b'0') * POWERS10[inner_idx as usize];
            inner_idx += 1;
            if inner_idx == DIGITS_PER_WORD {
                word_idx -= 1;
                self.word_buf[word_idx as usize] = word;
                word = 0;
                inner_idx = 0;
            }
        }
        if inner_idx != 0 {
            word_idx -= 1;
            self.word_buf[word_idx as usize] = word;
        }

        word_idx = words_int;
        str_idx = str_idx_tmp;
        word = 0;
        inner_idx = 0;
        while digits_frac > 0 {
            digits_frac -= 1;
            str_idx += 1;
            word = i32::from(str[str_idx] - b'0') + word * 10;
            inner_idx += 1;
            if inner_idx == DIGITS_PER_WORD {
                self.word_buf[word_idx as usize] = word;
                word_idx += 1;
                word = 0;
                inner_idx = 0;
            }
        }
        if inner_idx != 0 {
            self.word_buf[word_idx as usize] =
                word * POWERS10[(DIGITS_PER_WORD - inner_idx) as usize];
        }
        // Go writes this as `endIdx+1 <= len(str)`.
        if end_idx < str.len() {
            if str[end_idx] == b'e' || str[end_idx] == b'E' {
                let (exponent, err1) = str_to_int(&str[end_idx + 1..]);
                if let Some(cause) = err1 {
                    err = Some(cause);
                    if cause != DecimalError::Truncated {
                        *self = MyDecimal::default();
                    }
                }
                if exponent > i64::from(i32::MAX / 2) {
                    let negative = self.negative;
                    max_decimal(buf_len * DIGITS_PER_WORD, 0, self);
                    self.negative = negative;
                    err = Some(DecimalError::Overflow);
                }
                if exponent < i64::from(i32::MIN / 2) && err != Some(DecimalError::Overflow) {
                    *self = MyDecimal::default();
                    err = Some(DecimalError::Truncated);
                }
                if err != Some(DecimalError::Overflow) {
                    // The bounds above keep the exponent inside `i32` here.
                    if let Some(shift_err) = self.shift(exponent as i32) {
                        if shift_err == DecimalError::Overflow {
                            let negative = self.negative;
                            max_decimal(buf_len * DIGITS_PER_WORD, 0, self);
                            self.negative = negative;
                        }
                        err = Some(shift_err);
                    }
                }
            } else if !trim_space(&str[end_idx..]).is_empty() {
                err = Some(DecimalError::Truncated);
            }
        }
        if self.word_buf.iter().all(|word| *word == 0) {
            self.negative = false;
        }
        self.result_frac = self.digits_frac;
        err
    }

    /// Go `FromInt`.
    #[must_use]
    pub fn from_int(val: i64) -> MyDecimal {
        let mut d = MyDecimal::default();
        let u_val = if val < 0 {
            d.negative = true;
            val.unsigned_abs()
        } else {
            val as u64
        };
        d.set_from_uint(u_val);
        d
    }

    /// Go `FromUint`.
    #[must_use]
    pub fn from_uint(val: u64) -> MyDecimal {
        let mut d = MyDecimal::default();
        d.set_from_uint(val);
        d
    }

    pub(crate) fn set_from_uint(&mut self, val: u64) {
        let mut x = val;
        let mut word_idx = 1usize;
        while x >= WORD_BASE {
            word_idx += 1;
            x /= WORD_BASE;
        }
        self.digits_frac = 0;
        self.digits_int = (word_idx as i32 * DIGITS_PER_WORD) as i8;
        x = val;
        while word_idx > 0 {
            word_idx -= 1;
            let y = x / WORD_BASE;
            self.word_buf[word_idx] = (x - y * WORD_BASE) as i32;
            x = y;
        }
    }

    /// Go `IsNegative`.
    #[must_use]
    pub fn is_negative(&self) -> bool {
        self.negative
    }

    /// Go `ToInt`: the integer part, with the source's clamped value kept on
    /// overflow.
    ///
    /// Both halves of Go's `(int64, error)` are returned: an overflow yields
    /// the border integer *and* [`DecimalError::Overflow`], and a non-zero
    /// fraction yields the truncated integer *and* [`DecimalError::Truncated`].
    #[must_use]
    pub fn to_int(&self) -> (i64, Option<DecimalError>) {
        let mut x: i64 = 0;
        let mut word_idx = 0usize;
        let mut i = i32::from(self.digits_int);
        while i > 0 {
            let y = x;
            // Source trick: accumulate `-|from|`, because `|i64::MIN|` is one
            // larger than `i64::MAX`, so -9223372036854775808 still converts.
            x = x
                .wrapping_mul(WORD_BASE as i64)
                .wrapping_sub(i64::from(self.word_buf[word_idx]));
            word_idx += 1;
            if y < i64::MIN / (WORD_BASE as i64) || x > y {
                return if self.negative {
                    (i64::MIN, Some(DecimalError::Overflow))
                } else {
                    (i64::MAX, Some(DecimalError::Overflow))
                };
            }
            i -= DIGITS_PER_WORD;
        }
        // Source boundary case: 9223372036854775808.
        if !self.negative && x == i64::MIN {
            return (i64::MAX, Some(DecimalError::Overflow));
        }
        if !self.negative {
            x = -x;
        }
        let mut i = i32::from(self.digits_frac);
        while i > 0 {
            if self.word_buf[word_idx] != 0 {
                return (x, Some(DecimalError::Truncated));
            }
            word_idx += 1;
            i -= DIGITS_PER_WORD;
        }
        (x, None)
    }

    /// Go `ToUint`: the integer part as unsigned, clamped on overflow.
    #[must_use]
    pub fn to_uint(&self) -> (u64, Option<DecimalError>) {
        if self.negative {
            return (0, Some(DecimalError::Overflow));
        }
        let mut x: u64 = 0;
        let mut word_idx = 0usize;
        let mut i = i32::from(self.digits_int);
        while i > 0 {
            let y = x;
            x = x
                .wrapping_mul(WORD_BASE)
                .wrapping_add(self.word_buf[word_idx] as u64);
            word_idx += 1;
            if y > u64::MAX / WORD_BASE || x < y {
                return (u64::MAX, Some(DecimalError::Overflow));
            }
            i -= DIGITS_PER_WORD;
        }
        let mut i = i32::from(self.digits_frac);
        while i > 0 {
            if self.word_buf[word_idx] != 0 {
                return (x, Some(DecimalError::Truncated));
            }
            word_idx += 1;
            i -= DIGITS_PER_WORD;
        }
        (x, None)
    }

    /// Go `FromFloat64`: `strconv.FormatFloat(f, 'g', -1, 64)` fed to
    /// `FromString`, so the exponent spellings go through the same path.
    pub fn from_float64(f: f64) -> (MyDecimal, Option<DecimalError>) {
        MyDecimal::from_string(format_float_g_shortest(f).as_bytes())
    }

    /// Go `ToFloat64`.
    ///
    /// The source keeps two paths: more than 12 significant digits re-parses
    /// `ToString` through `strconv.ParseFloat` (mapping a failure to
    /// `ErrOverflow`), and the short path accumulates words against powers of
    /// ten and then rounds to `resultFrac` decimal places.
    #[must_use]
    pub fn to_float64(&self) -> (f64, Option<DecimalError>) {
        let digits_int = i32::from(self.digits_int);
        let digits_frac = i32::from(self.digits_frac);
        if digits_int + digits_frac > 12 {
            let text = String::from_utf8(self.to_result_string_bytes())
                .expect("MyDecimal::to_result_string_bytes is ASCII");
            return match text.parse::<f64>() {
                Ok(value) if value.is_finite() => (value, None),
                _ => (0.0, Some(DecimalError::Overflow)),
            };
        }
        let words_int = (digits_int - 1) / DIGITS_PER_WORD + 1;
        let mut word_idx = 0i32;
        let mut f = 0.0f64;
        let mut i = 0;
        while i < digits_int {
            let x = self.word_buf[word_idx as usize];
            word_idx += 1;
            f += f64::from(x) * pow10((words_int - word_idx) * DIGITS_PER_WORD);
            i += DIGITS_PER_WORD;
        }
        let frac_start = word_idx;
        let mut i = 0;
        while i < digits_frac {
            let x = self.word_buf[word_idx as usize];
            word_idx += 1;
            f += f64::from(x) * pow10(-DIGITS_PER_WORD * (word_idx - frac_start));
            i += DIGITS_PER_WORD;
        }
        let unit = pow10(i32::from(self.result_frac));
        f = (f * unit).round() / unit;
        if self.negative {
            f = -f;
        }
        (f, None)
    }

    /// Go `Compare`: -1/0/1 against `other`.
    ///
    /// Go delegates to `doSub(d, to, nil)`, which stops once it knows the
    /// larger operand.
    #[must_use]
    pub fn compare(&self, other: &MyDecimal) -> std::cmp::Ordering {
        if self.negative == other.negative {
            let order = sub_operands(self, other).order;
            return if self.negative { order.reverse() } else { order };
        }
        if self.negative {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Greater
        }
    }

    /// Go `digitsInt`: the decimal digits stored before the point.
    #[must_use]
    pub fn digits_int(&self) -> i8 {
        self.digits_int
    }

    /// Go `digitsFrac`: the decimal digits after the point.
    #[must_use]
    pub fn digits_frac(&self) -> i8 {
        self.digits_frac
    }

    /// Integer digit count with leading zeros discarded.
    #[must_use]
    pub fn significant_integer_digits(&self) -> i32 {
        self.remove_leading_zeros().1
    }

    #[cfg(test)]
    pub(crate) fn with_result_frac(mut self, result_frac: i8) -> Self {
        self.result_frac = result_frac;
        self
    }

    /// Go `resultFrac`: fractional digits exposed by `String`, which may be
    /// fewer than the whole base-1e9 words retained in `digitsFrac`.
    #[must_use]
    pub fn result_frac(&self) -> i8 {
        self.result_frac
    }

    /// Go `removeLeadingZeros`.
    fn remove_leading_zeros(&self) -> (usize, i32) {
        let mut word_idx = 0usize;
        let mut digits_int = i32::from(self.digits_int);
        let mut i = ((digits_int - 1) % DIGITS_PER_WORD) + 1;
        while digits_int > 0 && self.word_buf[word_idx] == 0 {
            digits_int -= i;
            i = DIGITS_PER_WORD;
            word_idx += 1;
        }
        if digits_int > 0 {
            digits_int -=
                count_leading_zeroes((digits_int - 1) % DIGITS_PER_WORD, self.word_buf[word_idx]);
        } else {
            digits_int = 0;
        }
        (word_idx, digits_int)
    }

    /// Go `removeTrailingZeros`: index just past the last significant word
    /// and the count of significant fraction digits.
    fn remove_trailing_zeros(&self) -> (usize, i32) {
        let mut digits_frac = i32::from(self.digits_frac);
        let mut i = ((digits_frac - 1) % DIGITS_PER_WORD) + 1;
        let mut last_word_idx =
            (digits_to_words(i32::from(self.digits_int)) + digits_to_words(digits_frac)) as usize;
        while digits_frac > 0 && self.word_buf[last_word_idx - 1] == 0 {
            digits_frac -= i;
            i = DIGITS_PER_WORD;
            last_word_idx -= 1;
        }
        if digits_frac > 0 {
            digits_frac -= count_trailing_zeroes(
                9 - ((digits_frac - 1) % DIGITS_PER_WORD),
                self.word_buf[last_word_idx - 1],
            );
        } else {
            digits_frac = 0;
        }
        (last_word_idx, digits_frac)
    }

    /// Go `ToHashKey`: the leading and trailing zeros removed, the value
    /// encoded with `ToBin` at exactly its significant digits, and the
    /// significant fraction count appended. Two decimals that `Compare`
    /// equal produce the same key whatever their written scales.
    pub fn to_hash_key(&self) -> Result<SmallVec<[u8; 64]>, DecimalError> {
        let (precision, digits_frac) = self.hash_key_shape();
        let size = checked_bin_size(precision, digits_frac)?;
        let mut key = SmallVec::from_elem(0u8, size + 1);
        // A shorter `digitsFrac` after trimming raises ErrTruncated, which Go
        // ignores here; the bytes are still the value's exact digits.
        let _ = self.write_bin_to(precision, digits_frac, &mut key[..size]);
        key[size] = digits_frac as u8;
        Ok(key)
    }

    /// Go `ToString`: the decimal's plain text form (no exponent), a
    /// line-for-line port including the zero and fill-digit handling.
    #[must_use]
    pub fn to_string_bytes(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.append_to_string_bytes(&mut output);
        output
    }

    /// Appends Go `ToString` output directly to an existing buffer.
    ///
    /// The server's Go `DumpTextRow` writes the decimal into its reusable
    /// packet buffer. Keeping the same append boundary avoids allocating a
    /// temporary `Vec<u8>` for every DECIMAL cell in a typed response chunk.
    pub fn append_to_string_bytes(&self, output: &mut Vec<u8>) {
        let digits_frac_total = i32::from(self.digits_frac);
        let mut digits_frac = digits_frac_total;
        let (word_start_idx, mut digits_int) = self.remove_leading_zeros();
        let mut word_start_idx = word_start_idx;
        if digits_int + digits_frac == 0 {
            digits_int = 1;
            word_start_idx = 0;
        }
        let digits_int_len = if digits_int == 0 { 1 } else { digits_int };
        let digits_frac_len = digits_frac;
        let mut length = digits_int_len + digits_frac_len;
        if self.negative {
            length += 1;
        }
        if digits_frac > 0 {
            length += 1;
        }
        let start = output.len();
        output.resize(start + length as usize, 0);
        let str = &mut output[start..];
        let mut str_idx = 0usize;
        if self.negative {
            str[str_idx] = b'-';
            str_idx += 1;
        }
        let mut fill;
        if digits_frac > 0 {
            let mut frac_idx = str_idx + digits_int_len as usize;
            fill = digits_frac_len - digits_frac;
            let mut word_idx = word_start_idx + digits_to_words(digits_int) as usize;
            str[frac_idx] = b'.';
            frac_idx += 1;
            while digits_frac > 0 {
                let mut x = self.word_buf[word_idx];
                word_idx += 1;
                let mut i = digits_frac.min(DIGITS_PER_WORD);
                while i > 0 {
                    let y = x / DIG_MASK;
                    str[frac_idx] = y as u8 + b'0';
                    frac_idx += 1;
                    x -= y * DIG_MASK;
                    x *= 10;
                    i -= 1;
                }
                digits_frac -= DIGITS_PER_WORD;
            }
            while fill > 0 {
                str[frac_idx] = b'0';
                frac_idx += 1;
                fill -= 1;
            }
        }
        fill = digits_int_len - digits_int;
        if digits_int == 0 {
            fill -= 1; // symbol 0 before the decimal point
        }
        while fill > 0 {
            str[str_idx] = b'0';
            str_idx += 1;
            fill -= 1;
        }
        if digits_int > 0 {
            str_idx += digits_int as usize;
            let mut word_idx = word_start_idx + digits_to_words(digits_int) as usize;
            while digits_int > 0 {
                word_idx -= 1;
                let mut x = self.word_buf[word_idx];
                let mut i = digits_int.min(DIGITS_PER_WORD);
                while i > 0 {
                    let y = x / 10;
                    str_idx -= 1;
                    str[str_idx] = b'0' + (x - y * 10) as u8;
                    x = y;
                    i -= 1;
                }
                digits_int -= DIGITS_PER_WORD;
            }
        } else {
            str[str_idx] = b'0';
        }
    }

    /// Go code: `pkg/types/mydecimal.go::MyDecimal.String` clones the value,
    /// rounds it to `resultFrac` with `ModeHalfUp`, then calls `ToString`.
    /// Keep that source boundary available to chunk-backed text writers so
    /// they do not reconstruct a value-layer `Decimal` just to render a row.
    #[must_use]
    pub fn to_result_string_bytes(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.append_result_string_bytes(&mut output);
        output
    }

    /// Appends Go `MyDecimal.String` output directly to an existing buffer.
    ///
    /// Go clones the value, rounds to `resultFrac`, and then calls `ToString`.
    /// Preserve that exact sequence while reusing the caller's final packet
    /// allocation.
    pub fn append_result_string_bytes(&self, output: &mut Vec<u8>) {
        let mut rounded = *self;
        let _ = rounded.round_in_place(i32::from(self.result_frac), RoundMode::HalfUp);
        rounded.append_to_string_bytes(output);
    }

    /// Returns the signed base-10 coefficient and fractional scale when the
    /// value fits in an i128. This is used by fixed-scale aggregate folds to
    /// avoid constructing a value-layer Decimal for every input row.
    pub fn to_i128_scaled(&self) -> Option<(i128, u32)> {
        let integer_words = digits_to_words(i32::from(self.digits_int)) as usize;
        let fraction_words = digits_to_words(i32::from(self.digits_frac)) as usize;
        // The last fractional word is right-padded with zeroes to a complete
        // base-1e9 word. Remove only that storage padding, off that word
        // with a 32-bit division (see `i128_scaled_from_raw_bytes`); the
        // remaining coefficient is exactly the value at `digits_frac` scale.
        let fraction_padding =
            fraction_words * DIGITS_PER_WORD as usize - usize::try_from(self.digits_frac).ok()?;
        let used_words = integer_words + fraction_words;
        let mut magnitude = 0_i128;
        for (index, word) in self.word_buf[..used_words].iter().enumerate() {
            if fraction_padding > 0 && index + 1 == used_words {
                let kept = POWERS10[DIGITS_PER_WORD as usize - fraction_padding];
                magnitude = magnitude
                    .checked_mul(i128::from(kept))?
                    .checked_add(i128::from(*word / POWERS10[fraction_padding]))?;
            } else {
                magnitude = magnitude
                    .checked_mul(i128::from(WORD_BASE))?
                    .checked_add(i128::from(*word))?;
            }
        }
        let signed = if self.negative {
            magnitude.checked_neg()?
        } else {
            magnitude
        };
        Some((signed, self.digits_frac as u32))
    }

    /// Adds a whole-number offset directly to the stored decimal words.
    /// Returns `None` when the caller needs the full SQL overflow or
    /// truncation path. The numeric result retains all fractional digits.
    pub fn checked_add_integer(self, offset: i32) -> Option<Self> {
        let integer_words = digits_to_words(i32::from(self.digits_int)) as usize;
        let fraction_words = digits_to_words(i32::from(self.digits_frac.max(self.result_frac))) as usize;
        if integer_words + fraction_words >= MAX_WORD_BUF_LEN || offset.unsigned_abs() >= WORD_BASE as u32 {
            return None;
        }

        let mut value = self;
        let mut carry = if self.negative { -i64::from(offset) } else { i64::from(offset) };
        for word in value.word_buf[..integer_words].iter_mut().rev() {
            let sum = i64::from(*word) + carry;
            *word = sum.rem_euclid(WORD_BASE as i64) as i32;
            carry = sum.div_euclid(WORD_BASE as i64);
            if carry == 0 {
                break;
            }
        }
        if carry != 0 || integer_words == 0 || (integer_words > 1 && value.word_buf[0] == 0) {
            let (coefficient, scale) = self.to_i128_scaled()?;
            let delta = i128::from(offset).checked_mul(10i128.checked_pow(scale)?)?;
            return Self::from_scaled_i128(coefficient.checked_add(delta)?, scale, self.result_frac as u32);
        }
        let leading = value.word_buf[0] as u32;
        value.digits_int = ((integer_words - 1) * DIGITS_PER_WORD as usize
            + leading.checked_ilog10().unwrap_or(0) as usize + 1) as i8;
        let stored_fraction_words = digits_to_words(i32::from(value.digits_frac)) as usize;
        if value.negative && leading == 0 && value.word_buf[..integer_words + stored_fraction_words].iter().all(|&word| word == 0) {
            value.negative = false;
        }
        Some(value)
    }

    /// Reads the signed base-10 coefficient and scale directly from the
    /// 40-byte Go `MyDecimal` chunk layout. This is equivalent to
    /// [`Self::from_raw_bytes`] followed by [`Self::to_i128_scaled`], while
    /// avoiding construction and zero-initialization of the nine-word
    /// decimal buffer on fixed-scale aggregate hot paths.
    pub fn i128_scaled_from_raw_bytes(bytes: &[u8]) -> Option<(i128, u32)> {
        if bytes.len() != MYDECIMAL_STRUCT_SIZE || bytes[3] > 1 {
            return None;
        }
        let digits_int = bytes[0] as i8;
        let digits_frac = bytes[1] as i8;
        let result_frac = bytes[2] as i8;
        if digits_int < 0 || digits_frac < 0 || result_frac < 0 {
            return None;
        }
        let integer_words = digits_to_words(i32::from(digits_int)) as usize;
        let fraction_words = digits_to_words(i32::from(digits_frac)) as usize;
        let used_words = integer_words.checked_add(fraction_words)?;
        if used_words > MAX_WORD_BUF_LEN {
            return None;
        }
        // A fraction word holds nine digits; the digits past `digits_frac`
        // are zero padding. Trim them off the LAST word with one 32-bit
        // division instead of dividing the assembled i128 (a 128-bit
        // division per cell in an aggregate's hot loop): the prefix words
        // contribute a multiple of the trimmed power, so the two agree.
        let fraction_padding =
            fraction_words * DIGITS_PER_WORD as usize - usize::try_from(digits_frac).ok()?;
        let mut magnitude = 0_i128;
        let words = bytes[4..4 + used_words * 4].as_chunks::<4>().0;
        for (index, chunk) in words.iter().enumerate() {
            let word = i32::from_ne_bytes(*chunk);
            if !(0..WORD_BASE as i32).contains(&word) {
                return None;
            }
            if fraction_padding > 0 && index + 1 == used_words {
                let kept = POWERS10[DIGITS_PER_WORD as usize - fraction_padding];
                magnitude = magnitude
                    .checked_mul(i128::from(kept))?
                    .checked_add(i128::from(word / POWERS10[fraction_padding]))?;
            } else {
                magnitude = magnitude
                    .checked_mul(i128::from(WORD_BASE))?
                    .checked_add(i128::from(word))?;
            }
        }
        if bytes[3] == 1 {
            magnitude = magnitude.checked_neg()?;
        }
        Some((magnitude, digits_frac as u32))
    }

    /// The exact 40 bytes a Go chunk `NewDecimal` cell stores (Go copies the
    /// struct through `unsafe.Pointer`; this assembles the identical bytes
    /// field by field -- same layout, no `unsafe`).
    #[must_use]
    pub fn to_raw_bytes(&self) -> [u8; MYDECIMAL_STRUCT_SIZE] {
        let mut bytes = [0u8; MYDECIMAL_STRUCT_SIZE];
        bytes[0] = self.digits_int as u8;
        bytes[1] = self.digits_frac as u8;
        bytes[2] = self.result_frac as u8;
        bytes[3] = u8::from(self.negative);
        for (chunk, w) in bytes[4..]
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(&self.word_buf)
        {
            *chunk = w.to_ne_bytes();
        }
        bytes
    }

    /// Go `IsZero` on a packed cell. All nine words participate,
    /// including words outside the declared digit counts.
    #[inline]
    pub fn packed_is_zero(cell: &[u8; MYDECIMAL_STRUCT_SIZE]) -> bool {
        cell[4..] == [0; MYDECIMAL_STRUCT_SIZE - 4]
    }

    /// Go `DecimalNeg` for a packed cell, preserving its digit counts,
    /// result scale, stored words and the sign of any zero.
    #[inline]
    pub fn negate_packed(cell: &mut [u8; MYDECIMAL_STRUCT_SIZE]) {
        if !Self::packed_is_zero(cell) {
            cell[3] ^= 1;
        }
    }

    /// Rebuilds a decimal from a chunk cell's raw 40 bytes.
    ///
    /// # Safety contract (checked)
    /// The `negative` byte must be 0/1 (any other value would be undefined for
    /// `bool`), so this validates and errors rather than transmuting blindly.
    #[inline]
    pub fn from_raw_bytes(bytes: [u8; MYDECIMAL_STRUCT_SIZE]) -> Result<MyDecimal, &'static str> {
        let used_words = Self::raw_word_count(&bytes)?;
        let mut d = MyDecimal {
            digits_int: bytes[0] as i8,
            digits_frac: bytes[1] as i8,
            result_frac: bytes[2] as i8,
            negative: bytes[3] == 1,
            word_buf: [0; MAX_WORD_BUF_LEN],
        };
        for (w, chunk) in d.word_buf.iter_mut().zip(bytes[4..].as_chunks::<4>().0) {
            *w = i32::from_ne_bytes(*chunk);
        }
        if d.word_buf[..used_words]
            .iter()
            .any(|word| !(0..WORD_BASE as i32).contains(word))
        {
            return Err("MyDecimal word is outside base-1e9 storage");
        }
        Ok(d)
    }

    fn raw_word_count(bytes: &[u8; MYDECIMAL_STRUCT_SIZE]) -> Result<usize, &'static str> {
        if bytes[3] > 1 {
            return Err("invalid MyDecimal negative flag byte");
        }
        let [digits_int, digits_frac, result_frac] = [bytes[0], bytes[1], bytes[2]];
        if (digits_int | digits_frac | result_frac) & 0x80 != 0 {
            return Err("invalid negative MyDecimal digit count");
        }
        let words = digits_to_words(i32::from(digits_int)) + digits_to_words(i32::from(digits_frac));
        if words > MAX_WORD_BUF_LEN as i32 {
            return Err("MyDecimal digit counts exceed the word buffer");
        }
        Ok(words as usize)
    }

    pub(crate) fn validate_packed(bytes: &[u8; MYDECIMAL_STRUCT_SIZE]) -> Result<(), &'static str> {
        let words = Self::raw_word_count(bytes)?;
        let words = &bytes[4..].as_chunks::<4>().0[..words];
        if words.iter().fold(false, |invalid, word| {
            invalid | (u32::from_ne_bytes(*word) >= WORD_BASE as u32)
        }) {
            return Err("MyDecimal word is outside base-1e9 storage");
        }
        Ok(())
    }

    pub(crate) fn packed_first_word(bytes: &[u8; MYDECIMAL_STRUCT_SIZE]) -> i32 {
        i32::from_ne_bytes(bytes[4..8].try_into().expect("first decimal word"))
    }

    /// Compares two checked decimal chunk cells in Go order.
    #[inline]
    pub fn compare_packed(
        left: &[u8; MYDECIMAL_STRUCT_SIZE],
        right: &[u8; MYDECIMAL_STRUCT_SIZE],
    ) -> Result<std::cmp::Ordering, &'static str> {
        if left[0] != 0 && left[0] == right[0] && left[3] == right[3] {
            let order = Self::packed_first_word(left).cmp(&Self::packed_first_word(right));
            if order != std::cmp::Ordering::Equal {
                Self::validate_packed(left)?;
                Self::validate_packed(right)?;
                return Ok(if left[3] == 1 { order.reverse() } else { order });
            }
        }
        Ok(Self::from_raw_bytes(*left)?.compare(&Self::from_raw_bytes(*right)?))
    }

    /// Compares a prepared target with a checked decimal chunk cell.
    #[inline]
    pub fn compare_with_packed(
        &self,
        cell: &[u8; MYDECIMAL_STRUCT_SIZE],
    ) -> Result<std::cmp::Ordering, &'static str> {
        if self.digits_int > 0
            && self.digits_int as u8 == cell[0]
            && u8::from(self.negative) == cell[3]
            && self.word_buf[0] >= 0
        {
            let order = self.word_buf[0].cmp(&Self::packed_first_word(cell));
            if order != std::cmp::Ordering::Equal {
                Self::validate_packed(cell)?;
                return Ok(if self.negative { order.reverse() } else { order });
            }
        }
        Ok(self.compare(&Self::from_raw_bytes(*cell)?))
    }

    /// Rebuilds the exact field values produced by Go's unchecked
    /// `unsafe.Pointer` deserialization.
    #[must_use]
    pub fn from_raw_bytes_like_go(bytes: [u8; MYDECIMAL_STRUCT_SIZE]) -> MyDecimal {
        let mut word_buf = [0; MAX_WORD_BUF_LEN];
        for (index, word) in word_buf.iter_mut().enumerate() {
            let start = 4 + index * 4;
            *word = i32::from_ne_bytes(bytes[start..start + 4].try_into().expect("4-byte word"));
        }
        MyDecimal {
            digits_int: bytes[0] as i8,
            digits_frac: bytes[1] as i8,
            result_frac: bytes[2] as i8,
            negative: bytes[3] & 1 != 0,
            word_buf,
        }
    }
}

/// Go `dig2bytes`: the bytes that `k` decimal digits of one partial word need.
const DIG2BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
/// Go `wordSize`.
const WORD_SIZE: usize = 4;

/// Go `DecimalBinSize`: the byte length of the fixed-size binary form.
pub fn decimal_bin_size(precision: i32, frac: i32) -> Result<usize, DecimalError> {
    let digits_int = precision - frac;
    let words_int = digits_int / DIGITS_PER_WORD;
    let words_frac = frac / DIGITS_PER_WORD;
    let x_int = digits_int - words_int * DIGITS_PER_WORD;
    let x_frac = frac - words_frac * DIGITS_PER_WORD;
    if x_int < 0 || x_frac < 0 {
        return Err(DecimalError::BadNumber);
    }
    let size = (words_int + words_frac) * WORD_SIZE as i32
        + (DIG2BYTES[x_int as usize] + DIG2BYTES[x_frac as usize]) as i32;
    usize::try_from(size).map_err(|_| DecimalError::BadNumber)
}

/// [`decimal_bin_size`] of a shape that Go `WriteBin` accepts.
fn checked_bin_size(precision: i32, frac: i32) -> Result<usize, DecimalError> {
    if !(0..=DIGITS_PER_WORD * MAX_WORD_BUF_LEN as i32).contains(&precision)
        || !(0..=MAX_DECIMAL_SCALE).contains(&frac)
    {
        return Err(DecimalError::BadNumber);
    }
    decimal_bin_size(precision, frac)
}

/// Go `writeWord`: big-endian store of the low `size` bytes of `word`.
fn write_word(b: &mut [u8], word: i32, size: usize) {
    let v = word as u32;
    match size {
        1 => b[0] = word as u8,
        2 => {
            b[0] = (v >> 8) as u8;
            b[1] = v as u8;
        }
        3 => {
            b[0] = (v >> 16) as u8;
            b[1] = (v >> 8) as u8;
            b[2] = v as u8;
        }
        4 => {
            b[0] = (v >> 24) as u8;
            b[1] = (v >> 16) as u8;
            b[2] = (v >> 8) as u8;
            b[3] = v as u8;
        }
        _ => {}
    }
}

/// Go `readWord`: sign-extending big-endian load of a `size`-byte word.
fn read_word(b: &[u8], size: usize) -> i32 {
    match size {
        1 => i32::from(b[0] as i8),
        2 => (i32::from(b[0] as i8) << 8) + i32::from(b[1]),
        3 => {
            if b[0] & 128 > 0 {
                (0xFF00_0000u32
                    | (u32::from(b[0]) << 16)
                    | (u32::from(b[1]) << 8)
                    | u32::from(b[2])) as i32
            } else {
                ((u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2])) as i32
            }
        }
        4 => i32::from_be_bytes(*b.first_chunk().expect("four decimal word bytes")),
        _ => 0,
    }
}

fn read_bin_word(bin: &[u8], offset: usize, size: usize, mask: i32) -> i32 {
    // Restoring the first byte's high bit also changes that word's sign
    // extension when it occupies fewer than four bytes.
    let sign_bit = if offset == 0 {
        i32::MIN >> (32 - size * 8)
    } else {
        0
    };
    read_word(&bin[offset..], size) ^ mask ^ sign_bit
}

impl MyDecimal {
    /// Go `ToBin`: the fixed-length binary form at `{precision, frac}`, whose
    /// bytes compare as the values do, and Go's truncation or overflow. The
    /// error is a shape Go refuses.
    pub fn to_bin(&self, precision: i32, frac: i32) -> Result<(Vec<u8>, Option<DecimalError>), DecimalError> {
        let mut bin = Vec::new();
        let warning = self.write_bin(precision, frac, &mut bin)?;
        Ok((bin, warning))
    }

    /// Go `WriteBin`: [`Self::to_bin`] appended to `buffer`. The bytes are
    /// there beside a truncation or an overflow as well.
    pub fn write_bin(
        &self,
        precision: i32,
        frac: i32,
        buffer: &mut Vec<u8>,
    ) -> Result<Option<DecimalError>, DecimalError> {
        let size = checked_bin_size(precision, frac)?;
        let start = buffer.len();
        buffer.resize(start + size, 0);
        Ok(self.write_bin_to(precision, frac, &mut buffer[start..]))
    }

    /// The body of Go `WriteBin`, into `bin` of [`checked_bin_size`] bytes.
    fn write_bin_to(&self, precision: i32, frac: i32, bin: &mut [u8]) -> Option<DecimalError> {
        let word = |index: i64| self.word_buf[index as usize];
        let mut warning: Option<DecimalError> = None;
        let mut mask: i32 = if self.negative { -1 } else { 0 };

        let mut digits_int: i32 = precision - frac;
        let words_int = (digits_int / DIGITS_PER_WORD) as usize;
        let leading_digits = (digits_int - words_int as i32 * DIGITS_PER_WORD) as usize;
        let words_frac = (frac / DIGITS_PER_WORD) as usize;
        let trailing_digits = (frac - words_frac as i32 * DIGITS_PER_WORD) as usize;

        let digits_frac_from = i32::from(self.digits_frac);
        let words_frac_from0 = (digits_frac_from / DIGITS_PER_WORD) as usize;
        let trailing_digits_from0 =
            (digits_frac_from - words_frac_from0 as i32 * DIGITS_PER_WORD) as usize;

        let mut int_size = words_int * WORD_SIZE + DIG2BYTES[leading_digits];
        let mut frac_size = words_frac * WORD_SIZE + DIG2BYTES[trailing_digits];
        let frac_size_from = words_frac_from0 * WORD_SIZE + DIG2BYTES[trailing_digits_from0];
        let origin_int_size = int_size;
        let origin_frac_size = frac_size;

        debug_assert_eq!(bin.len(), int_size + frac_size);
        let mut bin_idx = 0usize;

        let (word_idx_from0, digits_int_from) = self.remove_leading_zeros();
        let mut word_idx_from: i64 = word_idx_from0 as i64;
        if digits_int_from + frac_size_from as i32 == 0 {
            mask = 0;
            digits_int = 1;
        }

        let mut words_int_from: i64 = (digits_int_from / DIGITS_PER_WORD) as i64;
        let mut leading_digits_from =
            (digits_int_from - words_int_from as i32 * DIGITS_PER_WORD) as usize;
        let i_size_from =
            words_int_from as usize * WORD_SIZE + DIG2BYTES[leading_digits_from];

        let mut words_frac_from = words_frac_from0;
        let mut trailing_digits_from = trailing_digits_from0;

        if digits_int < digits_int_from {
            word_idx_from += words_int_from - words_int as i64;
            if leading_digits_from > 0 {
                word_idx_from += 1;
            }
            if leading_digits > 0 {
                word_idx_from -= 1;
            }
            words_int_from = words_int as i64;
            leading_digits_from = leading_digits;
            warning = Some(DecimalError::Overflow);
        } else if int_size > i_size_from {
            while int_size > i_size_from {
                int_size -= 1;
                bin[bin_idx] = mask as u8;
                bin_idx += 1;
            }
        }

        if frac_size < frac_size_from
            || (frac_size == frac_size_from
                && (trailing_digits <= trailing_digits_from || words_frac <= words_frac_from))
        {
            if frac_size < frac_size_from
                || (frac_size == frac_size_from && trailing_digits < trailing_digits_from)
                || (frac_size == frac_size_from && words_frac < words_frac_from)
            {
                warning = Some(DecimalError::Truncated);
            }
            words_frac_from = words_frac;
            trailing_digits_from = trailing_digits;
        } else if frac_size > frac_size_from && trailing_digits_from > 0 {
            if words_frac == words_frac_from {
                trailing_digits_from = trailing_digits;
                frac_size = frac_size_from;
            } else {
                words_frac_from += 1;
                trailing_digits_from = 0;
            }
        }

        // xIntFrom part: the leading partial integer word.
        if leading_digits_from > 0 {
            let i = DIG2BYTES[leading_digits_from];
            let x =
                (word(word_idx_from) % POWERS10[leading_digits_from]) ^ mask;
            word_idx_from += 1;
            write_word(&mut bin[bin_idx..], x, i);
            bin_idx += i;
        }

        // wordsInt + wordsFrac full words.
        let stop = word_idx_from + words_int_from + words_frac_from as i64;
        while word_idx_from < stop {
            let x = word(word_idx_from) ^ mask;
            word_idx_from += 1;
            write_word(&mut bin[bin_idx..], x, WORD_SIZE);
            bin_idx += WORD_SIZE;
        }

        // xFracFrom part: the trailing partial fraction word.
        if trailing_digits_from > 0 {
            let i = DIG2BYTES[trailing_digits_from];
            let mut lim = trailing_digits;
            if words_frac_from < words_frac {
                lim = DIGITS_PER_WORD as usize;
            }
            let mut tdf = trailing_digits_from;
            while tdf < lim && DIG2BYTES[tdf] == i {
                tdf += 1;
            }
            let x =
                (word(word_idx_from) / POWERS10[DIGITS_PER_WORD as usize - tdf]) ^ mask;
            write_word(&mut bin[bin_idx..], x, i);
            bin_idx += i;
        }

        if frac_size > frac_size_from {
            let bin_idx_end = origin_int_size + origin_frac_size;
            while frac_size > frac_size_from && bin_idx < bin_idx_end {
                frac_size -= 1;
                bin[bin_idx] = mask as u8;
                bin_idx += 1;
            }
        }
        bin[0] ^= 0x80;
        warning
    }

    /// Go `HashKeySize`.
    pub fn hash_key_size(&self) -> Result<usize, DecimalError> {
        let (precision, digits_frac) = self.hash_key_shape();
        decimal_bin_size(precision, digits_frac).map(|size| size + 1)
    }

    /// The precision and the fraction digits without leading and trailing
    /// zeros.
    fn hash_key_shape(&self) -> (i32, i32) {
        let (_, digits_int) = self.remove_leading_zeros();
        let (_, digits_frac) = self.remove_trailing_zeros();
        // zeroDecimal
        ((digits_int + digits_frac).max(1), digits_frac)
    }

    /// Go `PrecisionAndFrac`: the value's own shape, never a column's.
    #[must_use]
    pub fn precision_and_frac(&self) -> (i32, i32) {
        let frac = i32::from(self.digits_frac);
        let (_, digits_int) = self.remove_leading_zeros();
        ((digits_int + frac).max(1), frac)
    }

    /// Go `IsZero`.
    #[must_use]
    #[inline]
    pub fn is_zero(&self) -> bool {
        self.word_buf == [0; MAX_WORD_BUF_LEN]
    }

    /// Go `FromBin`: reads the binary form at `{precision, frac}`. The result
    /// is what Go leaves in the receiver, the bytes it consumed and its error.
    /// A corrupt payload of a legal shape gives zero and consumes its size;
    /// an illegal shape and an empty input consume nothing.
    #[inline]
    pub fn from_bin(bin: &[u8], precision: i32, frac: i32) -> (Self, usize, Option<DecimalError>) {
        const BAD: Option<DecimalError> = Some(DecimalError::BadNumber);
        let zero = Self::default();
        if bin.is_empty() {
            return (zero, 0, BAD);
        }
        let digits_int = precision - frac;
        let words_int = digits_int / DIGITS_PER_WORD;
        let leading_digits = digits_int - words_int * DIGITS_PER_WORD;
        let mut words_frac = frac / DIGITS_PER_WORD;
        let mut trailing_digits = frac - words_frac * DIGITS_PER_WORD;
        let words_int_to = words_int + i32::from(leading_digits > 0);
        let words_frac_to = words_frac + i32::from(trailing_digits > 0);

        // Sign lives in the top bit of the first byte (0 => negative).
        let mask: i32 = if bin[0] & 0x80 > 0 { 0 } else { -1 };
        let Ok(bin_size) = decimal_bin_size(precision, frac) else {
            return (zero, 0, BAD);
        };
        if bin_size > 40 {
            return (zero, 0, BAD);
        }

        // Go copies the payload to restore the sign bit. Only a short payload
        // needs the copy here, for its zero bytes: `read_bin_word` restores
        // the bit as it loads the first word.
        let mut padded = [0_u8; 40];
        let buf = match bin.get(..bin_size) {
            Some(payload) => payload,
            None => {
                padded[..bin.len()].copy_from_slice(bin);
                &padded[..bin_size]
            }
        };

        let mut bin_idx = 0usize;
        let old_words_int_to = words_int_to;
        let (words_int_to, words_frac_to, err) = fix_word_cnt_error(words_int_to, words_frac_to);
        if err.is_some() {
            if words_int_to < old_words_int_to {
                bin_idx += DIG2BYTES[leading_digits as usize] + (words_int - words_int_to) as usize * WORD_SIZE;
            } else {
                trailing_digits = 0;
                words_frac = words_frac_to;
            }
        }

        let mut d = MyDecimal {
            negative: mask != 0,
            digits_int: (words_int * DIGITS_PER_WORD + leading_digits) as i8,
            digits_frac: (words_frac * DIGITS_PER_WORD + trailing_digits) as i8,
            ..zero
        };

        let mut word_idx = 0usize;
        if leading_digits > 0 {
            let i = DIG2BYTES[leading_digits as usize];
            d.word_buf[0] = read_bin_word(buf, bin_idx, i, mask);
            bin_idx += i;
            if d.word_buf[0] as u32 >= POWERS10[leading_digits as usize + 1] as u32 {
                return (zero, bin_size, BAD);
            }
            if d.word_buf[0] != 0 {
                word_idx += 1;
            } else {
                d.digits_int -= leading_digits as i8;
            }
        }

        for _ in 0..words_int {
            d.word_buf[word_idx] = read_bin_word(buf, bin_idx, WORD_SIZE, mask);
            if d.word_buf[word_idx] as u32 > WORD_MAX as u32 {
                return (zero, bin_size, BAD);
            }
            if word_idx > 0 || d.word_buf[word_idx] != 0 {
                word_idx += 1;
            } else {
                d.digits_int -= DIGITS_PER_WORD as i8;
            }
            bin_idx += WORD_SIZE;
        }

        for _ in 0..words_frac {
            d.word_buf[word_idx] = read_bin_word(buf, bin_idx, WORD_SIZE, mask);
            if d.word_buf[word_idx] as u32 > WORD_MAX as u32 {
                return (zero, bin_size, BAD);
            }
            word_idx += 1;
            bin_idx += WORD_SIZE;
        }

        if trailing_digits > 0 {
            let i = DIG2BYTES[trailing_digits as usize];
            d.word_buf[word_idx] = read_bin_word(buf, bin_idx, i, mask)
                .wrapping_mul(POWERS10[(DIGITS_PER_WORD - trailing_digits) as usize]);
            if d.word_buf[word_idx] as u32 > WORD_MAX as u32 {
                return (zero, bin_size, BAD);
            }
        }

        if d.digits_int == 0 && d.digits_frac == 0 {
            d = zero;
        }
        d.result_frac = frac as i8;
        (d, bin_size, err)
    }

    /// Go `FromParquetArray`: a signed big-endian two's-complement Parquet
    /// DECIMAL and its scale. As in Go, `buf` is used up.
    pub fn from_parquet_array(buf: &mut [u8], scale: i32) -> (Self, Option<DecimalError>) {
        // wordBuf stores the absolute value, so we need to get it from two's
        // complement first.
        let mut d = MyDecimal { negative: buf[0] & 0x80 != 0, ..MyDecimal::default() };
        if d.negative {
            for byte in buf.iter_mut() {
                *byte = !*byte;
            }
            for byte in buf.iter_mut().rev() {
                *byte = byte.wrapping_add(1);
                if *byte != 0 {
                    break;
                }
            }
        }
        let mut start = buf.iter().take_while(|&&byte| byte == 0).count();

        // Apply long-division algorithm to do radix conversion.
        let mut word_idx = 0;
        while start < buf.len() {
            let mut rem = 0u64;
            for i in start..buf.len() {
                let v = (rem << 8) | u64::from(buf[i]);
                let q = v / WORD_BASE;
                rem = v % WORD_BASE;
                buf[i] = q as u8;
                if q == 0 && i == start {
                    start += 1;
                }
            }
            if word_idx as i32 >= word_buf_len() {
                return (d, Some(DecimalError::Overflow));
            }
            d.word_buf[word_idx] = rem as i32;
            word_idx += 1;
        }
        d.word_buf[..word_idx].reverse();
        d.digits_int = (word_idx as i32 * DIGITS_PER_WORD) as i8;
        let err = d.shift(-scale).or_else(|| d.round_in_place(scale, RoundMode::Truncate));
        (d, err)
    }

    /// Go `MarshalJSON`'s object.
    #[must_use]
    pub fn marshal_json(&self) -> serde_json::Value {
        serde_json::json!({
            "DigitsInt": self.digits_int,
            "DigitsFrac": self.digits_frac,
            "ResultFrac": self.result_frac,
            "Negative": self.negative,
            "WordBuf": self.word_buf,
        })
    }

    /// Go `UnmarshalJSON`.
    pub fn unmarshal_json(value: &serde_json::Value) -> Result<Self, String> {
        #[derive(serde::Deserialize, Default)]
        #[serde(rename_all = "PascalCase", default)]
        struct JsonMyDecimal {
            digits_int: i8,
            digits_frac: i8,
            result_frac: i8,
            negative: bool,
            word_buf: [i32; MAX_WORD_BUF_LEN],
        }
        let r = JsonMyDecimal::deserialize(value).map_err(|error| error.to_string())?;
        let d = MyDecimal {
            digits_int: r.digits_int,
            digits_frac: r.digits_frac,
            result_frac: r.result_frac,
            negative: r.negative,
            word_buf: r.word_buf,
        };
        // Go keeps any numbers; later reads of such a value would be out of
        // the word buffer.
        Self::validate_packed(&d.to_raw_bytes()).map_err(str::to_owned)?;
        Ok(d)
    }

    /// Go `NewMaxOrMinDec`: the largest or the smallest value of
    /// `DECIMAL(prec, frac)`.
    #[must_use]
    pub fn new_max_or_min_dec(negative: bool, prec: i32, frac: i32) -> Self {
        let mut d = MyDecimal::default();
        max_decimal(prec, frac, &mut d);
        MyDecimal { negative, result_frac: frac as i8, ..d }
    }
}

/// Go `zeroMyDecimalWithFrac`.
fn zero_my_decimal_with_frac(frac: i8) -> MyDecimal {
    MyDecimal { digits_frac: frac, result_frac: frac, ..MyDecimal::default() }
}

/// Go `add2`: `a + b + carry` in base `wordBase`, where `b + carry` may exceed
/// one word. Only [`decimal_mul`] needs it.
fn add_word_2(a: i32, b: i32, carry: i32) -> (i32, i32) {
    let mut sum = i64::from(a) + i64::from(b) + i64::from(carry);
    let mut new_carry = 0;
    while sum >= WORD_BASE as i64 && new_carry < 2 {
        sum -= WORD_BASE as i64;
        new_carry += 1;
    }
    (sum as i32, new_carry)
}

/// Go `sub`: `a - b - carry` in base `wordBase`.
fn sub_word(a: i32, b: i32, carry: i32) -> (i32, i32) {
    let diff = a - b - carry;
    if diff < 0 {
        (diff + WORD_BASE as i32, 1)
    } else {
        (diff, 0)
    }
}

/// Go `sub2`: [`sub_word`] whose new carry may be 2.
fn sub_word_2(a: i32, b: i32, carry: i32) -> (i32, i32) {
    let (diff, carry) = sub_word(a, b, carry);
    if diff < 0 {
        (diff + WORD_BASE as i32, carry + 1)
    } else {
        (diff, carry)
    }
}

/// Go `DecimalNeg`.
#[must_use]
pub fn decimal_neg(from: &MyDecimal) -> MyDecimal {
    MyDecimal { negative: if from.is_zero() { from.negative } else { !from.negative }, ..*from }
}

/// Go `DecimalAdd`. `to` gets the value Go leaves there beside its error.
#[inline]
pub fn decimal_add(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    *to = MyDecimal { result_frac: from1.result_frac.max(from2.result_frac), ..MyDecimal::default() };
    if from1.negative == from2.negative {
        do_add(from1, from2, to)
    } else {
        do_sub(from1, from2, to)
    }
}

/// Go `DecimalSub`. `to` gets the value Go leaves there beside its error.
#[inline]
pub fn decimal_sub(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    *to = MyDecimal { result_frac: from1.result_frac.max(from2.result_frac), ..MyDecimal::default() };
    if from1.negative == from2.negative {
        do_sub(from1, from2, to)
    } else {
        do_add(from1, from2, to)
    }
}

/// The part of Go `doSub` its two uses share: the words of each operand from
/// its first non-zero one on, and which magnitude is larger.
struct SubOperands {
    /// Go `start1`, `start2`: the first non-zero integer word.
    start: [i32; 2],
    /// Go `wordsInt1`, `wordsInt2` from there.
    words_int: [i32; 2],
    /// Go `wordsFrac1`, `wordsFrac2`; trailing zero words are left out where
    /// the integer parts have the same width.
    words_frac: [i32; 2],
    order: std::cmp::Ordering,
}

fn sub_operands(from1: &MyDecimal, from2: &MyDecimal) -> SubOperands {
    use std::cmp::Ordering;
    let stop1 = digits_to_words(from1.digits_int.into());
    let stop2 = digits_to_words(from2.digits_int.into());
    let mut words_frac1 = digits_to_words(from1.digits_frac.into());
    let mut words_frac2 = digits_to_words(from2.digits_frac.into());
    let mut start1 = 0;
    while start1 < stop1 && from1.word_buf[start1 as usize] == 0 {
        start1 += 1;
    }
    let mut start2 = 0;
    while start2 < stop2 && from2.word_buf[start2 as usize] == 0 {
        start2 += 1;
    }
    let (words_int1, words_int2) = (stop1 - start1, stop2 - start2);
    let mut order = words_int1.cmp(&words_int2);
    if order == Ordering::Equal {
        let mut end1 = stop1 + words_frac1 - 1;
        let mut end2 = stop2 + words_frac2 - 1;
        while start1 <= end1 && from1.word_buf[end1 as usize] == 0 {
            end1 -= 1;
        }
        while start2 <= end2 && from2.word_buf[end2 as usize] == 0 {
            end2 -= 1;
        }
        words_frac1 = end1 - stop1 + 1;
        words_frac2 = end2 - stop2 + 1;
        // The words left end in a non-zero one, so the longer of two that
        // agree up to the shorter's end is the larger.
        order = from1.word_buf[start1 as usize..(end1 + 1) as usize]
            .cmp(&from2.word_buf[start2 as usize..(end2 + 1) as usize]);
    }
    SubOperands {
        start: [start1, start2],
        words_int: [words_int1, words_int2],
        words_frac: [words_frac1, words_frac2],
        order,
    }
}

/// Go `doSub` with a result: `from1 - from2` of the magnitudes, under
/// `from1`'s sign.
fn do_sub(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    use std::cmp::Ordering;
    let mut words_frac_to = digits_to_words(from1.digits_frac.into()).max(digits_to_words(from2.digits_frac.into()));
    let SubOperands { start: [mut start1, mut start2], words_int, words_frac, order } = sub_operands(from1, from2);
    let [mut words_int1, mut words_int2] = words_int;
    let [mut words_frac1, mut words_frac2] = words_frac;
    let (mut from1, mut from2) = (from1, from2);
    to.negative = from1.negative;
    match order {
        Ordering::Equal => {
            *to = zero_my_decimal_with_frac(to.result_frac);
            return None;
        }
        // ensure that always from1 > from2 (and wordsInt1 >= wordsInt2)
        Ordering::Less => {
            std::mem::swap(&mut from1, &mut from2);
            std::mem::swap(&mut start1, &mut start2);
            std::mem::swap(&mut words_int1, &mut words_int2);
            std::mem::swap(&mut words_frac1, &mut words_frac2);
            to.negative = !to.negative;
        }
        Ordering::Greater => {}
    }

    let err;
    (words_int1, words_frac_to, err) = fix_word_cnt_error(words_int1, words_frac_to);
    let mut idx_to = words_int1 + words_frac_to;
    to.digits_frac = from1.digits_frac.max(from2.digits_frac);
    to.digits_int = (words_int1 * DIGITS_PER_WORD) as i8;
    if err.is_some() {
        to.digits_frac = to.digits_frac.min((words_frac_to * DIGITS_PER_WORD) as i8);
        words_frac1 = words_frac1.min(words_frac_to);
        words_frac2 = words_frac2.min(words_frac_to);
        words_int2 = words_int2.min(words_int1);
    }
    let mut carry = 0;

    // part 1 - max(frac) ... min(frac)
    let mut idx1 = start1 + words_int1 + words_frac1;
    let mut idx2 = start2 + words_int2 + words_frac2;
    // The words past both operands' fractions stay zero.
    idx_to -= words_frac_to - words_frac1.max(words_frac2);
    if words_frac1 > words_frac2 {
        let stop1 = start1 + words_int1 + words_frac2;
        while idx1 > stop1 {
            idx_to -= 1;
            idx1 -= 1;
            to.word_buf[idx_to as usize] = from1.word_buf[idx1 as usize];
        }
    } else {
        let stop2 = start2 + words_int2 + words_frac1;
        while idx2 > stop2 {
            idx_to -= 1;
            idx2 -= 1;
            (to.word_buf[idx_to as usize], carry) = sub_word(0, from2.word_buf[idx2 as usize], carry);
        }
    }

    // part 2 - min(frac) ... wordsInt2
    while idx2 > start2 {
        idx_to -= 1;
        idx1 -= 1;
        idx2 -= 1;
        (to.word_buf[idx_to as usize], carry) =
            sub_word(from1.word_buf[idx1 as usize], from2.word_buf[idx2 as usize], carry);
    }

    // part 3 - wordsInt2 ... wordsInt1
    while idx1 > start1 {
        idx_to -= 1;
        idx1 -= 1;
        (to.word_buf[idx_to as usize], carry) = sub_word(from1.word_buf[idx1 as usize], 0, carry);
    }
    err
}

/// Go `doAdd`: the sum of the magnitudes, under `from1`'s sign.
fn do_add(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    let mut words_int1 = digits_to_words(from1.digits_int.into());
    let mut words_frac1 = digits_to_words(from1.digits_frac.into());
    let mut words_int2 = digits_to_words(from2.digits_int.into());
    let mut words_frac2 = digits_to_words(from2.digits_frac.into());
    let words_int_to = words_int1.max(words_int2);
    let words_frac_to = words_frac1.max(words_frac2);

    let x = match words_int1.cmp(&words_int2) {
        std::cmp::Ordering::Greater => from1.word_buf[0],
        std::cmp::Ordering::Less => from2.word_buf[0],
        std::cmp::Ordering::Equal => from1.word_buf[0] + from2.word_buf[0],
    };
    // The leading words may carry into one more.
    let words_int_to = words_int_to + i32::from(x > WORD_MAX - 1);

    let (words_int_to, words_frac_to, err) = fix_word_cnt_error(words_int_to, words_frac_to);
    if err == Some(DecimalError::Overflow) {
        max_decimal(word_buf_len() * DIGITS_PER_WORD, 0, to);
        return err;
    }
    let mut idx_to = words_int_to + words_frac_to;
    to.negative = from1.negative;
    to.digits_int = (words_int_to * DIGITS_PER_WORD) as i8;
    to.digits_frac = from1.digits_frac.max(from2.digits_frac);
    if err.is_some() {
        to.digits_frac = to.digits_frac.min((words_frac_to * DIGITS_PER_WORD) as i8);
        words_frac1 = words_frac1.min(words_frac_to);
        words_frac2 = words_frac2.min(words_frac_to);
        words_int1 = words_int1.min(words_int_to);
        words_int2 = words_int2.min(words_int_to);
    }

    // part 1 - max(frac) ... min(frac)
    let (dec1, dec2, int1, int2, frac1, frac2) = if words_frac1 > words_frac2 {
        (from1, from2, words_int1, words_int2, words_frac1, words_frac2)
    } else {
        (from2, from1, words_int2, words_int1, words_frac2, words_frac1)
    };
    let mut idx1 = int1 + frac1;
    let mut idx2 = int2 + frac2;
    let stop = int1 + frac2;
    while idx1 > stop {
        idx_to -= 1;
        idx1 -= 1;
        to.word_buf[idx_to as usize] = dec1.word_buf[idx1 as usize];
    }

    // part 2 - min(frac) ... min(digitsInt)
    let mut carry = 0;
    let stop = (int1 - int2).max(0);
    while idx1 > stop {
        idx1 -= 1;
        idx2 -= 1;
        idx_to -= 1;
        (to.word_buf[idx_to as usize], carry) =
            add_word(dec1.word_buf[idx1 as usize], dec2.word_buf[idx2 as usize], carry);
    }

    // part 3 - min(digitsInt) ... max(digitsInt)
    let dec1 = if words_int1 > words_int2 { from1 } else { from2 };
    let mut idx1 = (words_int1 - words_int2).abs();
    while idx1 > 0 {
        idx_to -= 1;
        idx1 -= 1;
        (to.word_buf[idx_to as usize], carry) = add_word(dec1.word_buf[idx1 as usize], 0, carry);
    }
    if carry > 0 {
        idx_to -= 1;
        to.word_buf[idx_to as usize] = 1;
    }
    err
}

/// Go `DecimalMul`. `to` gets the value Go leaves there beside its error.
pub fn decimal_mul(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    *to = MyDecimal::default();
    let words_int1 = digits_to_words(from1.digits_int.into());
    let mut words_frac1 = digits_to_words(from1.digits_frac.into());
    let words_int2 = digits_to_words(from2.digits_int.into());
    let mut words_frac2 = digits_to_words(from2.digits_frac.into());
    let mut tmp1 = digits_to_words(i32::from(from1.digits_int) + i32::from(from2.digits_int));
    let mut tmp2 = words_frac1 + words_frac2;
    // Go's `wordsInt2` after the cut: where the second factor's words stop.
    let mut kept_int2 = words_int2;

    to.result_frac = from1.result_frac.wrapping_add(from2.result_frac).min(MAX_DECIMAL_SCALE as i8);
    let (words_int_to, words_frac_to, err) = fix_word_cnt_error(tmp1, tmp2);
    to.negative = from1.negative != from2.negative;
    to.digits_frac = from1.digits_frac.wrapping_add(from2.digits_frac).min(NOT_FIXED_DEC);
    to.digits_int = (words_int_to * DIGITS_PER_WORD) as i8;
    if err == Some(DecimalError::Overflow) {
        return err;
    }
    if err.is_some() {
        to.digits_frac = to.digits_frac.min((words_frac_to * DIGITS_PER_WORD) as i8);
        if tmp1 > words_int_to {
            tmp1 -= words_int_to;
            tmp2 = tmp1 >> 1;
            kept_int2 -= tmp1 - tmp2;
            words_frac1 = 0;
            words_frac2 = 0;
        } else {
            tmp2 -= words_frac_to;
            tmp1 = tmp2 >> 1;
            if words_frac1 <= words_frac2 {
                words_frac1 -= tmp1;
                words_frac2 -= tmp2 - tmp1;
            } else {
                words_frac2 -= tmp1;
                words_frac1 -= tmp2 - tmp1;
            }
        }
    }
    let mut start_to = words_int_to + words_frac_to - 1;
    let start2 = words_int2 + words_frac2 - 1;
    let stop2 = words_int2 - kept_int2;

    for idx1 in (0..words_int1 + words_frac1).rev() {
        let mut carry = 0;
        let mut idx_to = start_to;
        let mut idx2 = start2;
        while idx2 >= stop2 {
            let p = i64::from(from1.word_buf[idx1 as usize]) * i64::from(from2.word_buf[idx2 as usize]);
            let hi = (p / WORD_BASE as i64) as i32;
            let lo = (p - i64::from(hi) * WORD_BASE as i64) as i32;
            (to.word_buf[idx_to as usize], carry) = add_word_2(to.word_buf[idx_to as usize], lo, carry);
            carry += hi;
            idx2 -= 1;
            idx_to -= 1;
        }
        if carry > 0 {
            if idx_to < 0 {
                return Some(DecimalError::Overflow);
            }
            (to.word_buf[idx_to as usize], carry) = add_word_2(to.word_buf[idx_to as usize], 0, carry);
        }
        idx_to -= 1;
        while carry > 0 {
            if idx_to < 0 {
                return Some(DecimalError::Overflow);
            }
            (to.word_buf[idx_to as usize], carry) = add_word(to.word_buf[idx_to as usize], 0, carry);
            idx_to -= 1;
        }
        start_to -= 1;
    }

    // Now we have to check for -0.000 case
    if to.negative && to.word_buf[..(words_int_to + words_frac_to) as usize].iter().all(|&word| word == 0) {
        *to = zero_my_decimal_with_frac(to.result_frac);
    }

    let mut idx_to = 0;
    while to.word_buf[idx_to] == 0 && i32::from(to.digits_int) > DIGITS_PER_WORD {
        idx_to += 1;
        to.digits_int -= DIGITS_PER_WORD as i8;
    }
    if idx_to > 0 {
        // Go leaves the words past the moved ones as they were.
        let end = (words_int_to + digits_to_words(to.digits_frac.into())).max(0) as usize;
        to.word_buf.copy_within(idx_to..end.max(idx_to), 0);
    }
    err
}

/// Go `DecimalDiv`: the quotient, whose `resultFrac` grows by `frac_incr`.
/// `to` gets the value Go leaves there beside its error.
pub fn decimal_div(
    from1: &MyDecimal,
    from2: &MyDecimal,
    to: &mut MyDecimal,
    frac_incr: i32,
) -> Option<DecimalError> {
    *to = MyDecimal {
        result_frac: from1.result_frac.wrapping_add(frac_incr as i8).min(MAX_DECIMAL_SCALE as i8),
        ..MyDecimal::default()
    };
    do_div_mod(from1, from2, to, false, frac_incr)
}

/// Go `DecimalMod`: the modulus `R = M - k*N` with `0 <= |R| < |N|` and `M`'s
/// sign. `to` gets the value Go leaves there beside its error.
pub fn decimal_mod(from1: &MyDecimal, from2: &MyDecimal, to: &mut MyDecimal) -> Option<DecimalError> {
    *to = MyDecimal { result_frac: from1.result_frac.max(from2.result_frac), ..MyDecimal::default() };
    do_div_mod(from1, from2, to, true, 0)
}

/// Go `doDivMod`. Go passes the quotient or the modulus as `to` or `mod`;
/// here `modulus` says which one `to` is.
fn do_div_mod(
    from1: &MyDecimal,
    from2: &MyDecimal,
    to: &mut MyDecimal,
    modulus: bool,
    frac_incr: i32,
) -> Option<DecimalError> {
    const BASE: i64 = WORD_BASE as i64;
    let frac1 = digits_to_words(from1.digits_frac.into()) * DIGITS_PER_WORD;
    let mut prec1 = i32::from(from1.digits_int) + frac1;
    let frac2 = digits_to_words(from2.digits_frac.into()) * DIGITS_PER_WORD;
    let mut prec2 = i32::from(from2.digits_int) + frac2;

    // removing all the leading zeros
    let mut i = ((prec2 - 1) % DIGITS_PER_WORD) + 1;
    let mut idx2 = 0usize;
    while prec2 > 0 && from2.word_buf[idx2] == 0 {
        prec2 -= i;
        i = DIGITS_PER_WORD;
        idx2 += 1;
    }
    if prec2 <= 0 {
        // short-circuit everything: from2 == 0
        return Some(DecimalError::DivByZero);
    }
    prec2 -= count_leading_zeroes((prec2 - 1) % DIGITS_PER_WORD, from2.word_buf[idx2]);
    i = ((prec1 - 1) % DIGITS_PER_WORD) + 1;
    let mut idx1 = 0usize;
    while prec1 > 0 && from1.word_buf[idx1] == 0 {
        prec1 -= i;
        i = DIGITS_PER_WORD;
        idx1 += 1;
    }
    if prec1 <= 0 {
        // short-circuit everything: from1 == 0
        *to = zero_my_decimal_with_frac(to.result_frac);
        return None;
    }
    prec1 -= count_leading_zeroes((prec1 - 1) % DIGITS_PER_WORD, from1.word_buf[idx1]);

    // let's fix fracIncr, taking into account frac1,frac2 increase
    let frac_incr =
        (frac_incr - (frac1 - i32::from(from1.digits_frac) + frac2 - i32::from(from2.digits_frac))).max(0);

    let mut digits_int_to = (prec1 - frac1) - (prec2 - frac2);
    if from1.word_buf[idx1] >= from2.word_buf[idx2] {
        digits_int_to += 1;
    }
    let mut words_int_to = 0;
    if digits_int_to < 0 {
        digits_int_to /= DIGITS_PER_WORD;
    } else {
        words_int_to = digits_to_words(digits_int_to);
    }
    let mut words_frac_to = 0;
    let mut err = None;
    let mut idx_to = 0i32;
    if modulus {
        // The result will have digitsFrac=max(frac1, frac2), as for
        // subtraction, and digitsInt=from2.digitsInt.
        to.negative = from1.negative;
        to.digits_frac = from1.digits_frac.max(from2.digits_frac);
    } else {
        words_frac_to = digits_to_words(frac1 + frac2 + frac_incr);
        (words_int_to, words_frac_to, err) = fix_word_cnt_error(words_int_to, words_frac_to);
        to.negative = from1.negative != from2.negative;
        to.digits_int = (words_int_to * DIGITS_PER_WORD) as i8;
        to.digits_frac = (words_frac_to * DIGITS_PER_WORD) as i8;
        // The quotient's leading zero words.
        if digits_int_to < 0 {
            idx_to = (-digits_int_to).min(word_buf_len());
        }
    }
    let stop_to = words_int_to + words_frac_to;
    let words1 = digits_to_words(prec1) as usize;
    let len1 = (words1 as i32 + digits_to_words(2 * frac2 + frac_incr + 1) + 1).max(3) as usize;
    // Go allocates it; no operand pair needs more words than this holds,
    // unless `frac_incr` is far above any scale.
    let mut tmp1 = SmallVec::<[i32; 40]>::from_elem(0, len1);
    tmp1[..words1].copy_from_slice(&from1.word_buf[idx1..idx1 + words1]);

    let mut start1 = 0usize;
    let start2 = idx2;
    let mut stop2 = idx2 + digits_to_words(prec2) as usize - 1;
    // removing end zeroes; the divisor's first word is not zero
    while from2.word_buf[stop2] == 0 {
        stop2 -= 1;
    }
    let len2 = stop2 - start2;
    let divisor = &from2.word_buf[start2..=stop2];

    // calculating norm2 (normalized divisor[0]) - we need it to be large (at
    // least > DIG_BASE/2), but unlike Knuth's Alg. D we don't want to
    // normalize input numbers (as we don't make a copy of the divisor).
    // Thus we normalize the first word only, and we'll normalize tmp1[start1]
    // on the fly for the purpose of guesstimation only.
    let norm_factor = BASE / i64::from(divisor[0] + 1);
    let mut norm2 = (norm_factor * i64::from(divisor[0])) as i32;
    if len2 > 0 {
        norm2 += (norm_factor * i64::from(divisor[1]) / BASE) as i32;
    }
    let mut dcarry = 0;
    if tmp1[start1] < divisor[0] {
        dcarry = tmp1[start1];
        start1 += 1;
    }

    // main loop
    while idx_to < stop_to {
        let mut guess = 0i64;
        // short-circuit, if possible
        if dcarry != 0 || tmp1[start1] >= divisor[0] {
            // D3: make a guess
            let x = i64::from(tmp1[start1]) + i64::from(dcarry) * BASE;
            let y = i64::from(tmp1[start1 + 1]);
            guess = ((norm_factor * x + norm_factor * y / BASE) / i64::from(norm2)).min(BASE - 1);
            if len2 > 0 {
                // remove normalization
                for _ in 0..2 {
                    if i64::from(divisor[1]) * guess > (x - guess * i64::from(divisor[0])) * BASE + y {
                        guess -= 1;
                    }
                }
            }

            // D4: multiply and subtract
            let mut carry = 0;
            for (word, &by) in tmp1[start1..=start1 + len2].iter_mut().zip(divisor).rev() {
                let x = guess * i64::from(by);
                let hi = (x / BASE) as i32;
                let lo = (x - i64::from(hi) * BASE) as i32;
                (*word, carry) = sub_word_2(*word, lo, carry);
                carry += hi;
            }

            // D5: check the remainder
            if dcarry < carry {
                // D6: correct the guess
                guess -= 1;
                let mut carry = 0;
                for (word, &by) in tmp1[start1..=start1 + len2].iter_mut().zip(divisor).rev() {
                    (*word, carry) = add_word(*word, by, carry);
                }
            }
        }
        if !modulus {
            to.word_buf[idx_to as usize] = guess as i32;
        }
        dcarry = tmp1[start1];
        start1 += 1;
        idx_to += 1;
    }
    if modulus {
        // now the result is in tmp1, it has digitsInt=prec1-frac1 and
        // digitsFrac=max(frac1, frac2)
        if dcarry != 0 {
            start1 -= 1;
            tmp1[start1] = dcarry;
        }
        let mut idx_to = 0usize;

        let digits_int_to = prec1 - frac1 - start1 as i32 * DIGITS_PER_WORD;
        let mut words_int_to = if digits_int_to < 0 {
            // If leading zeroes in the fractional part were earlier stripped
            digits_int_to / DIGITS_PER_WORD
        } else {
            digits_to_words(digits_int_to)
        };
        let mut words_frac_to = digits_to_words(to.digits_frac.into());
        if words_int_to == 0 && words_frac_to == 0 {
            *to = MyDecimal::default();
            return None;
        }
        let mut stop1 = start1 as i32 + words_int_to + words_frac_to;
        if words_int_to <= 0 {
            if -words_int_to >= word_buf_len() {
                *to = MyDecimal::default();
                return Some(DecimalError::Truncated);
            }
            words_frac_to += words_int_to;
            to.digits_int = 0;
            idx_to = -words_int_to as usize;
            words_int_to = 0;
        } else {
            if words_int_to > word_buf_len() {
                to.digits_int = (DIGITS_PER_WORD * word_buf_len()) as i8;
                to.digits_frac = 0;
                return Some(DecimalError::Overflow);
            }
            to.digits_int = (words_int_to * DIGITS_PER_WORD).min(from2.digits_int.into()) as i8;
        }
        if words_int_to + words_frac_to > word_buf_len() {
            stop1 -= words_int_to + words_frac_to - word_buf_len();
            words_frac_to = word_buf_len() - words_int_to;
            to.digits_frac = (words_frac_to * DIGITS_PER_WORD) as i8;
            err = Some(DecimalError::Truncated);
        }
        while (start1 as i32) < stop1 {
            to.word_buf[idx_to] = tmp1[start1];
            idx_to += 1;
            start1 += 1;
        }
    }
    let (idx_to, digits_int_to) = to.remove_leading_zeros();
    to.digits_int = digits_int_to as i8;
    if idx_to != 0 {
        to.word_buf.copy_within(idx_to.., 0);
    }
    if to.is_zero() {
        to.negative = false;
    }
    err
}

#[cfg(test)]
mod tests {
    #[test]
    fn whole_number_offset_preserves_fraction_sign_and_carry() {
        use crate::Decimal;

        for text in [
            "0.0",
            "-0.125",
            "0.125000",
            "-6.5",
            "999999999.5",
            "1000000000.005",
            "500000000000000000000000000000000000000000.0001",
            "-500000000000000000000000000000000000000000.0001",
        ] {
            let (value, error) = super::MyDecimal::from_string(text.as_bytes());
            assert!(error.is_none());
            for offset in [-10, 0, 10] {
                let (expected, warning) = Decimal::from_my_decimal(&value)
                    .decimal_add(&Decimal::from_int(i64::from(offset)));
                assert!(warning.is_none());
                let actual = value.checked_add_integer(offset).expect("exact packed result");
                assert_eq!(Decimal::from_my_decimal(&actual), expected, "{text} + {offset}");
            }
        }
        let (full, error) = super::MyDecimal::from_string(&[b'9'; 81]);
        assert!(error.is_none());
        assert!(full.checked_add_integer(1).is_none());
    }

    #[test]
    fn from_scaled_i128_matches_from_string() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut cases: Vec<(i128, u32, u32)> = vec![
            (0, 0, 0),
            (0, 2, 2),
            (5, 2, 2),
            (-5, 2, 0),
            (123_456_789_012_345_678, 2, 2),
            (999_999_999_999_999_999, 4, 2),
            (-1_000_000_000, 0, 0),
            (1_000_000_000_000_000_000_000_000, 9, 9),
            (i128::MAX, 30, 4),
            (i128::MIN + 1, 0, 0),
            // The 64-bit boundary of the machine-word path, at its widest
            // scale and just past it.
            (u64::MAX as i128, 2, 2),
            (u64::MAX as i128, 18, 18),
            (u64::MAX as i128, 19, 19),
            (u64::MAX as i128 + 1, 2, 2),
            (-(u64::MAX as i128), 18, 0),
            (999_999_999_999_999_999, 18, 18),
            (1_000_000_000_000_000_000, 18, 18),
            (1_000_000_000_000_000_000, 0, 0),
            (999_999_999, 9, 9),
            (1_000_000_000, 9, 9),
            (-1, 18, 18),
        ];
        for _ in 0..2000 {
            let bits = next();
            let magnitude = i128::from_ne_bytes(
                [next().to_ne_bytes(), next().to_ne_bytes()]
                    .concat()
                    .try_into()
                    .unwrap(),
            )
            .unsigned_abs()
                >> (bits % 120);
            let value = if bits & 1 == 0 {
                magnitude as i128
            } else {
                -(magnitude as i128)
            };
            let storage_scale = (bits >> 8) as u32 % 31;
            let result_frac = ((bits >> 16) as u32 % 31).min(storage_scale);
            cases.push((value, storage_scale, result_frac));
        }
        for (value, storage_scale, result_frac) in cases {
            let coefficient = value.unsigned_abs().to_string();
            let coefficient = format!(
                "{:0>width$}",
                coefficient,
                width = storage_scale as usize + 1
            );
            let (integer, fraction) = coefficient.split_at(coefficient.len() - storage_scale as usize);
            let sign = if value < 0 { "-" } else { "" };
            let (expected, error) = super::MyDecimal::from_string(format!("{sign}{integer}.{fraction}").as_bytes());
            let expected = error.is_none().then(|| expected.with_result_frac(result_frac as i8));
            assert_eq!(
                super::MyDecimal::from_scaled_i128(value, storage_scale, result_frac),
                expected,
                "{value} / {storage_scale} / {result_frac}"
            );
        }
    }

    use super::*;

    /// `to_i128_scaled` agrees with the Decimal round-trip on common
    /// aggregate shapes, and refuses what i128 cannot hold.
    #[test]
    fn to_i128_scaled_matches_decimal_round_trip() {
        let cases = [
            "0",
            "1",
            "-1",
            "123.45",
            "-123.45",
            "37734107.00",
            "0.0000012345",
            "99999999999999999999999999999999999999", // 38 digits: fits
        ];
        for text in cases {
            let (parsed, error) = MyDecimal::from_string(text.as_bytes());
            assert!(error.is_none(), "{text}");
            let (coefficient, scale) = parsed
                .to_i128_scaled()
                .unwrap_or_else(|| panic!("{text} must fit"));
            let rebuilt = crate::decimal::Decimal::from_scaled_i128(coefficient, scale);
            assert_eq!(rebuilt.to_string(), text, "{text}");
        }
        // 39 digits cannot fit.
        let (huge, error) = MyDecimal::from_string(b"999999999999999999999999999999999999999");
        if error.is_none() {
            assert!(huge.to_i128_scaled().is_none());
        }
    }

    /// Differential fixture: every expectation is `types.MyDecimal.FromString`
    /// output captured from the Go implementation in this repository
    /// (input, `String()`, error, `digitsInt`, `digitsFrac`, `negative`).
    #[test]
    fn from_string_matches_go() {
        type Case = (
            &'static str,
            &'static str,
            Option<DecimalError>,
            i8,
            i8,
            bool,
        );
        let cases: &[Case] = &[
            ("0", "0", None, 1, 0, false),
            ("1", "1", None, 1, 0, false),
            ("-1", "-1", None, 1, 0, true),
            ("12345", "12345", None, 5, 0, false),
            ("1.5", "1.5", None, 1, 1, false),
            ("-1.50", "-1.50", None, 1, 2, true),
            ("0.000001", "0.000001", None, 1, 6, false),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
                None,
                30,
                0,
                false,
            ),
            ("  42  ", "42", None, 2, 0, false),
            ("+3.14", "3.14", None, 1, 2, false),
            (".5", "0.5", None, 0, 1, false),
            ("5.", "5", None, 1, 0, false),
            ("1e3", "1000", None, 4, 0, false),
            ("1E-3", "0.001", None, 0, 3, false),
            ("1.5e10", "15000000000", None, 11, 0, false),
            ("-1.5e-10", "-0.00000000015", None, 0, 11, true),
            (
                "1e100",
                "999999999999999999999999999999999999999999999999999999999999999999999999999999999",
                Some(DecimalError::Overflow),
                81,
                0,
                false,
            ),
            ("1e-100", "0", Some(DecimalError::Truncated), 0, 0, false),
            (
                "1e1000000000000",
                "999999999999999999999999999999999999999999999999999999999999999999999999999999999",
                Some(DecimalError::Overflow),
                81,
                0,
                false,
            ),
            (
                "1e-1000000000000",
                "0",
                Some(DecimalError::Truncated),
                0,
                0,
                false,
            ),
            ("1.23e5", "123000", None, 6, 0, false),
            (
                "999999999999999999999999999999.9999999999999999999999999999999999",
                "999999999999999999999999999999.9999999999999999999999999999999999",
                None,
                30,
                34,
                false,
            ),
            (
                "abc",
                "0",
                Some(DecimalError::TruncatedWrongValue),
                0,
                0,
                false,
            ),
            (
                "",
                "0",
                Some(DecimalError::TruncatedWrongValue),
                0,
                0,
                false,
            ),
            (
                "   ",
                "0",
                Some(DecimalError::TruncatedWrongValue),
                0,
                0,
                false,
            ),
            ("1x", "1", Some(DecimalError::Truncated), 1, 0, false),
            ("1.2.3", "1.2", Some(DecimalError::Truncated), 1, 1, false),
            ("1e", "1", Some(DecimalError::Truncated), 1, 0, false),
            ("1e+", "1", Some(DecimalError::Truncated), 1, 0, false),
            ("0.0", "0.0", None, 1, 1, false),
            ("-0.0", "0.0", None, 1, 1, false),
            ("-0", "0", None, 1, 0, false),
            (
                "12345678901234567890.12345678901234567890",
                "12345678901234567890.12345678901234567890",
                None,
                20,
                20,
                false,
            ),
            ("1e9", "1000000000", None, 10, 0, false),
            ("1e-9", "0.000000001", None, 0, 9, false),
            ("123.456e-2", "1.23456", None, 1, 5, false),
            (
                "0.1e-80",
                "0.000000000000000000000000000000000000000000000000000000000000000000000000000000001",
                None,
                0,
                81,
                false,
            ),
            (
                "9e81",
                "999999999999999999999999999999999999999999999999999999999999999999999999999999999",
                Some(DecimalError::Overflow),
                81,
                0,
                false,
            ),
        ];
        for (input, text, want_err, digits_int, digits_frac, negative) in cases {
            let (d, err) = MyDecimal::from_string(input.as_bytes());
            assert_eq!(err, *want_err, "error for {input:?}");
            assert_eq!(
                String::from_utf8(d.to_string_bytes()).unwrap(),
                *text,
                "text for {input:?}"
            );
            assert_eq!(d.digits_int, *digits_int, "digits_int for {input:?}");
            assert_eq!(d.digits_frac, *digits_frac, "digits_frac for {input:?}");
            assert_eq!(d.negative, *negative, "negative for {input:?}");
            assert_eq!(d.result_frac, d.digits_frac, "result_frac for {input:?}");
        }
    }

    /// Go distinguishes a no-digit `ErrTruncatedWrongVal("DECIMAL", ...)`
    /// from the `ErrBadNumber` returned by an exponent that cannot be parsed.
    #[test]
    fn from_string_preserves_no_digit_error_identity() {
        for input in [
            b"abc".as_slice(),
            b"".as_slice(),
            b"-".as_slice(),
            b".".as_slice(),
        ] {
            let (value, error) = MyDecimal::from_string(input);
            assert_eq!(value.to_string_bytes(), b"0");
            assert_eq!(error, Some(DecimalError::TruncatedWrongValue));
        }

        let (_, error) = MyDecimal::from_string(b"1e18446744073709551620");
        assert_eq!(error, Some(DecimalError::BadNumber));
    }

    /// Go's `strings.TrimSpace` removes Unicode whitespace around the
    /// exponent and trailing suffix, while the input remains a byte string.
    #[test]
    fn from_string_trims_unicode_whitespace_like_go() {
        let (trailing, trailing_error) = MyDecimal::from_string("1\u{00a0}".as_bytes());
        assert_eq!(trailing.to_string_bytes(), b"1");
        assert_eq!(trailing_error, None);

        let (exponent, exponent_error) = MyDecimal::from_string("1e\u{00a0}5".as_bytes());
        assert_eq!(exponent.to_string_bytes(), b"100000");
        assert_eq!(exponent_error, None);
    }

    /// Equal values with different written scales share a hash key, different
    /// values never do.
    #[test]
    fn to_hash_key_is_one_per_value() {
        let inputs = [
            "0",
            "-0",
            "0.000",
            "-0.0",
            "1",
            "1.0",
            "1.00",
            "0001.000",
            "-1",
            "-1.0",
            "0.1",
            "0.10",
            ".1",
            "-0.1",
            "0.000000001",
            "0.0000000010",
            "0.00000000012345",
            "123456789",
            "123456789.000000000",
            "1234567890",
            "1234567890.123456789",
            "1234567890.1234567890",
            "-1234567890.1234567890",
            "999999999.999999999",
            "1000000000.000000001",
            "1000000000.0000000010",
            "123987654321.123456789000",
            "-213123.000123000",
            "0.001230E-3",
            "12300E-5",
            "99999999999999999999999999999999999999999999999999999999999999999",
            "12345678901234567890123456789012345678901234567890.123456789012345678901234567890",
            "0.123456789012345678901234567890",
            "-0.123456789012345678901234567890",
            "1000.5",
            "1000.50",
            "1000.500000000000",
            "2500.25",
            "2500.250",
        ];
        let mut keys = Vec::new();
        for input in inputs {
            let (value, error) = MyDecimal::from_string(input.as_bytes());
            // The 80-digit input fills all nine words and truncates.
            assert!(
                matches!(error, None | Some(DecimalError::Truncated)),
                "FromString({input}): {error:?}"
            );
            let key = value.to_hash_key().expect("legal shape");
            keys.push((value, key));
        }
        for (left, left_key) in &keys {
            for (right, right_key) in &keys {
                let is_zero = |value: &MyDecimal| value.word_buf.iter().all(|word| *word == 0);
                let equal = left.compare(right) == std::cmp::Ordering::Equal
                    || (is_zero(left) && is_zero(right));
                assert_eq!(
                    left_key == right_key,
                    equal,
                    "{} vs {}",
                    String::from_utf8_lossy(&left.to_string_bytes()),
                    String::from_utf8_lossy(&right.to_string_bytes())
                );
            }
        }
    }

    /// Exact source rows from `pkg/types/mydecimal_test.go::TestRemoveTrailingZeros`.
    #[test]
    fn test_remove_trailing_zeros() {
        for (input, expected_fraction_digits) in [
            ("0", 0),
            ("0.0", 0),
            (".0", 0),
            (".00000000", 0),
            ("0.0000", 0),
            ("0000", 0),
            ("0000.0", 0),
            ("0000.000", 0),
            ("-0", 0),
            ("-0.0", 0),
            ("-.0", 0),
            ("-.00000000", 0),
            ("-0.0000", 0),
            ("-0000", 0),
            ("-0000.0", 0),
            ("-0000.000", 0),
            ("123123123", 0),
            ("213123.", 0),
            ("21312.000", 0),
            ("21321.123", 3),
            ("213.1230000", 3),
            ("213123.000123000", 6),
            ("-123123123", 0),
            ("-213123.", 0),
            ("-21312.000", 0),
            ("-21321.123", 3),
            ("-213.1230000", 3),
            ("-213123.000123000", 6),
            ("123E5", 0),
            ("12300E-5", 3),
            ("0.00100E1", 2),
            ("0.001230E-3", 8),
            ("123987654321.123456789000", 9),
            ("000000000123", 0),
            ("123456789.987654321", 9),
            ("999.999000", 3),
        ] {
            let (decimal, error) = MyDecimal::from_string(input.as_bytes());
            assert_eq!(error, None, "FromString({input})");

            let (_, end) = decimal.digit_bounds();
            let fraction_start = digits_to_words(i32::from(decimal.digits_int)) * DIGITS_PER_WORD;
            let fraction_digits = (end - fraction_start).max(0);
            assert_eq!(fraction_digits, expected_fraction_digits, "{input}");
        }
    }

    /// `from_string` and `from_int` must agree on integral text, and the
    /// parsed value must survive the raw 40-byte chunk round-trip.
    #[test]
    fn from_string_agrees_with_from_int_and_round_trips() {
        for value in [0i64, 1, -1, 12345, -987654321, i64::MAX, i64::MIN] {
            let text = value.to_string();
            let (parsed, err) = MyDecimal::from_string(text.as_bytes());
            assert_eq!(err, None, "{value} parses cleanly");
            assert_eq!(
                parsed.to_string_bytes(),
                MyDecimal::from_int(value).to_string_bytes(),
                "{value} matches from_int"
            );
            let restored = MyDecimal::from_raw_bytes(parsed.to_raw_bytes()).expect("valid bytes");
            assert_eq!(restored, parsed, "{value} survives the raw round-trip");
        }
    }

    #[test]
    fn scaled_i128_reads_packed_words_without_decimal_text() {
        for (input, coefficient, scale) in [
            ("0", 0_i128, 0_u32),
            ("0.01", 1, 2),
            ("-12.3400", -123_400, 4),
            ("1.5", 15, 1),
            ("0.123456", 123_456, 6),
            ("-7.12345678", -712_345_678, 8),
            ("123456789.987654321", 123_456_789_987_654_321, 9),
            ("42.1234567891", 421_234_567_891, 10),
            (
                "12345678901234567890.123456789012345678",
                12_345_678_901_234_567_890_123_456_789_012_345_678,
                18,
            ),
        ] {
            let (value, error) = MyDecimal::from_string(input.as_bytes());
            assert_eq!(error, None, "{input}");
            assert_eq!(
                value.to_i128_scaled(),
                Some((coefficient, scale)),
                "{input}"
            );
            assert_eq!(
                MyDecimal::i128_scaled_from_raw_bytes(&value.to_raw_bytes()),
                Some((coefficient, scale)),
                "raw chunk cell: {input}"
            );
        }

        let (too_wide, error) = MyDecimal::from_string(
            b"999999999999999999999999999999999999999999999999999999999999999999999999999999999",
        );
        assert_eq!(error, None);
        assert_eq!(too_wide.to_i128_scaled(), None);
        assert_eq!(
            MyDecimal::i128_scaled_from_raw_bytes(&too_wide.to_raw_bytes()),
            None
        );
    }

    #[test]
    fn layout_is_40_bytes() {
        assert_eq!(std::mem::size_of::<MyDecimal>(), 40);
    }

    #[test]
    fn from_int_to_string() {
        for (v, expect) in [
            (0i64, "0"),
            (1, "1"),
            (-1, "-1"),
            (42, "42"),
            (-12345, "-12345"),
            (1_000_000_000, "1000000000"),
            (i64::MAX, "9223372036854775807"),
            (i64::MIN, "-9223372036854775808"),
        ] {
            let d = MyDecimal::from_int(v);
            assert_eq!(
                String::from_utf8(d.to_string_bytes()).unwrap(),
                expect,
                "value {v}"
            );
        }
    }

    /// Source: `pkg/types/mydecimal_test.go::TestToString`.
    #[test]
    fn test_to_string() {
        for (input, expected) in [
            ("123.123", "123.123"),
            ("123.1230", "123.1230"),
            ("00123.123", "123.123"),
        ] {
            let (decimal, error) = MyDecimal::from_string(input.as_bytes());
            assert_eq!(error, None, "FromString({input})");
            assert_eq!(decimal.to_string_bytes(), expected.as_bytes(), "{input}");
        }
    }

    #[test]
    fn result_string_rounds_to_go_result_fraction() {
        let (decimal, error) = MyDecimal::from_string(b"1.235");
        assert_eq!(error, None);
        let decimal = decimal.with_result_frac(2);
        assert_eq!(decimal.to_result_string_bytes(), b"1.24");
    }

    #[test]
    fn to_float64_uses_go_result_fraction_for_long_decimals() {
        for (text, bits) in [
            (b"123456789.1235".as_slice(), 0x419d_6f34_547a_e148),
            (b"-123456789.1250".as_slice(), 0xc19d_6f34_5485_1eb8),
        ] {
            let (decimal, error) = MyDecimal::from_string(text);
            assert_eq!(error, None);
            let decimal = decimal.with_result_frac(2);
            let (float, error) = decimal.to_float64();
            assert_eq!(error, None);
            assert_eq!(float.to_bits(), bits);
        }
    }

    #[test]
    fn from_uint_to_string() {
        let d = MyDecimal::from_uint(u64::MAX);
        assert_eq!(
            String::from_utf8(d.to_string_bytes()).unwrap(),
            "18446744073709551615"
        );
    }

    #[test]
    fn raw_bytes_round_trip() {
        for v in [0i64, 7, -7, 123_456_789_012_345, i64::MIN] {
            let d = MyDecimal::from_int(v);
            let bytes = d.to_raw_bytes();
            let back = MyDecimal::from_raw_bytes(bytes).unwrap();
            assert_eq!(back, d, "value {v}");
            assert_eq!(back.to_string_bytes(), d.to_string_bytes());
        }
        // The negative flag byte is validated.
        let mut bytes = MyDecimal::from_int(1).to_raw_bytes();
        bytes[3] = 2;
        assert!(MyDecimal::from_raw_bytes(bytes).is_err());

        // Malformed wire cells cannot publish counts outside the fixed word
        // buffer or base-1e9 words that would panic later formatting.
        let mut bytes = MyDecimal::from_int(1).to_raw_bytes();
        bytes[0] = u8::MAX;
        assert!(MyDecimal::from_raw_bytes(bytes).is_err());
        let mut bytes = MyDecimal::from_int(1).to_raw_bytes();
        bytes[0] = 82;
        assert!(MyDecimal::from_raw_bytes(bytes).is_err());
        let mut bytes = MyDecimal::from_int(1).to_raw_bytes();
        bytes[4..8].copy_from_slice(&1_000_000_000_i32.to_ne_bytes());
        assert!(MyDecimal::from_raw_bytes(bytes).is_err());
    }

    #[test]
    fn packed_comparison_checks_all_used_words_before_returning() {
        let left = MyDecimal::from_string(b"-2.25").0;
        let right = MyDecimal::from_string(b"-1.125").0;
        let mut cell = right.to_raw_bytes();
        assert_eq!(
            MyDecimal::compare_packed(&left.to_raw_bytes(), &cell),
            Ok(std::cmp::Ordering::Less),
        );
        assert_eq!(left.compare_with_packed(&cell), Ok(std::cmp::Ordering::Less));

        cell[8..12].copy_from_slice(&1_000_000_000_u32.to_ne_bytes());
        let error = MyDecimal::from_raw_bytes(cell).unwrap_err();
        assert_eq!(MyDecimal::compare_packed(&left.to_raw_bytes(), &cell), Err(error));
        assert_eq!(left.compare_with_packed(&cell), Err(error));
    }

    #[test]
    fn negative_flag_sits_at_byte_3() {
        // Field order (and thus the chunk byte layout) matches Go.
        let bytes = MyDecimal::from_int(-5).to_raw_bytes();
        assert_eq!(bytes[3], 1);
        let bytes = MyDecimal::from_int(5).to_raw_bytes();
        assert_eq!(bytes[3], 0);
    }

    fn decimal(text: &str) -> MyDecimal {
        MyDecimal::from_string(text.as_bytes()).0
    }

    /// Differential fixture: `(*MyDecimal).ToInt/ToUint/ToFloat64` output
    /// captured from the Go implementation in this repository.
    #[test]
    fn to_int_uint_float_match_go() {
        type Case = (
            &'static str,
            i64,
            Option<DecimalError>,
            u64,
            Option<DecimalError>,
            f64,
        );
        let cases: &[Case] = &[
            ("0", 0, None, 0, None, 0.0),
            ("1", 1, None, 1, None, 1.0),
            ("-1", -1, None, 0, Some(DecimalError::Overflow), -1.0),
            (
                "1.1",
                1,
                Some(DecimalError::Truncated),
                1,
                Some(DecimalError::Truncated),
                1.1,
            ),
            (
                "-1.1",
                -1,
                Some(DecimalError::Truncated),
                0,
                Some(DecimalError::Overflow),
                -1.1,
            ),
            (
                "9223372036854775807",
                9_223_372_036_854_775_807,
                None,
                9_223_372_036_854_775_807,
                None,
                9.223_372_036_854_776e18,
            ),
            (
                "9223372036854775808",
                i64::MAX,
                Some(DecimalError::Overflow),
                9_223_372_036_854_775_808,
                None,
                9.223_372_036_854_776e18,
            ),
            (
                "-9223372036854775808",
                i64::MIN,
                None,
                0,
                Some(DecimalError::Overflow),
                -9.223_372_036_854_776e18,
            ),
            (
                "-9223372036854775809",
                i64::MIN,
                Some(DecimalError::Overflow),
                0,
                Some(DecimalError::Overflow),
                -9.223_372_036_854_776e18,
            ),
            (
                "18446744073709551615",
                i64::MAX,
                Some(DecimalError::Overflow),
                u64::MAX,
                None,
                1.844_674_407_370_955_2e19,
            ),
            (
                "18446744073709551616",
                i64::MAX,
                Some(DecimalError::Overflow),
                u64::MAX,
                Some(DecimalError::Overflow),
                1.844_674_407_370_955_2e19,
            ),
            (
                "123.456",
                123,
                Some(DecimalError::Truncated),
                123,
                Some(DecimalError::Truncated),
                123.456,
            ),
            (
                "-123.456",
                -123,
                Some(DecimalError::Truncated),
                0,
                Some(DecimalError::Overflow),
                -123.456,
            ),
            (
                "0.5",
                0,
                Some(DecimalError::Truncated),
                0,
                Some(DecimalError::Truncated),
                0.5,
            ),
            (
                "99999999999999999999999999999999",
                i64::MAX,
                Some(DecimalError::Overflow),
                u64::MAX,
                Some(DecimalError::Overflow),
                1e32,
            ),
            (
                "-99999999999999999999999999999999",
                i64::MIN,
                Some(DecimalError::Overflow),
                0,
                Some(DecimalError::Overflow),
                -1e32,
            ),
        ];
        for (input, int, int_err, uint, uint_err, float) in cases {
            let value = decimal(input);
            assert_eq!(value.to_int(), (*int, *int_err), "ToInt {input}");
            assert_eq!(value.to_uint(), (*uint, *uint_err), "ToUint {input}");
            assert_eq!(value.to_float64(), (*float, None), "ToFloat64 {input}");
        }
    }

    /// Differential fixture: `(*MyDecimal).Compare` output captured from the
    /// Go implementation in this repository.
    #[test]
    fn compare_matches_go() {
        use std::cmp::Ordering;
        for (left, right, expected) in [
            ("1", "1", Ordering::Equal),
            ("1", "2", Ordering::Less),
            ("2", "1", Ordering::Greater),
            ("-1", "-2", Ordering::Greater),
            ("-2", "-1", Ordering::Less),
            ("-1", "1", Ordering::Less),
            ("1", "-1", Ordering::Greater),
            ("0", "-0", Ordering::Equal),
            ("1.001", "1.0010", Ordering::Equal),
            ("1.001", "1.002", Ordering::Less),
            ("0.0000001", "0.00000011", Ordering::Less),
            ("123456789012345678", "123456789012345679", Ordering::Less),
            ("-123.456", "-123.4560", Ordering::Equal),
            ("0", "0.0", Ordering::Equal),
        ] {
            assert_eq!(
                decimal(left).compare(&decimal(right)),
                expected,
                "{left} vs {right}"
            );
        }
    }

    /// Exact source rows from `pkg/types/mydecimal_test.go::TestCompareMyDecimal`.
    #[test]
    fn test_compare_my_decimal() {
        use std::cmp::Ordering;

        for (left, right, expected) in [
            ("12", "13", Ordering::Less),
            ("13", "12", Ordering::Greater),
            ("-10", "10", Ordering::Less),
            ("10", "-10", Ordering::Greater),
            ("-12", "-13", Ordering::Greater),
            ("0", "12", Ordering::Less),
            ("-10", "0", Ordering::Less),
            ("4", "4", Ordering::Equal),
            ("-1.1", "-1.2", Ordering::Greater),
            ("1.2", "1.1", Ordering::Greater),
            ("1.1", "1.2", Ordering::Less),
        ] {
            let (left_decimal, left_error) = MyDecimal::from_string(left.as_bytes());
            let (right_decimal, right_error) = MyDecimal::from_string(right.as_bytes());
            assert_eq!(left_error, None, "FromString({left})");
            assert_eq!(right_error, None, "FromString({right})");
            assert_eq!(
                left_decimal.compare(&right_decimal),
                expected,
                "{left} vs {right}"
            );
        }
    }

    /// Differential fixture: `strconv.FormatFloat(f, 'g', -1, 64)` and the
    /// resulting `(*MyDecimal).FromFloat64(f).String()`, both captured from
    /// the Go implementation in this repository.
    #[test]
    #[allow(clippy::approx_constant, reason = "a Go fixture input, not pi")]
    fn from_float64_matches_go() {
        for (input, formatted, expected) in [
            (0.0, "0", "0"),
            (1.0, "1", "1"),
            (-1.0, "-1", "-1"),
            (0.1, "0.1", "0.1"),
            (1e-5, "1e-05", "0.00001"),
            (1e-4, "0.0001", "0.0001"),
            (123_456.0, "123456", "123456"),
            (1e6, "1e+06", "1000000"),
            (1.5e21, "1.5e+21", "1500000000000000000000"),
            (
                -3.141_592_653_589_79,
                "-3.14159265358979",
                "-3.14159265358979",
            ),
            (1e-20, "1e-20", "0.00000000000000000001"),
            (
                12_345_678_901_234_567_890.0,
                "1.2345678901234567e+19",
                "12345678901234567000",
            ),
        ] {
            assert_eq!(format_float_g_shortest(input), formatted, "{input}");
            let (value, err) = MyDecimal::from_float64(input);
            assert_eq!(err, None, "{input}");
            assert_eq!(
                String::from_utf8(value.to_string_bytes()).unwrap(),
                expected,
                "{input}"
            );
        }
    }
}
