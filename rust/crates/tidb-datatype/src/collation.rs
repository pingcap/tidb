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

//! Compare and key authority for the collations needed by the scalar domain.
//!
//! The generated images are exact little-endian conversions of TiDB's Go
//! tables. Runtime keys remain the source-defined big-endian weight stream.

use std::borrow::Cow;
use std::cmp::Ordering;

use tidb_goruntime::go_chars;
use tidb_stringutil::{
    compile_pattern, compile_pattern_binary, compile_pattern_binary_into, compile_pattern_into,
    do_match_binary, do_match_customized, PatternType,
};

use crate::charset::{
    get_collation_by_id as charset_collation_by_id,
    get_collation_by_name as charset_collation_by_name,
    get_supported_collations as charset_supported_collations,
};
pub use tidb_charset::charset::{
    exact_new_collation, is_bin_collation, new_collation_enabled, set_new_collation_enabled_for_test,
};
use tidb_terror::TerrorError;

use crate::{Collation, CollationInfo, Encoding};

/// Source `DefaultLen`, used when a string datum has no known length.
pub const DEFAULT_LEN: usize = 0;

/// Runtime collator resolution. `DerivedBinary` is the legacy mode authority
/// used for every collation name when new collations are disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Collator {
    /// A concrete new-collation implementation.
    New(Collation),
    /// Legacy byte comparison with rune-oriented wildcard matching.
    DerivedBinary,
}

fn compare_binary_strings(left: &[u8], right: &[u8]) -> Ordering {
    if let (Some((left, left_tail)), Some((right, right_tail))) =
        (left.split_first_chunk::<8>(), right.split_first_chunk::<8>())
    {
        // Big-endian words have the same order as their bytes.
        let prefix_order = u64::from_be_bytes(*left).cmp(&u64::from_be_bytes(*right));
        if prefix_order == Ordering::Equal && !(left_tail.is_empty() && right_tail.is_empty()) {
            left_tail.cmp(right_tail)
        } else {
            prefix_order
        }
    } else {
        left.cmp(right)
    }
}

impl Collator {
    /// Returns the concrete new-collation implementation, if enabled.
    pub const fn new_collation(self) -> Option<Collation> {
        match self {
            Self::New(collation) => Some(collation),
            Self::DerivedBinary => None,
        }
    }

    /// Compares source Go-string bytes.
    #[inline]
    pub fn compare(self, left: &[u8], right: &[u8]) -> Ordering {
        match self {
            Self::DerivedBinary | Self::New(Collation::Binary | Collation::Utf8Mb40900Bin) => {
                compare_binary_strings(left, right)
            }
            Self::New(
                Collation::AsciiBin | Collation::Latin1Bin | Collation::Utf8Bin | Collation::Utf8Mb4Bin,
            ) => compare_binary_strings(trim_trailing_spaces(left), trim_trailing_spaces(right)),
            Self::New(collation) => collation.new_compare(left, right),
        }
    }

    /// The first eight bytes of `value`'s place in [`Self::compare`]'s order,
    /// as a number: of two values with different prefixes, the one with the
    /// smaller prefix is the smaller; equal prefixes decide nothing. Zero for
    /// every value of a collation that does not order by the bytes.
    #[must_use]
    pub fn key_prefix(self, value: &[u8]) -> u64 {
        let ordered = match self {
            Self::DerivedBinary | Self::New(Collation::Binary | Collation::Utf8Mb40900Bin) => value,
            Self::New(
                Collation::AsciiBin | Collation::Latin1Bin | Collation::Utf8Bin | Collation::Utf8Mb4Bin,
            ) => trim_trailing_spaces(value),
            Self::New(_) => return 0,
        };
        match ordered.first_chunk::<8>() {
            Some(head) => u64::from_be_bytes(*head),
            None => {
                let mut head = [0u8; 8];
                head[..ordered.len()].copy_from_slice(ordered);
                u64::from_be_bytes(head)
            }
        }
    }

    /// Returns the source sort key.
    pub fn key(self, value: &[u8]) -> Vec<u8> {
        match self {
            Self::New(collation) => collation.new_key(value),
            Self::DerivedBinary => value.to_vec(),
        }
    }

    /// Go's allocation-aware `ImmutableKey`; binary collators borrow input.
    pub fn immutable_key<'a>(self, value: &'a [u8]) -> Cow<'a, [u8]> {
        match self {
            Self::New(collation) => collation.new_immutable_key(value),
            Self::DerivedBinary => Cow::Borrowed(value),
        }
    }

    /// Returns the key without PAD SPACE preprocessing.
    pub fn key_without_trim_right_space(self, value: &[u8]) -> Vec<u8> {
        match self {
            Self::New(collation) => collation.new_key_without_trim_right_space(value),
            Self::DerivedBinary => value.to_vec(),
        }
    }

    /// Returns the source upper bound for a key.
    pub fn max_key_len(self, value: &[u8]) -> usize {
        match self {
            Self::New(collation) => collation.new_max_key_len(value),
            Self::DerivedBinary => value.len(),
        }
    }

    /// Compiles a wildcard pattern with this collator's equality semantics.
    pub fn pattern(self, pattern: impl AsRef<[u8]>, escape: u8) -> WildcardPattern {
        let pattern = pattern.as_ref();
        match self {
            Self::DerivedBinary => WildcardPattern::unicode(pattern, escape, PatternMatcher::Exact),
            Self::New(collation) => collation.new_pattern(pattern, escape),
        }
    }

    /// Whether the source implementation can use the raw input as its key.
    pub const fn can_use_raw_mem_as_key(self) -> bool {
        // Go asks `*binCollator` (binary) or `*derivedBinCollator`, and
        // utf8mb4_0900_bin is registered as a `derivedBinCollator`.
        matches!(
            self,
            Self::DerivedBinary
                | Self::New(Collation::Binary)
                | Self::New(Collation::Utf8Mb40900Bin)
        )
    }
}

/// Checks source-compatible collation-name equivalence.
pub fn compatible_collate(left: &str, right: &str) -> bool {
    const GENERAL: [&str; 2] = ["utf8mb4_general_ci", "utf8_general_ci"];
    const BINARY: [&str; 3] = ["utf8mb4_bin", "utf8_bin", "latin1_bin"];
    const UNICODE: [&str; 2] = ["utf8mb4_unicode_ci", "utf8_unicode_ci"];
    left == right
        || [GENERAL.as_slice(), BINARY.as_slice(), UNICODE.as_slice()]
            .into_iter()
            .any(|class| class.contains(&left) && class.contains(&right))
}

/// Rewrites a protocol collation ID when new collations are enabled.
pub fn rewrite_new_collation_id_if_needed(id: i32) -> i32 {
    if new_collation_enabled() && id >= 0 {
        id.wrapping_neg()
    } else {
        id
    }
}

/// Restores a protocol collation ID when new collations are enabled.
pub fn restore_collation_id_if_needed(id: i32) -> i32 {
    if new_collation_enabled() && id <= 0 {
        id.wrapping_neg()
    } else {
        id
    }
}

/// Resolves a name, falling back exactly as the Go package does.
pub fn get_collator(name: &str) -> Collator {
    get_collator_with_mode(new_collation_enabled(), name)
}

/// Resolves a name using an explicit collation mode.
pub fn get_collator_with_mode(use_new_collation: bool, name: &str) -> Collator {
    if !use_new_collation {
        return Collator::DerivedBinary;
    }
    Collator::New(exact_new_collation(name).unwrap_or(Collation::Utf8Mb4Bin))
}

/// Returns the legacy binary collator.
pub const fn get_binary_collator() -> Collator {
    Collator::DerivedBinary
}

/// Returns `n` copies of the singleton-compatible legacy binary collator.
pub fn get_binary_collator_slice(length: usize) -> Vec<Collator> {
    vec![Collator::DerivedBinary; length]
}

/// Resolves a numeric ID, falling back exactly as the Go package does.
pub fn get_collator_by_id(id: i32) -> Collator {
    if !new_collation_enabled() {
        return Collator::DerivedBinary;
    }
    let collation = implemented_collation(id).unwrap_or(Collation::DEFAULT);
    Collator::New(collation)
}

/// Resolves an ID to its name, with TiDB's default fallback.
pub fn collation_id_to_name(id: i32) -> String {
    charset_collation_by_id(id)
        .map(|row| row.name)
        .unwrap_or_else(|_| Collation::DEFAULT.name().to_owned())
}

/// Resolves a name to its ID, with TiDB's default fallback.
pub fn collation_name_to_id(name: &str) -> i32 {
    tidb_charset::charset::get_collation_id_by_name(name).unwrap_or(46)
}

/// Go `collate.GetCollationByName`: a name outside the parser registry is
/// `ErrUnknownCollation`, and with the new collation framework enabled one
/// without its own implementation is `ErrUnsupportedCollation`; both are 1273.
pub fn get_collation_by_name(name: &str) -> Result<CollationInfo, TerrorError> {
    let Ok(row) = charset_collation_by_name(name) else {
        return Err(tidb_charset::charset_errors::ERR_UNKNOWN_COLLATION
            .gen_with_stack_by_args(&[name.into()]));
    };
    if new_collation_enabled() && implemented_collation(row.id).is_none() {
        return Err(crate::collate_errors::ERR_UNSUPPORTED_COLLATION
            .gen_with_stack_by_args(&[name.into()]));
    }
    Ok(row)
}

/// Substitutes the default for a missing or currently unsupported collation.
pub fn substitute_missing_collation_to_default(name: &str) -> String {
    get_collation_by_name(name)
        .map(|_| name.to_owned())
        .unwrap_or_else(|_| Collation::DEFAULT.name().to_owned())
}

// Go's newCollatorIDMap is built from the implementation IDs at startup.
// Mutating the parser's name registry does not change those implementations.
const IMPLEMENTED_COLLATIONS: [Collation; 16] = [
    Collation::Binary,
    Collation::AsciiBin,
    Collation::Latin1Bin,
    Collation::Utf8Bin,
    Collation::Utf8GeneralCi,
    Collation::Utf8UnicodeCi,
    Collation::Utf8Mb4Bin,
    Collation::Utf8Mb4GeneralCi,
    Collation::Utf8Mb4UnicodeCi,
    Collation::Utf8Mb40900AiCi,
    Collation::Utf8Mb40900Bin,
    Collation::Utf8Mb4ZhPinyinTiDbAsCs,
    Collation::GbkBin,
    Collation::GbkChineseCi,
    Collation::Gb18030Bin,
    Collation::Gb18030ChineseCi,
];

fn implemented_collation(id: i32) -> Option<Collation> {
    IMPLEMENTED_COLLATIONS.into_iter().find(|c| c.id() == id)
}

/// Returns the collations exposed by the active mode.
pub fn supported_collations() -> Vec<CollationInfo> {
    if !new_collation_enabled() {
        return charset_supported_collations();
    }
    let mut rows: Vec<_> = IMPLEMENTED_COLLATIONS
        .into_iter()
        .filter(|&c| c != Collation::Utf8Mb4ZhPinyinTiDbAsCs)
        .map(|collation| {
            charset_collation_by_name(collation.name())
                .expect("implemented collation must exist in parser registry")
        })
        .collect();
    rows.sort_by(|left, right| left.name.cmp(&right.name));
    rows
}

/// Whether this is a default UTF8MB4 collation accepted by TiDB migration.
pub fn is_default_collation_for_utf8mb4(name: &str) -> bool {
    matches!(
        name,
        "utf8mb4_bin" | "utf8mb4_general_ci" | "utf8mb4_0900_ai_ci"
    )
}

/// Whether this collation is case-insensitive.
pub fn is_ci_collation(name: &str) -> bool {
    matches!(
        name,
        "utf8_general_ci"
            | "utf8mb4_general_ci"
            | "utf8_unicode_ci"
            | "utf8mb4_unicode_ci"
            | "gbk_chinese_ci"
            | "utf8mb4_0900_ai_ci"
            | "gb18030_chinese_ci"
    )
}

/// Converts a CI collation to the corresponding binary collation.
pub fn binary_collation_name(name: &str) -> &str {
    match name {
        "utf8_general_ci" | "utf8_unicode_ci" => "utf8_bin",
        "utf8mb4_general_ci" | "utf8mb4_unicode_ci" | "utf8mb4_0900_ai_ci" => "utf8mb4_bin",
        "gbk_chinese_ci" => "gbk_bin",
        "gb18030_chinese_ci" => "gb18030_bin",
        _ => name,
    }
}

/// Converts a name to its binary counterpart and resolves that collator.
pub fn binary_collator(name: &str) -> Collator {
    get_collator(binary_collation_name(name))
}


/// Whether the collation uses PAD SPACE semantics.
pub fn is_pad_space_collation(name: &str) -> bool {
    !matches!(name, "binary" | "utf8mb4_0900_ai_ci" | "utf8mb4_0900_bin")
}

/// Converts a name to its protocol ID.
pub fn collation_to_proto(name: &str) -> i32 {
    rewrite_new_collation_id_if_needed(collation_name_to_id(name))
}

/// Converts a protocol ID to its collation name.
pub fn proto_to_collation(id: i32) -> String {
    collation_id_to_name(restore_collation_id_if_needed(id))
}

#[derive(Debug, Clone, Copy)]
enum PatternMatcher {
    Exact,
    GeneralCi,
    Unicode0400,
    Unicode0900,
    GbkChineseCi,
    Gb18030ChineseCi,
}

#[derive(Debug, Clone)]
enum PatternWeights {
    Binary(Vec<u8>),
    Unicode(Vec<char>, PatternMatcher),
}

/// A compiled collation-aware SQL LIKE wildcard pattern.
#[derive(Debug, Clone)]
pub struct WildcardPattern {
    weights: PatternWeights,
    types: Vec<PatternType>,
}

impl WildcardPattern {
    fn binary(pattern: &[u8], escape: u8) -> Self {
        let (weights, types) = compile_pattern_binary(pattern, escape);
        Self {
            weights: PatternWeights::Binary(weights),
            types,
        }
    }

    fn unicode(pattern: &[u8], escape: u8, matcher: PatternMatcher) -> Self {
        let (weights, types) = compile_pattern(pattern, escape);
        Self {
            weights: PatternWeights::Unicode(weights, matcher),
            types,
        }
    }

    /// Recompiles for the same collator, reusing the existing token buffers.
    pub fn recompile(&mut self, pattern: &[u8], escape: u8) {
        match &mut self.weights {
            PatternWeights::Binary(weights) => {
                compile_pattern_binary_into(pattern, escape, weights, &mut self.types);
            }
            PatternWeights::Unicode(weights, _) => {
                compile_pattern_into(pattern, escape, weights, &mut self.types);
            }
        }
    }

    /// Matches arbitrary Go-string bytes against the compiled pattern.
    pub fn is_match(&self, value: &[u8]) -> bool {
        match &self.weights {
            PatternWeights::Binary(weights) => do_match_binary(value, weights, &self.types),
            PatternWeights::Unicode(weights, matcher) => {
                do_match_customized(value, weights, &self.types, |left, right| {
                    matcher.matches(left as u32, right as u32)
                })
            }
        }
    }
}

impl PatternMatcher {
    fn matches(self, left: u32, right: u32) -> bool {
        match self {
            Self::Exact => left == right,
            Self::GeneralCi => general_weight(left) == general_weight(right),
            Self::Unicode0400 => {
                if left > 0xFFFF || right > 0xFFFF {
                    return left == right;
                }
                let left_weight = uca_weight(left);
                let right_weight = uca_weight(right);
                left_weight == right_weight && (left_weight.0 != 0xFFFD || left == right)
            }
            Self::Unicode0900 => uca_0900_weight(left) == uca_0900_weight(right),
            Self::GbkChineseCi => gbk_chinese_ci_weight(left) == gbk_chinese_ci_weight(right),
            Self::Gb18030ChineseCi => {
                gb18030_chinese_ci_weight(left) == gb18030_chinese_ci_weight(right)
            }
        }
    }
}

const GENERAL_CI: &[u8; 65_536 * 2] = include_bytes!("collation_data/general_ci_u16_le.bin");
const UNICODE_0400: &[u8; 65_536 * 8] = include_bytes!("collation_data/unicode_0400_u64_le.bin");
const UNICODE_0400_LONG: &[u8; 22 * 20] =
    include_bytes!("collation_data/unicode_0400_long_u64_le.bin");
const UNICODE_0900: &[u8; 183_969 * 8] = include_bytes!("collation_data/unicode_0900_u64_le.bin");
const UNICODE_0900_LONG: &[u8; 27 * 20] =
    include_bytes!("collation_data/unicode_0900_long_u64_le.bin");
const GBK_CHINESE_CI: &[u8; 65_536 * 2] =
    include_bytes!("collation_data/gbk_chinese_ci_u16_le.bin");
const GB18030_CHINESE_CI: &[u8; 0x11_0000 * 4] =
    include_bytes!("collation_data/gb18030_chinese_ci_u32_le.bin");

/// What a column's or an expression's collation does with bytes -- compare
/// them, key them and match wildcard patterns. It is Go's
/// `collate.GetCollator(name)` followed by the collator's method: every
/// collation is a byte order while the cluster runs without new collations.
/// A caller with a mode of its own uses [`Collator`].
pub trait CollationCollator {
    /// Compiles this collation's wildcard matcher.
    fn pattern(self, pattern: impl AsRef<[u8]>, escape: u8) -> WildcardPattern;

    /// Compares arbitrary Go-string bytes using TiDB's source semantics.
    fn compare(self, left: &[u8], right: &[u8]) -> Ordering;

    /// Returns TiDB's sort key for arbitrary Go-string bytes.
    fn key(self, value: &[u8]) -> Vec<u8>;

    /// Go's allocation-aware `ImmutableKey`; binary collators borrow input.
    fn immutable_key<'a>(self, value: &'a [u8]) -> Cow<'a, [u8]>;

    /// Returns the source key without the collation's PAD SPACE preprocessing.
    fn key_without_trim_right_space(self, value: &[u8]) -> Vec<u8>;

    /// Returns the exact upper bound exposed by the corresponding Go collator.
    fn max_key_len(self, value: &[u8]) -> usize;
}

impl Collator {
    /// Go `collate.GetCollator` of a collation that is resolved already.
    #[inline]
    #[must_use]
    pub fn of(collation: Collation) -> Self {
        if new_collation_enabled() {
            Self::New(collation)
        } else {
            Self::DerivedBinary
        }
    }
}

impl CollationCollator for Collation {
    fn pattern(self, pattern: impl AsRef<[u8]>, escape: u8) -> WildcardPattern {
        Collator::of(self).pattern(pattern, escape)
    }

    #[inline]
    fn compare(self, left: &[u8], right: &[u8]) -> Ordering {
        Collator::of(self).compare(left, right)
    }

    fn key(self, value: &[u8]) -> Vec<u8> {
        Collator::of(self).key(value)
    }

    #[inline]
    fn immutable_key<'a>(self, value: &'a [u8]) -> Cow<'a, [u8]> {
        Collator::of(self).immutable_key(value)
    }

    fn key_without_trim_right_space(self, value: &[u8]) -> Vec<u8> {
        Collator::of(self).key_without_trim_right_space(value)
    }

    fn max_key_len(self, value: &[u8]) -> usize {
        Collator::of(self).max_key_len(value)
    }
}

/// Go's per-collation collators (`binCollator`, `generalCICollator`, ...),
/// which `collate.SetNewCollationEnabled(true)` registers.
trait NewCollator {
    fn new_pattern(self, pattern: impl AsRef<[u8]>, escape: u8) -> WildcardPattern;
    fn new_compare(self, left: &[u8], right: &[u8]) -> Ordering;
    fn new_key(self, value: &[u8]) -> Vec<u8>;
    fn new_immutable_key<'a>(self, value: &'a [u8]) -> Cow<'a, [u8]>;
    fn new_key_without_trim_right_space(self, value: &[u8]) -> Vec<u8>;
    fn new_max_key_len(self, value: &[u8]) -> usize;
}

impl NewCollator for Collation {
    /// Compiles this collation's wildcard matcher.
    fn new_pattern(self, pattern: impl AsRef<[u8]>, escape: u8) -> WildcardPattern {
        let pattern = pattern.as_ref();
        match self {
            Self::Binary | Self::Gb18030Bin => WildcardPattern::binary(pattern, escape),
            // `gbkBinPattern` embeds `derivedBinPattern`, so gbk_bin matches by
            // rune; only `gb18030BinPattern` embeds the byte-wise `binPattern`.
            Self::AsciiBin
            | Self::Latin1Bin
            | Self::Utf8Bin
            | Self::Utf8Mb4Bin
            | Self::Utf8Mb40900Bin
            | Self::GbkBin => WildcardPattern::unicode(pattern, escape, PatternMatcher::Exact),
            Self::Utf8GeneralCi | Self::Utf8Mb4GeneralCi => {
                WildcardPattern::unicode(pattern, escape, PatternMatcher::GeneralCi)
            }
            Self::Utf8UnicodeCi | Self::Utf8Mb4UnicodeCi => {
                WildcardPattern::unicode(pattern, escape, PatternMatcher::Unicode0400)
            }
            Self::Utf8Mb40900AiCi => {
                WildcardPattern::unicode(pattern, escape, PatternMatcher::Unicode0900)
            }
            Self::GbkChineseCi => {
                WildcardPattern::unicode(pattern, escape, PatternMatcher::GbkChineseCi)
            }
            Self::Gb18030ChineseCi => {
                WildcardPattern::unicode(pattern, escape, PatternMatcher::Gb18030ChineseCi)
            }
            Self::Utf8Mb4ZhPinyinTiDbAsCs => {
                panic!("implement me")
            }
        }
    }

    /// Compares arbitrary Go-string bytes using TiDB's source semantics.
    fn new_compare(self, left: &[u8], right: &[u8]) -> Ordering {
        match self {
            Self::Binary | Self::Utf8Mb40900Bin => left.cmp(right),
            Self::AsciiBin | Self::Latin1Bin | Self::Utf8Bin | Self::Utf8Mb4Bin => {
                trim_trailing_spaces(left).cmp(trim_trailing_spaces(right))
            }
            Self::GbkBin => encoded_binary_compare(Encoding::Gbk, left, right),
            Self::Gb18030Bin => encoded_binary_compare(Encoding::Gb18030, left, right),
            Self::Utf8GeneralCi | Self::Utf8Mb4GeneralCi => ci_compare(left, right, general_weight),
            Self::Utf8UnicodeCi | Self::Utf8Mb4UnicodeCi => unicode_0400_compare(left, right),
            Self::Utf8Mb40900AiCi => unicode_0900_compare(left, right),
            Self::GbkChineseCi => ci_compare(left, right, gbk_chinese_ci_weight),
            Self::Gb18030ChineseCi => ci_compare(left, right, gb18030_chinese_ci_weight),
            Self::Utf8Mb4ZhPinyinTiDbAsCs => {
                panic!("implement me")
            }
        }
    }

    /// Returns TiDB's sort key for arbitrary Go-string bytes.
    fn new_key(self, value: &[u8]) -> Vec<u8> {
        match self {
            Self::Binary | Self::Utf8Mb40900Bin => value.to_vec(),
            Self::AsciiBin | Self::Latin1Bin | Self::Utf8Bin | Self::Utf8Mb4Bin => {
                trim_trailing_spaces(value).to_vec()
            }
            Self::GbkBin => encoded_binary_key(Encoding::Gbk, value, true),
            Self::Gb18030Bin => encoded_binary_key(Encoding::Gb18030, value, true),
            Self::Utf8GeneralCi | Self::Utf8Mb4GeneralCi => general_ci_key(value, true),
            Self::Utf8UnicodeCi | Self::Utf8Mb4UnicodeCi => unicode_0400_key(value, true),
            Self::Utf8Mb40900AiCi => unicode_0900_key(value),
            Self::GbkChineseCi => gbk_chinese_ci_key(trim_trailing_spaces(value)),
            Self::Gb18030ChineseCi => gb18030_chinese_ci_key(trim_trailing_spaces(value)),
            Self::Utf8Mb4ZhPinyinTiDbAsCs => {
                panic!("implement me")
            }
        }
    }

    /// Go's allocation-aware `ImmutableKey`; binary collators borrow input.
    fn new_immutable_key<'a>(self, value: &'a [u8]) -> Cow<'a, [u8]> {
        match self {
            Self::Binary | Self::Utf8Mb40900Bin => Cow::Borrowed(value),
            Self::AsciiBin | Self::Latin1Bin | Self::Utf8Bin | Self::Utf8Mb4Bin => {
                Cow::Borrowed(trim_trailing_spaces(value))
            }
            _ => Cow::Owned(self.new_key(value)),
        }
    }

    /// Returns the source key without the collation's PAD SPACE preprocessing.
    fn new_key_without_trim_right_space(self, value: &[u8]) -> Vec<u8> {
        match self {
            Self::Binary
            | Self::AsciiBin
            | Self::Latin1Bin
            | Self::Utf8Bin
            | Self::Utf8Mb4Bin
            | Self::Utf8Mb40900Bin => value.to_vec(),
            Self::GbkBin => encoded_binary_key(Encoding::Gbk, value, false),
            Self::Gb18030Bin => encoded_binary_key(Encoding::Gb18030, value, false),
            Self::Utf8GeneralCi | Self::Utf8Mb4GeneralCi => general_ci_key(value, false),
            Self::Utf8UnicodeCi | Self::Utf8Mb4UnicodeCi => unicode_0400_key(value, false),
            Self::Utf8Mb40900AiCi => unicode_0900_key(value),
            Self::GbkChineseCi => gbk_chinese_ci_key(value),
            Self::Gb18030ChineseCi => gb18030_chinese_ci_key(value),
            Self::Utf8Mb4ZhPinyinTiDbAsCs => {
                panic!("implement me")
            }
        }
    }

    /// Returns the exact upper bound exposed by the corresponding Go collator.
    fn new_max_key_len(self, value: &[u8]) -> usize {
        match self {
            Self::Binary
            | Self::AsciiBin
            | Self::Latin1Bin
            | Self::Utf8Bin
            | Self::Utf8Mb4Bin
            | Self::Utf8Mb40900Bin => value.len(),
            Self::GbkBin | Self::GbkChineseCi => go_rune_count(value) * 2,
            Self::Gb18030Bin | Self::Gb18030ChineseCi => go_rune_count(value) * 4,
            Self::Utf8GeneralCi | Self::Utf8Mb4GeneralCi => go_rune_count(value) * 2,
            Self::Utf8UnicodeCi | Self::Utf8Mb4UnicodeCi | Self::Utf8Mb40900AiCi => {
                go_rune_count(value) * 16
            }
            Self::Utf8Mb4ZhPinyinTiDbAsCs => {
                panic!("implement me")
            }
        }
    }
}

/// Go's `fourBytesRune` set (`pkg/util/collate/gb18030_bin.go`): 19 three-byte
/// UTF-8 PUA runes whose `customGB18030Encoder` override emits 4 bytes. The
/// key path feeds a trailing NUL through the encoder so the emitted sort key
/// is the 4-byte encoding plus one 0x00 byte, matching Go's 5-byte output.
const GB18030_FOUR_BYTES_RUNES: [u32; 19] = [
    0xE78D, 0xE78E, 0xE78F, 0xE790, 0xE791, 0xE792, 0xE793, 0xE794, 0xE795, 0xE796, //
    0xE7C7, 0xE81E, 0xE826, 0xE82B, 0xE82C, 0xE832, 0xE843, 0xE854, 0xE864,
];

/// Go's `runeLen` (`pkg/util/collate/collate.go`): first-byte width class,
/// independent of UTF-8 validity.
fn go_rune_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first < 0xE0 {
        2
    } else if first < 0xF0 {
        3
    } else {
        4
    }
}

/// An input group has at most four bytes. Go's encoder can emit four
/// replacement bytes for each invalid input byte in the group.
fn encode_binary_group<'a>(
    encoding: Encoding,
    group: &[u8],
    pad_four_byte_runes: bool,
    output: &'a mut [u8; 16],
) -> &'a [u8] {
    let mut len = 0;
    for character in go_chars(group) {
        let mut encoded = [0; 4];
        let Some(width) = encoding.encode_gb_character(character, &mut encoded) else {
            return b"?";
        };
        output[len..len + width].copy_from_slice(&encoded[..width]);
        len += width;

        // The GB18030 key function passes a trailing NUL with these runes.
        if pad_four_byte_runes
            && (0xE78D..=0xE864).contains(&(character as u32))
            && GB18030_FOUR_BYTES_RUNES.contains(&(character as u32))
        {
            output[len] = 0;
            len += 1;
        }
    }
    &output[..len]
}

fn encoded_binary_key(encoding: Encoding, value: &[u8], trim: bool) -> Vec<u8> {
    let mut rest = if trim {
        trim_trailing_spaces(value)
    } else {
        value
    };
    if rest.is_ascii() {
        return rest.to_vec();
    }
    let mut key = Vec::with_capacity(rest.len());
    let mut output = [0; 16];
    while let Some(&first) = rest.first() {
        let (group, tail) = rest.split_at(go_rune_len(first).min(rest.len()));
        if first.is_ascii() {
            key.push(first);
        } else {
            let pad = encoding == Encoding::Gb18030;
            key.extend_from_slice(encode_binary_group(encoding, group, pad, &mut output));
        }
        rest = tail;
    }
    key
}

fn encoded_binary_compare(encoding: Encoding, left: &[u8], right: &[u8]) -> Ordering {
    let (mut left, mut right) = (trim_trailing_spaces(left), trim_trailing_spaces(right));
    let (mut left_output, mut right_output) = ([0; 16], [0; 16]);
    while let (Some((&a, a_tail)), Some((&b, b_tail))) = (left.split_first(), right.split_first()) {
        if (a | b).is_ascii() {
            let result = a.cmp(&b);
            if !result.is_eq() {
                return result;
            }
            (left, right) = (a_tail, b_tail);
            continue;
        }
        let (a, a_tail) = left.split_at(go_rune_len(a).min(left.len()));
        let (b, b_tail) = right.split_at(go_rune_len(b).min(right.len()));
        if a != b {
            let a = encode_binary_group(encoding, a, false, &mut left_output);
            let b = encode_binary_group(encoding, b, false, &mut right_output);
            let result = a.cmp(b);
            if !result.is_eq() {
                return result;
            }
        }
        (left, right) = (a_tail, b_tail);
    }
    left.len().cmp(&right.len())
}

fn trim_trailing_spaces(mut value: &[u8]) -> &[u8] {
    if value.last() != Some(&b' ') {
        return value;
    }
    while let Some((head, tail)) = value.split_last_chunk::<16>() {
        if *tail != [b' '; 16] {
            break;
        }
        value = head;
    }
    while value.last() == Some(&b' ') {
        value = &value[..value.len() - 1];
    }
    value
}

pub(crate) fn decode_rune(value: &[u8]) -> Result<(u32, usize), ()> {
    let first = *value.first().ok_or(())?;
    if first < 0x80 {
        return Ok((u32::from(first), 1));
    }
    let continuation = |index| match value.get(index).copied() {
        Some(byte @ 0x80..=0xbf) => Ok(u32::from(byte & 0x3f)),
        _ => Err(()),
    };
    let second = continuation(1)?;
    match first {
        0xc2..=0xdf => Ok(((u32::from(first & 0x1f) << 6) | second, 2)),
        0xe0..=0xef => {
            if (first == 0xe0 && second < 0x20) || (first == 0xed && second >= 0x20) {
                return Err(());
            }
            let codepoint = (u32::from(first & 0x0f) << 12) | (second << 6) | continuation(2)?;
            Ok((codepoint, 3))
        }
        0xf0..=0xf4 => {
            if (first == 0xf0 && second < 0x10) || (first == 0xf4 && second >= 0x10) {
                return Err(());
            }
            let codepoint = (u32::from(first & 7) << 18)
                | (second << 12)
                | (continuation(2)? << 6)
                | continuation(3)?;
            Ok((codepoint, 4))
        }
        _ => Err(()),
    }
}

/// Go `utf8.RuneCount`: a byte that starts no valid sequence counts as one.
pub fn go_rune_count(value: &[u8]) -> usize {
    if value.is_ascii() {
        return value.len();
    }
    if let Ok(text) = simdutf8::basic::from_utf8(value) {
        return text.chars().count();
    }
    let mut index = 0;
    let mut count = 0;
    while index < value.len() {
        index += rune_width(&value[index..]);
        count += 1;
    }
    count
}

/// The width in bytes of the rune starting at `value`, Go's `DecodeRune`
/// convention: a byte that starts no valid sequence is one RuneError one byte
/// wide, never an error.
pub(crate) fn rune_width(value: &[u8]) -> usize {
    decode_rune(value).map_or(1, |(_, width)| width)
}

pub(crate) fn general_weight(codepoint: u32) -> u16 {
    let codepoint = codepoint as usize;
    if codepoint > 0xFFFF {
        return 0xFFFD;
    }
    let offset = codepoint * 2;
    u16::from_le_bytes([GENERAL_CI[offset], GENERAL_CI[offset + 1]])
}

/// Go `generalCICollator.Compare`, which `gbkChineseCICollator` and
/// `gb18030ChineseCICollator` repeat with their own `sortKey`.
fn ci_compare<W: Ord>(left: &[u8], right: &[u8], weight: impl Fn(u32) -> W) -> Ordering {
    let (left, right) = (trim_trailing_spaces(left), trim_trailing_spaces(right));
    let (mut left_index, mut right_index) = (0, 0);
    while left_index < left.len() && right_index < right.len() {
        let (left_rune, left_width) = match decode_rune(&left[left_index..]) {
            Ok(decoded) => decoded,
            Err(()) => return Ordering::Equal,
        };
        let (right_rune, right_width) = match decode_rune(&right[right_index..]) {
            Ok(decoded) => decoded,
            Err(()) => return Ordering::Equal,
        };
        left_index += left_width;
        right_index += right_width;
        let ordering = weight(left_rune).cmp(&weight(right_rune));
        if !ordering.is_eq() {
            return ordering;
        }
    }
    (left.len() - left_index).cmp(&(right.len() - right_index))
}

fn general_ci_key(value: &[u8], trim: bool) -> Vec<u8> {
    let value = if trim {
        trim_trailing_spaces(value)
    } else {
        value
    };
    let mut key = Vec::with_capacity(value.len());
    for rune in valid_utf8_prefix(value).chars() {
        key.extend_from_slice(&general_weight(rune as u32).to_be_bytes());
    }
    key
}

fn gb18030_chinese_ci_key(value: &[u8]) -> Vec<u8> {
    if value.is_ascii() {
        // The GB18030 table leaves non-letter ASCII weights unchanged.
        return value.to_ascii_uppercase();
    }

    let mut key = Vec::with_capacity(value.len() * 2);
    for rune in valid_utf8_prefix(value).chars() {
        let weight = gb18030_chinese_ci_weight(rune as u32);
        let packed = weight.to_be_bytes();
        if weight <= 0xff {
            key.push(packed[3]);
        } else if weight <= 0xffff {
            key.extend_from_slice(&packed[2..]);
        } else if weight <= 0xff_ffff {
            key.extend_from_slice(&packed[1..]);
        } else {
            key.extend_from_slice(&packed);
        }
    }
    key
}

fn gbk_chinese_ci_key(value: &[u8]) -> Vec<u8> {
    const ASCII_WEIGHTS: [u8; 128] = {
        let mut weights = [0; 128];
        let mut index = 0;
        while index < weights.len() {
            assert!(GBK_CHINESE_CI[index * 2 + 1] == 0);
            weights[index] = GBK_CHINESE_CI[index * 2];
            index += 1;
        }
        weights
    };
    if value.is_ascii() {
        return value
            .iter()
            .map(|&byte| ASCII_WEIGHTS[usize::from(byte & 0x7f)])
            .collect();
    }

    // ASCII contributes one byte per rune. All other runes occupy at least
    // two UTF-8 bytes and contribute at most two key bytes.
    let mut key = Vec::with_capacity(value.len());
    for rune in valid_utf8_prefix(value).chars() {
        let [high, low] = (gbk_chinese_ci_weight(rune as u32) as u16).to_be_bytes();
        if high != 0 {
            key.push(high);
        }
        key.push(low);
    }
    key
}

fn gbk_chinese_ci_weight(codepoint: u32) -> u32 {
    let Some(offset) = usize::try_from(codepoint)
        .ok()
        .filter(|codepoint| *codepoint <= 0xFFFF)
        .map(|codepoint| codepoint * 2)
    else {
        return 0x3F;
    };
    u32::from(u16::from_le_bytes([
        GBK_CHINESE_CI[offset],
        GBK_CHINESE_CI[offset + 1],
    ]))
}

fn gb18030_chinese_ci_weight(codepoint: u32) -> u32 {
    let Some(offset) = usize::try_from(codepoint)
        .ok()
        .filter(|codepoint| *codepoint <= 0x10_FFFF)
        .map(|codepoint| codepoint * 4)
    else {
        return 0x3F;
    };
    u32::from_le_bytes(
        GB18030_CHINESE_CI[offset..offset + 4]
            .try_into()
            .expect("fixed GB18030 weight width"),
    )
}

fn uca_weight(codepoint: u32) -> (u64, u64) {
    let codepoint = codepoint as usize;
    if codepoint > 0xFFFF {
        return (0xFFFD, 0);
    }
    let offset = codepoint * 8;
    let first = u64::from_le_bytes(
        UNICODE_0400[offset..offset + 8]
            .try_into()
            .expect("fixed UCA table width"),
    );
    if first != 0xFFFD {
        return (first, 0);
    }
    long_uca_weight(codepoint as u32)
        .expect("generated UCA 4.0 long-rune marker must have an expansion record")
}

fn uca_0900_weight(codepoint: u32) -> (u64, u64) {
    let Ok(index) = usize::try_from(codepoint) else {
        return (0xFFFD, 0);
    };
    // Go `len(MapTable4)`.
    if index >= 183_969 {
        return (
            u64::from(codepoint >> 15) + 0xFBC0 + (u64::from((codepoint & 0x7FFF) | 0x8000) << 16),
            0,
        );
    }
    let offset = index * 8;
    let first = u64::from_le_bytes(
        UNICODE_0900[offset..offset + 8]
            .try_into()
            .expect("fixed UCA 9.0 table width"),
    );
    if first != 0xFFFD {
        return (first, 0);
    }
    // Go's map lookup returns the zero value for the surrogate entries whose
    // generated table contains the marker but whose long-rune map has no row.
    long_weight(UNICODE_0900_LONG, 27, codepoint).unwrap_or((0, 0))
}

fn long_uca_weight(codepoint: u32) -> Option<(u64, u64)> {
    long_weight(UNICODE_0400_LONG, 22, codepoint)
}

fn long_weight(table: &[u8], row_count: usize, codepoint: u32) -> Option<(u64, u64)> {
    let rune_at = |index: usize| {
        let offset = index * 20;
        u32::from_le_bytes(
            table[offset..offset + 4]
                .try_into()
                .expect("fixed long-rune record width"),
        )
    };
    let (mut low, mut high) = (0_usize, row_count);
    while low < high {
        let middle = low + (high - low) / 2;
        match rune_at(middle).cmp(&codepoint) {
            Ordering::Less => low = middle + 1,
            Ordering::Greater => high = middle,
            Ordering::Equal => {
                low = middle;
                break;
            }
        }
    }
    (low < row_count && rune_at(low) == codepoint).then(|| {
        let index = low;
        let offset = index * 20 + 4;
        let first = u64::from_le_bytes(
            table[offset..offset + 8]
                .try_into()
                .expect("fixed long-rune first weight"),
        );
        let second = u64::from_le_bytes(
            table[offset + 8..offset + 16]
                .try_into()
                .expect("fixed long-rune second weight"),
        );
        (first, second)
    })
}

struct UcaCursor<'a> {
    bytes: &'a [u8],
    packed: u64,
    remaining: u64,
}

impl<'a> UcaCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            packed: 0,
            remaining: 0,
        }
    }

    fn refill(&mut self, weight: &impl Fn(u32) -> (u64, u64)) -> Result<(), ()> {
        if self.packed != 0 {
            return Ok(());
        }
        self.packed = std::mem::take(&mut self.remaining);
        while self.packed == 0 && !self.bytes.is_empty() {
            let (codepoint, width) = decode_rune(self.bytes)?;
            self.bytes = &self.bytes[width..];
            (self.packed, self.remaining) = weight(codepoint);
            if self.packed == 0 {
                self.packed = std::mem::take(&mut self.remaining);
            }
        }
        Ok(())
    }
}

fn unicode_0400_compare(left: &[u8], right: &[u8]) -> Ordering {
    weighted_compare(
        trim_trailing_spaces(left),
        trim_trailing_spaces(right),
        uca_weight,
        &UCA_0400_ASCII,
    )
}

fn unicode_0900_compare(left: &[u8], right: &[u8]) -> Ordering {
    weighted_compare(left, right, uca_0900_weight, &UCA_0900_ASCII)
}

const UCA_0400_ASCII: [u16; 128] = ascii_uca_weights(UNICODE_0400.as_chunks::<8>().0);
const UCA_0900_ASCII: [u16; 128] = ascii_uca_weights(UNICODE_0900.as_chunks::<8>().0);

const fn ascii_uca_weights(table: &[[u8; 8]]) -> [u16; 128] {
    let mut result = [0; 128];
    let mut index = 0;
    while index < result.len() {
        let packed = u64::from_le_bytes(table[index]);
        // A zero entry sends ignorable or expanding runes to the cursor.
        if packed <= u16::MAX as u64 && packed != 0xfffd {
            result[index] = packed as u16;
        }
        index += 1;
    }
    result
}

fn weighted_compare(
    left: &[u8],
    right: &[u8],
    weight: impl Fn(u32) -> (u64, u64),
    ascii_weights: &[u16; 128],
) -> Ordering {
    let mut matched = 0;
    for (&a, &b) in left.iter().zip(right) {
        if !(a | b).is_ascii() {
            break;
        }
        let a = ascii_weights[usize::from(a)];
        let b = ascii_weights[usize::from(b)];
        if a == 0 || b == 0 {
            break;
        }
        let ordering = a.cmp(&b);
        if !ordering.is_eq() {
            return ordering;
        }
        matched += 1;
    }
    let mut left = UcaCursor::new(&left[matched..]);
    let mut right = UcaCursor::new(&right[matched..]);
    loop {
        if left.refill(&weight).is_err() || right.refill(&weight).is_err() {
            return Ordering::Equal;
        }
        if left.packed == 0 || right.packed == 0 {
            return left.packed.cmp(&right.packed);
        }
        if left.packed == right.packed {
            left.packed = 0;
            right.packed = 0;
            continue;
        }
        while left.packed != 0 && right.packed != 0 {
            let ordering = (left.packed as u16).cmp(&(right.packed as u16));
            if !ordering.is_eq() {
                return ordering;
            }
            left.packed >>= 16;
            right.packed >>= 16;
        }
    }
}

fn unicode_0400_key(value: &[u8], trim: bool) -> Vec<u8> {
    let value = if trim {
        trim_trailing_spaces(value)
    } else {
        value
    };
    weighted_key(value, uca_weight)
}

fn unicode_0900_key(value: &[u8]) -> Vec<u8> {
    weighted_key(value, uca_0900_weight)
}

fn weighted_key(value: &[u8], weight: impl Fn(u32) -> (u64, u64)) -> Vec<u8> {
    let mut key = Vec::with_capacity(value.len() * 2);
    for rune in valid_utf8_prefix(value).chars() {
        let (first, second) = weight(rune as u32);
        for mut packed in [first, second] {
            while packed != 0 {
                key.extend_from_slice(&(packed as u16).to_be_bytes());
                packed >>= 16;
            }
        }
    }
    key
}

// The Go key builders retain weights up to the first malformed UTF-8 byte.
fn valid_utf8_prefix(value: &[u8]) -> &str {
    match simdutf8::compat::from_utf8(value) {
        Ok(text) => text,
        Err(error) => {
            std::str::from_utf8(&value[..error.valid_up_to()]).expect("validated UTF-8 prefix")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CollationCollator;
    use std::{collections::HashSet, path::Path, process::Command};

    use sha2::{Digest, Sha256};

    use super::{
        Collation, GB18030_CHINESE_CI, GBK_CHINESE_CI, GENERAL_CI, UNICODE_0400, UNICODE_0400_LONG,
        UNICODE_0900, UNICODE_0900_LONG,
    };

    #[test]
    fn chinese_ci_ascii_keys_follow_weight_tables() {
        use super::{gb18030_chinese_ci_weight, gbk_chinese_ci_weight};

        let mut ascii: Vec<u8> = (0..=127).collect();
        ascii.extend_from_slice(b"  ");
        for (collation, weight) in [
            (
                Collation::GbkChineseCi,
                gbk_chinese_ci_weight as fn(u32) -> u32,
            ),
            (Collation::Gb18030ChineseCi, gb18030_chinese_ci_weight),
        ] {
            let expected: Vec<_> = ascii
                .iter()
                .map(|&byte| u8::try_from(weight(u32::from(byte))).unwrap())
                .collect();
            assert_eq!(collation.key_without_trim_right_space(&ascii), expected);
            assert_eq!(collation.key(&ascii), expected[..128]);

            // A malformed suffix stops key generation after all valid bytes.
            let mut malformed = ascii.clone();
            malformed.extend_from_slice(b"\xffz");
            assert_eq!(collation.key(&malformed), expected);
        }
    }

    #[test]
    fn uca_expansions_and_malformed_prefixes_keep_go_order() {
        use super::{get_collator_with_mode, Ordering};

        for name in ["utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"] {
            let collation = get_collator_with_mode(true, name);
            assert_eq!(
                collation.compare("ßs".as_bytes(), "sß".as_bytes()),
                Ordering::Equal
            );
            assert_eq!(
                collation.key("ßs".as_bytes()),
                collation.key("sß".as_bytes())
            );
            assert_eq!(collation.compare(b"a\xffz", b"az"), Ordering::Equal);
            assert_eq!(collation.compare(b"b\xffz", b"a"), Ordering::Greater);
            assert_eq!(collation.key(b"a\xffz"), collation.key(b"a"));
        }
    }

    fn digest(bytes: &[u8]) -> String {
        tidb_goruntime::go_hex::encode_to_string(&Sha256::digest(bytes))
    }

    /// `pkg/util/collate/ucadata/unicode_ci_data_test.go::TestUnicode0400IsTheSame`.
    #[test]
    fn test_unicode_0400_is_the_same() {
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/generate_collation_data.py");
        let output = Command::new("python3")
            .arg(script)
            .arg("--check")
            .output()
            .expect("run collation data source check");

        assert!(
            output.status.success(),
            "collation source check failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn generated_images_have_source_pinned_lengths_and_hashes() {
        assert_eq!(GENERAL_CI.len(), 131_072);
        assert_eq!(UNICODE_0400.len(), 524_288);
        assert_eq!(UNICODE_0400_LONG.len(), 440);
        assert_eq!(UNICODE_0900.len(), 1_471_752);
        assert_eq!(UNICODE_0900_LONG.len(), 540);
        assert_eq!(GBK_CHINESE_CI.len(), 131_072);
        assert_eq!(GB18030_CHINESE_CI.len(), 4_456_448);
        assert_eq!(
            digest(GENERAL_CI),
            "787ea411c0600e485ae7dd52ce4b609848b5b832c179f2aed6deaf1e3a173d61"
        );
        assert_eq!(
            digest(UNICODE_0400),
            "87fbb2751d6afe9ff48b4f19136204846e778dd88a1ba8ef8b2d5398354852b6"
        );
        assert_eq!(
            digest(UNICODE_0400_LONG),
            "fc2ea60aa8caa70d615fcdffaf1d8e1d3d2438eae11847d719266be88bb5d776"
        );
        assert_eq!(
            digest(UNICODE_0900),
            "5ff4831e13e7485cff183e4e9971fd17e2719da0d675f8b38db8f02e89aaee7b"
        );
        assert_eq!(
            digest(UNICODE_0900_LONG),
            "8329421bd84ef04ad3ff5650e6b946d2cb22934d1fded231b7938bb094155c6f"
        );
        assert_eq!(
            digest(GBK_CHINESE_CI),
            "f6f63c33fa57eeaffa5d46841694adab58bd9cddfac3f92389dec4564a6036d6"
        );
        assert_eq!(
            digest(GB18030_CHINESE_CI),
            "64faeaa726d3555479fa98b7d61add86bbdcb659235da3ffacbbae4fb45d340d"
        );
    }

    /// The UCA 4.0 half of `TestAllItemInLongRUneMapIsUnique`.
    #[test]
    fn all_uca_0400_long_rune_weights_are_unique() {
        let rows: Vec<_> = UNICODE_0400_LONG
            .chunks_exact(20)
            .map(|row| (&row[4..12], &row[12..20]))
            .collect();
        assert_eq!(rows.len(), 22);
        assert_eq!(rows.iter().copied().collect::<HashSet<_>>().len(), 22);
    }

    /// The UCA 9.0 half of `TestAllItemInLongRUneMapIsUnique`.
    #[test]
    fn all_uca_0900_long_rune_weights_are_unique() {
        let rows: Vec<_> = UNICODE_0900_LONG
            .chunks_exact(20)
            .map(|row| (&row[4..12], &row[12..20]))
            .collect();
        assert_eq!(rows.len(), 27);
        assert_eq!(rows.iter().copied().collect::<HashSet<_>>().len(), 27);
    }

    /// `TestHangulJamoHasOnlyOneWeight`.
    #[test]
    fn uca_0900_hangul_jamo_has_only_one_weight() {
        for codepoint in 0x1100..0x11FF {
            let offset = codepoint * 8;
            let weight = u64::from_le_bytes(
                UNICODE_0900[offset..offset + 8]
                    .try_into()
                    .expect("fixed UCA 9.0 weight"),
            );
            assert_eq!(weight & 0xFFFF_FFFF_FFFF_0000, 0);
        }
    }

    /// `TestFirstIsNotZero`.
    #[test]
    fn every_uca_0900_long_weight_starts_nonzero() {
        for row in UNICODE_0900_LONG.chunks_exact(20) {
            assert_ne!(
                u64::from_le_bytes(row[4..12].try_into().expect("first long weight")),
                0
            );
        }
    }

    #[test]
    fn uca_0900_surrogate_marker_uses_go_map_zero_value() {
        assert_eq!(super::uca_0900_weight(0xD800), (0, 0));
        assert_eq!(super::uca_0900_weight(0xDFFF), (0, 0));
    }

    #[test]
    fn every_uca_0400_long_marker_has_exactly_one_expansion() {
        let markers: HashSet<_> = UNICODE_0400
            .chunks_exact(8)
            .enumerate()
            .filter_map(|(codepoint, bytes)| {
                (u64::from_le_bytes(bytes.try_into().expect("fixed UCA weight")) == 0xFFFD)
                    .then_some(codepoint as u32)
            })
            .collect();
        let expansions: HashSet<_> = UNICODE_0400_LONG
            .chunks_exact(20)
            .map(|row| u32::from_le_bytes(row[..4].try_into().expect("fixed long-rune key")))
            .collect();
        assert_eq!(markers.len(), 22);
        assert_eq!(markers, expansions);
    }

    #[test]
    fn max_key_lengths_and_without_trim_follow_go_collators() {
        assert_eq!(Collation::Binary.max_key_len(b"a "), 2);
        assert_eq!(Collation::Utf8GeneralCi.max_key_len("😜".as_bytes()), 2);
        assert_eq!(Collation::Utf8UnicodeCi.max_key_len("😜".as_bytes()), 16);
        assert_eq!(Collation::Utf8GeneralCi.max_key_len(&[0xFF]), 2);
        assert_eq!(Collation::Utf8UnicodeCi.max_key_len(&[0xFF]), 16);
        assert_eq!(Collation::Utf8Mb4Bin.key(b"a "), b"a");
        assert_eq!(
            Collation::Utf8Mb4Bin.key_without_trim_right_space(b"a "),
            b"a "
        );
        assert_eq!(
            Collation::Utf8GeneralCi.key_without_trim_right_space(b"a "),
            [0, 0x41, 0, 0x20]
        );
    }
}

#[cfg(test)]
mod key_prefix_tests {
    use super::*;

    #[test]
    fn different_prefixes_are_in_the_collations_order() {
        let texts = [
            "", " ", "a", "a ", "a\0", "a\t", "a!", "abcdefg ", "abcdefgh", "abcdefgh ", "abcdefghi", "abcdefgz", "\u{e9}", "B", "b",
        ];
        for (collator, by_bytes) in [
            (Collator::DerivedBinary, true),
            (Collator::New(Collation::Binary), true),
            (Collator::New(Collation::Utf8Mb40900Bin), true),
            (Collator::New(Collation::AsciiBin), true),
            (Collator::New(Collation::Latin1Bin), true),
            (Collator::New(Collation::Utf8Bin), true),
            (Collator::New(Collation::Utf8Mb4Bin), true),
            (Collator::New(Collation::Utf8Mb4GeneralCi), false),
            (Collator::New(Collation::Utf8Mb4UnicodeCi), false),
            (Collator::New(Collation::Utf8Mb40900AiCi), false),
        ] {
            let mut decided = 0;
            for left in texts {
                for right in texts {
                    let (left, right) = (left.as_bytes(), right.as_bytes());
                    let order = collator.key_prefix(left).cmp(&collator.key_prefix(right));
                    if order != Ordering::Equal {
                        decided += 1;
                        assert_eq!(order, collator.compare(left, right), "{collator:?} {left:?} {right:?}");
                    }
                }
            }
            assert_eq!(decided > 150, by_bytes, "{collator:?}: {decided}");
        }
    }
}
