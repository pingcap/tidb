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

//! Go `pkg/util/collate/sort_key_pattern.go` (d7b9722adca): a LIKE pattern
//! matched against the sort keys `Collator.Key` produces, for callers that
//! only hold sort keys, such as statistics of string columns with a
//! non-binary collation.
//!
//! The result approximates `WildcardPattern.DoMatch` on the original string:
//! `Key` drops trailing spaces of PAD SPACE collations and stops at invalid
//! UTF-8, so a value and its key can disagree on a pattern that depends on
//! those characters. It must only be used for estimation, never to decide
//! query results.

use tidb_charset::Collation;
use tidb_stringutil::PatternType;

/// Go `SortKeyPattern`, whose one implementation is
/// `generalCISortKeyPattern`: it relies on the general_ci `Key` writing
/// exactly one big-endian `u16` weight per character, and on the ci pattern
/// comparing characters by that same weight.
#[derive(Clone, Debug, Default)]
pub struct SortKeyPattern {
    pat_weights: Vec<u16>,
    pat_types: Vec<PatternType>,
}

/// Go `NewSortKeyPattern`: `None` when the collation's sort key does not keep
/// one fixed-width weight per character, because then the key cannot be
/// split back into characters.
#[must_use]
pub fn new_sort_key_pattern(collation: &str) -> Option<SortKeyPattern> {
    if !crate::collation::new_collation_enabled() {
        return None;
    }
    // Go `GetCollator(collation).(*generalCICollator)`.
    match crate::collation::exact_new_collation(collation) {
        Some(Collation::Utf8GeneralCi | Collation::Utf8Mb4GeneralCi) => {
            Some(SortKeyPattern::default())
        }
        _ => None,
    }
}

impl SortKeyPattern {
    /// Go `Compile`: the same rules as `WildcardPattern.Compile`.
    pub fn compile(&mut self, pattern: &str, escape: u8) {
        let (pat_chars, pat_types) = tidb_stringutil::compile_pattern_inner(pattern, escape);
        self.pat_weights = pat_chars
            .into_iter()
            .map(|c| crate::collation::general_weight(c as u32))
            .collect();
        self.pat_types = pat_types;
    }

    /// Go `DoMatch`: whether the string that produced `key` matches.
    #[must_use]
    pub fn do_match(&self, key: &[u8]) -> bool {
        if key.len() % 2 != 0 {
            return false;
        }
        tidb_stringutil::do_match_by_index(
            self.pat_weights.len(),
            key.len() / 2,
            &self.pat_types,
            |str_idx, pat_idx| {
                u16::from_be_bytes([key[2 * str_idx], key[2 * str_idx + 1]])
                    == self.pat_weights[pat_idx]
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestSortKeyPattern`: the sort-key match agrees with the string
    /// pattern for every value and pattern.
    #[test]
    fn test_sort_key_pattern() {
        crate::collation::set_new_collation_enabled_for_test(true);
        for collation in [
            "utf8mb4_bin",
            "utf8mb4_unicode_ci",
            "utf8mb4_0900_ai_ci",
            "gbk_chinese_ci",
        ] {
            assert!(new_sort_key_pattern(collation).is_none(), "{collation}");
        }
        let values = [
            "",
            "a",
            "Active",
            "ACTIVE",
            "inactive",
            "Straße",
            "strasse",
            "données",
            "DONNEES",
            "中文 text",
            "a_b",
            "a%b",
            "50% off",
            "😀 smile",
            "x😀y",
            "tab\there",
            "quartz maple 42",
        ];
        let patterns = [
            "", "%", "_", "a", "A", "%a%", "%ACT%", "act%", "%ive", "Act_ve", "_ctive", "%s_r%",
            "%é%", "%E%", "%文%", "a\\_b", "a\\%b", "%\\%%", "%_%", "%😀%", "x_y", "%zzqxjw%",
            "%a%e%", "__",
        ];
        for collation in ["utf8mb4_general_ci", "utf8_general_ci"] {
            let collator = crate::collation::get_collator(collation);
            for pattern in patterns {
                let mut key_pattern = new_sort_key_pattern(collation).expect(collation);
                key_pattern.compile(pattern, b'\\');
                let str_pattern = collator.pattern(pattern, b'\\');
                for value in values {
                    assert_eq!(
                        str_pattern.is_match(value.as_bytes()),
                        key_pattern.do_match(&collator.key(value.as_bytes())),
                        "collation {collation} value {value:?} pattern {pattern:?}"
                    );
                }
            }
        }
        // The key drops trailing spaces, so only the key matches here.
        // Estimation accepts this.
        let collator = crate::collation::get_collator("utf8mb4_general_ci");
        let mut key_pattern = new_sort_key_pattern("utf8mb4_general_ci").unwrap();
        key_pattern.compile("%a", b'\\');
        assert!(key_pattern.do_match(&collator.key(b"a  ")));
        // A key that is not a whole number of weights never matches.
        assert!(!key_pattern.do_match(&[0x00, 0x41, 0x00]));
        crate::collation::set_new_collation_enabled_for_test(false);
    }
}
