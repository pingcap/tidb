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

//! The pseudo-statistics bridge: `ranger` ranges into the shapes
//! `cardinality::pseudo`'s Go-ported row counts consume — the
//! `CountAfterAccess` half of Go's `detachCondAndBuildRangeForPath`
//! (`core/stats.go:397`) for unanalyzed tables.

use tidb_datatype::Datum;

use crate::pseudo::{
    pseudo_row_count_by_index_ranges as estimate_pseudo_index_ranges, PseudoBoundKind, Range, ScalarRange,
};

fn bound_kind(datum: &Datum) -> PseudoBoundKind {
    match datum {
        Datum::Null => PseudoBoundKind::Null,
        Datum::MinNotNull => PseudoBoundKind::MinNotNull,
        Datum::MaxValue => PseudoBoundKind::MaxValue,
        _ => PseudoBoundKind::Value,
    }
}

/// Go `getPseudoRowCountByIndexRanges` (`cardinality/pseudo.go:173`,
/// unexported) over this port's range model, with the index's declared unique
/// column count. A fully bound unique key estimates one row; passing
/// `None` preserves the ordinary secondary-index behavior.
#[must_use]
pub fn pseudo_count_by_index_ranges(
    ranges: &[tidb_ranger::types::Range],
    table_row_count: f64,
    unique_columns: Option<usize>,
) -> f64 {
    let mut index_ranges = Vec::with_capacity(ranges.len());
    for ran in ranges {
        let equal_prefix_len = ran.prefix_equal_len().unwrap_or(0);
        let mut columns = Vec::with_capacity(ran.low_val.len());
        for i in 0..ran.low_val.len().min(ran.high_val.len()) {
            let low_kind = bound_kind(&ran.low_val[i]);
            let high_kind = bound_kind(&ran.high_val[i]);
            // Go's pseudo estimator uses only bound kinds and equality,
            // never numeric distance. Preserve collation-aware comparison
            // instead of converting strings or wide integers through f64.
            let low = 0.0;
            let high = if ran.low_val[i]
                .compare(&ran.high_val[i], ran.collators[i])
                .is_ok_and(|order| order == std::cmp::Ordering::Equal)
            {
                0.0
            } else {
                1.0
            };
            columns.push(ScalarRange {
                low,
                high,
                low_kind,
                high_kind,
            });
        }
        index_ranges.push(Range {
            columns,
            equal_prefix_len,
            low_exclude: ran.low_exclude,
            high_exclude: ran.high_exclude,
        });
    }
    estimate_pseudo_index_ranges(&index_ranges, table_row_count, unique_columns)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pseudo_index_bounds_preserve_datum_equality() {
        let text = |value: &str| {
            Datum::String(tidb_datatype::StringDatum::new(
                value.as_bytes().to_vec(),
                tidb_charset::Collation::Binary,
            ))
        };
        for (low, high, expected) in [
            (text("a"), text("a"), 10.0),
            (text("a"), text("z"), 250.0),
            (Datum::UInt(u64::MAX - 1), Datum::UInt(u64::MAX), 250.0),
        ] {
            let ranges = vec![tidb_ranger::types::Range {
                low_val: tidb_ranger::types::RangeBound::one(low),
                high_val: tidb_ranger::types::RangeBound::one(high),
                collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
                low_exclude: false,
                high_exclude: false,
            }];
            assert_eq!(
                pseudo_count_by_index_ranges(&ranges, 10000.0, None),
                expected,
                "{ranges:?}"
            );
        }
    }
}
