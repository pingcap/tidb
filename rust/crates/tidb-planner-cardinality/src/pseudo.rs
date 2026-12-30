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

//! `pkg/planner/cardinality/pseudo.go`: row counts and selectivities of a
//! table without statistics.

use tidb_charset::Collation;
use tidb_datatype::{Datum, DatumValueError};
use tidb_planner_property::stats_info::HistCollExt as _;
use tidb_planner_property::stats_info::PseudoColumn;


/// Source pseudo divisor for equality predicates and one value's average
/// frequency.
pub const PSEUDO_EQUAL_RATE: f64 = 1_000.0;
/// Source pseudo divisor for one-sided less/greater predicates.
pub const PSEUDO_LESS_RATE: f64 = 3.0;
/// Source pseudo divisor for a bounded between predicate.
pub const PSEUDO_BETWEEN_RATE: f64 = 40.0;

/// Returns the pseudo average count for one equality value.
#[must_use]
pub fn pseudo_avg_count_per_value(table_row_count: f64) -> f64 {
    table_row_count / PSEUDO_EQUAL_RATE
}

/// Returns the equality estimate for a table with no histogram.
#[must_use]
pub fn pseudo_equal_count(table_row_count: f64) -> f64 {
    pseudo_avg_count_per_value(table_row_count)
}

/// Returns the one-sided less/greater estimate for a table with no histogram.
#[must_use]
pub fn pseudo_less_count(table_row_count: f64) -> f64 {
    table_row_count / PSEUDO_LESS_RATE
}

/// Returns the bounded between estimate for a table with no histogram.
#[must_use]
pub fn pseudo_between_count(table_row_count: f64) -> f64 {
    table_row_count / PSEUDO_BETWEEN_RATE
}

fn clamp_to_table(row_count: f64, table_row_count: f64) -> f64 {
    if row_count > table_row_count {
        table_row_count
    } else {
        row_count
    }
}

/// The integer behind a range bound, as the 64 bits Go's `Datum.i` holds:
/// `GetInt64` and `GetUint64` both read them without a conversion, so -1 of a
/// signed column reads back as the largest unsigned value.
fn datum_bits(bound: &Datum) -> u64 {
    match bound {
        Datum::Int(value) => *value as u64,
        Datum::UInt(value) => *value,
        _ => 0,
    }
}

/// Go `getPseudoRowCountBySignedIntRanges` over each range's low and high
/// bound.
#[must_use]
pub fn get_pseudo_row_count_by_signed_int_ranges<'a>(
    ranges: impl Iterator<Item = (&'a Datum, &'a Datum)>,
    table_row_count: f64,
) -> f64 {
    let mut row_count = 0.0;
    for (low, high) in ranges {
        let low = match low {
            Datum::Null | Datum::MinNotNull => i64::MIN,
            low => datum_bits(low) as i64,
        };
        let high = match high {
            Datum::MaxValue => i64::MAX,
            high => datum_bits(high) as i64,
        };
        let mut count = if low == i64::MIN && high == i64::MAX {
            table_row_count
        } else if low == i64::MIN || high == i64::MAX {
            pseudo_less_count(table_row_count)
        } else if low == high {
            // When the primary key is the handle, at most one row is equal.
            1.0
        } else {
            pseudo_between_count(table_row_count)
        };
        let width = high.wrapping_sub(low);
        if width > 0 && count > width as f64 {
            count = width as f64;
        }
        row_count += count;
    }
    clamp_to_table(row_count, table_row_count)
}

/// Go `getPseudoRowCountByUnsignedIntRanges`. The low bound may be above the
/// high one: Go reads a signed column's ranges here too when the first one
/// has no low bound, and such a range is not limited by its width.
#[must_use]
pub fn get_pseudo_row_count_by_unsigned_int_ranges<'a>(
    ranges: impl Iterator<Item = (&'a Datum, &'a Datum)>,
    table_row_count: f64,
) -> f64 {
    let mut row_count = 0.0;
    for (low, high) in ranges {
        let low = match low {
            Datum::Null | Datum::MinNotNull => 0,
            low => datum_bits(low),
        };
        let high = match high {
            Datum::MaxValue => u64::MAX,
            high => datum_bits(high),
        };
        let mut count = if low == 0 && high == u64::MAX {
            table_row_count
        } else if low == 0 || high == u64::MAX {
            pseudo_less_count(table_row_count)
        } else if low == high {
            1.0
        } else {
            pseudo_between_count(table_row_count)
        };
        if high > low && count > (high - low) as f64 {
            count = (high - low) as f64;
        }
        row_count += count;
    }
    clamp_to_table(row_count, table_row_count)
}

/// Go `getPseudoRowCountByColumnRanges` over each range's low and high bound
/// at one column, compared under that column's collator.
pub fn get_pseudo_row_count_by_column_ranges<'a>(
    ranges: impl Iterator<Item = (&'a Datum, &'a Datum, Collation)>,
    table_row_count: f64,
) -> Result<f64, DatumValueError> {
    let mut row_count = 0.0;
    for (low, high, collation) in ranges {
        row_count += match (low, high) {
            (Datum::Null, Datum::MaxValue) => table_row_count,
            (Datum::MinNotNull, high) => {
                let null_count = pseudo_equal_count(table_row_count);
                if matches!(high, Datum::MaxValue) {
                    table_row_count - null_count
                } else {
                    pseudo_less_count(table_row_count) - null_count
                }
            }
            (_, Datum::MaxValue) => pseudo_less_count(table_row_count),
            // The points of a long IN list are equal without a collation.
            (low, high) if low == high || low.compare(high, collation)?.is_eq() => {
                pseudo_equal_count(table_row_count)
            }
            _ => pseudo_between_count(table_row_count),
        };
    }
    Ok(clamp_to_table(row_count, table_row_count))
}

/// Go `getPseudoRowCountByIndexRanges`. `unique_columns` is Go's `colsLen`;
/// `None` means the index is not unique.
pub fn get_pseudo_row_count_by_index_ranges(
    ranges: &[tidb_ranger::Range],
    table_row_count: f64,
    unique_columns: Option<usize>,
) -> Result<f64, DatumValueError> {
    if table_row_count == 0.0 {
        return Ok(0.0);
    }
    let mut total_count = 0.0;
    for range in ranges {
        let equal_len = range.prefix_equal_len()?;
        if unique_columns == Some(equal_len) && !range.low_exclude && !range.high_exclude {
            total_count += 1.0;
            continue;
        }
        let Some(last) = range.low_val.len().checked_sub(1) else {
            continue;
        };
        let column = equal_len.min(last);
        let bounds = (&range.low_val[column], &range.high_val[column], range.collators[column]);
        let mut count = get_pseudo_row_count_by_column_ranges(std::iter::once(bounds), table_row_count)?;
        // Each equal column before it keeps 1/100 of the rows, "so as to
        // avoid collapsing too fast".
        for _ in 0..column {
            count /= 100.0;
        }
        total_count += count;
    }
    Ok(if total_count > table_row_count {
        table_row_count / PSEUDO_LESS_RATE
    } else {
        total_count
    })
}

/// Which arm of `pseudoSelectivity`'s function-name switch a predicate takes.
///
/// Go switches on `fun.FuncName.L` at `pkg/planner/cardinality/pseudo.go:54`.
/// Only two arms exist; everything else leaves `minFactor` untouched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PseudoFunctionKind {
    /// `ast.EQ`, `ast.NullEQ`, `ast.In`.
    Equality,
    /// `ast.GE`, `ast.GT`, `ast.LE`, `ast.LT`.
    ///
    /// The source carries a `FIXME: To resolve the between case.` here: a
    /// `BETWEEN` that ranger split into `>=` and `<=` charges `1/3` once, not
    /// the `1/40` a bounded range would deserve.
    Ordering,
    /// Any other function name.
    Other,
}


/// One CNF item as `pseudoSelectivity` sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PseudoPredicate {
    /// Not a `*expression.ScalarFunction`, or `getConstantColumnID` returned
    /// `unknownColumnID`. The source `continue`s before the switch, so this
    /// contributes nothing at all.
    Unresolved,
    /// A scalar function over one column and one constant. `column` is `None`
    /// when `coll.GetCol(colID)` returned nil -- note the source updates
    /// `minFactor` for an equality **before** that nil check, so a missing
    /// column still lowers the factor.
    Resolved {
        /// Which switch arm the function name takes.
        kind: PseudoFunctionKind,
        /// The resolved column, or `None` when the collection has no entry.
        column: Option<PseudoColumn>,
    },
}

/// One index as the source's `ForEachIndexImmutable` walk sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PseudoIndex {
    /// Whether `idx.Info.Unique` holds.
    pub unique: bool,
    /// Lowercased index column names, in index order.
    pub column_lower_names: Vec<String>,
}

/// Whole-expression pseudo selectivity, Go `pseudoSelectivity`
/// (`pkg/planner/cardinality/pseudo.go:40-97`).
///
/// `Selectivity` takes this path when there are more than 63 conditions or
/// when the collection has neither column nor index statistics
/// (`selectivity.go:69-73`) -- that is, on tables that have not been analyzed,
/// which is the common case rather than the exotic one.
///
/// Three source behaviors are load-bearing and reproduced exactly:
///
/// * The unique-key shortcut returns `1.0 / RealtimeCount` **immediately**,
///   abandoning every other condition's contribution. Real TiDB confirms it:
///   on a 10000-pseudo-row unanalyzed table, 64 `a != k` conditions estimate
///   8000.00 rows, and the same 64 plus `d = 7` on a `UNIQUE` column estimate
///   1.00.
/// * `minFactor` only ever moves down, and the equality arm charges
///   `1/pseudoEqualRate` even when the column has no statistics entry.
/// * The composite-index check requires **every** index column to appear in
///   `colExists`; a prefix match is not enough. The source's `firstMatch`
///   variable only gates a statistics-load side effect and has no effect on
///   the returned number, so it is not modelled here.
///
/// `selectivity_factor` is the session's `SelectivityFactor` (0.8 by default).
#[must_use]
pub fn pseudo_selectivity(
    predicates: &[PseudoPredicate],
    indexes: &[PseudoIndex],
    realtime_count: i64,
    selectivity_factor: f64,
) -> f64 {
    let mut min_factor = selectivity_factor;
    let mut col_exists: Vec<&str> = Vec::new();

    for predicate in predicates {
        let PseudoPredicate::Resolved { kind, column } = predicate else {
            continue;
        };
        match kind {
            PseudoFunctionKind::Equality => {
                min_factor = tidb_mathutil::math_min(min_factor, 1.0 / PSEUDO_EQUAL_RATE);
                let Some(column) = column else {
                    continue;
                };
                if !col_exists.contains(&column.lower_name.as_str()) {
                    col_exists.push(&column.lower_name);
                }
                if column.unique_key_flag {
                    return 1.0 / realtime_count as f64;
                }
            }
            PseudoFunctionKind::Ordering => {
                min_factor = tidb_mathutil::math_min(min_factor, 1.0 / PSEUDO_LESS_RATE);
            }
            PseudoFunctionKind::Other => {}
        }
    }

    if col_exists.is_empty() {
        return min_factor;
    }

    let has_unique_key = indexes.iter().any(|index| {
        index.unique
            && index
                .column_lower_names
                .iter()
                .all(|name| col_exists.contains(&name.as_str()))
    });

    if has_unique_key {
        return 1.0 / realtime_count as f64;
    }
    min_factor
}

// ---------------------------------------------------------------------------
// The classifier and the `deriveStatsByFilter` assembler (pseudo slice).
// ---------------------------------------------------------------------------

/// Go `getConstantColumnID` + the `fun.FuncName.L` switch of
/// `pseudoSelectivity` (`pseudo.go:47-66`): one CNF item classified.
///
/// A predicate is [`PseudoPredicate::Resolved`] when it is a scalar function
/// over exactly one column and one constant, in either order; everything
/// else is [`PseudoPredicate::Unresolved`] and contributes nothing, exactly
/// as Go `continue`s before the switch.
///
/// `resolve` answers Go's `coll.GetCol(colID)`: the column's lowered name
/// and unique-key flag, or `None` when the collection has no entry — and the
/// source charges an equality's rate BEFORE that nil check, which
/// [`pseudo_selectivity`] reproduces.
pub fn classify_pseudo_predicate(
    expr: &tidb_expr::expression::Expression,
    resolve: &dyn Fn(i64) -> Option<PseudoColumn>,
) -> PseudoPredicate {
    use tidb_expr::expression::Expression;
    let Expression::ScalarFunction(function) = expr else {
        return PseudoPredicate::Unresolved;
    };
    // Go `getConstantColumnID(fun.GetArgs())`: exactly two args, one Column
    // and one Constant, either order.
    let column_id = match function.args.as_slice() {
        [Expression::Column(col), Expression::Constant(_)]
        | [Expression::Constant(_), Expression::Column(col)] => col.unique_id,
        _ => return PseudoPredicate::Unresolved,
    };
    let kind = match function.func_name.lowercase() {
        // `ast.EQ`, `ast.NullEQ`, `ast.In` (`pseudo.go:55`).
        "eq" | "nulleq" | "in" => PseudoFunctionKind::Equality,
        // `ast.GE, ast.GT, ast.LE, ast.LT` (`pseudo.go:60`), with Go's own
        // FIXME about the split BETWEEN.
        "ge" | "gt" | "le" | "lt" => PseudoFunctionKind::Ordering,
        _ => PseudoFunctionKind::Other,
    };
    PseudoPredicate::Resolved {
        kind,
        column: resolve(column_id),
    }
}

/// Go `pseudoSelectivity(sctx, coll, exprs)` over the planner `HistColl`:
/// the branch `Selectivity` takes past 63 conditions or when the collection
/// holds neither columns nor indexes (`selectivity.go:69-73`).
#[must_use]
pub fn hist_coll_pseudo_selectivity(
    hist_coll: &tidb_planner_property::stats_info::HistColl,
    conditions: &[tidb_expr::expression::Expression],
    selectivity_factor: f64,
) -> f64 {
    let resolve = |unique_id: i64| hist_coll.column_info(unique_id);
    let predicates: Vec<PseudoPredicate> = conditions
        .iter()
        .map(|condition| classify_pseudo_predicate(condition, &resolve))
        .collect();
    let indexes: Vec<PseudoIndex> = hist_coll
        .index_infos()
        .iter()
        .map(|info| {
            let info = info.read();
            PseudoIndex {
                unique: info.unique,
                column_lower_names: info
                    .columns
                    .iter_deref()
                    .map(|column| column.read().name.lowercase().to_owned())
                    .collect(),
            }
        })
        .collect();
    pseudo_selectivity(
        &predicates,
        &indexes,
        hist_coll.realtime_count,
        selectivity_factor,
    )
}
