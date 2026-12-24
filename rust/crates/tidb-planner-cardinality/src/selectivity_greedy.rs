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

//! Dependency-closed selectivity-statistics greedy selection.
//!
//! `pkg/planner/cardinality/selectivity.go` chooses the statistics nodes that
//! cover the remaining predicates.  The Go owner receives expression masks
//! and real column/index statistics from the planner; those boundaries are
//! not available in this crate yet.  This leaf keeps only the source's
//! deterministic mask traversal and tie-break rules over caller-owned node
//! metadata.  It does not estimate selectivity, inspect expressions, or
//! mutate a catalog.

/// The source statistics-node kinds, ordered for greedy tie breaking.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatsNodeType {
    /// A secondary index statistics node.
    Index,
    /// A primary-key/handle statistics node.
    PrimaryKey,
    /// A single-column statistics node.
    Column,
}

impl StatsNodeType {
    /// Source `compareType` ordering: columns first, then ordinary indexes,
    /// then primary keys.
    const fn sort_rank(self) -> u8 {
        match self {
            Self::Column => 0,
            Self::Index => 1,
            Self::PrimaryKey => 2,
        }
    }
}

/// Caller-owned metadata for one statistics candidate.
///
/// `mask` uses the same signed 64-bit representation as Go's `StatsNode`.
/// Planner expression extraction remains outside this leaf; callers provide
/// the already-computed mask and source tie-break metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct StatsNode {
    /// Whether this candidate is an index, primary-key, or column node.
    pub node_type: StatsNodeType,
    /// Stable source statistics ID used as the deterministic sort key.
    pub id: i64,
    /// Predicate-coverage bit mask from source expression extraction.
    pub mask: i64,
    /// Estimated selectivity used only as the final tie-break rule.
    pub selectivity: f64,
    /// Number of columns represented by this candidate.
    pub num_cols: usize,
    /// Whether the node only partially covers a DNF predicate.
    pub partial_cover: bool,
    /// Minimum number of access conditions among covered DNF branches.
    pub min_access_conditions_for_dnf: i32,
}

impl StatsNode {
    /// Creates the source-shaped baseline used by simple column/index nodes.
    #[must_use]
    pub const fn new(node_type: StatsNodeType, id: i64, mask: i64, num_cols: usize) -> Self {
        Self {
            node_type,
            id,
            mask,
            selectivity: 0.0,
            num_cols,
            partial_cover: false,
            min_access_conditions_for_dnf: 0,
        }
    }
}

/// Selects non-overlapping statistics candidates using Go's greedy ordering.
///
/// The input slice is sorted in source order (`Column`, `PrimaryKey`,
/// `Index`, then ascending ID), matching `slices.SortFunc`.  Returned values
/// borrow the sorted input, just as Go returns pointers to its `StatsNode`
/// entries.  A candidate is considered once its mask is wholly contained in
/// the still-uncovered mask.  The winner is selected by source priority:
/// node kind, number of newly-covered bits, full-versus-partial DNF cover,
/// minimum DNF access-condition count, fewer columns, then lower selectivity.
#[must_use]
pub fn get_usable_sets_by_greedy(nodes: &mut [StatsNode]) -> Vec<&StatsNode> {
    nodes.sort_by(|left, right| {
        left.node_type
            .sort_rank()
            .cmp(&right.node_type.sort_rank())
            .then_with(|| left.id.cmp(&right.id))
    });

    let mut marked = smallvec::SmallVec::<[bool; 16]>::from_elem(false, nodes.len());
    let mut remaining_mask = i64::MAX;
    let mut selected_indices = Vec::new();

    loop {
        let mut best_index = None;
        let mut best_mask = 0_i64;
        let mut best_cover_count = 0_u32;

        for (index, node) in nodes.iter().enumerate() {
            if marked[index] {
                continue;
            }

            let current_mask = node.mask & remaining_mask;
            if current_mask != node.mask {
                marked[index] = true;
                continue;
            }

            let cover_count = (current_mask as u64).count_ones();
            if cover_count == 0 {
                marked[index] = true;
                continue;
            }

            let is_better = best_index.is_none_or(|best| {
                is_better_choice(node, cover_count, &nodes[best], best_cover_count)
            });
            if is_better {
                best_index = Some(index);
                best_mask = current_mask;
                best_cover_count = cover_count;
            }
        }

        let Some(index) = best_index else {
            break;
        };

        remaining_mask &= !best_mask;
        marked[index] = true;
        selected_indices.push(index);
    }

    selected_indices
        .into_iter()
        .map(|index| &nodes[index])
        .collect()
}

fn is_better_choice(
    candidate: &StatsNode,
    candidate_cover_count: u32,
    current: &StatsNode,
    current_cover_count: u32,
) -> bool {
    // 1. Prefer primary-key or index statistics over a plain column node.
    // This is the source condition `s.Tp != ColType && other.Tp == ColType`.
    if candidate.node_type != StatsNodeType::Column && current.node_type == StatsNodeType::Column {
        return true;
    }

    // 2. Prefer the candidate covering more remaining expressions.
    if candidate_cover_count != current_cover_count {
        return candidate_cover_count > current_cover_count;
    }

    // 3. A full DNF cover is better than a partial cover.
    if candidate.partial_cover != current.partial_cover {
        return !candidate.partial_cover;
    }

    // 4. Prefer the candidate with more minimum access conditions.
    if candidate.min_access_conditions_for_dnf != current.min_access_conditions_for_dnf {
        return candidate.min_access_conditions_for_dnf > current.min_access_conditions_for_dnf;
    }

    // 5. Fewer represented columns are preferred.
    if candidate.num_cols != current.num_cols {
        return candidate.num_cols < current.num_cols;
    }

    // 6. Finally prefer lower selectivity.  A NaN compares false here, like
    // Go's `<` comparison in the source implementation.
    candidate.selectivity < current.selectivity
}

/// What kind of predicate one condition is, for the leftover-condition tail of
/// Go's `Selectivity`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ConditionKind {
    /// A constant that evaluates to NULL or false: it zeroes the result.
    ConstantFalse,
    /// A constant that evaluates to true: it covers itself and changes nothing.
    ConstantTrue,
    /// A disjunction, with the caller's recursive inclusion-exclusion estimate
    /// when it has one (`selectivity.go:327-374`, the `notCoveredDNF` loop).
    ///
    /// `Some(sel)` with a NON-ZERO `sel` is the source's `if selectivity != 0`
    /// arm: it multiplies `ret` and CLEARS the condition's mask bit, so the
    /// condition is covered and never reaches the default-factor tail.
    /// `None` -- and `Some(0.0)`, which is the source's own refusal to believe
    /// a zero -- leaves the condition uncovered for that tail.
    Disjunction(Option<f64>),
    /// `LIKE`/`ILIKE`/`REGEXP`, with the caller's StatsVer2 evaluation when
    /// available. `None` falls back to the session string-match default.
    StringMatch(Option<f64>),
    /// A negated string match, with the same optional StatsVer2 evaluation.
    NegatedStringMatch(Option<f64>),
    /// Anything else, which falls back to the general selectivity factor.
    Other,
}

/// The session defaults the leftover-condition tail multiplies by.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectivityDefaults {
    /// `SelectivityFactor`, Go's 0.8.
    pub selectivity_factor: f64,
    /// `GetStrMatchDefaultSelectivity`.
    pub str_match_default: f64,
    /// `GetNegateStrMatchDefaultSelectivity`.
    pub negate_str_match_default: f64,
    /// Go enables TopN-assisted string-match estimation only when the raw
    /// `tidb_default_string_match_selectivity` variable is zero.
    pub eval_topn_string_match: bool,
    /// Whether estimating an evicted index queues it for asynchronous
    /// statistics loading (Go `IndexStatsIsInvalid`). The executor's eager
    /// precompute runs BEFORE `CollectPredicateColumnsPoint` prunes the index
    /// paths, so it passes `false` and leaves the demand to the pruning rule;
    /// every later estimation keeps Go's `true`.
    pub trigger_load: bool,
    /// Histogram risk settings from the current statement's plan context.
    pub estimator_options: crate::row_count_estimator::EstimatorOptions,
}

impl SelectivityDefaults {
    /// Derives the three defaults from the session's raw
    /// `tidb_default_string_match_selectivity` value.
    ///
    /// `pkg/sessionctx/variable/session.go:3675-3692` reads the raw variable
    /// twice, and both reads have a special case:
    ///
    /// ```text
    /// func (s *SessionVars) GetStrMatchDefaultSelectivity() float64 {
    ///     if s.DefaultStrMatchSelectivity == 0 { return 0.1 }
    ///     return s.DefaultStrMatchSelectivity
    /// }
    /// func (s *SessionVars) GetNegateStrMatchDefaultSelectivity() float64 {
    ///     if s.DefaultStrMatchSelectivity == vardef.DefOptSelectivityFactor { return vardef.DefOptSelectivityFactor }
    ///     return 1 - s.GetStrMatchDefaultSelectivity()
    /// }
    /// ```
    ///
    /// So the shipped default (raw `0`) is **0.1 / 0.9**, not 0.8 / 0.8: only
    /// the explicitly-set value `0.8` makes both sides 0.8, a backward
    /// compatibility carve-out for the era when string matches shared the
    /// general selectivity factor. Real TiDB confirms both arms — on an
    /// unanalyzed table with 10000 pseudo rows, `c LIKE '%a%'` estimates
    /// 1000.00 rows and `c NOT LIKE '%a%'` estimates 9000.00.
    #[must_use]
    pub fn from_session(default_str_match_selectivity: f64, selectivity_factor: f64) -> Self {
        let str_match_default = if default_str_match_selectivity == 0.0 {
            0.1
        } else {
            default_str_match_selectivity
        };
        let negate_str_match_default =
            if default_str_match_selectivity == DEF_OPT_SELECTIVITY_FACTOR {
                DEF_OPT_SELECTIVITY_FACTOR
            } else {
                1.0 - str_match_default
            };
        Self {
            selectivity_factor,
            str_match_default,
            negate_str_match_default,
            eval_topn_string_match: default_str_match_selectivity == 0.0,
            trigger_load: true,
            estimator_options: Default::default(),
        }
    }
}

/// `vardef.DefOptSelectivityFactor`, which is both the default selectivity
/// factor and the backward-compatibility sentinel in
/// `GetNegateStrMatchDefaultSelectivity`.
pub const DEF_OPT_SELECTIVITY_FACTOR: f64 = 0.8;

impl Default for SelectivityDefaults {
    /// The shipped session defaults: `tidb_opt_selectivity_factor = 0.8` and
    /// `tidb_default_string_match_selectivity = 0`, which resolves to 0.1 for
    /// a string match and 0.9 for a negated one.
    fn default() -> Self {
        Self::from_session(0.0, DEF_OPT_SELECTIVITY_FACTOR)
    }
}

/// Combines statistics nodes into one selectivity, Go `Selectivity`'s body
/// after the nodes are built.
///
/// `initial` carries the correlated-column product the source accumulates
/// before node selection. `condition_count` gives the number of CNF items in
/// the order indexed by node masks. `condition` classifies and estimates an
/// item only after greedy coverage leaves it uncovered, matching Go's
/// `notCoveredDNF` and string-match tails. Recursive disjunction and TopN
/// estimates stay with the caller that owns expressions and statistics; no
/// such work is performed for a condition already priced by a statistics node.
#[must_use]
pub fn combine_selectivity(
    nodes: &mut [StatsNode],
    condition_count: usize,
    initial: f64,
    realtime_row_count: i64,
    defaults: SelectivityDefaults,
    mut condition: impl FnMut(usize) -> ConditionKind,
) -> f64 {
    if realtime_row_count == 0 || condition_count == 0 {
        return 1.0;
    }
    let mut ret = initial;
    let mut mask: i64 = if condition_count >= 63 {
        i64::MAX
    } else {
        (1_i64 << condition_count) - 1
    };

    for set in get_usable_sets_by_greedy(nodes) {
        mask &= !set.mask;
        ret *= set.selectivity;
        // A partial DNF cover leaves residual conditions behind, so the
        // source charges the default factor for them on top.
        if set.partial_cover {
            ret *= defaults.selectivity_factor;
        }
    }

    let (mut has_default, mut has_str_match, mut has_negate_str_match) = (false, false, false);
    for index in 0..condition_count {
        if mask & (1_i64 << index) == 0 {
            continue;
        }
        match condition(index) {
            ConditionKind::ConstantFalse => {
                ret *= 0.0;
                mask &= !(1_i64 << index);
            }
            ConditionKind::ConstantTrue => {
                mask &= !(1_i64 << index);
            }
            ConditionKind::StringMatch(Some(selectivity))
            | ConditionKind::NegatedStringMatch(Some(selectivity)) => {
                ret *= selectivity;
                mask &= !(1_i64 << index);
            }
            ConditionKind::StringMatch(None) => has_str_match = true,
            ConditionKind::NegatedStringMatch(None) => has_negate_str_match = true,
            // `selectivity.go:369-373`: a DNF the caller could estimate covers
            // itself, unless the estimate came out exactly zero.
            ConditionKind::Disjunction(Some(selectivity)) if selectivity != 0.0 => {
                ret *= selectivity;
                mask &= !(1_i64 << index);
            }
            ConditionKind::Disjunction(_) | ConditionKind::Other => has_default = true,
        }
    }

    if mask > 0 {
        let mut min_selectivity = 1.0_f64;
        if has_default {
            min_selectivity = min_selectivity.min(defaults.selectivity_factor);
        }
        if has_str_match {
            min_selectivity = min_selectivity.min(defaults.str_match_default);
        }
        if has_negate_str_match {
            min_selectivity = min_selectivity.min(defaults.negate_str_match_default);
        }
        ret *= min_selectivity;
    }

    // The source never lets a selectivity fall below one row.
    ret.max(1.0 / realtime_row_count as f64)
}

/// One index prefix column's cross-validation input.
///
/// `None` stands for the source's `ColumnStatsIsInvalid(col, ...)` arm, which
/// `continue`s without touching either accumulator. `Some(rows)` is the
/// already-computed `getColumnRowCount` estimate for the point range built
/// from that column's slot of the index point range.
pub type CrossValidationColumn = Option<f64>;

/// Cross-validates a multi-column equality estimate against the per-column
/// statistics, Go `crossValidationSelectivity`
/// (`pkg/planner/cardinality/selectivity.go:1173`).
///
/// Returns `(minRowCount, crossValidationSelectivity)` in the source's order.
///
/// Two source shapes are deliberately preserved rather than smoothed over:
///
/// * `minRowCount` starts at `math.MaxFloat64` and is **not** reset when every
///   column is skipped. The caller at `selectivity.go:1102-1110` compares
///   `minRowCount < idxCount`; an all-skipped run therefore always takes the
///   `idxCount / idx.TotalRowCount()` branch, which is the intended fallback.
/// * The per-column ratio is `rowCount / totalRowCount` with **no clamp**. When
///   the index's `TotalRowCount()` is 0 the source produces `Inf` or `NaN` and
///   propagates it; adding a guard here would change which branch the caller
///   takes, so the raw division is kept.
///
/// `used_cols_len` reproduces the source's `if i >= usedColsLen { break }`,
/// which stops at the equality-covered prefix rather than the whole index.
#[must_use]
pub fn cross_validation_selectivity(
    columns: &[CrossValidationColumn],
    used_cols_len: usize,
    index_total_row_count: f64,
) -> (f64, f64) {
    let mut min_row_count = f64::MAX;
    let mut cross_validation_selectivity = 1.0_f64;

    for (index, column) in columns.iter().enumerate() {
        if index >= used_cols_len {
            break;
        }
        let Some(row_count) = *column else {
            continue;
        };
        cross_validation_selectivity *= row_count / index_total_row_count;
        if row_count < min_row_count {
            min_row_count = row_count;
        }
    }

    (min_row_count, cross_validation_selectivity)
}
