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

//! Go's physical join enumeration under a required property.
//!
//! The production recursive search is [`dispatch::find_best_task`], which
//! operates directly on the shared [`LogicalPlan`] and [`PhysicalPlan`](tidb_planner_core_operator_physicalop::PhysicalPlan)
//! trees. This parent module retains only the join candidate/property rules
//! that dispatch consumes. The former reduced candidate tree, duplicate
//! recursive cost search, and executor-facing decision tree were removed
//! once the shared planner became the production authority.
//!
//! # The rule table, read off the source
//!
//! For a `LogicalJoin` under a required property `prop` on a root task, with
//! no MPP:
//!
//! | candidate | emitted when | child properties |
//! | --- | --- | --- |
//! | `PhysicalHashJoin` | `prop.SortItems` is EMPTY, and only then -- `getHashJoins` opens with "hash join doesn't promise any orders" and returns nothing otherwise | both empty |
//! | `PhysicalMergeJoin` | some `LeftProperties` entry covers ALL left join keys, the matching right keys are a `RightProperties` prefix, and (`prop` empty, or `prop` is compatible with the left or the right keys and all one direction) | left: the left join keys; right: the right join keys |
//! | enforced `PhysicalMergeJoin` (`Sort` under each side) | a `MERGE_JOIN` hint. NEVER in an unhinted enumeration | both join-key orders, with enforcers enabled |
//! | `PhysicalIndexJoin` / `PhysicalIndexHashJoin` | every `prop` column comes from the OUTER child's schema and `prop` is all one direction; two outer sides for an inner join, one for an outer join; times `TableRangeScan` and index | outer: `prop.SortItems` PRESERVED; inner: empty plus the index-join runtime prop |
//!
//! and the enforcer branch of `findBestTask` runs only when
//! `prop.CanAddEnforcer`, which for a join reached through a parent
//! `PhysicalMergeJoin`'s child property is FALSE -- `tryToGetChildReqProp`
//! builds it with `property.NewPhysicalProperty(..., enforced: false)`. The
//! other trigger, `!hintWorksWithProp`, cannot fire on an unhinted join:
//! `exhaustPhysicalPlans4LogicalJoin` returns `hintCanWork = true` whenever
//! `p.PreferJoinType == 0`.
//!
//! Three consequences are load-bearing:
//!
//! * under a non-empty order property a join has NO hash-join candidate, so
//!   the comparison the corpus appeared to demand never happens at that site;
//! * an index join under such a property re-plans its OUTER side under the
//!   SAME property, which is what keeps the parent merge joins alive;
//! * the `Sort`-enforced merge join that would be cheaper on some statements
//!   is unreachable without a hint, so reproducing Go's CHOICE and minimising
//!   Go's COST are different objectives -- fidelity is the objective here.
//!
use tidb_expr::column::Column;
use tidb_planner_core_base::{LogicalJoinType, PlanError};
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::IndexJoinKind;
use tidb_planner_property::{PhysicalProperty, SortItem, TaskType};

/// `tryToEnumerateIndexJoin`: which side may be the OUTER one.
///
/// An index join reads its inner side once per outer row, so a preserved
/// side can never be the inner one.
#[must_use]
pub const fn index_join_outer_sides(join_type: LogicalJoinType) -> &'static [usize] {
    match join_type {
        LogicalJoinType::Inner => &[0, 1],
        LogicalJoinType::Semi
        | LogicalJoinType::AntiSemi
        | LogicalJoinType::LeftOuterSemi
        | LogicalJoinType::AntiLeftOuterSemi
        | LogicalJoinType::LeftOuter => &[0],
        LogicalJoinType::RightOuter => &[1],
        // Go master: a full outer join enumerates root hash joins only.
        LogicalJoinType::FullOuter => &[],
    }
}

/// One `(inner_idx, use_outer_to_build)` hash-join shape.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HashJoinShape {
    /// `BasePhysicalJoin.InnerChildIdx`.
    pub inner_idx: usize,
    /// `PhysicalHashJoin.UseOuterToBuild`.
    pub use_outer_to_build: bool,
}

/// The physical alternatives one enumerated candidate stands for.
#[derive(Clone, Debug)]
pub enum JoinStrategy {
    /// `getHashJoin(ge, p, prop, inner_idx, use_outer_to_build)`.
    Hash(HashJoinShape),
    /// One `PhysicalMergeJoin` from one `LeftProperties` entry.
    Merge {
        /// The left keys this candidate joins on, in the child's order.
        left_keys: Vec<Column>,
        /// The right keys, in the matching order.
        right_keys: Vec<Column>,
        /// `PhysicalMergeJoin.Desc`, which is `prop.AllSameOrder()`'s answer.
        desc: bool,
    },
    /// `constructIndexJoinStatic` / `constructIndexHashJoinStatic`.
    Index {
        /// Which child drives, and is read once.
        outer_idx: usize,
        /// `IndexJoinRuntimeProp.TableRangeScan`: the clustered handle rather
        /// than a secondary index.
        table_range_scan: bool,
        /// Which executor, which decides the cost formula's build term.
        kind: IndexJoinKind,
        /// `PhysicalIndexHashJoin.KeepOuterOrder`: `!prop.IsSortItemEmpty()`.
        keep_outer_order: bool,
    },
}

/// One enumerated physical candidate together with the properties it demands
/// of its children -- Go's `pp` plus `pp.GetChildReqProps(j)`.
#[derive(Clone, Debug)]
pub struct EnumeratedJoin {
    /// What the candidate is.
    pub strategy: JoinStrategy,
    /// `GetChildReqProps(0)` and `GetChildReqProps(1)`.
    pub child_props: [PhysicalProperty; 2],
    /// `PhysicalProperty.IndexJoinProp` on each child, which this port carries
    /// beside the property rather than inside it -- see [`LeafRole`].
    pub child_roles: [LeafRole; 2],
    /// Go constructed the candidate (its plan id is spent) but returns the
    /// enumeration without it: the hash joins built before a `MERGE_JOIN`
    /// hint returns the merge joins alone.
    pub discarded: bool,
}

/// A `LogicalJoin` reduced to what the enumeration reads about it.
#[derive(Clone, Debug)]
pub struct LogicalJoin {
    /// `p.JoinType`.
    pub join_type: LogicalJoinType,
    /// `p.GetJoinKeys()`'s left half.
    pub left_keys: Vec<Column>,
    /// `p.GetJoinKeys()`'s right half, positionally paired with `left_keys`.
    pub right_keys: Vec<Column>,
    /// The left child's output columns, by `UniqueID`.
    pub left_schema: Vec<i64>,
    /// The right child's output columns, by `UniqueID`.
    pub right_schema: Vec<i64>,
    /// `p.LeftProperties`: every column order the LEFT child can provide.
    pub left_properties: Vec<Vec<Column>>,
    /// `p.RightProperties`.
    pub right_properties: Vec<Vec<Column>>,
    /// `p.PreferJoinType&PreferMergeJoin > 0`.
    ///
    /// A forced merge join differs from an ordinary merge candidate in one
    /// load-bearing way: each child property permits a Sort enforcer. That is
    /// how `getEnforcedMergeJoin` remains buildable when neither access path
    /// already provides the join-key order.
    pub force_merge: bool,
    /// `p.PreferJoinType&PreferNoMergeJoin > 0`: NO_MERGE_JOIN, which vetoes
    /// every merge candidate unless MERGE_JOIN names the same join.
    pub no_merge: bool,
    /// `GetJoinKeys()`'s `hasNullEQ`: some key is `<=>`.
    ///
    /// Go refuses BOTH merge-join forms for it — `GetMergeJoin`
    /// (`physical_merge_join.go:70`) and `getEnforcedMergeJoin` (`:150`),
    /// each under the same `TODO: support null equal join keys for merge
    /// join`.
    pub has_null_eq: bool,
    /// Whether some join key's type is ENUM or SET.
    ///
    /// Go `GetMergeJoin` returns nil for these before anything else
    /// (`physical_merge_join.go:57-66`, issues 24473/25669: merge join
    /// conflicts with index order for them). `getEnforcedMergeJoin` is
    /// called only at the end of `GetMergeJoin`, past that return, so a
    /// MERGE_JOIN hint gets no merge join either.
    pub keys_contain_enum_or_set: bool,
    /// Whether the join carries null-aware equality keys (Go
    /// `LogicalJoin.NAEQConditions`); `CanUseHashJoinV2` refuses them.
    pub has_na_keys: bool,
    /// Go `checkJoinKeyCollation`, per key pair: both keys are strings whose
    /// charset or collation differ, so their children sort differently and a
    /// merge join cannot use the pair as a key.
    pub key_collation_conflicts: Vec<bool>,
}

/// Which parent an access path answers to.
///
/// Go carries this as `PhysicalProperty.IndexJoinProp`: a non-nil one makes
/// `DataSource.findBestTask` answer with
/// `buildDataSource2IndexScanByIndexJoinProp` /
/// `buildDataSource2TableScanByIndexJoinProp` -- a RANGE scan built from the
/// outer join keys -- instead of an ordinary access path. The two answers are
/// different plans with different row counts, so they are different
/// alternatives here rather than one plan read two ways.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeafRole {
    /// An ordinary access path, which any parent may read.
    Plain,
    /// The INNER side of an index join, costed for ONE outer row.
    IndexJoinProbe {
        /// `IndexJoinRuntimeProp.TableRangeScan`: the clustered handle rather
        /// than a secondary index.
        table_range_scan: bool,
    },
}

/// `util.GetMaxSortPrefix(sort_cols, all_cols)`: each sort column's offset in
/// `all_cols`, stopping at the first one that is not there.
#[must_use]
pub fn max_sort_prefix(sort_cols: &[Column], all_cols: &[Column]) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(sort_cols.len());
    for col in sort_cols {
        let Some(offset) = all_cols
            .iter()
            .position(|candidate| candidate.unique_id == col.unique_id)
        else {
            return offsets;
        };
        offsets.push(offset);
    }
    offsets
}

/// `findMaxPrefixLen(candidates, keys)`: the longest prefix of `keys` any
/// candidate order starts with.
#[must_use]
pub fn max_prefix_len(candidates: &[Vec<Column>], keys: &[Column]) -> usize {
    candidates
        .iter()
        .map(|candidate| {
            keys.iter()
                .zip(candidate)
                .take_while(|(key, col)| key.unique_id == col.unique_id)
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// Go `isSortPropCompatibleWithJoinKeys`: leading join keys fixed to a
/// single value (`constant_cols`) can be skipped when matching the required
/// order.
#[must_use]
pub fn sort_prop_compatible_with_join_keys(
    sort_items: &[SortItem],
    join_keys: &[Column],
    constant_cols: &tidb_intset::FastIntSet,
) -> bool {
    let mut key_pos = 0;
    for item in sort_items {
        let mut matched = false;
        while key_pos < join_keys.len() {
            if item.col.unique_id == join_keys[key_pos].unique_id {
                key_pos += 1;
                matched = true;
                break;
            }
            if constant_cols.has(join_keys[key_pos].unique_id) {
                key_pos += 1;
                continue;
            }
            return false;
        }
        if !matched {
            return false;
        }
    }
    true
}

/// The child properties `PhysicalMergeJoin.tryToGetChildReqProp` builds, or
/// `None` when the merge join cannot satisfy `prop` at all.
/// `get_constant_cols` returns the join's constant columns; it is only
/// called when `prop` has sort items.
fn merge_join_child_props(
    join_type: LogicalJoinType,
    left_keys: &[Column],
    right_keys: &[Column],
    prop: &PhysicalProperty,
    get_constant_cols: &dyn Fn() -> tidb_intset::FastIntSet,
) -> Option<[PhysicalProperty; 2]> {
    let (all, desc) = prop.all_same_order();
    if !prop.is_sort_item_empty() {
        if !all {
            return None;
        }
        let constant_cols = get_constant_cols();
        let match_left =
            sort_prop_compatible_with_join_keys(&prop.sort_items, left_keys, &constant_cols);
        let match_right =
            sort_prop_compatible_with_join_keys(&prop.sort_items, right_keys, &constant_cols);
        if !match_left && !match_right {
            return None;
        }
        if match_right && join_type == LogicalJoinType::LeftOuter {
            return None;
        }
        if match_left && join_type == LogicalJoinType::RightOuter {
            return None;
        }
    }
    let child_prop = |keys| {
        let mut child = PhysicalProperty::new(TaskType::Root, keys, desc, f64::MAX, false);
        child.cte_producer_status = prop.cte_producer_status;
        child.no_cop_push_down = prop.no_cop_push_down;
        child
    };
    Some([child_prop(left_keys), child_prop(right_keys)])
}

/// Go `getHashJoins`: shared build-side enumeration after resolving hints
/// and whether the selected runtime supports building a semi join's outer side.
pub(crate) fn get_hash_joins(
    join_type: LogicalJoinType,
    force_left: bool,
    force_right: bool,
    semi_outer_build: bool,
) -> Vec<HashJoinShape> {
    let shape = |inner_idx, use_outer_to_build| HashJoinShape {
        inner_idx,
        use_outer_to_build,
    };
    let shapes = match join_type {
        // Hash join v1 for a semi join builds the right side only.
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi if semi_outer_build => {
            vec![shape(1, false), shape(1, true)]
        }
        LogicalJoinType::Semi
        | LogicalJoinType::AntiSemi
        | LogicalJoinType::LeftOuterSemi
        | LogicalJoinType::AntiLeftOuterSemi => vec![shape(1, false)],
        LogicalJoinType::LeftOuter => vec![shape(1, false), shape(1, true)],
        LogicalJoinType::RightOuter => vec![shape(0, true), shape(0, false)],
        LogicalJoinType::Inner => vec![shape(1, false), shape(0, false)],
        // Go master: "For full outer join in the root phase, always use the
        // regular hash join probe path. Build side is still chosen by cost /
        // hints."
        LogicalJoinType::FullOuter => vec![shape(1, false), shape(0, false)],
    };
    shapes
        .into_iter()
        .filter(|shape| {
            let left_build = (shape.inner_idx == 0) != shape.use_outer_to_build;
            (!force_left || left_build) && (!force_right || !left_build)
        })
        .collect()
}

/// Go `getHashJoins`' hint resolution, once per enumeration of a join under a
/// property hash joins can serve: the build side HASH_JOIN_BUILD /
/// HASH_JOIN_PROBE force after Go drops conflicting or unsupported ones
/// (warning for each), whether the hash family is forced, and
/// `ShouldSkipHashJoin`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HashJoinHints {
    pub(crate) force_left: bool,
    pub(crate) force_right: bool,
    /// Go `forced`: HASH_JOIN, or a build side still forced.
    pub(crate) forced: bool,
    /// Go `ShouldSkipHashJoin`: NO_HASH_JOIN or `tidb_opt_enable_hash_join`
    /// off. A forced family is kept anyway, with a warning.
    pub(crate) skip: bool,
}

pub(crate) fn resolve_hash_join_hints(
    join: &LogicalJoin,
    prefer_join_type: u32,
    use_hash_join_v2: bool,
    disable_hash_join: bool,
    warn: &mut dyn FnMut(String),
) -> HashJoinHints {
    use tidb_hint::join_hint_flags as hint;
    let mut force_left = prefer_join_type & (hint::LEFT_AS_HJ_BUILD | hint::RIGHT_AS_HJ_PROBE) != 0;
    let mut force_right =
        prefer_join_type & (hint::RIGHT_AS_HJ_BUILD | hint::LEFT_AS_HJ_PROBE) != 0;
    if force_left && force_right {
        warn(
            "Conflicting HASH_JOIN_BUILD and HASH_JOIN_PROBE hints detected. \
             Both sides cannot be specified to use the same table. Please review the hints"
                .to_owned(),
        );
        force_left = false;
        force_right = false;
    }
    let join_type_name =
        tidb_planner_core_operator_logicalop::LogicalJoin::join_type_name(join.join_type);
    match join.join_type {
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi
            if !semi_outer_build(join, use_hash_join_v2) && (force_left || force_right) =>
        {
            warn(format!(
                "The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for {join_type_name} \
                 with hash join version 1. Please remove these hints"
            ));
            force_left = false;
            force_right = false;
        }
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
            if force_left || force_right =>
        {
            warn(format!(
                "HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for {join_type_name} \
                 because the build side is fixed. Please remove these hints"
            ));
            force_left = false;
            force_right = false;
        }
        _ => {}
    }
    let forced = prefer_join_type & hint::HASH_JOIN != 0 || force_left || force_right;
    let skip = prefer_join_type & hint::NO_HASH_JOIN != 0 || disable_hash_join;
    if forced && skip {
        warn(
            "A conflict between the HASH_JOIN hint and the NO_HASH_JOIN hint, \
             or the tidb_opt_enable_hash_join system variable, the HASH_JOIN hint will take precedence."
                .to_owned(),
        );
    }
    HashJoinHints {
        force_left,
        force_right,
        forced,
        skip,
    }
}

/// Go `CanUseHashJoinV2` under `UseHashJoinV2`: whether a semi or anti-semi
/// join may also build its outer side (equality keys present, none
/// null-safe, no null-aware keys). Go's non-GA gate is
/// `UseHashJoinV2ForNonGAJoin`, flipped to true in its `init()`.
fn semi_outer_build(join: &LogicalJoin, use_hash_join_v2: bool) -> bool {
    use_hash_join_v2 && !join.left_keys.is_empty() && !join.has_null_eq && !join.has_na_keys
}

/// `exhaustPhysicalPlans4LogicalJoin` for a root task with no hints: every
/// physical candidate this join may become UNDER `prop`, in Go's enumeration
/// order -- merge joins, then index joins, then hash joins.
///
/// The order is not cosmetic: `compareTaskCost` replaces the incumbent only on
/// a strict `<`, so an exact tie is broken by whichever candidate Go reached
/// first.
#[must_use]
pub fn exhaust_join(
    join: &LogicalJoin,
    prop: &PhysicalProperty,
    use_hash_join_v2: bool,
    hash_force: (bool, bool),
    skip_hash_join: bool,
    forced_hash: bool,
    index_join_scan_ratio_pruned: [bool; 2],
    get_constant_cols: &dyn Fn() -> tidb_intset::FastIntSet,
) -> Vec<EnumeratedJoin> {
    // Go `exhaustPhysicalPlans4LogicalJoin`: `if !p.IsNAAJ() && prop.IndexJoinProp
    // == nil { ...generate merge join and index join... }` -- merge join and
    // index join are enumerated ONLY when the join is neither a null-aware
    // anti-join (`updateEQCond`'s NAAJ conversion moved its equality into
    // `NAEQConditions`) nor itself inside an index-join probe. Each hash
    // candidate forwards `IndexJoinProp` through one child so the eventual
    // data source can return `IndexJoinInfo`; a NAAJ's null-aware hash build
    // and probe reads `na_eq_conditions` directly off the original operator.
    // Go master: "Non-MPP full outer join keeps the phase-1 restriction:
    // root HashJoin v1 only."
    if join.join_type == LogicalJoinType::FullOuter {
        return hash_join_candidates(join, prop, use_hash_join_v2, hash_force);
    }
    if prop.index_join_prop.is_some() || join.has_na_keys {
        return hash_join_candidates(join, prop, use_hash_join_v2, hash_force);
    }
    // Go builds the hash joins FIRST (`getHashJoins`), and a forced hash
    // hint returns them before any merge or index join exists.
    let hashes = hash_join_candidates(join, prop, use_hash_join_v2, hash_force);
    if forced_hash && !hashes.is_empty() {
        return hashes;
    }
    // Go `GetMergeJoin`: the naturally ordered candidates; then NO_MERGE_JOIN
    // vetoes them all unless MERGE_JOIN names the same join (the caller warns
    // that NO_MERGE_JOIN is ignored); then the enforced candidate under
    // MERGE_JOIN, or when `ShouldSkipHashJoin` ("generate as many other types
    // of join as possible to avoid 'cant-find-plan' error").
    // Both up-front refusals of `GetMergeJoin` (ENUM/SET keys, then null-eq
    // keys) return before its enforced candidate is considered.
    let mut out = Vec::new();
    if !join.keys_contain_enum_or_set && !join.has_null_eq {
        let mut natural = merge_join_candidates(join, prop, get_constant_cols);
        if join.no_merge && !join.force_merge {
            // Go builds the natural merge joins, then `NO_MERGE_JOIN` returns
            // none of them (and no enforced one).
            for candidate in &mut natural {
                candidate.discarded = true;
            }
            out.extend(natural);
        } else {
            out.extend(natural);
            if join.force_merge || skip_hash_join {
                out.extend(enforced_merge_join_candidates(join, prop));
            }
        }
    }
    if join.force_merge && !out.is_empty() {
        // The merge joins are returned alone, after the hash joins above were
        // already constructed.
        let mut spent = hashes;
        for hash in &mut spent {
            hash.discarded = true;
        }
        spent.extend(out);
        return spent;
    }
    // Go `enableRatioPrune := len(hashJoins) > 0 && !hasForceIndexJoinFamilyHint(p)`
    // (the hint half is in `index_join_scan_ratio_pruned`).
    let pruned = if hashes.is_empty() {
        [false; 2]
    } else {
        index_join_scan_ratio_pruned
    };
    out.extend(index_join_candidates(join, prop, pruned));
    out.extend(hashes);
    out
}

/// Go `indexJoinPruneMinProbeRows` / `indexJoinPruneMinBuildRows`.
const INDEX_JOIN_PRUNE_MIN_PROBE_ROWS: f64 = 100_000.0;
const INDEX_JOIN_PRUNE_MIN_BUILD_ROWS: f64 = 100.0;

/// Go `shouldPruneIndexJoinByScanRatio`: an index join whose scan volume
/// (`buildRows + buildRows*probeRowsOne`) reaches `threshold` times a hash
/// join's (`buildRows + innerFullScanRows`) is not enumerated, once both
/// sides have real statistics and the inputs are past Go's minimal gates.
pub(crate) fn should_prune_index_join_by_scan_ratio(
    threshold: f64,
    build_rows: f64,
    probe_rows_one: f64,
    build: Option<&tidb_planner_property::stats_info::StatsInfo>,
    probe: Option<&tidb_planner_property::stats_info::StatsInfo>,
) -> bool {
    use tidb_planner_property::stats_info::HistCollExt as _;
    if threshold <= 0.0 || build_rows < INDEX_JOIN_PRUNE_MIN_BUILD_ROWS {
        return false;
    }
    // Go `hasPseudoStatsForIndexJoinPrune`.
    let pseudo = |stats: Option<&tidb_planner_property::stats_info::StatsInfo>| {
        stats
            .and_then(|stats| stats.hist_coll())
            .is_none_or(|coll| coll.pseudo())
    };
    if pseudo(build) || pseudo(probe) {
        return false;
    }
    // Go `getProbeFullScanRowsForIndexJoinPrune`.
    let inner_full_scan_rows = probe
        .and_then(|stats| stats.hist_coll())
        .map_or(0.0, |coll| coll.realtime_count().max(0) as f64);
    if inner_full_scan_rows <= 0.0 {
        return false;
    }
    let index_join_probe_rows = build_rows * probe_rows_one;
    if index_join_probe_rows < INDEX_JOIN_PRUNE_MIN_PROBE_ROWS {
        return false;
    }
    let index_join_scan_rows = build_rows + index_join_probe_rows;
    let hash_join_scan_rows = build_rows + inner_full_scan_rows;
    if hash_join_scan_rows <= 0.0 {
        return false;
    }
    index_join_scan_rows / hash_join_scan_rows >= threshold
}

/// `getEnforcedMergeJoin`: reorder the join keys so a required output order
/// is their prefix, then let both children add Sort enforcers.
fn enforced_merge_join_candidates(
    join: &LogicalJoin,
    prop: &PhysicalProperty,
) -> Vec<EnumeratedJoin> {
    // `getEnforcedMergeJoin` refuses null-eq keys itself
    // (`physical_merge_join.go:150`); ENUM/SET keys never reach it, because
    // `GetMergeJoin`, its only caller, has already returned for them.
    if join.has_null_eq || join.keys_contain_enum_or_set {
        return Vec::new();
    }
    // No keys at all is still a candidate: Go builds the keyless (cartesian)
    // merge join a hint leaves as the only choice.
    if join.left_keys.len() != join.right_keys.len() {
        return Vec::new();
    }
    let (all, desc) = prop.all_same_order();
    if !all {
        return Vec::new();
    }

    let mut offsets = Vec::with_capacity(join.left_keys.len());
    for item in &prop.sort_items {
        let left_at = join
            .left_keys
            .iter()
            .position(|key| key.unique_id == item.col.unique_id);
        let right_at = join
            .right_keys
            .iter()
            .position(|key| key.unique_id == item.col.unique_id);
        let Some(at) = left_at.or(right_at) else {
            return Vec::new();
        };
        if join.join_type == LogicalJoinType::LeftOuter && right_at.is_some() {
            return Vec::new();
        }
        if join.join_type == LogicalJoinType::RightOuter && left_at.is_some() {
            return Vec::new();
        }
        if !offsets.contains(&at) {
            offsets.push(at);
        }
    }
    for at in 0..join.left_keys.len() {
        if !offsets.contains(&at) {
            offsets.push(at);
        }
    }
    let mut left_keys: Vec<Column> = offsets
        .iter()
        .map(|at| join.left_keys[*at].clone())
        .collect();
    let mut right_keys: Vec<Column> = offsets
        .iter()
        .map(|at| join.right_keys[*at].clone())
        .collect();
    // Go `checkJoinKeyCollation` (`physical_merge_join.go:200`): conflicting
    // collations leave the join with no keys; its equal conditions become
    // other conditions when the plan is materialized.
    if offsets.iter().any(|at| {
        join.key_collation_conflicts
            .get(*at)
            .copied()
            .unwrap_or(false)
    }) {
        left_keys.clear();
        right_keys.clear();
    }
    let child_prop = |keys: &[Column]| PhysicalProperty {
        sort_items: keys
            .iter()
            .map(|col| SortItem::new(col.clone(), desc))
            .collect(),
        task_tp: TaskType::Root,
        expected_cnt: f64::MAX,
        can_add_enforcer: true,
        no_cop_push_down: prop.no_cop_push_down,
        mpp_partition_cols: Vec::new(),
        mpp_partition_tp: Default::default(),
        sort_items_for_partition: Vec::new(),
        cte_producer_status: prop.cte_producer_status,
        vector_prop: Default::default(),
        advisory_sort_items: Vec::new(),
        index_join_prop: None,
        partial_order_info: None,
        skip_scan_info: None,
    };
    vec![EnumeratedJoin {
        strategy: JoinStrategy::Merge {
            left_keys: left_keys.clone(),
            right_keys: right_keys.clone(),
            desc,
        },
        child_props: [child_prop(&left_keys), child_prop(&right_keys)],
        child_roles: [LeafRole::Plain, LeafRole::Plain],
        discarded: false,
    }]
}

/// `physicalop.GetMergeJoin` without the enforced branch, which
/// `getEnforcedMergeJoin` reaches only under a `MERGE_JOIN` hint or with hash
/// join disabled.
fn merge_join_candidates(
    join: &LogicalJoin,
    prop: &PhysicalProperty,
    get_constant_cols: &dyn Fn() -> tidb_intset::FastIntSet,
) -> Vec<EnumeratedJoin> {
    // `GetMergeJoin`'s two up-front refusals, in Go's order: ENUM/SET keys
    // (`physical_merge_join.go:57-66`), then null-eq keys (`:70`).
    if join.keys_contain_enum_or_set || join.has_null_eq {
        return Vec::new();
    }
    let mut out = Vec::new();
    for lhs_property in &join.left_properties {
        let offsets = max_sort_prefix(lhs_property, &join.left_keys);
        if offsets.len() < join.left_keys.len() || join.left_keys.is_empty() {
            continue;
        }
        let left_keys: Vec<Column> = lhs_property[..offsets.len()].to_vec();
        let right_keys: Vec<Column> = offsets
            .iter()
            .map(|at| join.right_keys[*at].clone())
            .collect();
        let prefix_len = max_prefix_len(&join.right_properties, &right_keys);
        if prefix_len < offsets.len() || prefix_len == 0 {
            continue;
        }
        let left_keys = left_keys[..prefix_len].to_vec();
        let right_keys = right_keys[..prefix_len].to_vec();
        // Go `checkJoinKeyCollation` (`physical_merge_join.go:98`).
        if offsets[..prefix_len].iter().any(|at| {
            join.key_collation_conflicts
                .get(*at)
                .copied()
                .unwrap_or(false)
        }) {
            continue;
        }
        let (_, desc) = prop.all_same_order();
        // Go `GetMergeJoin` `Init`s the join (spending its plan id) BEFORE
        // `tryToGetChildReqProp`, which may then refuse it.
        let child_props = merge_join_child_props(
            join.join_type,
            &left_keys,
            &right_keys,
            prop,
            get_constant_cols,
        );
        let discarded = child_props.is_none();
        out.push(EnumeratedJoin {
            strategy: JoinStrategy::Merge {
                left_keys,
                right_keys,
                desc,
            },
            child_props: child_props
                .unwrap_or_else(|| [PhysicalProperty::default(), PhysicalProperty::default()]),
            child_roles: [LeafRole::Plain, LeafRole::Plain],
            discarded,
        });
    }
    out
}

/// `tryToEnumerateIndexJoin` -> `enumerateIndexJoinByOuterIdx`.
fn index_join_candidates(
    join: &LogicalJoin,
    prop: &PhysicalProperty,
    scan_ratio_pruned: [bool; 2],
) -> Vec<EnumeratedJoin> {
    let mut out = Vec::new();
    let (all, _) = prop.all_same_order();
    if !all {
        return out;
    }
    for outer_idx in index_join_outer_sides(join.join_type).iter().copied() {
        if scan_ratio_pruned[outer_idx] {
            continue;
        }
        let outer_schema = if outer_idx == 0 {
            &join.left_schema
        } else {
            &join.right_schema
        };
        // `prop.AllColsFromSchema(outerSchema)`: an index join cannot promise
        // an order over a column the inner side owns.
        if !prop
            .sort_items
            .iter()
            .all(|item| outer_schema.contains(&item.col.unique_id))
        {
            continue;
        }
        // Go enumerates both probe families here. The inner DataSource later
        // decides whether its paths can use the runtime keys, including a
        // usable leading subset; provided sort orders cannot decide that.
        let mut child_props = [PhysicalProperty::default(), PhysicalProperty::default()];
        // The OUTER side is re-planned under the SAME property. This is the
        // line that keeps a parent merge join alive above an index join.
        child_props[outer_idx] = PhysicalProperty {
            sort_items: prop.sort_items.clone(),
            task_tp: TaskType::Root,
            expected_cnt: prop.expected_cnt,
            can_add_enforcer: false,
            no_cop_push_down: prop.no_cop_push_down,
            mpp_partition_cols: Vec::new(),
            mpp_partition_tp: Default::default(),
            sort_items_for_partition: Vec::new(),
            cte_producer_status: prop.cte_producer_status,
            vector_prop: Default::default(),
            advisory_sort_items: Vec::new(),
            index_join_prop: None,
            partial_order_info: prop.partial_order_info.clone(),
            skip_scan_info: None,
        };
        child_props[1 - outer_idx] = PhysicalProperty {
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        // The inner side is planned under an empty property plus the index-join
        // runtime prop, which this port carries as the strategy's own
        // `table_range_scan` flag rather than as a property field.
        //
        // The candidate ORDER mirrors Go `enumerateIndexJoinByOuterIdx`
        // (exhaust_physical_plans.go:524): every IndexJoin variant first, then
        // every IndexHashJoin variant. Ties are broken toward the incumbent
        // (strict-less comparison), so a reordered enumeration silently flips
        // ties to the hash variant (q50 chose IndexHashJoin where go master
        // kept IndexJoin).
        for (kind, table_range_scan) in [
            (IndexJoinKind::IndexJoin, true),
            (IndexJoinKind::IndexJoin, false),
            (IndexJoinKind::IndexHashJoin, true),
            (IndexJoinKind::IndexHashJoin, false),
        ] {
            let mut child_roles = [LeafRole::Plain, LeafRole::Plain];
            child_roles[1 - outer_idx] = LeafRole::IndexJoinProbe { table_range_scan };
            out.push(EnumeratedJoin {
                strategy: JoinStrategy::Index {
                    outer_idx,
                    table_range_scan,
                    kind,
                    keep_outer_order: !prop.is_sort_item_empty(),
                },
                child_props: child_props.clone(),
                child_roles,
                discarded: false,
            });
        }
    }
    out
}

/// `getHashJoins`, whose first line is the whole rule: "hash join doesn't
/// promise any orders".
fn hash_join_candidates(
    join: &LogicalJoin,
    prop: &PhysicalProperty,
    use_hash_join_v2: bool,
    (force_left, force_right): (bool, bool),
) -> Vec<EnumeratedJoin> {
    if !prop.is_sort_item_empty() {
        return Vec::new();
    }
    let child_prop = || PhysicalProperty {
        sort_items: Vec::new(),
        task_tp: TaskType::Root,
        expected_cnt: f64::MAX,
        can_add_enforcer: false,
        no_cop_push_down: prop.no_cop_push_down,
        mpp_partition_cols: Vec::new(),
        mpp_partition_tp: Default::default(),
        sort_items_for_partition: Vec::new(),
        cte_producer_status: prop.cte_producer_status,
        vector_prop: Default::default(),
        advisory_sort_items: Vec::new(),
        index_join_prop: None,
        partial_order_info: None,
        skip_scan_info: None,
    };
    let mut candidates = Vec::new();
    // Go `getHashJoins`: with hash join v2 a semi or anti-semi join also
    // enumerates the build on its outer side; the cost model then prefers
    // the smaller build (TPC-H Q22 builds the 10,834 filtered customers
    // rather than the 1.5M orders). A forced build side (already resolved
    // by `resolve_hash_join_hints`) enumerates only its own shapes.
    let semi_outer_build = semi_outer_build(join, use_hash_join_v2);
    for shape in get_hash_joins(join.join_type, force_left, force_right, semi_outer_build) {
        if let Some(runtime) = &prop.index_join_prop {
            // Go `getHashJoin`: for a parent index-join runtime property,
            // enumerate one candidate per child that may contain the target
            // data source. Exactly one child receives the property.
            for child_idx in 0..2 {
                let mut child_props = [child_prop(), child_prop()];
                child_props[child_idx].index_join_prop = Some(runtime.clone());
                candidates.push(EnumeratedJoin {
                    strategy: JoinStrategy::Hash(shape.clone()),
                    child_props,
                    child_roles: [LeafRole::Plain, LeafRole::Plain],
                    discarded: false,
                });
            }
        } else {
            candidates.push(EnumeratedJoin {
                strategy: JoinStrategy::Hash(shape),
                child_props: [child_prop(), child_prop()],
                child_roles: [LeafRole::Plain, LeafRole::Plain],
                discarded: false,
            });
        }
    }
    candidates
}

/// Reduce one real logical join to the fields its physical enumeration reads.
///
/// * keys through `LogicalJoin::get_join_keys` (Go `GetJoinKeys`,
///   `logical_join.go:1011`), which also answers `has_null_eq`;
/// * `keys_contain_enum_or_set` from the key columns' own types, which is
///   what lets [`merge_join_candidates`] apply `GetMergeJoin`'s refusal
///   (`physical_merge_join.go:57-66`);
/// * `force_merge` as `PreferJoinType & PreferMergeJoin`, Go's own test;
/// * schemas and provided orders from the operator's fields.
pub(crate) fn project_one_join(
    join: &tidb_planner_core_operator_logicalop::LogicalJoin,
    node: &LogicalPlan,
) -> Result<LogicalJoin, PlanError> {
    let (left_key_cols, right_key_cols, _, has_null_eq) = join.get_join_keys();
    let (left_na_keys, _) = join.get_na_join_keys();
    // `GetMergeJoin` reads `RetType.GetType()` on every key of BOTH sides
    // (`physical_merge_join.go:57-66`).
    let is_enum_or_set = |col: &tidb_expr::column::Column| {
        col.ret_type.as_ref().is_some_and(|ty| {
            matches!(
                ty.code(),
                tidb_datatype::FieldTypeCode::Enum | tidb_datatype::FieldTypeCode::Set
            )
        })
    };
    let keys_contain_enum_or_set =
        left_key_cols.iter().any(&is_enum_or_set) || right_key_cols.iter().any(&is_enum_or_set);
    let key_collation_conflicts = left_key_cols
        .iter()
        .zip(&right_key_cols)
        .map(
            |(left, right)| match (left.ret_type.as_ref(), right.ret_type.as_ref()) {
                (Some(left), Some(right)) => {
                    left.eval_type() == tidb_datatype::EvalType::String
                        && right.eval_type() == tidb_datatype::EvalType::String
                        && (left.charset() != right.charset()
                            || left.collation_name() != right.collation_name())
                }
                _ => false,
            },
        )
        .collect();
    let schema_ids = |child: &LogicalPlan| -> Vec<i64> {
        // Builder output carries a schema on or near every join child; the
        // lookup recurses only through schema-less pass-throughs.
        child
            .schema()
            .map(|schema| schema.columns.iter().map(|col| col.unique_id).collect())
            .unwrap_or_default()
    };
    let children = node.children();
    let ids = |cols: &[tidb_expr::column::Column]| -> Vec<i64> {
        cols.iter().map(|col| col.unique_id).collect()
    };
    Ok(LogicalJoin {
        join_type: join.join_type,
        left_keys: left_key_cols.clone(),
        right_keys: right_key_cols.clone(),
        left_schema: children.first().map(|c| schema_ids(c)).unwrap_or_default(),
        right_schema: children.get(1).map(|c| schema_ids(c)).unwrap_or_default(),
        left_properties: join.left_properties.clone(),
        right_properties: join.right_properties.clone(),
        force_merge: join.prefer_join_type & tidb_hint::join_hint_flags::MERGE_JOIN != 0,
        no_merge: join.prefer_join_type & tidb_hint::join_hint_flags::NO_MERGE_JOIN != 0,
        has_null_eq,
        keys_contain_enum_or_set,
        has_na_keys: !left_na_keys.is_empty(),
        key_collation_conflicts,
    })
}

pub mod candidate;
mod candidate_preparation;
pub mod coster;
pub mod dispatch;
pub mod index_join_path;
pub mod index_merge_intersection;
pub mod index_merge_union;
mod mpp_join;
pub(crate) mod skip_scan;

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_property::CteProducerStatus;

    #[test]
    fn natural_merge_join_does_not_require_parent_order() {
        let mut join = LogicalJoin {
            join_type: LogicalJoinType::Inner,
            left_keys: tidb_planner_property::columns_with_unique_ids(&[1]),
            right_keys: tidb_planner_property::columns_with_unique_ids(&[2]),
            left_schema: vec![1],
            right_schema: vec![2],
            left_properties: vec![tidb_planner_property::columns_with_unique_ids(&[1])],
            right_properties: vec![tidb_planner_property::columns_with_unique_ids(&[2])],
            force_merge: false,
            no_merge: false,
            has_null_eq: false,
            keys_contain_enum_or_set: false,
            has_na_keys: false,
            key_collation_conflicts: Vec::new(),
        };
        let prop = PhysicalProperty::default();
        let candidates = merge_join_candidates(&join, &prop, &tidb_intset::FastIntSet::default);
        assert_eq!(candidates.len(), 1);
        for (child, key) in candidates[0].child_props.iter().zip([1, 2]) {
            assert_eq!(child.sort_items, vec![SortItem::from_unique_id(key, false)]);
            assert!(!child.can_add_enforcer);
        }
        join.right_properties.clear();
        assert!(
            merge_join_candidates(&join, &prop, &tidb_intset::FastIntSet::default).is_empty(),
            "an unordered parent does not authorize enforced child sorts"
        );
    }

    #[test]
    fn every_join_candidate_preserves_cte_and_no_cop_requirements() {
        let join = LogicalJoin {
            join_type: LogicalJoinType::Inner,
            left_keys: tidb_planner_property::columns_with_unique_ids(&[1]),
            right_keys: tidb_planner_property::columns_with_unique_ids(&[2]),
            left_schema: vec![1],
            right_schema: vec![2],
            left_properties: Vec::new(),
            right_properties: Vec::new(),
            force_merge: false,
            no_merge: false,
            has_null_eq: false,
            keys_contain_enum_or_set: false,
            has_na_keys: false,
            key_collation_conflicts: Vec::new(),
        };
        let prop = PhysicalProperty {
            cte_producer_status: CteProducerStatus::AllCteCanMpp,
            no_cop_push_down: true,
            ..PhysicalProperty::default()
        };
        let candidates = exhaust_join(
            &join,
            &prop,
            true,
            (false, false),
            false,
            false,
            [false; 2],
            &tidb_intset::FastIntSet::default,
        );
        assert!(!candidates.is_empty());
        // Go enumerates both probe paths and join families before the inner
        // datasource checks available access paths; sort properties are not
        // a prerequisite for considering a runtime probe.
        for outer_idx in [0, 1] {
            for table_range_scan in [true, false] {
                for kind in [IndexJoinKind::IndexJoin, IndexJoinKind::IndexHashJoin] {
                    assert!(candidates.iter().any(|candidate| matches!(candidate.strategy,
                        JoinStrategy::Index { outer_idx: outer, table_range_scan: table, kind: actual, .. }
                            if outer == outer_idx && table == table_range_scan && actual == kind
                    )));
                }
            }
        }
        for candidate in candidates {
            for child in candidate.child_props {
                assert_eq!(child.cte_producer_status, CteProducerStatus::AllCteCanMpp);
                assert!(child.no_cop_push_down);
            }
        }
    }

    /// Go `shouldPruneIndexJoinByScanRatio`: off at 0, off under pseudo or
    /// tiny inputs, and on once the index join's scan volume reaches the
    /// threshold times the hash join's.
    #[test]
    fn index_join_scan_ratio_prune_follows_go() {
        use tidb_planner_property::stats_info::{loaded_hist_coll_for_test, StatsInfo};
        let stats = |rows: f64, realtime: i64, pseudo: bool| {
            StatsInfo::new(rows, []).with_hist_coll(loaded_hist_coll_for_test(
                pseudo,
                realtime,
                0,
                [],
                [],
            ))
        };
        let build = stats(1_000.0, 1_000, false);
        let probe = stats(10_000.0, 10_000, false);
        // 1000 outer rows x 200 probe rows each = 200,000 index-join probe
        // rows against a 10,000-row inner full scan.
        let prune = |threshold, build: &StatsInfo, probe: &StatsInfo| {
            should_prune_index_join_by_scan_ratio(
                threshold,
                build.row_count(),
                200.0,
                Some(build),
                Some(probe),
            )
        };
        assert!(!prune(0.0, &build, &probe));
        assert!(prune(0.8, &build, &probe));
        // (1000 + 200000) / (1000 + 10000) = 18.27...
        assert!(!prune(20.0, &build, &probe));
        assert!(!prune(0.8, &stats(1_000.0, 1_000, true), &probe));
        assert!(!prune(0.8, &build, &stats(10_000.0, 10_000, true)));
        assert!(!prune(0.8, &stats(50.0, 50, false), &probe));
        assert!(!should_prune_index_join_by_scan_ratio(
            0.8,
            1_000.0,
            50.0,
            Some(&build),
            Some(&probe)
        ));
    }
}
