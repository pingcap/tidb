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

use tidb_ast::{Hint, HintKind, LeadingElement};

use crate::query_block::hint_tables;
use crate::statement::{filter_restricted, should_warn_restricted};
use crate::{HintWarning, QBHintHandler};

/// Go `HintFlagSemiJoinRewrite`.
pub const HINT_FLAG_SEMI_JOIN_REWRITE: u64 = 1;
/// Go `HintFlagNoDecorrelate`.
pub const HINT_FLAG_NO_DECORRELATE: u64 = 1 << 1;

/// Go's `PreferXxx` join bits (`pkg/util/hint/hint.go:144-178`), in the same
/// `1 << iota` order so a value read out of one is readable as the other.
pub mod join_hint_flags {
    /// Go `PreferINLJ`.
    pub const INLJ: u32 = 1 << 0;
    /// Go `PreferINLHJ`.
    pub const INLHJ: u32 = 1 << 1;
    /// Go `PreferINLMJ`.
    pub const INLMJ: u32 = 1 << 2;
    /// Go `PreferHJBuild`.
    pub const HJ_BUILD: u32 = 1 << 3;
    /// Go `PreferHJProbe`.
    pub const HJ_PROBE: u32 = 1 << 4;
    /// Go `PreferHashJoin`.
    pub const HASH_JOIN: u32 = 1 << 5;
    /// Go `PreferNoHashJoin`.
    pub const NO_HASH_JOIN: u32 = 1 << 6;
    /// Go `PreferMergeJoin`.
    pub const MERGE_JOIN: u32 = 1 << 7;
    /// Go `PreferNoMergeJoin`.
    pub const NO_MERGE_JOIN: u32 = 1 << 8;
    /// Go `PreferNoIndexJoin`.
    pub const NO_INDEX_JOIN: u32 = 1 << 9;
    /// Go `PreferNoIndexHashJoin`.
    pub const NO_INDEX_HASH_JOIN: u32 = 1 << 10;
    /// Go `PreferNoIndexMergeJoin`.
    pub const NO_INDEX_MERGE_JOIN: u32 = 1 << 11;
    /// Go `PreferBCJoin`.
    pub const BC_JOIN: u32 = 1 << 12;
    /// Go `PreferShuffleJoin`.
    pub const SHUFFLE_JOIN: u32 = 1 << 13;
    /// Go `PreferRewriteSemiJoin`.
    pub const REWRITE_SEMI_JOIN: u32 = 1 << 14;
    /// Go `PreferLeftAsINLJInner`.
    pub const LEFT_AS_INLJ_INNER: u32 = 1 << 15;
    /// Go `PreferRightAsINLJInner`.
    pub const RIGHT_AS_INLJ_INNER: u32 = 1 << 16;
    /// Go `PreferLeftAsINLHJInner`.
    pub const LEFT_AS_INLHJ_INNER: u32 = 1 << 17;
    /// Go `PreferRightAsINLHJInner`.
    pub const RIGHT_AS_INLHJ_INNER: u32 = 1 << 18;
    /// Go `PreferLeftAsINLMJInner`.
    pub const LEFT_AS_INLMJ_INNER: u32 = 1 << 19;
    /// Go `PreferRightAsINLMJInner`.
    pub const RIGHT_AS_INLMJ_INNER: u32 = 1 << 20;
    /// Go `PreferLeftAsHJBuild`.
    pub const LEFT_AS_HJ_BUILD: u32 = 1 << 21;
    /// Go `PreferRightAsHJBuild`.
    pub const RIGHT_AS_HJ_BUILD: u32 = 1 << 22;
    /// Go `PreferLeftAsHJProbe`.
    pub const LEFT_AS_HJ_PROBE: u32 = 1 << 23;
    /// Go `PreferRightAsHJProbe`.
    pub const RIGHT_AS_HJ_PROBE: u32 = 1 << 24;
}

/// Go `containDifferentJoinTypes` (`logical_join.go:2087`).
#[must_use]
pub fn contain_different_join_types(prefer_join_type: u32) -> bool {
    use join_hint_flags as f;
    let prefer_join_type = prefer_join_type
        & !f::NO_HASH_JOIN
        & !f::NO_MERGE_JOIN
        & !f::NO_INDEX_JOIN
        & !f::NO_INDEX_HASH_JOIN
        & !f::NO_INDEX_MERGE_JOIN;
    let inl_mask = f::RIGHT_AS_INLJ_INNER ^ f::LEFT_AS_INLJ_INNER;
    let inlhj_mask = f::RIGHT_AS_INLHJ_INNER ^ f::LEFT_AS_INLHJ_INNER;
    let inlmj_mask = f::RIGHT_AS_INLMJ_INNER ^ f::LEFT_AS_INLMJ_INNER;
    let hj_right_build_mask = f::RIGHT_AS_HJ_BUILD ^ f::LEFT_AS_HJ_PROBE;
    let hj_left_build_mask = f::LEFT_AS_HJ_BUILD ^ f::RIGHT_AS_HJ_PROBE;
    let mpp_mask = f::SHUFFLE_JOIN ^ f::BC_JOIN;
    let mask = inl_mask ^ inlhj_mask ^ inlmj_mask ^ hj_right_build_mask ^ hj_left_build_mask;
    let ones_count = (prefer_join_type & !mask & !mpp_mask).count_ones();
    if ones_count > 1 || (ones_count == 1 && prefer_join_type & mask > 0) {
        return true;
    }
    [inl_mask, inlhj_mask, inlmj_mask, hj_left_build_mask, hj_right_build_mask]
        .into_iter()
        .filter(|side_mask| prefer_join_type & side_mask > 0)
        .count()
        > 1
}

/// Go `PreferHashAgg`.
pub const PREFER_HASH_AGG: u32 = 1 << 25;
/// Go `PreferStreamAgg`.
pub const PREFER_STREAM_AGG: u32 = 1 << 26;
/// Go `PreferMPP1PhaseAgg`.
pub const PREFER_MPP_1_PHASE_AGG: u32 = 1 << 27;
/// Go `PreferMPP2PhaseAgg`.
pub const PREFER_MPP_2_PHASE_AGG: u32 = 1 << 28;

/// Go `HintedTable`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HintedTable {
    /// Database name, defaulted during parsing.
    pub database_name: String,
    /// Table name or alias.
    pub table_name: String,
    /// Named partitions.
    pub partitions: Vec<String>,
    /// Query-block offset.
    pub select_offset: i32,
    /// Whether a consumer applied the hint.
    pub matched: bool,
}

impl HintedTable {
    /// Go `HintedTable.Match`.
    pub fn matches(&self, other: &Self) -> bool {
        self.select_offset == other.select_offset
            && tidb_mysql::lowercase_equal(&self.table_name, &other.table_name)
            && (tidb_mysql::lowercase_equal(&self.database_name, &other.database_name)
                || self.database_name == "*"
                || other.database_name == "*")
    }
}

/// Go `ast.IndexHintType` values used by `HintedIndex`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexHintType {
    /// USE_INDEX.
    Use,
    /// IGNORE_INDEX.
    Ignore,
    /// FORCE_INDEX.
    Force,
    /// ORDER_INDEX.
    Order,
    /// NO_ORDER_INDEX.
    NoOrder,
}

/// Go `HintedIndex`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HintedIndex {
    /// Database name.
    pub database_name: String,
    /// Table name.
    pub table_name: String,
    /// Named partitions.
    pub partitions: Vec<String>,
    /// Index hint type.
    pub kind: IndexHintType,
    /// Index names.
    pub index_names: Vec<String>,
    /// Whether index lookup should be pushed down.
    pub push_down_lookup: bool,
    /// Whether a consumer applied the hint.
    pub matched: bool,
}

impl HintedIndex {
    /// Go `HintedIndex.Match`.
    pub fn matches(&self, database_name: &str, table_name: &str) -> bool {
        tidb_mysql::lowercase_equal(&self.table_name, table_name)
            && (tidb_mysql::lowercase_equal(&self.database_name, database_name)
                || self.database_name == "*")
    }

    /// Go `HintedIndex.ShouldPushDownIndexLookUp`.
    pub fn should_push_down_index_look_up(&self) -> bool {
        self.kind == IndexHintType::Use && self.push_down_lookup
    }

    /// Go `HintedIndex.HintTypeString`.
    pub fn hint_type_string(&self) -> &'static str {
        match self.kind {
            IndexHintType::Use if self.push_down_lookup => "index_lookup_pushdown",
            IndexHintType::Use => "use_index",
            IndexHintType::Ignore => "ignore_index",
            IndexHintType::Force => "force_index",
            IndexHintType::Order | IndexHintType::NoOrder => "",
        }
    }

    /// Go `HintedIndex.IndexString`.
    pub fn index_string(&self) -> String {
        // The 1815 inapplicable-hint warning prints the folded spelling of
        // the index names while the table keeps its own case.
        hinted_names_string(&self.database_name, &self.table_name, &self.index_names)
    }
}

/// Go `HintedColumn`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HintedColumn {
    /// Database name.
    pub database_name: String,
    /// Table name or alias.
    pub table_name: String,
    /// Query-block offset.
    pub select_offset: i32,
    /// Column names.
    pub columns: Vec<String>,
    /// Whether a consumer applied the hint.
    pub matched: bool,
}

impl HintedColumn {
    /// Go `HintedColumn.Match`.
    pub fn matches(&self, other: &HintedTable) -> bool {
        self.select_offset == other.select_offset
            && tidb_mysql::lowercase_equal(&self.table_name, &other.table_name)
            && (tidb_mysql::lowercase_equal(&self.database_name, &other.database_name)
                || self.database_name == "*"
                || other.database_name == "*")
    }

    /// Go `HintedColumn.ColumnString`.
    pub fn column_string(&self) -> String {
        hinted_names_string(&self.database_name, &self.table_name, &self.columns)
    }
}

/// `db.table[, name, ...]`, the names folded as Go prints their `.L`.
fn hinted_names_string(database_name: &str, table_name: &str, names: &[String]) -> String {
    let mut value = format!("{database_name}.{table_name}");
    for name in names {
        value.push_str(", ");
        value.push_str(&tidb_mysql::to_lowercase(name));
    }
    value
}

/// Go `IndexJoinHints`.
#[derive(Clone, Debug, Default)]
pub struct IndexJoinHints {
    /// INL_JOIN tables.
    pub inlj_tables: Vec<HintedTable>,
    /// INL_HASH_JOIN tables.
    pub inlhj_tables: Vec<HintedTable>,
    /// INL_MERGE_JOIN tables.
    pub inlmj_tables: Vec<HintedTable>,
}

/// Go `PlanHints`.
#[derive(Clone, Debug, Default)]
pub struct PlanHints {
    /// Positive index-join hints.
    pub index_join: IndexJoinHints,
    /// Negative index-join hints.
    pub no_index_join: IndexJoinHints,
    /// HASH_JOIN tables.
    pub hash_join: Vec<HintedTable>,
    /// NO_HASH_JOIN tables.
    pub no_hash_join: Vec<HintedTable>,
    /// MERGE_JOIN tables.
    pub sort_merge_join: Vec<HintedTable>,
    /// NO_MERGE_JOIN tables.
    pub no_merge_join: Vec<HintedTable>,
    /// BROADCAST_JOIN tables.
    pub broadcast_join: Vec<HintedTable>,
    /// SHUFFLE_JOIN tables.
    pub shuffle_join: Vec<HintedTable>,
    /// Ordinary index hints.
    pub index_hint_list: Vec<HintedIndex>,
    /// USE_INDEX_MERGE hints.
    pub index_merge_hint_list: Vec<HintedIndex>,
    /// SKIP_SCAN hints.
    pub skip_scan: Vec<HintedIndex>,
    /// NO_SKIP_SCAN hints that name a table.
    pub no_skip_scan: Vec<HintedIndex>,
    /// NO_SKIP_SCAN(): no skip scan in the whole statement.
    pub disable_skip_scan: bool,
    /// TIFLASH_LM_FILTER hints.
    pub tiflash_lm_filters: Vec<HintedColumn>,
    /// TiFlash storage hints.
    pub tiflash_tables: Vec<HintedTable>,
    /// TiKV storage hints.
    pub tikv_tables: Vec<HintedTable>,
    /// Flattened LEADING order.
    pub leading_join_order: Vec<HintedTable>,
    /// Recursive LEADING tree.
    pub leading_list: Option<Vec<LeadingElement>>,
    /// HASH_JOIN_BUILD tables.
    pub hash_join_build: Vec<HintedTable>,
    /// HASH_JOIN_PROBE tables.
    pub hash_join_probe: Vec<HintedTable>,
    /// NO_INDEX_LOOKUP_PUSHDOWN tables.
    pub no_index_lookup_pushdown: Vec<HintedTable>,
    /// Aggregation preference bits.
    pub prefer_agg_type: u32,
    /// Whether aggregation pushdown is preferred.
    pub prefer_agg_to_cop: bool,
    /// Whether LIMIT pushdown is preferred.
    pub prefer_limit_to_cop: bool,
    /// Whether CTE merge is enabled.
    pub cte_merge: bool,
    /// TIME_RANGE bounds.
    pub time_range: Option<(String, String)>,
    /// Whether straight join order is requested by a hint.
    pub straight_join_order: bool,
}

impl PlanHints {
    /// Go `MatchTableName`; either join side matching is sufficient.
    pub fn match_table_name(
        candidates: &[Option<&HintedTable>],
        hinted: &mut [HintedTable],
    ) -> bool {
        let mut matched = false;
        for candidate in candidates.iter().copied().flatten() {
            if let Some(entry) = hinted.iter_mut().find(|entry| entry.matches(candidate)) {
                entry.matched = true;
                matched = true;
            }
        }
        matched
    }

    /// Go `IfPreferMergeJoin`.
    pub fn prefer_merge_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.sort_merge_join)
    }

    /// Go `IfPreferBroadcastJoin`.
    pub fn if_prefer_broadcast_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.broadcast_join)
    }

    /// Go `IfPreferShuffleJoin`.
    pub fn if_prefer_shuffle_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.shuffle_join)
    }

    /// Go `IfPreferHashJoin`.
    pub fn prefer_hash_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.hash_join)
    }

    /// Go `IfPreferNoHashJoin`.
    pub fn if_prefer_no_hash_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.no_hash_join)
    }

    /// Go `IfPreferNoMergeJoin`.
    pub fn if_prefer_no_merge_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.no_merge_join)
    }

    /// Go `IfPreferHJBuild`.
    pub fn if_prefer_hj_build(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.hash_join_build)
    }

    /// Go `IfPreferHJProbe`.
    pub fn if_prefer_hj_probe(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.hash_join_probe)
    }

    /// Go `IfPreferINLJ`.
    pub fn if_prefer_inlj(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.index_join.inlj_tables)
    }

    /// Go `IfPreferINLHJ`.
    pub fn if_prefer_inlhj(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.index_join.inlhj_tables)
    }

    /// Go `IfPreferINLMJ`.
    pub fn if_prefer_inlmj(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.index_join.inlmj_tables)
    }

    /// Go `IfPreferNoIndexJoin`.
    pub fn if_prefer_no_index_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.no_index_join.inlj_tables)
    }

    /// Go `IfPreferNoIndexHashJoin`.
    pub fn if_prefer_no_index_hash_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.no_index_join.inlhj_tables)
    }

    /// Go `IfPreferNoIndexMergeJoin`.
    pub fn if_prefer_no_index_merge_join(&mut self, tables: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(tables, &mut self.no_index_join.inlmj_tables)
    }

    /// Go `IfPreferTiFlash`, including its returned value-copy behavior.
    pub fn if_prefer_tiflash(&mut self, table: Option<&HintedTable>) -> Option<HintedTable> {
        match_storage_table(table, &mut self.tiflash_tables)
    }

    /// Go `IfPreferTiKV`, including its returned value-copy behavior.
    pub fn prefer_tikv(&mut self, table: Option<&HintedTable>) -> Option<HintedTable> {
        match_storage_table(table, &mut self.tikv_tables)
    }
}

fn match_storage_table(
    table: Option<&HintedTable>,
    hints: &mut [HintedTable],
) -> Option<HintedTable> {
    let table = table?;
    for hint in hints {
        if hint.matches(table) {
            let returned_copy = hint.clone();
            hint.matched = true;
            return Some(returned_copy);
        }
    }
    None
}

/// Go `ParsePlanHints`.
#[allow(clippy::too_many_arguments)]
pub fn parse_plan_hints(
    hints: &[Hint],
    current_level: i32,
    current_database: &str,
    query_blocks: &QBHintHandler,
    straight_join_order: bool,
    handling_in_subquery: bool,
    handling_exists_subquery: bool,
    not_handling_subquery: bool,
) -> (PlanHints, u64, Vec<HintWarning>) {
    let (hints, mut warnings) = filter_restricted(hints, |name| !should_warn_restricted(name));
    let mut plan = PlanHints::default();
    let mut subquery_flags = 0;
    let mut leading_count = 0;

    for hint in hints.iter() {
        let name = hint.lower_name();
        let tables = hint_tables(hint);
        if requires_table_names(&name) && tables.is_empty() {
            warnings.push(HintWarning::optimizer(format!(
                "Hint {} is inapplicable. Please specify the table names in the arguments.",
                hint.restore_unflagged()
            )));
            continue;
        }
        match name.as_str() {
            "tidb_smj" | "merge_join" => plan.sort_merge_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            // go `parser`'s SM_JOIN spelling is NOT supported by TiDB: the
            // hint is ignored with ErrOptimizerHintUnsupported (8061).
            "sm_join" => warnings.push(HintWarning::of(
                &tidb_parser::parser_errors::ERR_WARN_OPTIMIZER_HINT_UNSUPPORTED_HINT,
                "Optimizer hint SM_JOIN is not supported by TiDB and is ignored".to_owned(),
            )),
            "tidb_bcj" | "broadcast_join" => plan.broadcast_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "shuffle_join" => plan.shuffle_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "tidb_inlj" | "inl_join" => plan.index_join.inlj_tables.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "inl_hash_join" => plan.index_join.inlhj_tables.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "inl_merge_join" => warnings.push(HintWarning::optimizer(
                "The INDEX MERGE JOIN hint is deprecated for usage, try other hints.",
            )),
            "tidb_hj" | "hash_join" => plan.hash_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "no_hash_join" => plan.no_hash_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "no_merge_join" => plan.no_merge_join.extend(table_infos(
                current_database,
                &name,
                &tables,
                query_blocks,
                current_level,
                &mut warnings,
            )),
            "no_index_join" | "no_index_hash_join" | "no_index_merge_join" => {
                let converted = table_infos(
                    current_database,
                    &name,
                    &tables,
                    query_blocks,
                    current_level,
                    &mut warnings,
                );
                match name.as_str() {
                    "no_index_join" => plan.no_index_join.inlj_tables.extend(converted),
                    "no_index_hash_join" => plan.no_index_join.inlhj_tables.extend(converted),
                    _ => plan.no_index_join.inlmj_tables.extend(converted),
                }
            }
            "mpp_1phase_agg" => plan.prefer_agg_type |= PREFER_MPP_1_PHASE_AGG,
            "mpp_2phase_agg" => plan.prefer_agg_type |= PREFER_MPP_2_PHASE_AGG,
            "hash_join_build" | "hash_join_probe" => {
                let converted = table_infos(
                    current_database,
                    &name,
                    &tables,
                    query_blocks,
                    current_level,
                    &mut warnings,
                );
                if name == "hash_join_build" {
                    plan.hash_join_build.extend(converted);
                } else {
                    plan.hash_join_probe.extend(converted);
                }
            }
            "hash_agg" => plan.prefer_agg_type |= PREFER_HASH_AGG,
            "stream_agg" => plan.prefer_agg_type |= PREFER_STREAM_AGG,
            "agg_to_cop" => plan.prefer_agg_to_cop = true,
            "no_index_lookup_pushdown" => {
                let HintKind::Index { table, indexes, .. } = &hint.kind else {
                    continue;
                };
                if !indexes.is_empty() {
                    warnings.push(HintWarning::optimizer(
                        "hint NO_INDEX_LOOKUP_PUSH_DOWN is inapplicable, only table name without indexes is supported",
                    ));
                    continue;
                }
                plan.no_index_lookup_pushdown.push(HintedTable {
                    database_name: hint_table_db_name(
                        table,
                        hint,
                        query_blocks,
                        current_level,
                        current_database,
                    ),
                    table_name: table.name.clone(),
                    ..HintedTable::default()
                });
            }
            "use_index"
            | "ignore_index"
            | "force_index"
            | "order_index"
            | "no_order_index"
            | "index_lookup_pushdown"
            | "use_index_merge"
            | "skip_scan"
            | "no_skip_scan" => {
                if name == "no_skip_scan" && tables.is_empty() {
                    plan.disable_skip_scan = true;
                    continue;
                }
                let HintKind::Index { table, indexes, .. } = &hint.kind else {
                    continue;
                };
                if name == "index_lookup_pushdown" && indexes.is_empty() {
                    warnings.push(HintWarning::optimizer(
                        "hint INDEX_LOOKUP_PUSH_DOWN is inapplicable, the index names should be specified",
                    ));
                    continue;
                }
                let entry = HintedIndex {
                    database_name: hint_table_db_name(
                        table,
                        hint,
                        query_blocks,
                        current_level,
                        current_database,
                    ),
                    table_name: table.name.clone(),
                    partitions: table.partitions.clone(),
                    kind: match name.as_str() {
                        "ignore_index" => IndexHintType::Ignore,
                        "force_index" => IndexHintType::Force,
                        "order_index" => IndexHintType::Order,
                        "no_order_index" => IndexHintType::NoOrder,
                        _ => IndexHintType::Use,
                    },
                    index_names: indexes.clone(),
                    push_down_lookup: name == "index_lookup_pushdown",
                    matched: false,
                };
                match name.as_str() {
                    "use_index_merge" => plan.index_merge_hint_list.push(entry),
                    "skip_scan" => plan.skip_scan.push(entry),
                    "no_skip_scan" => plan.no_skip_scan.push(entry),
                    _ => plan.index_hint_list.push(entry),
                }
            }
            "tiflash_lm_filter" => {
                // The identifiers after the table are column names.
                let HintKind::Index { table, indexes, qb_name } = &hint.kind else {
                    continue;
                };
                if indexes.is_empty() {
                    warnings.push(HintWarning::optimizer(
                        "The TIFLASH_LM_FILTER hint is not used correctly, please specify at least one column name.",
                    ));
                    continue;
                }
                let qb_name = table.qb_name.as_deref().filter(|name| !name.is_empty()).or(qb_name.as_deref());
                plan.tiflash_lm_filters.push(HintedColumn {
                    database_name: hint_table_db_name(
                        table,
                        hint,
                        query_blocks,
                        current_level,
                        current_database,
                    ),
                    table_name: table.name.clone(),
                    select_offset: query_blocks.get_hint_offset(qb_name, current_level),
                    columns: indexes.clone(),
                    matched: false,
                });
            }
            "read_from_storage" => {
                let HintKind::ReadFromStorage { store, .. } = &hint.kind else {
                    continue;
                };
                let converted = table_infos(
                    current_database,
                    &name,
                    &tables,
                    query_blocks,
                    current_level,
                    &mut warnings,
                );
                if tidb_mysql::lowercase_equal(store, "tiflash") {
                    plan.tiflash_tables.extend(converted);
                } else if tidb_mysql::lowercase_equal(store, "tikv") {
                    plan.tikv_tables.extend(converted);
                }
            }
            "time_range" => {
                if let HintKind::TimeRange { from, to } = &hint.kind {
                    plan.time_range = Some((from.clone(), to.clone()));
                }
            }
            "limit_to_cop" => plan.prefer_limit_to_cop = true,
            "merge" => {
                if !tables.is_empty() {
                    warnings.push(HintWarning::optimizer(
                        "The MERGE hint is not used correctly, maybe it inputs a table name.",
                    ));
                } else {
                    plan.cte_merge = true;
                }
            }
            "leading" => {
                if leading_count == 0 {
                    plan.leading_join_order.extend(table_infos(
                        current_database,
                        &name,
                        &tables,
                        query_blocks,
                        current_level,
                        &mut warnings,
                    ));
                    if let HintKind::Leading { elements, .. } = &hint.kind {
                        plan.leading_list = Some(elements.clone());
                    }
                }
                leading_count += 1;
            }
            "semi_join_rewrite" => {
                if handling_exists_subquery || handling_in_subquery {
                    subquery_flags |= HINT_FLAG_SEMI_JOIN_REWRITE;
                } else {
                    warnings.push(HintWarning::optimizer(
                        "The SEMI_JOIN_REWRITE hint is not used correctly, maybe it's not in a subquery or the subquery is not IN/EXISTS clause.",
                    ));
                }
            }
            "no_decorrelate" => {
                if not_handling_subquery {
                    warnings.push(HintWarning::optimizer(
                        "NO_DECORRELATE() is inapplicable because it's not in an IN subquery, an EXISTS subquery, an ANY/ALL/SOME subquery or a scalar subquery.",
                    ));
                } else {
                    subquery_flags |= HINT_FLAG_NO_DECORRELATE;
                }
            }
            "straight_join" => plan.straight_join_order = true,
            _ => {}
        }
    }
    if leading_count > 1 || (leading_count > 0 && straight_join_order) {
        plan.leading_join_order.clear();
        if leading_count > 1 {
            warnings.push(HintWarning::optimizer(
                "We can only use one leading hint at most, when multiple leading hints are used, all leading hints will be invalid",
            ));
        } else {
            warnings.push(HintWarning::optimizer(
                "We can only use the straight_join hint, when we use the leading hint and straight_join hint at the same time, all leading hints will be invalid",
            ));
        }
    }
    skip_scan_hints_conflict(&mut plan, &mut warnings);
    (plan, subquery_flags, warnings)
}

/// Go `skipScanHintsMatchTable`.
fn skip_scan_hints_match_table(a: &HintedIndex, b: &HintedIndex) -> bool {
    tidb_mysql::lowercase_equal(&a.table_name, &b.table_name)
        && (tidb_mysql::lowercase_equal(&a.database_name, &b.database_name)
            || a.database_name == "*"
            || b.database_name == "*")
}

/// Go `skipScanHintsConflict`. Conflicting skip-scan directives discard both
/// hint lists of the query block, while NO_SKIP_SCAN() keeps its effect; a
/// conflict with an index selection hint discards only the hints involved.
fn skip_scan_hints_conflict(hints: &mut PlanHints, warnings: &mut Vec<HintWarning>) {
    if has_conflicting_skip_scan_directives(hints, warnings) {
        hints.skip_scan.clear();
        hints.no_skip_scan.clear();
        return;
    }
    if hints.skip_scan.is_empty() || hints.index_hint_list.is_empty() {
        return;
    }
    let mut ignored = vec![false; hints.index_hint_list.len()];
    let index_hints = &hints.index_hint_list;
    hints.skip_scan.retain(|skip| {
        let [target] = skip.index_names.as_slice() else {
            return true;
        };
        if !skip.partitions.is_empty() {
            return true;
        }
        let mut allowlist = Vec::new();
        let mut conflicts = Vec::new();
        let mut allows_target = false;
        for (i, hint) in index_hints.iter().enumerate() {
            if !skip_scan_hints_match_table(skip, hint) || hint.should_push_down_index_look_up() {
                continue;
            }
            let matches_target = hint.index_names.iter().any(|name| tidb_mysql::lowercase_equal(name, target));
            match hint.kind {
                IndexHintType::Use | IndexHintType::Force => {
                    allowlist.push(i);
                    allows_target |= matches_target
                        || (hint.index_names.is_empty() && tidb_mysql::lowercase_equal(target, "primary"));
                }
                IndexHintType::Ignore if matches_target => conflicts.push(i),
                IndexHintType::Ignore | IndexHintType::Order | IndexHintType::NoOrder => {}
            }
        }
        if !allows_target {
            conflicts.extend(allowlist);
        }
        if conflicts.is_empty() {
            return true;
        }
        let conflicting: Vec<String> = conflicts
            .into_iter()
            .map(|i| {
                ignored[i] = true;
                format!("{}({})", index_hints[i].hint_type_string(), index_hints[i].index_string())
            })
            .collect();
        warnings.push(HintWarning::optimizer(format!(
            "skip_scan({}) conflicts with {}. The conflicting hints are ignored.",
            skip.index_string(),
            conflicting.join(", ")
        )));
        false
    });
    let mut ignored = ignored.into_iter();
    hints.index_hint_list.retain(|_| !ignored.next().unwrap_or(false));
}

/// Go `hasConflictingSkipScanDirectives`.
fn has_conflicting_skip_scan_directives(hints: &PlanHints, warnings: &mut Vec<HintWarning>) -> bool {
    let conflict = |positive: &HintedIndex, negative: &str| {
        format!("skip_scan({}) conflicts with no_skip_scan({negative})", positive.index_string())
    };
    if let (true, Some(first)) = (hints.disable_skip_scan, hints.skip_scan.first()) {
        warnings.push(HintWarning::optimizer(conflict(first, "")));
        return true;
    }
    for (i, positive) in hints.skip_scan.iter().enumerate() {
        let [index_name] = positive.index_names.as_slice() else {
            continue;
        };
        if !positive.partitions.is_empty() {
            continue;
        }
        let negative = hints.no_skip_scan.iter().find(|negative| {
            negative.partitions.is_empty()
                && skip_scan_hints_match_table(positive, negative)
                && (negative.index_names.is_empty()
                    || negative.index_names.iter().any(|name| tidb_mysql::lowercase_equal(name, index_name)))
        });
        if let Some(negative) = negative {
            warnings.push(HintWarning::optimizer(conflict(positive, &negative.index_string())));
            return true;
        }
        let other_index = hints.skip_scan[..i].iter().any(|other| {
            other.partitions.is_empty()
                && matches!(other.index_names.as_slice(), [name] if !tidb_mysql::lowercase_equal(name, index_name))
                && skip_scan_hints_match_table(positive, other)
        });
        if other_index {
            warnings.push(HintWarning::optimizer(format!(
                "conflicting SKIP_SCAN hints for {}.{}",
                positive.database_name, positive.table_name
            )));
            return true;
        }
    }
    false
}

fn requires_table_names(name: &str) -> bool {
    matches!(
        name,
        "tidb_smj"
            | "merge_join"
            | "tidb_inlj"
            | "inl_join"
            | "inl_hash_join"
            | "inl_merge_join"
            | "no_hash_join"
            | "no_merge_join"
            | "tidb_hj"
            | "hash_join"
            | "use_index"
            | "ignore_index"
            | "force_index"
            | "order_index"
            | "no_order_index"
            | "index_lookup_pushdown"
            | "use_index_merge"
            | "skip_scan"
            | "tiflash_lm_filter"
            | "leading"
    )
}

/// The database of an index hint's table: its own, else Go
/// `resolveHintDBName` in the query block the hint names
/// (`getHintTableQBName`: the table's `@qb`, else the hint's).
fn hint_table_db_name(
    table: &tidb_ast::HintTable,
    hint: &Hint,
    query_blocks: &QBHintHandler,
    current_level: i32,
    current_database: &str,
) -> String {
    if let Some(db_name) = &table.db_name {
        return db_name.clone();
    }
    let hint_qb_name = match &hint.kind {
        HintKind::Index { qb_name, .. } => qb_name.as_deref(),
        _ => None,
    };
    let qb_name = table
        .qb_name
        .as_deref()
        .filter(|qb_name| !qb_name.is_empty())
        .or(hint_qb_name);
    let offset = query_blocks.get_hint_offset(qb_name, current_level);
    query_blocks.resolve_hint_db_name(offset, &table.name, current_database)
}

fn table_infos(
    current_database: &str,
    hint_name: &str,
    tables: &[&tidb_ast::HintTable],
    query_blocks: &QBHintHandler,
    current_offset: i32,
    warnings: &mut Vec<HintWarning>,
) -> Vec<HintedTable> {
    let result = tables
        .iter()
        .map(|table| {
            let select_offset =
                query_blocks.get_hint_offset(table.qb_name.as_deref(), current_offset);
            HintedTable {
                database_name: table.db_name.clone().unwrap_or_else(|| {
                    query_blocks.resolve_hint_db_name(select_offset, &table.name, current_database)
                }),
                table_name: table.name.clone(),
                partitions: table.partitions.clone(),
                select_offset,
                matched: false,
            }
        })
        .collect::<Vec<_>>();
    if join_hint_disallows_partitions(hint_name)
        && result.iter().any(|table| !table.partitions.is_empty())
    {
        // Go `SetHintWarningFromError(fmt.Errorf(...))`: a plain error, so
        // the client reads ErrUnknown (1105), not ErrInternal.
        warnings.push(HintWarning::ordinary(format!(
            "Optimizer Hint {} is inapplicable on specified partitions",
            restore_2_join_hint(hint_name, &result)
        )));
        Vec::new()
    } else {
        result
    }
}

fn join_hint_disallows_partitions(name: &str) -> bool {
    matches!(
        name,
        "tidb_smj"
            | "merge_join"
            | "tidb_inlj"
            | "inl_join"
            | "inl_hash_join"
            | "inl_merge_join"
            | "tidb_hj"
            | "hash_join"
            | "leading"
    )
}

/// Go `Restore2JoinHint`.
pub fn restore_2_join_hint(hint_type: &str, tables: &[HintedTable]) -> String {
    if tables.is_empty() {
        return hint_type.to_ascii_uppercase();
    }
    format!(
        "/*+ {}({}) */",
        hint_type.to_ascii_uppercase(),
        tables
            .iter()
            .map(|table| {
                let mut value = tidb_mysql::to_lowercase(&table.table_name);
                if !table.partitions.is_empty() {
                    value.push_str(" PARTITION(");
                    value.push_str(&tidb_mysql::to_lowercase(&table.partitions.join(", ")));
                    value.push(')');
                }
                value
            })
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Go `Restore2IndexHint`.
pub fn restore_index_hint(hint_type: &str, hint: &HintedIndex) -> String {
    let mut value = format!(
        "/*+ {}({}",
        hint_type.to_ascii_uppercase(),
        tidb_mysql::to_lowercase(&hint.table_name)
    );
    if !hint.partitions.is_empty() {
        value.push_str(" PARTITION(");
        value.push_str(&tidb_mysql::to_lowercase(&hint.partitions.join(", ")));
        value.push(')');
    }
    for (offset, index) in hint.index_names.iter().enumerate() {
        if offset > 0 {
            value.push(',');
        }
        value.push(' ');
        value.push_str(&tidb_mysql::to_lowercase(index));
    }
    value.push_str(") */");
    value
}

/// Go `Restore2StorageHint`.
pub fn restore_2_storage_hint(tiflash: &[HintedTable], tikv: &[HintedTable]) -> String {
    let restore_tables = |tables: &[HintedTable]| {
        tables
            .iter()
            .map(restore_table_argument)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut value = "/*+ READ_FROM_STORAGE(".to_owned();
    if !tiflash.is_empty() {
        value.push_str("tiflash[");
        value.push_str(&restore_tables(tiflash));
        value.push(']');
        if !tikv.is_empty() {
            value.push_str(", ");
        }
    }
    if !tikv.is_empty() {
        value.push_str("tikv[");
        value.push_str(&restore_tables(tikv));
        value.push(']');
    }
    value.push_str(") */");
    value
}

fn restore_table_argument(table: &HintedTable) -> String {
    let mut value = tidb_mysql::to_lowercase(&table.table_name);
    if !table.partitions.is_empty() {
        value.push_str(" PARTITION(");
        value.push_str(&tidb_mysql::to_lowercase(&table.partitions.join(", ")));
        value.push(')');
    }
    value
}

/// Go `ExtractUnmatchedTables`.
pub fn extract_unmatched_tables(tables: &[HintedTable]) -> Vec<String> {
    unmatched_table_names(tables)
}

/// Go `RemoveDuplicatedHints`, preserving the first structurally equal hint.
pub fn remove_duplicated_hints(hints: &[Hint]) -> Vec<Hint> {
    let mut seen = std::collections::HashSet::with_capacity(hints.len());
    let mut result = Vec::with_capacity(hints.len());
    for hint in hints {
        if seen.insert(crate::restore_table_optimizer_hint(hint)) {
            result.push(hint.clone());
        }
    }
    result
}

/// Go `CollectUnmatchedHintWarnings`.
pub fn collect_unmatched_hint_warnings(plan: &PlanHints) -> Vec<String> {
    let mut warnings = Vec::new();
    collect_unmatched_indexes(&mut warnings, &plan.index_hint_list, None);
    collect_unmatched_indexes(&mut warnings, &plan.index_merge_hint_list, Some("use_index_merge"));
    warnings.extend(plan.tiflash_lm_filters.iter().filter(|hint| !hint.matched).map(|hint| {
        inapplicable_table("tiflash_lm_filter", &hint.column_string(), &hint.database_name, &hint.table_name)
    }));
    for (kind, alias, tables) in [
        ("inl_join", "tidb_inlj", &plan.index_join.inlj_tables),
        ("inl_hash_join", "", &plan.index_join.inlhj_tables),
        ("inl_merge_join", "", &plan.index_join.inlmj_tables),
        ("merge_join", "tidb_smj", &plan.sort_merge_join),
        ("broadcast_join", "tidb_bcj", &plan.broadcast_join),
        ("shuffle_join", "shuffle_join", &plan.shuffle_join),
        ("hash_join", "tidb_hj", &plan.hash_join),
        ("hash_join_build", "", &plan.hash_join_build),
        ("hash_join_probe", "", &plan.hash_join_probe),
        ("leading", "", &plan.leading_join_order),
    ] {
        collect_unmatched_join(&mut warnings, kind, alias, tables);
    }
    let mut names = unmatched_table_names(&plan.tiflash_tables);
    names.extend(unmatched_table_names(&plan.tikv_tables));
    if !names.is_empty() {
        warnings.push(format!(
            "There are no matching table names for ({}) in optimizer hint {}. Maybe you can use the table alias name",
            names.join(", "),
            restore_2_storage_hint(&plan.tiflash_tables, &plan.tikv_tables)
        ));
    }
    collect_unmatched_indexes(&mut warnings, &plan.skip_scan, Some("skip_scan"));
    collect_unmatched_indexes(&mut warnings, &plan.no_skip_scan, Some("no_skip_scan"));
    warnings
}

/// Go `collectUnmatchedIndexHintWarning`: `kind` names the hint when the
/// index hint's own type does not.
fn collect_unmatched_indexes(warnings: &mut Vec<String>, hints: &[HintedIndex], kind: Option<&str>) {
    for hint in hints.iter().filter(|hint| !hint.matched) {
        let kind = kind.unwrap_or_else(|| hint.hint_type_string());
        warnings.push(inapplicable_table(kind, &hint.index_string(), &hint.database_name, &hint.table_name));
    }
}

fn inapplicable_table(kind: &str, arguments: &str, database_name: &str, table_name: &str) -> String {
    format!("{kind}({arguments}) is inapplicable, check whether the table({database_name}.{table_name}) exists")
}

fn collect_unmatched_join(
    warnings: &mut Vec<String>,
    kind: &str,
    alias: &str,
    tables: &[HintedTable],
) {
    let names = unmatched_table_names(tables);
    if names.is_empty() {
        return;
    }
    let alias = if alias.is_empty() {
        String::new()
    } else {
        format!(" or {}", restore_2_join_hint(alias, tables))
    };
    warnings.push(format!(
        "There are no matching table names for ({}) in optimizer hint {}{alias}. Maybe you can use the table alias name",
        names.join(", "),
        restore_2_join_hint(kind, tables)
    ));
}

fn unmatched_table_names(tables: &[HintedTable]) -> Vec<String> {
    tables
        .iter()
        .filter(|table| !table.matched)
        .map(|table| table.table_name.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_ast::HintTable;

    fn index_hint(name: &str, table: &str, indexes: &[&str]) -> Hint {
        Hint {
            name: name.to_owned(),
            written_name: None,
            kind: HintKind::Index {
                qb_name: None,
                table: HintTable {
                    db_name: None,
                    name: table.to_owned(),
                    qb_name: None,
                    partitions: Vec::new(),
                },
                indexes: indexes.iter().map(|index| (*index).to_owned()).collect(),
            },
        }
    }

    fn no_skip_scan_statement() -> Hint {
        Hint {
            name: "NO_SKIP_SCAN".to_owned(),
            written_name: None,
            kind: HintKind::Nullary { qb_name: None },
        }
    }

    fn parse(hints: &[Hint]) -> (PlanHints, Vec<String>) {
        let (plan, _, warnings) =
            parse_plan_hints(hints, 0, "test", &QBHintHandler::default(), false, false, false, false);
        (plan, warnings.into_iter().map(|warning| warning.message).collect())
    }

    /// Go `TestParseSkipScanHints`.
    #[test]
    fn test_parse_skip_scan_hints() {
        let (plan, _) = parse(&[
            index_hint("USE_INDEX", "employee_salary", &["idx_use", "idx_dept_salary"]),
            index_hint("IGNORE_INDEX", "employee_salary", &["idx_ignore"]),
            index_hint("SKIP_SCAN", "employee_salary", &["idx_dept_salary"]),
        ]);
        assert_eq!(plan.skip_scan.len(), 1);
        assert_eq!(plan.skip_scan[0].table_name, "employee_salary");
        assert_eq!(plan.skip_scan[0].index_names, ["idx_dept_salary"]);
        assert!(!plan.disable_skip_scan);
        assert_eq!(collect_unmatched_hint_warnings(&plan), [
            "use_index(test.employee_salary, idx_use, idx_dept_salary) is inapplicable, check whether the table(test.employee_salary) exists",
            "ignore_index(test.employee_salary, idx_ignore) is inapplicable, check whether the table(test.employee_salary) exists",
            "skip_scan(test.employee_salary, idx_dept_salary) is inapplicable, check whether the table(test.employee_salary) exists",
        ]);

        let hints = [no_skip_scan_statement(), index_hint("NO_SKIP_SCAN", "employee_salary", &[])];
        assert_eq!(crate::restore_table_optimizer_hint(&hints[0]), "no_skip_scan()");
        let (mut plan, _) = parse(&hints);
        assert!(plan.disable_skip_scan);
        assert_eq!(plan.no_skip_scan.len(), 1);
        assert!(plan.no_skip_scan[0].index_names.is_empty());
        assert_eq!(collect_unmatched_hint_warnings(&plan), [
            "no_skip_scan(test.employee_salary) is inapplicable, check whether the table(test.employee_salary) exists",
        ]);
        plan.no_skip_scan[0].matched = true;
        assert!(collect_unmatched_hint_warnings(&plan).is_empty());

        let positive = "skip_scan(test.employee_salary, idx_dept_salary) conflicts with ";
        for (hint, warning) in [
            (no_skip_scan_statement(), format!("{positive}no_skip_scan()")),
            (
                index_hint("NO_SKIP_SCAN", "employee_salary", &[]),
                format!("{positive}no_skip_scan(test.employee_salary)"),
            ),
            (
                index_hint("NO_SKIP_SCAN", "employee_salary", &["idx_dept_salary"]),
                format!("{positive}no_skip_scan(test.employee_salary, idx_dept_salary)"),
            ),
            (
                index_hint("SKIP_SCAN", "employee_salary", &["idx_use"]),
                "conflicting SKIP_SCAN hints for test.employee_salary".to_owned(),
            ),
        ] {
            let whole_statement = matches!(hint.kind, HintKind::Nullary { .. });
            let (plan, warnings) = parse(&[
                index_hint("SKIP_SCAN", "employee_salary", &["idx_dept_salary"]),
                hint,
                index_hint("USE_INDEX", "employee_salary", &["idx_use"]),
            ]);
            assert_eq!(warnings, [warning.clone()]);
            assert!(plan.skip_scan.is_empty() && plan.no_skip_scan.is_empty(), "{warning}");
            assert_eq!(plan.disable_skip_scan, whole_statement, "{warning}");
            assert_eq!(plan.index_hint_list.len(), 1, "{warning}");
        }

        for (hints, conflict) in [
            (vec![index_hint("USE_INDEX", "t", &["id"])], true),
            (vec![index_hint("FORCE_INDEX", "t", &["other_idx"])], true),
            (vec![index_hint("IGNORE_INDEX", "t", &["idx"])], true),
            (vec![index_hint("USE_INDEX", "t", &["idx", "other_idx"])], false),
            (
                vec![index_hint("USE_INDEX", "t", &["other_idx"]), index_hint("FORCE_INDEX", "t", &["idx"])],
                false,
            ),
            (vec![index_hint("IGNORE_INDEX", "t", &["id"])], false),
            (vec![index_hint("USE_INDEX", "other_table", &["other_idx"])], false),
        ] {
            let count = hints.len();
            let mut all = vec![index_hint("SKIP_SCAN", "t", &["idx"])];
            all.extend(hints);
            let (plan, warnings) = parse(&all);
            if conflict {
                assert!(plan.skip_scan.is_empty() && plan.index_hint_list.is_empty());
                assert_eq!(warnings.len(), 1);
                assert!(warnings[0].contains("skip_scan(test.t, idx) conflicts with"), "{warnings:?}");
            } else {
                assert_eq!((plan.skip_scan.len(), plan.index_hint_list.len()), (1, count));
                assert!(warnings.is_empty(), "{warnings:?}");
            }
        }
    }

    /// Go `ParsePlanHints`' TIFLASH_LM_FILTER arm.
    #[test]
    fn tiflash_lm_filter_names_columns() {
        let (plan, warnings) =
            parse(&[index_hint("TIFLASH_LM_FILTER", "t", &[]), index_hint("TIFLASH_LM_FILTER", "t", &["A", "b"])]);
        assert_eq!(warnings, [
            "The TIFLASH_LM_FILTER hint is not used correctly, please specify at least one column name."
        ]);
        assert_eq!(plan.tiflash_lm_filters.len(), 1);
        assert_eq!(collect_unmatched_hint_warnings(&plan), [
            "tiflash_lm_filter(test.t, a, b) is inapplicable, check whether the table(test.t) exists"
        ]);
    }

    fn read_from_storage(store: &str, tables: &[&str]) -> Hint {
        Hint {
            name: "READ_FROM_STORAGE".to_owned(),
            written_name: None,
            kind: HintKind::ReadFromStorage {
                qb_name: None,
                store: store.to_owned(),
                tables: tables
                    .iter()
                    .map(|table| HintTable {
                        db_name: None,
                        name: (*table).to_owned(),
                        qb_name: None,
                        partitions: Vec::new(),
                    })
                    .collect(),
            },
        }
    }

    #[test]
    fn remove_duplicated_hints_keeps_the_first_storage_hint() {
        let hints = [
            read_from_storage("TIFLASH", &["t1"]),
            read_from_storage("TIFLASH", &["t1"]),
            read_from_storage("TIKV", &["t3"]),
        ];
        assert_eq!(remove_duplicated_hints(&hints), [hints[0].clone(), hints[2].clone()]);
    }
}
