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

//! Go `pkg/planner/util/misc.go`.

use std::collections::BTreeMap;
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;

use tidb_datatype::FieldName;
use tidb_expr::column::Column;
use tidb_hint::HintedTable;

/// Go `GetMaxSortPrefix`: each leading sort column's offset in `all_cols`,
/// up to the first one that is not there.
#[must_use]
pub fn get_max_sort_prefix(sort_cols: &[Column], all_cols: &[Column]) -> Vec<usize> {
    let offset = |sort_col: &Column| all_cols.iter().position(|col| col.unique_id == sort_col.unique_id);
    sort_cols.iter().map_while(offset).collect()
}

/// Go `b.TableHints()`: the current query block's `hint.PlanHints`, with the
/// session state Go reads through the plan's context when it matches them.
#[derive(Debug, Default)]
pub struct TableHints {
    /// Go `hint.PlanHints`; a matched hint is marked in place.
    pub plan_hints: RwLock<tidb_hint::PlanHints>,
    /// The query block these hints were read for.
    pub select_offset: i32,
    /// Go `SessionVars.CurrentDB`, which `ExtractTableAlias` gives an alias
    /// whose names carry no database (a derived table's).
    pub current_db: tidb_ast::Name,
    /// Go `SessionVars.EnableAdvancedJoinHint`.
    pub advanced_join_hint: bool,
    /// Go `SessionVars.PlannerSelectBlockAsName`: each derived table's
    /// alias by its query block, shared with the builder that records them.
    pub block_as_names: Arc<RwLock<BTreeMap<i32, String>>>,
}

impl TableHints {
    /// Go `ExtractTableAlias(p, parentOffset)`, over the output names and the
    /// query block of `p`.
    #[must_use]
    pub fn extract_table_alias(&self, names: &[FieldName], plan_offset: i32) -> Option<HintedTable> {
        let mut alias = extract_table_alias(names, &self.current_db)?;
        alias.select_offset = self.alias_select_offset(plan_offset);
        Some(alias)
    }

    /// Go `ExtractTableAlias`'s query-block choice: "For sub-queries like
    /// `(select * from t) t1`, t1 should belong to its surrounding select
    /// block."
    fn alias_select_offset(&self, plan_offset: i32) -> i32 {
        if plan_offset != self.select_offset
            && plan_offset >= 0
            && self
                .block_as_names
                .read().unwrap()
                .get(&plan_offset)
                .is_some_and(|name| !name.is_empty())
        {
            self.select_offset
        } else {
            plan_offset
        }
    }

    /// Go `PlanHints.IfPreferXxx(alias)` for whichever bit `flag` is.
    #[must_use]
    pub fn prefers(&self, alias: Option<&HintedTable>, flag: u32) -> bool {
        use tidb_hint::join_hint_flags as f;
        let tables = [alias];
        let mut hints = self.plan_hints.write().unwrap();
        match flag {
            f::INLJ => hints.if_prefer_inlj(&tables),
            f::INLHJ => hints.if_prefer_inlhj(&tables),
            f::INLMJ => hints.if_prefer_inlmj(&tables),
            f::HJ_BUILD => hints.if_prefer_hj_build(&tables),
            f::HJ_PROBE => hints.if_prefer_hj_probe(&tables),
            f::HASH_JOIN => hints.if_prefer_hash_join(&tables),
            f::NO_HASH_JOIN => hints.if_prefer_no_hash_join(&tables),
            f::MERGE_JOIN => hints.if_prefer_merge_join(&tables),
            f::NO_MERGE_JOIN => hints.if_prefer_no_merge_join(&tables),
            f::NO_INDEX_JOIN => hints.if_prefer_no_index_join(&tables),
            f::NO_INDEX_HASH_JOIN => hints.if_prefer_no_index_hash_join(&tables),
            f::NO_INDEX_MERGE_JOIN => hints.if_prefer_no_index_merge_join(&tables),
            f::BC_JOIN => hints.if_prefer_broadcast_join(&tables),
            f::SHUFFLE_JOIN => hints.if_prefer_shuffle_join(&tables),
            _ => false,
        }
    }
}

/// Go `util.ExtractTableAlias(p, parentOffset)`
/// (`pkg/planner/util/misc.go:263`), without its query block; see
/// [`TableHints::extract_table_alias`].
///
/// The rejection rules are Go's exactly: a plan whose output names disagree on
/// the table (or carry a database with no table) has no single alias, so no
/// hint can name it.
#[must_use]
pub fn extract_table_alias(names: &[FieldName], current_db: &str) -> Option<HintedTable> {
    if names.is_empty() {
        return None;
    }
    let first = names
        .iter()
        .find(|name| !name.names.table.lower.is_empty())?;
    for name in names {
        if name.names.table.lower.is_empty() {
            // "A valid aliasable column should always carry both
            // DBName/TblName together."
            if !name.names.database.lower.is_empty() {
                return None;
            }
            continue;
        }
        let db_conflicts = !name.names.database.lower.is_empty()
            && !first.names.database.lower.is_empty()
            && name.names.database.lower != first.names.database.lower;
        if name.names.table.lower != first.names.table.lower || db_conflicts {
            return None;
        }
    }
    let database = &first.names.database.lower;
    Some(HintedTable {
        database_name: if database.is_empty() { current_db.to_owned() } else { database.to_string() },
        table_name: first.names.table.lower.to_string(),
        ..HintedTable::default()
    })
}

#[cfg(test)]
mod tests {
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;

    use super::get_max_sort_prefix;

    fn column(unique_id: i64) -> Column {
        Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong))
    }

    /// Go `util.GetMaxSortPrefix`, as `PreparePossibleProperties` uses it.
    #[test]
    fn max_sort_prefix_stops_at_the_first_miss() {
        assert_eq!(
            get_max_sort_prefix(&[column(2), column(1), column(9), column(1)], &[column(1), column(2)]),
            [1, 0]
        );
        assert!(get_max_sort_prefix(&[], &[column(1)]).is_empty());
    }
}
