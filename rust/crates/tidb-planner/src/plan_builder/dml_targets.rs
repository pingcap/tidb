// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `buildDelete`'s resolution of `DELETE t1, t2 FROM ...` targets
//! (`logical_plan_builder.go:6580-6627`) over `collectTableName`
//! (`:7662`): a target names a source of the `FROM` by its alias, or, when the
//! source has none, by `schema.table`; only a source that is a base table may
//! be deleted from.

use tidb_model::TableInfoHolder;
use std::collections::BTreeMap;

use tidb_ast::{DeleteKind, DeleteStmt, Join, JoinNode, Name, TableRef, WithClause};
use tidb_hack::go_to_lower;

use tidb_infoschema::table_source::TableSource;
use super::delete_pruning::DeleteTarget;
use super::PlanBuilder;
use tidb_planner_core_base::PlanError;

/// The sources of a multi-table DELETE's `FROM` by name: Go's `updatableList`
/// and `tableNameByKey`.
pub(crate) struct DeleteSources<'a>(BTreeMap<String, DeleteSource<'a>>);

/// One source: the table its name stands for, unless it is a derived table,
/// and whether a write may name it.
#[derive(Clone, Copy)]
pub(crate) struct DeleteSource<'a> {
    table: Option<&'a TableRef>,
    can_update: bool,
}

impl<'a> DeleteSources<'a> {
    /// The sources of `from`; `current_db` is in lower case.
    pub(crate) fn of(with: Option<&WithClause>, from: &'a Join, current_db: &str) -> Self {
        let mut sources = Self(BTreeMap::new());
        sources.collect_join(with, current_db, from);
        sources
    }

    fn collect_join(&mut self, with: Option<&WithClause>, current_db: &str, join: &'a Join) {
        self.collect_table_name(with, current_db, &join.left);
        if let Some(right) = &join.right {
            self.collect_table_name(with, current_db, right);
        }
    }

    /// Go `collectTableName`.
    fn collect_table_name(&mut self, with: Option<&WithClause>, current_db: &str, node: &'a JoinNode) {
        match node {
            JoinNode::Join(join) => self.collect_join(with, current_db, join),
            JoinNode::Table(table) => {
                // Go's preprocessor has filled the schema of every base table;
                // a CTE reference has none and cannot be written.
                let cte = is_cte(with, table);
                let name = match (&table.alias, table.name.as_slice()) {
                    (Some(alias), _) => go_to_lower(alias),
                    (None, [name]) if !cte => format!("{current_db}.{}", go_to_lower(name)),
                    (None, path) => path.iter().map(|part| go_to_lower(part)).collect::<Vec<_>>().join("."),
                };
                self.0.insert(name, DeleteSource { table: Some(table), can_update: !cte });
            }
            JoinNode::Derived { alias, .. } => {
                if let Some(alias) = alias {
                    self.0.insert(go_to_lower(alias), DeleteSource { table: None, can_update: false });
                }
            }
        }
    }

    /// Whether a bare name is one of the sources by itself (an alias, a CTE).
    pub(crate) fn has(&self, name: &str) -> bool {
        self.0.contains_key(&go_to_lower(name))
    }

    /// Go `resolveMultiDeleteTarget`: an unqualified alias matches before
    /// `current_db.table`. Answers the table and whether it can be written.
    pub(crate) fn resolve_multi_delete_target(
        &self,
        target: &[Name],
        current_db: &str,
    ) -> Option<(Option<&'a TableRef>, bool)> {
        let source = match target {
            [name] => {
                let name = go_to_lower(name);
                self.0.get(&name).or_else(|| self.0.get(&format!("{current_db}.{name}")))
            }
            [schema, name] => self.0.get(&format!("{}.{}", go_to_lower(schema), go_to_lower(name))),
            _ => None,
        }?;
        Some((source.table, source.can_update))
    }
}

fn is_cte(with: Option<&WithClause>, table: &TableRef) -> bool {
    let [name] = table.name.as_slice() else {
        return false;
    };
    with.is_some_and(|with| with.ctes.iter().any(|cte| tidb_mysql::lowercase_equal(&cte.name, name)))
}

impl<S: TableSource, C: tidb_exprctx::Columns> PlanBuilder<'_, S, C> {
    /// The tables a multi-table DELETE removes rows from, in the order its
    /// target list names them, each once.
    ///
    /// `ErrUnknownTable` ("MULTI DELETE") for a name the `FROM` does not
    /// provide, `ErrNonUpdatableTable` for one it provides as a derived
    /// table or CTE, and Go's plain refusal of a view or a sequence.
    pub fn resolve_delete_targets(
        &self,
        delete: &DeleteStmt,
    ) -> Result<Vec<DeleteTarget>, PlanError> {
        let DeleteKind::Multi { targets, from, .. } = &delete.kind else {
            return Err(PlanError::internal(
                "target resolution is for a multi-table DELETE",
            ));
        };
        let current_database = go_to_lower(self.source.current_database());
        let sources = DeleteSources::of(delete.with.as_ref(), from, &current_database);
        let mut resolved: Vec<DeleteTarget> = Vec::new();
        for target in targets {
            let written = target.last().map_or("", |name| name.as_str());
            let Some((table_ref, can_update)) = sources.resolve_multi_delete_target(target, &current_database) else {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_UNKNOWN_TABLE
                        .gen_with_stack_by_args(&[written.into(), "MULTI DELETE".into()]),
                ));
            };
            if !can_update {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                        .gen_with_stack_by_args(&[written.into(), "DELETE".into()]),
                ));
            }
            let table_ref = table_ref.ok_or_else(|| PlanError::internal("an updatable name has no table"))?;
            let (database, table) = match table_ref.name.as_slice() {
                [table] => (self.source.current_database(), table.as_str()),
                [database, table] => (database.as_str(), table.as_str()),
                _ => return Err(PlanError::internal("a table reference has no name")),
            };
            if self.source.try_find_view(database, table)?.is_some() {
                return Err(PlanError::internal(format!(
                    "delete view {written} is not supported now"
                )));
            }
            if self.source.find_sequence(database, table).is_some() {
                return Err(PlanError::internal(format!(
                    "delete sequence {written} is not supported now"
                )));
            }
            let meta = self.source.try_find_table(database, table)?.ok_or_else(|| {
                PlanError::from(
                    tidb_infoschema::err_table_not_exists(database, table),
                )
            })?;
            // Go master `buildDelete`: the target by the name it is written.
            if let Some(info) = &meta.table_info {
                crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), written, "DELETE")?;
            }
            let target = DeleteTarget {
                database: meta.db_name.clone(),
                table: meta.table_name().to_string(),
                visible: go_to_lower(written),
            };
            if !resolved.iter().any(|existing| {
                existing.database == target.database
                    && existing.table == target.table
                    && existing.visible == target.visible
            }) {
                resolved.push(target);
            }
        }
        Ok(resolved)
    }
}
