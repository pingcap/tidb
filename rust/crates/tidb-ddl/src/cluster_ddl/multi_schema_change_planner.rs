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

//! Go `pkg/ddl/multi_schema_change_planner.go`: binds the names an ALTER
//! TABLE of several specifications uses, orders the specifications that
//! depend on each other, and keeps the table as the statement leaves it for
//! the builders' checks.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use tidb_ast::{
    AlterPartitionAction, AlterTableAction, ColumnDef, ColumnOption, ColumnPosition, Expr, IndexConstraintKind,
    IndexPart, IndexType, JobColumnPosition, PrimaryKeyStorage, TableOption,
};
use tidb_ddl_jobsubmit::JobSpec;
use tidb_model::{ColumnInfo, Ident, IndexColumn, MultiSchemaInfo};
use tidb_mysql::consts::PrimaryKeyName;

use super::executor_alter::{Executor, ExecutorResult};
use super::modify_column::column_not_exists;
use super::multi_schema_change::{check_mview_min_max_indexes, collect_sub_job};
use super::*;
use crate::executor::ExecutorStore;
use crate::worker::executor_mview::collect_column_names_in_expr;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum MscObjKind {
    Column,
    Index,
}

/// Renames change name slots, never identity. Negative IDs are local to the
/// projection and must not be assigned to owner job arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct MscObjKey {
    kind: MscObjKind,
    id: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct MscNameSlot {
    kind: MscObjKind,
    /// Lower case.
    name: String,
}

fn slot(kind: MscObjKind, name: &CiString) -> MscNameSlot {
    MscNameSlot { kind, name: name.lowercase().to_owned() }
}

#[derive(Debug, Default)]
struct MscObjEntry {
    orig_name: CiString,
    final_name: CiString,
    dropped: bool,
    renamed: bool,
    /// `ALTER INDEX ... VISIBLE | INVISIBLE`: whether it is now invisible.
    invisible: Option<bool>,
}

/// What one specification does; its position in the plan is that of its
/// specification in the statement.
#[derive(Debug, Default)]
struct MscNode {
    reads: Vec<MscObjKey>,
    writes: Vec<MscObjKey>,
    name_claims: Vec<MscNameSlot>,
    name_releases: Vec<MscNameSlot>,
    stale_column_refs: Vec<CiString>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MscEdgeKind {
    /// ADD COLUMN c INT precedes ADD INDEX ic(c) so the index can backfill
    /// from c.
    CreateBeforeUse,
    /// For RENAME COLUMN b TO x, ADD INDEX ix(x), the owner backfills ix
    /// using b before publishing x.
    UseBeforeRename,
    /// DROP INDEX ix must release the name before ADD INDEX ix(a) claims it.
    /// `check_capabilities` currently rejects this combination.
    ReleaseBeforeClaim,
    /// DROP FOREIGN KEY fk must precede DROP INDEX ip so owner FK checks
    /// pass.
    DropForeignKeyBeforeIndex,
    /// Charset options retain statement order, and CONVERT TO follows column
    /// renames.
    CharsetOrder,
}

/// Orders sub-jobs `from` -> `to`. The owner advances them to their last
/// revertible states in order, then publishes changes in the same order in
/// one transaction. ADD COLUMN c need only reach WriteReorganization before
/// ADD INDEX ic(c) backfills. For RENAME COLUMN b TO x, ADD INDEX ix(x), the
/// index runs first so it can use b until the rename takes effect.
#[derive(Clone, Copy, Debug)]
struct MscEdge {
    from: usize,
    to: usize,
    kind: MscEdgeKind,
}

/// Go `multiSchemaPlanner`.
pub(crate) struct MultiSchemaPlanner {
    orig_table: GoShared<TableInfo>,
    projected_table: TableInfo,
    objects: HashMap<MscObjKey, MscObjEntry>,
    orig_names: HashMap<MscNameSlot, MscObjKey>,
    final_names: HashMap<MscNameSlot, MscObjKey>,
    nodes: Vec<MscNode>,
    edges: Vec<MscEdge>,
    next_new_id: i64,
}

fn ci_name(path: &[tidb_ast::Name]) -> CiString {
    CiString::new(tidb_ast::path_name(path))
}

fn run_multi_schema_changes(action: &str) -> DdlPlanError {
    tidb_dbterror::ERR_RUN_MULTI_SCHEMA_CHANGES.fast_gen_by_args(&[action.into()]).into()
}

fn msc_conflict(kind: MscObjKind, name: &str) -> DdlPlanError {
    match kind {
        MscObjKind::Index => tidb_dbterror::ERR_OPERATE_SAME_INDEX.gen_with_stack_by_args(&[name.into()]).into(),
        MscObjKind::Column => tidb_dbterror::ERR_OPERATE_SAME_COLUMN.gen_with_stack_by_args(&[name.into()]).into(),
    }
}

/// The column definition an ADD, MODIFY or CHANGE COLUMN gives.
fn column_def(spec: &AlterTableAction) -> Option<&ColumnDef> {
    match spec {
        AlterTableAction::AddColumn { column, .. }
        | AlterTableAction::ModifyColumn { column, .. }
        | AlterTableAction::ChangeColumn { column, .. } => Some(column),
        _ => None,
    }
}

impl MultiSchemaPlanner {
    /// Go `newMultiSchemaPlanner`.
    pub(super) fn new(table: GoShared<TableInfo>) -> Self {
        let projected_table = table.read().clone_like_go();
        let mut objects = HashMap::new();
        let mut names = HashMap::new();
        let mut seed = |kind, id, name: &CiString| {
            let key = MscObjKey { kind, id };
            names.insert(slot(kind, name), key);
            let entry = MscObjEntry { orig_name: name.clone(), final_name: name.clone(), ..Default::default() };
            objects.insert(key, entry);
        };
        for col in projected_table.columns.iter_deref() {
            let col = col.read();
            seed(MscObjKind::Column, col.id, &col.name);
        }
        for idx in projected_table.indices.iter_deref() {
            let idx = idx.read();
            seed(MscObjKind::Index, idx.id, &idx.name);
        }
        Self {
            orig_table: table,
            projected_table,
            objects,
            orig_names: names.clone(),
            final_names: names,
            nodes: Vec::new(),
            edges: Vec::new(),
            next_new_id: 0,
        }
    }

    fn add(&mut self, node: usize, kind: MscObjKind, name: CiString) -> MscObjKey {
        self.next_new_id -= 1;
        let key = MscObjKey { kind, id: self.next_new_id };
        let node = &mut self.nodes[node];
        node.writes.push(key);
        if !name.lowercase().is_empty() {
            node.name_claims.push(slot(kind, &name));
            self.final_names.insert(slot(kind, &name), key);
        }
        self.objects.insert(key, MscObjEntry { final_name: name, ..Default::default() });
        key
    }

    /// Go `mutate`: `from` becomes `to`, or is dropped when `to` is empty.
    fn mutate(&mut self, node: usize, kind: MscObjKind, from: &CiString, to: CiString) {
        // The builder handles IF EXISTS and missing targets.
        let Some(key) = self.orig_names.get(&slot(kind, from)).copied() else {
            return;
        };
        let node = &mut self.nodes[node];
        node.writes.push(key);
        if from.lowercase() == to.lowercase() {
            return;
        }
        node.name_releases.push(slot(kind, from));
        self.final_names.remove(&slot(kind, from));
        let entry = self.objects.get_mut(&key).expect("a seeded object");
        if to.lowercase().is_empty() {
            entry.dropped = true;
        } else {
            entry.renamed = true;
            node.name_claims.push(slot(kind, &to));
            self.final_names.insert(slot(kind, &to), key);
        }
        entry.final_name = to;
    }

    /// Go `prepare`.
    pub(super) fn prepare(&mut self, specs: &[AlterTableAction], checks_enabled: bool) -> Result<(), DdlPlanError> {
        self.bind_specs(specs)?;
        self.build_graph(specs)?;
        self.check_capabilities(specs, checks_enabled)
    }

    fn bind_specs(&mut self, specs: &[AlterTableAction]) -> Result<(), DdlPlanError> {
        self.bind_mutations(specs);
        self.bind_add_columns(specs)?;
        self.bind_references(specs);
        Ok(())
    }

    fn bind_mutations(&mut self, specs: &[AlterTableAction]) {
        use MscObjKind::{Column, Index};
        self.nodes.resize_with(specs.len(), MscNode::default);
        for (n, spec) in specs.iter().enumerate() {
            match spec {
                AlterTableAction::DropColumn { name, .. } => {
                    let name = ci_name(name);
                    let hidden = tidb_model::column::find_column_info(&self.orig_table.read().columns, name.lowercase())
                        .is_none_or(|col| col.read().hidden);
                    if !hidden {
                        self.mutate(n, Column, &name, CiString::default());
                    }
                }
                AlterTableAction::RenameColumn(rename) => {
                    // The builder skips same-name and case-only renames.
                    let (from, to) = (CiString::new(&*rename.from), CiString::new(&*rename.to));
                    if from.lowercase() != to.lowercase() {
                        self.mutate(n, Column, &from, to);
                    }
                }
                AlterTableAction::ChangeColumn { old_name, column, .. } => {
                    self.mutate(n, Column, &ci_name(old_name), CiString::new(&*column.name));
                }
                AlterTableAction::ModifyColumn { column, .. } => {
                    let name = CiString::new(&*column.name);
                    self.mutate(n, Column, &name, name.clone());
                }
                AlterTableAction::AlterColumnDefault(action) => {
                    let name = ci_name(&action.name);
                    self.mutate(n, Column, &name, name.clone());
                }
                AlterTableAction::DropIndex { name, .. } => {
                    self.mutate(n, Index, &CiString::new(&**name), CiString::default());
                }
                AlterTableAction::DropPrimaryKey(_) => {
                    self.mutate(n, Index, &CiString::new(PrimaryKeyName), CiString::default());
                }
                AlterTableAction::RenameIndex(rename) => {
                    // `validate_rename_index` skips exact matches but keeps
                    // case-only renames.
                    if rename.from != rename.to {
                        self.mutate(n, Index, &CiString::new(&*rename.from), CiString::new(&*rename.to));
                    }
                }
                AlterTableAction::AlterIndexVisibility(action) => {
                    if let Some(key) = self.orig_names.get(&slot(Index, &CiString::new(&*action.name))) {
                        self.nodes[n].writes.push(*key);
                        self.objects.get_mut(key).expect("a seeded object").invisible =
                            Some(action.visibility == tidb_ast::IndexVisibility::Invisible);
                    }
                }
                _ => {}
            }
        }
        let table = &mut self.projected_table;
        let entry = |kind, id| &self.objects[&MscObjKey { kind, id }];
        retain(&mut table.columns, |col| {
            let entry = entry(Column, col.id);
            col.name = entry.final_name.clone();
            !entry.dropped
        });
        retain(&mut table.indices, |idx| {
            let entry = entry(Index, idx.id);
            idx.name = entry.final_name.clone();
            idx.invisible = entry.invisible.unwrap_or(idx.invisible);
            !entry.dropped
        });
        for fk in self.projected_table.foreign_keys.iter_deref() {
            let mut fk = fk.write();
            fk.cols = GoSharedSlice::from_vec(self.project_foreign_key_columns(&fk.cols.snapshot()));
        }
    }

    fn project_index_columns(&self, idx: &IndexInfo) {
        for part in idx.columns.iter_deref() {
            let mut part = part.write();
            part.name = self.projected_column_name(&part.name);
            if let Some(col) =
                tidb_model::column::find_column_info(&self.projected_table.columns, part.name.lowercase())
            {
                part.offset = col.read().offset;
            }
        }
    }

    /// Go `projectForeignKeyColumns`.
    pub(crate) fn project_foreign_key_columns(&self, cols: &[CiString]) -> Vec<CiString> {
        cols.iter().map(|name| self.projected_column_name(name)).collect()
    }

    fn projected_column_name(&self, name: &CiString) -> CiString {
        self.orig_names
            .get(&slot(MscObjKind::Column, name))
            .map(|key| &self.objects[key])
            .filter(|entry| entry.renamed)
            .map_or_else(|| name.clone(), |entry| entry.final_name.clone())
    }

    /// AFTER sees earlier additions only. Index keys see every addition.
    fn bind_add_columns(&mut self, specs: &[AlterTableAction]) -> Result<(), DdlPlanError> {
        for (n, spec) in specs.iter().enumerate() {
            let AlterTableAction::AddColumn { column, position, .. } = spec else {
                continue;
            };
            let name = CiString::new(&*column.name);
            if self.orig_names.contains_key(&slot(MscObjKind::Column, &name)) {
                continue;
            }
            let mut columns: Vec<_> = self.projected_table.columns.iter_deref().collect();
            let mut at = columns.len();
            match position {
                ColumnPosition::Default => {}
                ColumnPosition::First => at = 0,
                ColumnPosition::After(after) => {
                    let after = ci_name(after);
                    let slot = slot(MscObjKind::Column, &after);
                    if let Some(key) = self.final_names.get(&slot) {
                        // AFTER can use an existing column even if its type
                        // changes.
                        if key.id < 0 || self.objects[key].renamed {
                            self.nodes[n].reads.push(*key);
                        }
                        at = columns.iter().position(|col| col.read().id == key.id).map_or(0, |i| i + 1);
                    } else if self.orig_names.contains_key(&slot) {
                        self.nodes[n].stale_column_refs.push(after);
                    } else {
                        return Err(column_not_exists(after.original(), self.projected_table.name.original()));
                    }
                }
            }
            let key = self.add(n, MscObjKind::Column, name.clone());
            let added = ColumnInfo { id: key.id, name, state: SchemaState::PUBLIC, ..ColumnInfo::default() };
            columns.insert(at, GoShared::new(added));
            self.projected_table.columns = handles(columns);
        }
        for (i, col) in self.projected_table.columns.iter_deref().enumerate() {
            col.write().offset = i as i64;
        }
        for idx in self.projected_table.indices.iter_deref() {
            self.project_index_columns(&idx.read());
        }
        Ok(())
    }

    fn bind_references(&mut self, specs: &[AlterTableAction]) {
        use IndexConstraintKind as Kind;
        for (n, spec) in specs.iter().enumerate() {
            match spec {
                AlterTableAction::AddIndexConstraint(index) => {
                    let name = CiString::new(index.name.as_deref().unwrap_or_default());
                    match index.kind {
                        Kind::Key | Kind::Index | Kind::Unique | Kind::UniqueKey | Kind::UniqueIndex => {
                            if index.if_not_exists
                                && self.orig_table.read().find_index_by_name(name.lowercase()).is_some()
                            {
                                continue;
                            }
                            self.add(n, MscObjKind::Index, name);
                        }
                        Kind::PrimaryKey => {
                            self.add(n, MscObjKind::Index, CiString::new(PrimaryKeyName));
                        }
                        Kind::Fulltext | Kind::Spatial | Kind::Vector | Kind::Columnar => {}
                    }
                    self.read_key_parts(n, &index.parts);
                    if let Some(condition) = &index.options.condition {
                        self.read_expr(n, condition);
                    }
                }
                AlterTableAction::AddForeignKey(key) => self.read_key_parts(n, &key.parts),
                _ => {}
            }
            let Some(column) = column_def(spec).filter(|_| !self.nodes[n].writes.is_empty()) else {
                continue;
            };
            for option in &column.options {
                if let ColumnOption::Generated { expression, .. } = option {
                    self.read_expr(n, expression);
                }
            }
            if let AlterTableAction::ChangeColumn { position: ColumnPosition::After(after), .. }
            | AlterTableAction::ModifyColumn { position: ColumnPosition::After(after), .. } = spec
            {
                let after = ci_name(after);
                let key = self.final_names.get(&slot(MscObjKind::Column, &after));
                if key.is_none_or(|key| key.id <= 0 || self.objects[key].renamed) {
                    self.read_column(n, after);
                }
            }
        }
    }

    fn read_key_parts(&mut self, node: usize, parts: &[IndexPart]) {
        for part in parts {
            match part {
                IndexPart::Expr { expr, .. } => self.read_expr(node, expr),
                IndexPart::Column { name, .. } => self.read_column(node, CiString::new(&**name)),
            }
        }
    }

    fn read_column(&mut self, node: usize, name: CiString) {
        let slot = slot(MscObjKind::Column, &name);
        if let Some(key) = self.final_names.get(&slot) {
            self.nodes[node].reads.push(*key);
        } else if self.orig_names.contains_key(&slot) {
            self.nodes[node].stale_column_refs.push(name);
        }
    }

    fn read_expr(&mut self, node: usize, expr: &Expr) {
        for col in collect_column_names_in_expr(expr) {
            self.read_column(node, ci_name(&col));
        }
    }

    fn build_graph(&mut self, specs: &[AlterTableAction]) -> Result<(), DdlPlanError> {
        let mut writers = HashMap::new();
        let mut claims = HashSet::new();
        let mut releases = HashMap::new();
        for (n, node) in self.nodes.iter().enumerate() {
            for key in &node.writes {
                if writers.insert(*key, n).is_some() {
                    return Err(msc_conflict(key.kind, self.objects[key].orig_name.lowercase()));
                }
            }
            for slot in &node.name_claims {
                if !claims.insert(slot) {
                    return Err(msc_conflict(slot.kind, &slot.name));
                }
            }
            releases.extend(node.name_releases.iter().map(|slot| (slot, n)));
        }
        let positions = |wanted: fn(&AlterTableAction) -> bool| -> Vec<usize> {
            specs.iter().enumerate().filter(|(_, spec)| wanted(spec)).map(|(n, _)| n).collect()
        };
        let drop_foreign_keys = positions(|spec| matches!(spec, AlterTableAction::DropForeignKey(_)));
        let rename_columns = positions(|spec| matches!(spec, AlterTableAction::RenameColumn(_)));
        let mut edges = Vec::new();
        let mut prev_charset = None;
        for (n, (node, spec)) in self.nodes.iter().zip(specs).enumerate() {
            let mut after = |from: usize, kind| edges.push(MscEdge { from, to: n, kind });
            let converts = matches!(spec, AlterTableAction::ConvertCharacterSet { .. });
            let sets_charset = matches!(spec, AlterTableAction::SetTableOptions { options }
                if options.iter().any(|option| matches!(option, TableOption::CharacterSet(_) | TableOption::Collate(_))));
            if converts || sets_charset {
                if let Some(prev) = prev_charset.replace(n) {
                    after(prev, MscEdgeKind::CharsetOrder);
                }
                // A rename publishes a column definition built with the old
                // charset. Go: once RENAME COLUMN updates only the name on
                // the owner, these edges and the key-flag preservation in
                // `adjust_table_info_after_modify_column` can go.
                if converts {
                    rename_columns.iter().for_each(|rename| after(*rename, MscEdgeKind::CharsetOrder));
                }
            }
            // The atomic commit batch checks for remaining foreign keys when
            // it starts dropping an index.
            if matches!(spec, AlterTableAction::DropIndex { .. } | AlterTableAction::DropPrimaryKey(_)) {
                drop_foreign_keys.iter().for_each(|drop| after(*drop, MscEdgeKind::DropForeignKeyBeforeIndex));
            }
            for key in &node.reads {
                let Some(writer) = writers.get(key).copied() else {
                    continue;
                };
                let entry = &self.objects[key];
                if key.id < 0 {
                    edges.push(MscEdge { from: writer, to: n, kind: MscEdgeKind::CreateBeforeUse });
                } else if entry.renamed {
                    edges.push(MscEdge { from: n, to: writer, kind: MscEdgeKind::UseBeforeRename });
                } else {
                    return Err(msc_conflict(key.kind, entry.orig_name.lowercase()));
                }
            }
            for slot in &node.name_claims {
                if let Some(release) = releases.get(slot) {
                    edges.push(MscEdge { from: *release, to: n, kind: MscEdgeKind::ReleaseBeforeClaim });
                }
            }
        }
        // Preserve legacy conflict errors unless a dependency requires
        // final-name binding.
        for (n, node) in self.nodes.iter().enumerate() {
            let Some(name) = node.stale_column_refs.first() else {
                continue;
            };
            let mutation = releases[&slot(MscObjKind::Column, name)];
            if !edges.iter().any(|edge: &MscEdge| edge.from == n || edge.to == n || edge.to == mutation) {
                return Err(msc_conflict(MscObjKind::Column, name.lowercase()));
            }
            return Err(if column_def(&specs[n]).is_some() {
                column_not_exists(name.original(), self.orig_table.read().name.original())
            } else {
                tidb_dbterror::ERR_KEY_COLUMN_DOES_NOT_EXITS.gen_with_stack_by_args(&[name.original().into()]).into()
            });
        }
        self.edges = edges;
        Ok(())
    }

    fn check_capabilities(&self, specs: &[AlterTableAction], checks_enabled: bool) -> Result<(), DdlPlanError> {
        for spec in specs {
            self.check_spec_capability(spec, checks_enabled)?;
        }
        for edge in &self.edges {
            let (from, to) = (&specs[edge.from], &specs[edge.to]);
            match edge.kind {
                MscEdgeKind::DropForeignKeyBeforeIndex | MscEdgeKind::CharsetOrder => {}
                MscEdgeKind::ReleaseBeforeClaim => {
                    let slot = &self.nodes[edge.to].name_claims[0];
                    // CHANGE and RENAME validate the target against the
                    // original table.
                    let taken = match slot.kind {
                        MscObjKind::Index => &tidb_dbterror::ERR_DUP_KEY_NAME,
                        MscObjKind::Column => &tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS,
                    };
                    return Err(taken.gen_with_stack_by_args(&[slot.name.as_str().into()]).into());
                }
                MscEdgeKind::CreateBeforeUse => {
                    check_dependent_column(from)?;
                    self.check_column_consumer(to, edge.kind)?;
                }
                MscEdgeKind::UseBeforeRename => {
                    // Only a pure rename preserves the column used for
                    // backfill.
                    let AlterTableAction::RenameColumn(rename) = to else {
                        return Err(run_multi_schema_changes("column dependency"));
                    };
                    let renamed = CiString::new(&*rename.from);
                    if tidb_model::column::find_column_info(&self.orig_table.read().columns, renamed.lowercase())
                        .is_some_and(|col| col.read().is_generated())
                    {
                        return Err(run_multi_schema_changes("rename generated column"));
                    }
                    self.check_column_consumer(from, edge.kind)?;
                }
            }
        }
        Ok(())
    }

    /// Go `checkSpecCapability`: only dispatch clauses whose builders collect
    /// every job through [`MultiSchemaBuildCtx`]. An unsupported clause must
    /// never submit a standalone job during compilation.
    fn check_spec_capability(&self, spec: &AlterTableAction, checks_enabled: bool) -> Result<(), DdlPlanError> {
        let unsupported = |action: ActionType| Err(run_multi_schema_changes(&action.to_string()));
        match spec {
            AlterTableAction::AddColumn { .. }
            | AlterTableAction::DropColumn { .. }
            | AlterTableAction::ModifyColumn { .. }
            | AlterTableAction::ChangeColumn { .. }
            | AlterTableAction::AlterColumnDefault(_)
            | AlterTableAction::RenameColumn(_)
            | AlterTableAction::RenameIndex(_)
            | AlterTableAction::DropIndex { .. }
            | AlterTableAction::DropPrimaryKey(_)
            | AlterTableAction::AlterIndexVisibility(_)
            | AlterTableAction::AddForeignKey(_)
            | AlterTableAction::DropForeignKey(_)
            | AlterTableAction::ConvertCharacterSet { .. }
            | AlterTableAction::SetKeysEnabled(_)
            | AlterTableAction::WithValidation
            | AlterTableAction::WithoutValidation
            | AlterTableAction::OrderByColumns { .. }
            // These return their own errors without building a job.
            | AlterTableAction::AddStatistics { .. }
            | AlterTableAction::DropStatistics { .. } => Ok(()),
            AlterTableAction::RenameTable { .. } => unsupported(ActionType::ACTION_RENAME_TABLE),
            AlterTableAction::SetTiFlashReplica { .. } => unsupported(ActionType::ACTION_SET_TI_FLASH_REPLICA),
            AlterTableAction::DropCheck(_) => unsupported(ActionType::ACTION_DROP_CHECK_CONSTRAINT),
            AlterTableAction::SetAttributes(_) => unsupported(ActionType::ACTION_ALTER_TABLE_ATTRIBUTES),
            AlterTableAction::Cache(tidb_ast::AlterTableCacheMode::Cache) => {
                unsupported(ActionType::ACTION_ALTER_CACHE_TABLE)
            }
            AlterTableAction::Cache(_) => unsupported(ActionType::ACTION_ALTER_NO_CACHE_TABLE),
            AlterTableAction::RemoveTtl(_) => unsupported(ActionType::ACTION_ALTER_TTLREMOVE),
            AlterTableAction::SplitRegion { .. } => {
                unsupported(ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY)
            }
            AlterTableAction::AddIndexConstraint(index) => {
                // Hypothetical indexes mutate session state immediately and
                // cannot be rolled back with the job.
                if index.options.index_type == Some(IndexType::HYPO) {
                    return Err(run_multi_schema_changes("hypothetical index"));
                }
                match index.kind {
                    IndexConstraintKind::Fulltext | IndexConstraintKind::Vector | IndexConstraintKind::Columnar => {
                        unsupported(ActionType::ACTION_ADD_COLUMNAR_INDEX)
                    }
                    _ => Ok(()),
                }
            }
            AlterTableAction::AddCheck(_) if checks_enabled => unsupported(ActionType::ACTION_ADD_CHECK_CONSTRAINT),
            AlterTableAction::AlterCheck(_) if checks_enabled => {
                unsupported(ActionType::ACTION_ALTER_CHECK_CONSTRAINT)
            }
            AlterTableAction::AddCheck(_) | AlterTableAction::AlterCheck(_) => Ok(()),
            AlterTableAction::SetTableOptions { options } => check_table_options_capability(options),
            AlterTableAction::MaskingPolicy(_) => Err(run_multi_schema_changes("masking policy")),
            AlterTableAction::SetAffinityPolicy { .. } => Err(run_multi_schema_changes("AFFINITY_POLICY")),
            AlterTableAction::Partition(action) => self.check_partition_spec_capability(action),
            AlterTableAction::ReadOnly(false) => unsupported(ActionType::ACTION_UNLOCK_TABLE),
            AlterTableAction::ReadOnly(true) => unsupported(ActionType::ACTION_LOCK_TABLE),
            AlterTableAction::SetStatsOptions(_)
            | AlterTableAction::Force
            | AlterTableAction::SecondaryLoad(_)
            | AlterTableAction::TablespaceImport(_)
            // `resolve_alter_table_spec` leaves none of these.
            | AlterTableAction::AddColumns { .. }
            | AlterTableAction::Algorithm(_)
            | AlterTableAction::Lock(_) => Err(unsupported_alter_table_spec()),
        }
    }

    /// The partition clauses of `checkSpecCapability`.
    fn check_partition_spec_capability(&self, action: &AlterPartitionAction) -> Result<(), DdlPlanError> {
        let action = match action {
            AlterPartitionAction::RemovePartitioning => ActionType::ACTION_REMOVE_PARTITIONING,
            AlterPartitionAction::Drop { .. } | AlterPartitionAction::FirstPartitionLessThan { .. } => {
                ActionType::ACTION_DROP_TABLE_PARTITION
            }
            AlterPartitionAction::Truncate { .. } => ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
            AlterPartitionAction::Exchange { .. } => ActionType::ACTION_EXCHANGE_TABLE_PARTITION,
            AlterPartitionAction::Coalesce { .. } | AlterPartitionAction::Reorganize { .. } => {
                ActionType::ACTION_REORGANIZE_PARTITION
            }
            AlterPartitionAction::Repartition(_) => ActionType::ACTION_ALTER_TABLE_PARTITIONING,
            AlterPartitionAction::SetAttributes { .. } => ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES,
            AlterPartitionAction::SetAffinityPolicy { .. } => return Err(run_multi_schema_changes("AFFINITY_POLICY")),
            AlterPartitionAction::Add { .. } | AlterPartitionAction::LastPartitionLessThan { .. } => {
                let hashed = self.orig_table.read().get_partition_info().is_some_and(|partition| {
                    matches!(partition.read().partition_type, tidb_ast::PartitionType::HASH | tidb_ast::PartitionType::KEY)
                });
                match action {
                    AlterPartitionAction::LastPartitionLessThan { .. } if hashed => {
                        return Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                            .gen_with_stack_by_args(&["LAST PARTITION of HASH/KEY partitioned table".into()])
                            .into());
                    }
                    _ if hashed => ActionType::ACTION_REORGANIZE_PARTITION,
                    _ => ActionType::ACTION_ADD_TABLE_PARTITION,
                }
            }
            AlterPartitionAction::SetOptions { options, .. } => {
                if !options.iter().any(|option| matches!(option, TableOption::PlacementPolicy(_))) {
                    return Ok(());
                }
                ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT
            }
            // These clauses return their own errors without building a job.
            AlterPartitionAction::MergeFirstPartitionLessThan { .. }
            | AlterPartitionAction::SplitMaxValuePartition { .. }
            | AlterPartitionAction::Check { .. }
            | AlterPartitionAction::Maintain { .. } => return Ok(()),
            AlterPartitionAction::ImportTablespace { .. } | AlterPartitionAction::DiscardTablespace { .. } => {
                return Err(unsupported_alter_table_spec());
            }
        };
        Err(run_multi_schema_changes(&action.to_string()))
    }

    fn check_column_consumer(&self, spec: &AlterTableAction, kind: MscEdgeKind) -> Result<(), DdlPlanError> {
        let index = match spec {
            AlterTableAction::AddColumn { .. } => return check_dependent_column(spec),
            AlterTableAction::AddIndexConstraint(index) => index,
            AlterTableAction::AddForeignKey(_) => return Err(run_multi_schema_changes("dependent constraint")),
            _ => return Err(run_multi_schema_changes("column dependency")),
        };
        let created = kind == MscEdgeKind::CreateBeforeUse;
        let primary = index.kind == IndexConstraintKind::PrimaryKey;
        match index.kind {
            IndexConstraintKind::PrimaryKey => {
                let table = self.orig_table.read();
                if !created
                    || table.pk_is_handle
                    || table.is_common_handle
                    || index.options.primary_key_storage == Some(PrimaryKeyStorage::Clustered)
                {
                    return Err(run_multi_schema_changes("dependent primary key"));
                }
            }
            IndexConstraintKind::Fulltext
            | IndexConstraintKind::Spatial
            | IndexConstraintKind::Vector
            | IndexConstraintKind::Columnar => return Err(run_multi_schema_changes("dependent constraint")),
            _ => {}
        }
        if index.options.condition.is_some() || (index.options.global && !created) {
            return Err(run_multi_schema_changes("dependent index option"));
        }
        for part in &index.parts {
            let IndexPart::Expr { expr, .. } = part else {
                continue;
            };
            // Hidden columns are built against the original schema.
            let unchanged = |col: tidb_ast::NamePath| {
                self.final_names
                    .get(&slot(MscObjKind::Column, &ci_name(&col)))
                    .is_some_and(|key| key.id >= 0 && !self.objects[key].renamed)
            };
            if !created || primary || !collect_column_names_in_expr(expr).into_iter().all(unchanged) {
                return Err(run_multi_schema_changes("dependent expression index"));
            }
        }
        Ok(())
    }

    /// Go `topoSort`: consumers may merge with indexes still waiting for new
    /// columns, so a ready RENAME COLUMN waits for every other ready one.
    fn topo_sort(&self, specs: &[AlterTableAction]) -> Result<Vec<usize>, DdlPlanError> {
        if self.edges.is_empty() {
            return Ok((0..specs.len()).collect());
        }
        let mut in_degree = vec![0; specs.len()];
        let mut successors = vec![Vec::new(); specs.len()];
        for edge in &self.edges {
            in_degree[edge.to] += 1;
            successors[edge.from].push(edge.to);
        }
        // Go `mscNode.sortPriority`, then the specification's position.
        let ranked = |n: usize| Reverse((matches!(specs[n], AlterTableAction::RenameColumn(_)), n));
        let mut ready: BinaryHeap<_> = (0..specs.len()).filter(|n| in_degree[*n] == 0).map(ranked).collect();
        let mut order = Vec::with_capacity(specs.len());
        while let Some(Reverse((_, n))) = ready.pop() {
            order.push(n);
            for &next in &successors[n] {
                in_degree[next] -= 1;
                if in_degree[next] == 0 {
                    ready.push(ranked(next));
                }
            }
        }
        if order.len() != specs.len() {
            return Err(run_multi_schema_changes("cyclic dependency"));
        }
        Ok(order)
    }

    /// Go `execute`: builds the sub-jobs in dependency order and submits
    /// them as one job.
    pub(super) fn execute<E: ExecutorStore>(
        self,
        executor: &mut Executor<'_, E>,
        ident: &Ident,
        alter: &AlterTableStmt,
    ) -> ExecutorResult {
        let order = self.topo_sort(&alter.actions)?;
        executor.bctx = Some(MultiSchemaBuildCtx::new(self));
        executor.alter_table_specs(ident, alter, order.into_iter().map(|n| &alter.actions[n]))?;
        executor.submit_multi_schema_change(ident)
    }

    /// Go `projectIndex`. Expression parts are rewritten to hidden columns
    /// during index building. Those columns are absent from the projection,
    /// so a partial key must not count as a supporting index for foreign keys
    /// or materialized views.
    fn project_index(&mut self, arg: &tidb_model::IndexArg, primary: bool) {
        if !arg.hidden_cols.is_empty() {
            return;
        }
        let option = arg.index_option.as_ref().map(|option| option.read());
        let mut columns = Vec::new();
        for part in arg.index_part_specifications.iter_deref() {
            let part = part.read();
            let Some(column) = &part.column else {
                return;
            };
            let name = self.projected_column_name(&column.name);
            let Some(col) = tidb_model::column::find_column_info(&self.projected_table.columns, name.lowercase())
            else {
                return;
            };
            let col = col.read();
            columns.push(IndexColumn {
                name,
                length: tidb_ddl_build::index::normalize_index_column_length(&col, part.length),
                offset: col.offset,
                ..IndexColumn::default()
            });
        }
        let idx = IndexInfo {
            name: arg.index_name.clone(),
            state: SchemaState::PUBLIC,
            unique: arg.unique,
            primary,
            condition_expr_string: arg.condition_string.clone(),
            global: arg.global || option.as_ref().is_some_and(|option| option.global),
            invisible: option.as_ref().is_some_and(|option| option.visibility == INDEX_VISIBILITY_INVISIBLE),
            columns: columns.into(),
            ..IndexInfo::default()
        };
        self.projected_table.indices.push_go(idx);
    }

    /// Go `validate`: the checks of the table as the whole statement leaves
    /// it, at submission.
    pub(super) fn validate(
        &mut self,
        info: &MultiSchemaInfo,
        catalog: &SessionExtendedInfoSchema,
        context: &dyn DdlSessionContext,
        schema: &str,
        base_table: &TableInfo,
    ) -> Result<(), DdlPlanError> {
        check_visible_column_cnt(&self.projected_table, 0, 0)?;
        check_add_column_too_many_columns(self.projected_table.columns.len())?;
        // Refresh coverage at submission while preserving this statement's
        // visibility changes and new indexes, which have no ID yet.
        let objects = &self.objects;
        retain(&mut self.projected_table.indices, |idx| {
            if idx.id <= 0 {
                return true;
            }
            let Some(base_idx) = base_table.find_index_by_id(idx.id) else {
                return false;
            };
            let base_idx = base_idx.read();
            if objects[&MscObjKey { kind: MscObjKind::Index, id: idx.id }].invisible.is_none() {
                idx.invisible = base_idx.invisible;
            }
            idx.state = base_idx.state;
            true
        });
        tidb_ddl_build::table_info_build::check_invisible_index_on_pk(&self.projected_table)?;
        for idx in self.orig_table.read().indices.iter_deref() {
            let idx = idx.read();
            if self.objects[&MscObjKey { kind: MscObjKind::Index, id: idx.id }].dropped {
                let drop = idx.clone_like_go();
                self.project_index_columns(&drop);
                crate::foreign_key_build::check_index_needed_in_foreign_key(
                    catalog,
                    schema,
                    &self.projected_table,
                    &drop,
                    Some(self),
                )?;
            }
        }
        check_mview_min_max_indexes(catalog, context, schema, base_table, &self.projected_table, info)
    }
}

/// Go `ast.IndexVisibilityInvisible` as the job's index option keeps it.
const INDEX_VISIBILITY_INVISIBLE: i64 = 2;

fn unsupported_alter_table_spec() -> DdlPlanError {
    tidb_dbterror::ERR_UNSUPPORTED_ALTER_TABLE_SPEC.gen_with_stack_by_args(&[]).into()
}

/// The table options of `checkSpecCapability`. The executor applies placement
/// after all other table options.
fn check_table_options_capability(options: &[TableOption]) -> Result<(), DdlPlanError> {
    let mut placement = false;
    for option in options {
        let action = match option {
            TableOption::AutoIdCache(_) => ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE,
            TableOption::AutoRandomBase(_) | TableOption::ForceAutoRandomBase(_) => {
                ActionType::ACTION_REBASE_AUTO_RANDOM_BASE
            }
            TableOption::ShardRowIdBits(_) => ActionType::ACTION_SHARD_ROW_ID,
            TableOption::Ttl { .. } | TableOption::TtlEnable(_) | TableOption::TtlJobInterval(_) => {
                ActionType::ACTION_ALTER_TTLINFO
            }
            TableOption::Affinity(_) => ActionType::ACTION_ALTER_TABLE_AFFINITY,
            TableOption::PlacementPolicy(_) => {
                placement = true;
                continue;
            }
            TableOption::AutoIncrement(_)
            | TableOption::ForceAutoIncrement(_)
            | TableOption::Comment(_)
            | TableOption::CharacterSet(_)
            | TableOption::Collate(_)
            | TableOption::EngineAttribute(_)
            | TableOption::StorageClass(_)
            | TableOption::Engine(_)
            | TableOption::RowFormat(_)
            | TableOption::Compression(_) => continue,
            _ => return Err(tidb_dbterror::ERR_UNSUPPORTED_ALTER_TABLE_OPTION.gen_with_stack_by_args(&[]).into()),
        };
        return Err(run_multi_schema_changes(&action.to_string()));
    }
    if placement {
        return Err(run_multi_schema_changes(&ActionType::ACTION_ALTER_TABLE_PLACEMENT.to_string()));
    }
    Ok(())
}

/// Go `checkDependentColumn`: an added column another clause uses.
fn check_dependent_column(spec: &AlterTableAction) -> Result<(), DdlPlanError> {
    for option in column_def(spec).into_iter().flat_map(|column| &column.options) {
        match option {
            // Go: before allowing indexes on new virtual columns, online DML
            // must consistently evaluate non-public generated expressions, so
            // writable indexes get the computed key instead of the origin
            // default (NULL).
            ColumnOption::Generated { .. } => return Err(run_multi_schema_changes("dependent generated column")),
            ColumnOption::Check(_) | ColumnOption::InlineKey(_) | ColumnOption::Reference(_) => {
                return Err(run_multi_schema_changes("dependent column option"));
            }
            _ => {}
        }
    }
    Ok(())
}

fn handles<T>(values: Vec<GoShared<T>>) -> GoSharedPointerSlice<T> {
    GoSharedPointerSlice::from_handles(values.into_iter().map(Some).collect())
}

/// Go `slices.DeleteFunc` whose function also edits what it keeps.
fn retain<T>(values: &mut GoSharedPointerSlice<T>, mut keep: impl FnMut(&mut T) -> bool) {
    *values = handles(values.iter_deref().filter(|value| keep(&mut value.write())).collect());
}

/// Go `multiSchemaBuildCtx`: while an executor has one, the jobs its builders
/// make are collected instead of submitted.
pub(crate) struct MultiSchemaBuildCtx {
    pub(super) planner: MultiSchemaPlanner,
    pub(super) info: MultiSchemaInfo,
    added_indexes: HashSet<String>,
}

impl MultiSchemaBuildCtx {
    /// Go `newMultiSchemaBuildCtx`.
    pub(super) fn new(planner: MultiSchemaPlanner) -> Self {
        Self { planner, info: MultiSchemaInfo::default(), added_indexes: HashSet::new() }
    }

    /// Go `resolvePreRenameColumn`: backfill runs before the rename becomes
    /// public.
    fn resolve_pre_rename_column(&self, column: &mut tidb_ast::ColumnName) {
        let entry = self
            .planner
            .final_names
            .get(&slot(MscObjKind::Column, &column.name))
            .map(|key| &self.planner.objects[key]);
        if let Some(entry) = entry.filter(|entry| entry.renamed) {
            column.name = entry.orig_name.clone();
        }
    }

    /// Go `collect`.
    fn collect(&mut self, spec: JobSpec) -> Result<(), DdlPlanError> {
        let planner = &mut self.planner;
        let table = &mut planner.projected_table;
        match (spec.job.type_, &spec.args) {
            (ActionType::ACTION_ADD_COLUMN, JobArgsValue::TableColumn(Some(args))) => {
                let col = args.read().col.clone().expect("ADD COLUMN has its column");
                let mut col = col.read().clone_like_go();
                let dst = tidb_model::column::find_column_info(&table.columns, col.name.lowercase())
                    .filter(|dst| dst.read().id < 0)
                    .ok_or_else(|| {
                        tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
                            .gen_with_stack_by_args(&[col.name.original().into()])
                    })?;
                let mut dst = dst.write();
                (col.id, col.offset, col.state) = (dst.id, dst.offset, SchemaState::PUBLIC);
                *dst = col;
            }
            (ActionType::ACTION_MODIFY_COLUMN, JobArgsValue::ModifyColumn(Some(args))) => {
                let args = args.read();
                let name = planner.projected_column_name(&args.old_column_name);
                if let Some(dst) = tidb_model::column::find_column_info(&planner.projected_table.columns, name.lowercase()) {
                    let mut col = args.column.as_ref().expect("MODIFY COLUMN has its column").read().clone_like_go();
                    let mut dst = dst.write();
                    (col.id, col.offset, col.state, col.name) = (dst.id, dst.offset, dst.state, dst.name.clone());
                    *dst = col;
                }
            }
            (ActionType::ACTION_ADD_FOREIGN_KEY, JobArgsValue::AddForeignKey(Some(args))) => {
                table.foreign_keys.push_handle_go(args.read().fk_info.clone());
            }
            (ActionType::ACTION_DROP_FOREIGN_KEY, JobArgsValue::DropForeignKey(Some(args))) => {
                let name = args.read().foreign_key_name.get();
                retain(&mut table.foreign_keys, |fk| fk.name.lowercase() != name.lowercase());
            }
            (
                action @ (ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY),
                JobArgsValue::ModifyIndex(Some(args)),
            ) => {
                let arg = args.read().index_args.get(0).expect("ADD INDEX has its index");
                let arg = arg.read();
                let name = arg.index_name.lowercase();
                if table.find_index_by_name(name).is_some() || !self.added_indexes.insert(name.to_owned()) {
                    return Err(msc_conflict(MscObjKind::Index, name));
                }
                planner.project_index(&arg, action == ActionType::ACTION_ADD_PRIMARY_KEY);
            }
            _ => {}
        }
        collect_sub_job(&mut self.info, spec);
        Ok(())
    }
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `submitOrCollect`.
    pub(super) fn submit_or_collect(&mut self, job: Job, args: JobArgsValue) -> ExecutorResult {
        match &mut self.bctx {
            None => self.do_ddl_job2(job, args),
            Some(bctx) => Ok(bctx.collect(JobSpec { job, args, id_allocated: false })?),
        }
    }

    /// Go `multiSchemaBuildCtx.validationTable`: the table the whole
    /// statement leaves, else `orig`.
    pub(super) fn validation_table<'t>(&'t self, orig: &'t TableInfo) -> &'t TableInfo {
        self.bctx.as_ref().map_or(orig, |bctx| &bctx.planner.projected_table)
    }

    /// The build context when some clause depends on another.
    fn ordered_bctx(&self) -> Option<&MultiSchemaBuildCtx> {
        self.bctx.as_ref().filter(|bctx| !bctx.planner.edges.is_empty())
    }

    /// Go `resolvePreRenamePosition`.
    pub(super) fn resolve_pre_rename_position(&self, mut position: JobColumnPosition) -> JobColumnPosition {
        if let (Some(bctx), Some(column)) = (self.ordered_bctx(), &mut position.relative_column) {
            bctx.resolve_pre_rename_column(column);
        }
        position
    }

    /// Go `resolvePreRenameIndexParts`.
    pub(super) fn resolve_pre_rename_index_parts(
        &self,
        mut parts: Vec<tidb_ast::IndexPartSpecification>,
    ) -> Vec<tidb_ast::IndexPartSpecification> {
        if let Some(bctx) = self.ordered_bctx() {
            parts.iter_mut().filter_map(|part| part.column.as_mut()).for_each(|column| {
                bctx.resolve_pre_rename_column(column);
            });
        }
        parts
    }
}

/// Go `pkg/ddl/multi_schema_change_planner_test.go`.
#[cfg(test)]
mod tests {
    use super::*;
    use tidb_model::table::{MaterializedViewBaseInfo, MaterializedViewInfo, MaterializedViewLogInfo};
    use tidb_model::{IndexArg, ModifyColumnArgs, ModifyIndexArgs, SubJob};

    fn public_column(id: i64, name: &str, offset: i64) -> ColumnInfo {
        ColumnInfo { id, name: CiString::new(name), offset, state: SchemaState::PUBLIC, ..Default::default() }
    }

    fn table_of(columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo { name: CiString::new("t"), columns: columns.into(), ..Default::default() }
    }

    fn specs_of(sql: &str) -> Vec<AlterTableAction> {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(&format!("alter table t {sql}")).unwrap() else {
            panic!("{sql} is a DDL statement");
        };
        match &*ddl {
            tidb_ast::DdlStmt::AlterTable(alter) => alter.actions.clone(),
            other => panic!("{sql}: {other:?}"),
        }
    }

    fn bind(orig: &TableInfo, sql: &str) -> (MultiSchemaPlanner, Vec<AlterTableAction>) {
        let specs = specs_of(sql);
        let mut planner = MultiSchemaPlanner::new(GoShared::new(orig.clone_like_go()));
        planner.bind_specs(&specs).unwrap();
        (planner, specs)
    }

    fn edges(planner: &MultiSchemaPlanner) -> Vec<(usize, usize, MscEdgeKind)> {
        planner.edges.iter().map(|edge| (edge.from, edge.to, edge.kind)).collect()
    }

    fn message(error: DdlPlanError) -> String {
        error.to_sql_error().message
    }

    fn column_names(planner: &MultiSchemaPlanner) -> Vec<String> {
        planner.projected_table.columns.iter_deref().map(|col| col.read().name.lowercase().to_owned()).collect()
    }

    /// Go `TestMultiSchemaPlannerGraph`.
    #[test]
    fn test_multi_schema_planner_graph() {
        let mut orig = table_of(vec![public_column(1, "b", 0)]);
        for sql in [
            "add c int not null, add primary key(b,c) nonclustered",
            "add c int, add unique index u(c) global",
            "add c int, add index imix((b+1),c)",
        ] {
            let (mut p, specs) = bind(&orig, sql);
            p.build_graph(&specs).unwrap();
            assert_eq!(edges(&p), [(0, 1, MscEdgeKind::CreateBeforeUse)], "{sql}");
            p.check_capabilities(&specs, false).unwrap();
        }
        for sql in [
            "add c int not null, add primary key(c) clustered",
            "rename column b to x, add primary key(x)",
            "rename column b to x, add index ix(x) global",
            "rename column b to x, add g int as (x+1), add index ig(g)",
            "add c int, add index imix((c+1),c)",
            "rename column b to x, add c int, add index imix((x+1),c)",
        ] {
            let (mut p, specs) = bind(&orig, sql);
            p.build_graph(&specs).unwrap();
            let error = message(p.check_capabilities(&specs, false).unwrap_err());
            assert!(error.starts_with("Unsupported multi schema change for "), "{sql}: {error}");
        }
        for (sql, action) in [
            ("add g int as (b+1) virtual, add index ig(g)", "dependent generated column"),
            ("add c int remove partitioning", "alter table remove partitioning"),
            ("add c int, set tiflash replica 1", "set tiflash replica"),
            ("add c int, ttl = b + interval 1 day", "alter table ttl"),
            ("add c int, placement policy pp", "alter table placement"),
            ("add c int, add columnar index idx(b) using inverted", "add columnar index"),
            ("add c int partition p0 placement policy pp", "alter table partition placement"),
            ("add c int, auto_random_base = 100", "rebase auto_random ID"),
            ("add c int, shard_row_id_bits = 1", "shard row ID"),
            ("add c int, add partition partitions 2", "add partition"),
            ("add c int, coalesce partition 1", "alter table reorganize partition"),
        ] {
            let (mut p, specs) = bind(&orig, sql);
            p.build_graph(&specs).unwrap();
            assert_eq!(
                message(p.check_capabilities(&specs, false).unwrap_err()),
                format!("Unsupported multi schema change for {action}"),
                "{sql}"
            );
        }

        let mut hashed = orig.clone_like_go();
        hashed.partition = Some(GoShared::new(tidb_model::PartitionInfo {
            enable: true,
            partition_type: tidb_ast::PartitionType::HASH,
            ..Default::default()
        }));
        let (hash, specs) = bind(&hashed, "add c int, add partition partitions 2");
        assert_eq!(
            message(hash.check_capabilities(&specs, false).unwrap_err()),
            "Unsupported multi schema change for alter table reorganize partition"
        );
        let (mut p, specs) = bind(&orig, "rename column b to x, add index ix(x,f), add column f int after x");
        p.build_graph(&specs).unwrap();
        p.check_capabilities(&specs, false).unwrap();
        let mut got = edges(&p);
        got.sort_by_key(|(from, to, _)| (*from, *to));
        assert_eq!(
            got,
            [
                (1, 0, MscEdgeKind::UseBeforeRename),
                (2, 0, MscEdgeKind::UseBeforeRename),
                (2, 1, MscEdgeKind::CreateBeforeUse),
            ]
        );
        assert_eq!(p.topo_sort(&specs).unwrap(), [2, 1, 0]);
        assert_eq!(p.orig_table.read().columns.get(0).unwrap().read().name.lowercase(), "b");
        assert_eq!(column_names(&p)[0], "x");
        p.edges.push(MscEdge { from: 0, to: 2, kind: MscEdgeKind::CreateBeforeUse });
        p.topo_sort(&specs).unwrap_err();
        // Changing only the table default must not be deferred past a rename.
        let charset = ", default character set utf8mb4 collate utf8mb4_general_ci";
        let (mut p, specs) = bind(&orig, &format!("rename column b to x, add index ix(x){charset}"));
        p.build_graph(&specs).unwrap();
        assert_eq!(p.topo_sort(&specs).unwrap(), [1, 2, 0]);
        let (mut p, specs) = bind(&orig, "drop column b, rename column b to x");
        assert_eq!(message(p.build_graph(&specs).unwrap_err()), "Unsupported operate same column 'b'");

        orig.columns.push_go(public_column(2, "c", 1));
        orig.columns.push_go(ColumnInfo { hidden: true, ..public_column(3, "_V$_ix_0", 2) });
        for (sql, name) in [("modify column c int", "c"), ("change column c x int", "x"), ("rename column c to x", "x")] {
            let (p, _) = bind(&orig, sql);
            let mut job = Job::default();
            job.type_ = ActionType::ACTION_MODIFY_COLUMN;
            let args = JobArgsValue::ModifyColumn(Some(GoShared::new(ModifyColumnArgs {
                old_column_name: CiString::new("c"),
                column: Some(GoShared::new(ColumnInfo {
                    name: CiString::new("c"),
                    comment: "updated".into(),
                    ..Default::default()
                })),
                ..Default::default()
            })));
            let mut ctx = MultiSchemaBuildCtx::new(p);
            ctx.collect(JobSpec { job, args, id_allocated: false }).unwrap();
            let col = ctx.planner.projected_table.columns.get(1).unwrap();
            let col = col.read();
            assert_eq!(
                (col.id, col.offset, col.state, col.name.lowercase(), &*col.comment),
                (2, 1, SchemaState::PUBLIC, name, "updated"),
                "{sql}"
            );
        }
        let all = ["b", "c", "_v$_ix_0"];
        for prefix in ["drop column ", "drop column if exists "] {
            assert_eq!(column_names(&bind(&orig, &format!("{prefix}missing")).0), all);
            assert_eq!(column_names(&bind(&orig, &format!("{prefix}c")).0), ["b", "_v$_ix_0"]);
        }
        assert_eq!(column_names(&bind(&orig, "drop column if exists _V$_ix_0").0), all);
    }

    fn add_index_spec(arg: IndexArg) -> JobSpec {
        let mut job = Job::default();
        job.type_ = ActionType::ACTION_ADD_INDEX;
        let args = ModifyIndexArgs { index_args: vec![arg].into(), ..Default::default() };
        JobSpec { job, args: JobArgsValue::ModifyIndex(Some(GoShared::new(args))), id_allocated: false }
    }

    fn part(name: &str, length: i64) -> tidb_ast::IndexPartSpecification {
        tidb_ast::IndexPartSpecification {
            column: Some(Box::new(tidb_ast::ColumnName { name: CiString::new(name), ..Default::default() })),
            length,
            ..Default::default()
        }
    }

    /// Go `TestMultiSchemaPlannerExpressionProjection`.
    #[test]
    fn test_multi_schema_planner_expression_projection() {
        let hidden = CiString::new("_V$_iexpr_0");
        let mut ctx = MultiSchemaBuildCtx::new(MultiSchemaPlanner::new(GoShared::new(TableInfo::default())));
        ctx.collect(add_index_spec(IndexArg {
            index_name: CiString::new("iexpr"),
            index_part_specifications: vec![part("_V$_iexpr_0", -1)].into(),
            hidden_cols: vec![ColumnInfo { name: hidden, hidden: true, ..Default::default() }].into(),
            ..Default::default()
        }))
        .unwrap();
        assert!(ctx.planner.projected_table.indices.is_empty());
        assert_eq!(ctx.info.sub_jobs.len(), 1);
    }

    /// Go `TestMultiSchemaPlannerRefreshedMView`.
    #[test]
    fn test_multi_schema_planner_refreshed_m_view() {
        const REQUIRED: &str = "required by materialized view mv";
        let context = tidb_sessionctx::StmtContext::for_query();
        let index = |id: i64, name: &str| IndexInfo {
            id,
            name: CiString::new(name),
            state: SchemaState::PUBLIC,
            columns: vec![IndexColumn { name: CiString::new("a"), length: -1, ..Default::default() }].into(),
            ..Default::default()
        };
        let mut orig = table_of(vec![public_column(1, "a", 0), public_column(2, "b", 1)]);
        orig.id = 1;
        orig.state = SchemaState::PUBLIC;
        orig.indices.push_go(index(1, "ia"));

        // A view created after planning now depends on the index being dropped.
        let mut base = orig.clone_like_go();
        base.materialized_view_base =
            Some(GoShared::new(MaterializedViewBaseInfo { mlog_id: 2, mview_ids: vec![3].into(), ..Default::default() }));
        let mlog = TableInfo {
            id: 2,
            name: CiString::new("mlog"),
            materialized_view_log: Some(GoShared::new(MaterializedViewLogInfo {
                base_table_id: 1,
                columns: vec![CiString::new("a"), CiString::new("b")].into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mv = TableInfo {
            id: 3,
            name: CiString::new("mv"),
            materialized_view: Some(GoShared::new(MaterializedViewInfo {
                base_table_ids: vec![1].into(),
                sql_content: "select a,min(b),count(1) from t group by a".into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let catalog =
            crate::worker::executor_mview::mview_worker_tests::mock_info_schema(vec![base.clone_like_go(), mlog, mv]);
        let mut add_column = SubJob::default();
        add_column.type_ = ActionType::ACTION_ADD_COLUMN;
        let mut drop_index = SubJob::default();
        drop_index.type_ = ActionType::ACTION_DROP_INDEX;
        let dropped = ModifyIndexArgs {
            index_args: vec![IndexArg { index_name: CiString::new("ia"), ..Default::default() }].into(),
            ..Default::default()
        };
        drop_index.job_args = tidb_model::GoAny::new(JobArgsValue::ModifyIndex(Some(GoShared::new(dropped))));
        let info = MultiSchemaInfo { sub_jobs: vec![add_column, drop_index].into(), ..Default::default() };

        let sql = "add c int, drop index ia";
        let refused = |mut planner: MultiSchemaPlanner, base: &TableInfo| {
            let error = message(planner.validate(&info, &catalog, &context, "test", base).unwrap_err());
            assert!(error.contains(REQUIRED), "{error}");
            planner
        };
        refused(bind(&orig, sql).0, &base);

        // A full-length prefix covers the column as the whole column does.
        for (length, want) in [(10, -1), (3, 3)] {
            let table = base.clone_like_go();
            table.columns.get(0).unwrap().write().field_type =
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Varchar).with_flen(10);
            let (mut planner, specs) = bind(&table, &format!("add c int, add index j(a({length})), drop index ia"));
            planner.build_graph(&specs).unwrap();
            planner.check_capabilities(&specs, false).unwrap();
            planner.project_index(
                &IndexArg {
                    index_name: CiString::new("j"),
                    index_part_specifications: vec![part("a", length)].into(),
                    index_option: Some(GoShared::new(tidb_ast::IndexOption { global: true, ..Default::default() })),
                    ..Default::default()
                },
                false,
            );
            {
                let j = planner.projected_table.find_index_by_name("j").unwrap();
                let j = j.read();
                assert!(j.global);
                assert_eq!(j.columns.get(0).unwrap().read().length, want);
            }
            if want > 0 {
                refused(planner, &table);
            } else {
                planner.validate(&info, &catalog, &context, "test", &table).unwrap();
            }
        }

        let mut before = base.clone_like_go();
        before.indices.push_go(index(2, "ib"));
        // A covering index another statement dropped.
        refused(bind(&before, sql).0, &base);
        // A covering index that is becoming write only.
        let refreshed = before.clone_like_go();
        refreshed.find_index_by_id(2).unwrap().write().state = SchemaState::WRITE_ONLY;
        let planner = refused(bind(&before, sql).0, &refreshed);
        let ib = planner.projected_table.find_index_by_id(2).unwrap();
        assert_eq!(ib.read().state, SchemaState::WRITE_ONLY);
        // A covering index another statement hid.
        let refreshed = before.clone_like_go();
        refreshed.find_index_by_id(2).unwrap().write().invisible = true;
        refused(bind(&before, sql).0, &refreshed);
    }
}
