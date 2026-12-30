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

use std::any::Any;
use hashbrown::{HashMap, HashSet};

use tidb_ast::{Hint, HintKind, HintTable, Stmt, Visitable, Visitor};

use tidb_terror::MysqlError;

use crate::restore_table_optimizer_hint;
use crate::statement::optimizer;

const DEFAULT_UPDATE_BLOCK_NAME: &str = "upd_1";
const DEFAULT_DELETE_BLOCK_NAME: &str = "del_1";
const DEFAULT_SELECT_BLOCK_PREFIX: &str = "sel_";

/// Go `NodeType` used by SQL binding query-block normalization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeType {
    /// UPDATE statement.
    Update,
    /// DELETE statement.
    Delete,
    /// SELECT or INSERT ... SELECT statement.
    Select,
    /// Any unsupported statement kind.
    Invalid,
}

/// Go `QBHintBuildState`.
#[derive(Clone, Debug, Default)]
pub struct QBHintBuildState {
    qb_offset_to_hints: HashMap<i32, Vec<Hint>>,
    hint_identities: HashMap<i32, HashSet<usize>>,
    view_qb_name_used: Option<HashSet<String>>,
}

/// The subset of Go's `qbNameMap4View`/`viewHints` that matched one view
/// reference in the outer query block. It remains opaque so callers cannot
/// construct a query-block state that Go's matching pass could not produce.
#[derive(Clone, Debug, Default)]
pub struct ViewHintContext {
    qb_name_to_tables: HashMap<String, Vec<HintTable>>,
    qb_name_to_hints: HashMap<String, Vec<Hint>>,
}

/// Go `QBHintHandler`: AST-derived query-block and view-hint metadata.
#[derive(Clone, Debug, Default)]
pub struct QBHintHandler {
    qb_name_to_select_offset: HashMap<String, i32>,
    view_qb_name_to_table: HashMap<String, Vec<HintTable>>,
    view_qb_name_to_hints: HashMap<String, Vec<Hint>>,
    /// Each SELECT block's hints after `handleViewHints` moved the view hints
    /// out, keyed by its offset. Go rewrites `node.TableHints` in place; a
    /// planner reading an unrewritten AST takes the block's hints from here.
    left_hints: HashMap<i32, tidb_ast::HintList>,
    warnings: Vec<MysqlError>,
    select_stmt_offset: i32,
    /// The tables of the query blocks in visit order, see
    /// [`Self::resolve_hint_db_name`].
    block_tables: Vec<BlockTable>,
    /// The offsets of the query blocks being visited.
    offset_stack: Vec<i32>,
}

/// Go `blockTable`: a table referenced in a query block, by its alias if it
/// has one; `db_name` is empty when the name is written without a database.
#[derive(Clone, Debug, Default)]
struct BlockTable {
    offset: i32,
    /// As written: only a hint that names a table compares them.
    db_name: tidb_ast::Name,
    name: tidb_ast::Name,
}

impl QBHintHandler {
    /// Go `NewQBHintHandler(nil)`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds handler metadata while applying Go's view-hint extraction to
    /// the supplied statement AST.
    pub fn build(statement: &mut Stmt) -> Self {
        let mut handler = Self::new();
        statement.accept(&mut handler);
        handler
    }

    /// Builds handler metadata for `node` where it is: its query blocks are
    /// numbered, and the hints left to each block stay with the handler.
    pub fn read(node: &impl Visitable) -> Self {
        let mut handler = Self::new();
        node.accept_ref(&mut handler);
        handler
    }

    /// Builds handler metadata for the SELECT-shaped source an UPDATE or
    /// DELETE plans, which carries the statement's hints: Go's `Enter` arm
    /// for those statements (`checkQueryBlockHints(node.TableHints, 0)`), so
    /// the hints belong to block 0 and only the queries nested in the
    /// source are numbered.
    pub fn read_dml_source(source: &tidb_ast::SelectStmt) -> Self {
        let mut handler = Self::new();
        handler.check_query_block_hints(&source.hints, 0);
        if let Some(from) = &source.from {
            from.accept_ref(&mut handler);
        }
        if let Some(where_clause) = &source.where_clause {
            where_clause.accept_ref(&mut handler);
        }
        for item in &source.order_by {
            item.accept_ref(&mut handler);
        }
        if let Some(limit) = &source.limit {
            limit.accept_ref(&mut handler);
        }
        handler
    }

    /// Go `NewBuildState`.
    pub fn new_build_state(&self) -> QBHintBuildState {
        QBHintBuildState {
            view_qb_name_used: (!self.view_qb_name_to_table.is_empty())
                .then(|| HashSet::with_capacity(self.view_qb_name_to_table.len())),
            ..QBHintBuildState::default()
        }
    }

    /// Go `recordBlockTable`: a table or aliased derived table of the query
    /// block being visited; tables outside any SELECT (UPDATE and DELETE
    /// targets) belong to block 0.
    fn record_block_table(&mut self, db_name: Option<&tidb_ast::Name>, name: &tidb_ast::Name) {
        let offset = self.offset_stack.last().copied().unwrap_or(0);
        self.block_tables.push(BlockTable {
            offset,
            db_name: db_name.cloned().unwrap_or_default(),
            name: name.clone(),
        });
    }

    /// Go `resolveHintDBName`: the database of a hint table name written
    /// without one. The current database if the query block at `offset` has
    /// a table or alias of that name in the current database, or none at
    /// all; otherwise, if every table of that name in the block is in one
    /// other database, that database (`HASH_JOIN(t)` applies to `db1.t`
    /// whatever the current database); if they are in several, the name is
    /// ambiguous and the current database is kept, so the hint matches none.
    pub fn resolve_hint_db_name(&self, offset: i32, table_name: &str, current_db: &str) -> String {
        let mut resolved: Option<&str> = None;
        for table in self.block_tables.iter().filter(|table| table.offset == offset) {
            if !tidb_mysql::lowercase_equal(&table.name, table_name) {
                continue;
            }
            if table.db_name.is_empty() || tidb_mysql::lowercase_equal(&table.db_name, current_db) {
                return current_db.to_owned();
            }
            if resolved.is_some_and(|resolved| !tidb_mysql::lowercase_equal(resolved, &table.db_name)) {
                return current_db.to_owned();
            }
            resolved = Some(&table.db_name);
        }
        resolved.map_or_else(|| current_db.to_owned(), tidb_mysql::to_lowercase)
    }

    /// Go `MaxSelectStmtOffset`.
    pub fn max_select_stmt_offset(&self) -> i32 {
        self.select_stmt_offset
    }

    /// Returns and clears warnings accumulated by the handler.
    pub fn take_warnings(&mut self) -> Vec<MysqlError> {
        std::mem::take(&mut self.warnings)
    }

    fn warn(&mut self, message: impl Into<String>) {
        self.warnings.push(optimizer(message));
    }

    fn check_query_block_hints(&mut self, hints: &[Hint], offset: i32) {
        let mut qb_name = None::<String>;
        for hint in hints {
            let HintKind::QbName {
                qb_name: candidate, ..
            } = &hint.kind
            else {
                continue;
            };
            if let Some(first) = &qb_name {
                self.warn(format!(
                    "There are more than two query names in same query block, using the first one {first}"
                ));
            } else if !candidate.is_empty() {
                // An empty-name qb_name() does not occupy the slot in Go
                // (len(qbName) stays 0), so a later named hint still wins
                // without a warning.
                qb_name = Some(tidb_mysql::to_lowercase(candidate));
            }
        }
        let Some(qb_name) = qb_name.filter(|name| !name.is_empty()) else {
            return;
        };
        if self.qb_name_to_select_offset.contains_key(&qb_name) {
            self.warn(format!(
                "Duplicate query block name {qb_name}, only the first one is effective"
            ));
        } else {
            self.qb_name_to_select_offset.insert(qb_name, offset);
        }
    }

    fn handle_view_hints(&mut self, hints: &mut tidb_ast::HintList, offset: i32) {
        if hints.is_empty() {
            return;
        }
        let mut used = vec![false; hints.len()];
        for (index, hint) in hints.iter_mut().enumerate() {
            let HintKind::QbName { qb_name, views } = &mut hint.kind else {
                continue;
            };
            if views.is_empty() {
                continue;
            }
            used[index] = true;
            let qb_name = tidb_mysql::to_lowercase(qb_name);
            if qb_name.is_empty() {
                continue;
            }
            if self.view_qb_name_to_table.contains_key(&qb_name) {
                self.warn(format!(
                    "Duplicate query block name {qb_name} for view's query block hint, only the first one is effective"
                ));
                continue;
            }
            if offset != 1 && views[0].qb_name.is_none() {
                views[0].qb_name = Some(format!("{DEFAULT_SELECT_BLOCK_PREFIX}{offset}"));
            }
            self.view_qb_name_to_table.insert(qb_name, views.clone());
        }

        for (index, hint) in hints.iter().enumerate() {
            if used[index] || matches!(hint.kind, HintKind::QbName { .. }) {
                continue;
            }
            let mut view_name = hint.target_qb_name().map(tidb_mysql::to_lowercase);
            let mut valid = view_name
                .as_ref()
                .is_some_and(|name| self.view_qb_name_to_table.contains_key(name));
            if view_name.is_none() {
                let tables = hint_tables(hint);
                if let Some(first) = tables.first().and_then(|table| table.qb_name.as_deref()) {
                    let first = tidb_mysql::to_lowercase(first);
                    valid = self.view_qb_name_to_table.contains_key(&first);
                    if valid
                        && tables.iter().any(|table| {
                            !table
                                .qb_name
                                .as_deref()
                                .is_some_and(|name| tidb_mysql::lowercase_equal(name, &first))
                        })
                    {
                        self.warn("Only one query block name is allowed in a view hint, otherwise the hint will be invalid");
                        used[index] = true;
                        valid = false;
                    }
                    view_name = Some(first);
                }
            }
            if valid {
                used[index] = true;
                self.view_qb_name_to_hints
                    .entry(view_name.expect("valid view hint has a name"))
                    .or_default()
                    .push(hint.clone());
            }
        }

        let mut index = 0;
        hints.retain(|_| {
            let retain = !used[index];
            index += 1;
            retain
        });
    }

    fn block_offset(&self, block_name: &str) -> i32 {
        let block_name = tidb_mysql::to_lowercase(block_name);
        if let Some(offset) = self.qb_name_to_select_offset.get(&block_name) {
            return *offset;
        }
        if block_name == DEFAULT_UPDATE_BLOCK_NAME || block_name == DEFAULT_DELETE_BLOCK_NAME {
            return 0;
        }
        let Some(suffix) = block_name.strip_prefix(DEFAULT_SELECT_BLOCK_PREFIX) else {
            return -1;
        };
        suffix
            .parse::<i32>()
            .ok()
            .filter(|offset| *offset <= self.select_stmt_offset)
            .unwrap_or(-1)
    }

    /// Go `GetHintOffset`.
    pub fn get_hint_offset(&self, qb_name: Option<&str>, current_offset: i32) -> i32 {
        qb_name.map_or(current_offset, |name| self.block_offset(name))
    }

    /// Go `checkTableQBName`.
    pub fn check_table_qb_name(&self, tables: &[&HintTable]) -> bool {
        tables.iter().all(|table| {
            table
                .qb_name
                .as_deref()
                .is_none_or(|name| self.block_offset(name) >= 0)
        })
    }

    /// Go `isHint4View`.
    pub fn is_hint_4_view(&self, hint: &Hint) -> bool {
        if let Some(name) = hint.target_qb_name() {
            return self
                .view_qb_name_to_table
                .contains_key(&tidb_mysql::to_lowercase(name));
        }
        hint_tables(hint).iter().all(|table| {
            table.qb_name.as_deref().is_some_and(|name| {
                self.view_qb_name_to_table
                    .contains_key(&tidb_mysql::to_lowercase(name))
            })
        })
    }

    /// Go `GetCurrentStmtHints`.
    pub fn get_current_stmt_hints(
        &mut self,
        hints: &[Hint],
        current_offset: i32,
        state: &mut QBHintBuildState,
    ) -> Vec<Hint> {
        for hint in hints {
            if matches!(hint.kind, HintKind::QbName { .. }) {
                continue;
            }
            let offset = self.get_hint_offset(hint.target_qb_name(), current_offset);
            let tables = hint_tables(hint);
            if offset < 0 || !self.check_table_qb_name(&tables) {
                self.warn(format!(
                    "Hint {} is ignored due to unknown query block name",
                    restore_table_optimizer_hint(hint)
                ));
                continue;
            }
            let identity = std::ptr::from_ref(hint) as usize;
            if state
                .hint_identities
                .entry(offset)
                .or_default()
                .insert(identity)
            {
                state
                    .qb_offset_to_hints
                    .entry(offset)
                    .or_default()
                    .push(hint.clone());
            }
        }
        state
            .qb_offset_to_hints
            .get(&current_offset)
            .cloned()
            .unwrap_or_default()
    }

    /// Go `GetCurrentStmtHints` over the SELECT block at `current_offset`,
    /// reading the hints `handleViewHints` left in it (Go's rewritten
    /// `TableHints`); `ast_hints` serves a block the handler never visited.
    pub fn current_select_hints(
        &mut self,
        ast_hints: &[Hint],
        current_offset: i32,
        state: &mut QBHintBuildState,
    ) -> Vec<Hint> {
        match self.left_hints.remove(&current_offset) {
            Some(left) => {
                let hints = self.get_current_stmt_hints(&left, current_offset, state);
                // Moving the vector keeps its elements' addresses, which
                // `current_stmt_hints` uses as hint identities.
                self.left_hints.insert(current_offset, left);
                hints
            }
            None => self.get_current_stmt_hints(ast_hints, current_offset, state),
        }
    }

    /// Go `MarkViewQBNameUsed`.
    pub fn mark_view_qb_name_used(&self, name: &str, state: &mut QBHintBuildState) {
        if let Some(used) = state.view_qb_name_used.as_mut() {
            used.insert(name.to_owned());
        }
    }

    /// Go `HandleUnusedViewHints`.
    pub fn handle_unused_view_hints(&self, state: &QBHintBuildState) -> Vec<String> {
        self.view_qb_name_to_table
            .keys()
            .filter(|name| {
                !state
                    .view_qb_name_used
                    .as_ref()
                    .is_some_and(|used| used.contains(*name))
            })
            .map(|name| {
                format!(
                    "The qb_name hint {name} is unused, please check whether the table list in the qb_name hint {name} is correct"
                )
            })
            .collect()
    }

    /// Go `buildDataSource`'s view-hint matching loop. The first table in a
    /// view QB_NAME path must match the visible view name and the query block
    /// containing that reference; the remaining path belongs to the view
    /// body (and possibly nested views).
    pub fn matching_view_hints(
        &self,
        visible_view_name: &str,
        current_offset: i32,
        state: &mut QBHintBuildState,
    ) -> ViewHintContext {
        let mut context = ViewHintContext::default();
        for (qb_name, path) in &self.view_qb_name_to_table {
            let Some(first) = path.first() else { continue };
            let get_hint_offset = first
                .qb_name
                .as_deref()
                .map_or(1, |name| self.get_hint_offset(Some(name), current_offset));
            if !tidb_mysql::lowercase_equal(&first.name, visible_view_name)
                || get_hint_offset != current_offset
            {
                continue;
            }
            context
                .qb_name_to_tables
                .insert(qb_name.clone(), path[1..].to_vec());
            context.qb_name_to_hints.insert(
                qb_name.clone(),
                self.view_qb_name_to_hints
                    .get(qb_name)
                    .cloned()
                    .unwrap_or_default(),
            );
            self.mark_view_qb_name_used(qb_name, state);
        }
        context
    }

    /// Go `BuildDataSourceFromView`'s query-block-state conversion. Hints
    /// whose view path ends here become ordinary hints at the resolved block;
    /// longer paths stay attached to the nested view named next in the path.
    pub fn for_view_body(
        statement: &mut Stmt,
        inherited: ViewHintContext,
    ) -> (Self, QBHintBuildState) {
        let mut handler = Self::build(statement);
        let mut ordinary_hints = HashMap::new();
        let mut nested_tables = HashMap::new();
        let mut nested_hints = HashMap::new();
        let mut qb_name_offsets = HashMap::new();

        for (qb_name, path) in inherited.qb_name_to_tables {
            let offset = if path.is_empty() {
                1
            } else if path.len() == 1 && path[0].name.is_empty() {
                handler.get_hint_offset(path[0].qb_name.as_deref(), -1)
            } else {
                -1
            };
            let hints = inherited
                .qb_name_to_hints
                .get(&qb_name)
                .cloned()
                .unwrap_or_default();
            if offset != -1 {
                ordinary_hints.insert(offset, hints);
                qb_name_offsets.insert(qb_name, offset);
            } else {
                // Go deletes only the converted entries, so a path naming a
                // nested view, or a block that does not resolve, stays in the
                // body's `ViewQBNameToTable` -- reported unused if nothing
                // there matches it.
                nested_tables.insert(qb_name.clone(), path);
                nested_hints.insert(qb_name, hints);
            }
        }

        handler.view_qb_name_to_table = nested_tables;
        handler.view_qb_name_to_hints = nested_hints;
        handler.qb_name_to_select_offset = qb_name_offsets;
        let mut state = handler.new_build_state();
        state.qb_offset_to_hints = ordinary_hints;
        (handler, state)
    }
}

impl QBHintHandler {
    fn enter_node(&mut self, node: &dyn Any) -> bool {
        if let Some(update) = node.downcast_ref::<tidb_ast::UpdateStmt>() {
            self.check_query_block_hints(&update.hints, 0);
        } else if let Some(delete) = node.downcast_ref::<tidb_ast::DeleteStmt>() {
            self.check_query_block_hints(&delete.hints, 0);
        } else if let Some(select) = node.downcast_ref::<tidb_ast::SelectStmt>() {
            self.select_stmt_offset += 1;
            select.query_block_offset.set(self.select_stmt_offset);
            // A block without hints leaves none.
            if !select.hints.is_empty() {
                let mut left = select.hints.clone();
                self.handle_view_hints(&mut left, self.select_stmt_offset);
                self.check_query_block_hints(&left, self.select_stmt_offset);
                self.left_hints.insert(self.select_stmt_offset, left);
            }
            self.offset_stack.push(self.select_stmt_offset);
        } else if let Some(table) = node.downcast_ref::<tidb_ast::TableRef>() {
            let (db_name, name) = match table.name.as_slice() {
                [db, name] => (Some(db), name),
                [.., name] => (None, name),
                [] => return false,
            };
            match table.alias.as_ref().filter(|alias| !alias.is_empty()) {
                Some(alias) => self.record_block_table(db_name, alias),
                None => self.record_block_table(db_name, name),
            }
        } else if let Some(tidb_ast::JoinNode::Derived { alias, .. }) =
            node.downcast_ref::<tidb_ast::JoinNode>()
        {
            // A derived table is in the current database for hint matching,
            // like `ExtractTableAlias`; one without an alias names nothing.
            if let Some(alias) = alias.as_ref().filter(|alias| !alias.is_empty()) {
                self.record_block_table(None, alias);
            }
        } else if node.is::<tidb_ast::ExplainStmt>() || node.is::<tidb_ast::CreateBindingStmt>() {
            return true;
        }
        false
    }

    fn leave_node(&mut self, node: &dyn Any) -> bool {
        if node.is::<tidb_ast::SelectStmt>() {
            self.offset_stack.pop();
        }
        true
    }
}

/// Go's walk, which leaves each SELECT the hints that are its own.
impl Visitor for QBHintHandler {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        let skip_children = self.enter_node(node);
        if let Some(select) = node.downcast_mut::<tidb_ast::SelectStmt>() {
            if let Some(left) = self.left_hints.get(&self.select_stmt_offset) {
                select.hints.clone_from(left);
            }
        }
        skip_children
    }

    fn leave(&mut self, node: &mut dyn Any) -> bool {
        self.leave_node(node)
    }
}

impl tidb_ast::VisitorRef for QBHintHandler {
    fn enter(&mut self, node: &dyn Any) -> bool {
        self.enter_node(node)
    }

    fn leave(&mut self, node: &dyn Any) -> bool {
        self.leave_node(node)
    }
}

/// Go `GenerateQBName`.
pub fn generate_qb_name(node_type: NodeType, offset: i32) -> Result<String, String> {
    if offset == 0 {
        return match node_type {
            NodeType::Delete => Ok(DEFAULT_DELETE_BLOCK_NAME.to_owned()),
            NodeType::Update => Ok(DEFAULT_UPDATE_BLOCK_NAME.to_owned()),
            _ => Err(format!(
                "Unexpected NodeType {} when block offset is 0",
                node_type as u8
            )),
        };
    }
    Ok(format!("{DEFAULT_SELECT_BLOCK_PREFIX}{offset}"))
}

pub(crate) fn hint_tables(hint: &Hint) -> Vec<&HintTable> {
    let mut tables = Vec::new();
    match &hint.kind {
        HintKind::Tables { tables: source, .. } => tables.extend(source.iter()),
        HintKind::Leading { elements, .. } => collect_leading_tables(elements, &mut tables),
        HintKind::Index { table, .. } => tables.push(table),
        HintKind::QbName { views, .. } => tables.extend(views),
        HintKind::ReadFromStorage { tables: source, .. } => tables.extend(source),
        _ => {}
    }
    tables
}

fn collect_leading_tables<'a>(
    elements: &'a [tidb_ast::LeadingElement],
    tables: &mut Vec<&'a HintTable>,
) {
    for element in elements {
        match element {
            tidb_ast::LeadingElement::Table(table) => tables.push(table),
            tidb_ast::LeadingElement::Group(group) => collect_leading_tables(group, tables),
        }
    }
}
