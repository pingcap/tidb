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

//! The read of an UPDATE or DELETE as the one SELECT this builder plans.
//!
//! Go's `buildUpdate` / `buildDelete` build the read from the statement's own
//! clauses (`buildResultSetNode(TableRefs)`, `buildSelection(Where)`,
//! `buildSort(Order)`, `buildLimit`), with the statement's `WITH` and table
//! hints pushed for it (`pushTableHints(stmt.TableHints, 0)`). This crate's
//! builder takes that input as a `SELECT` over the complete rows (`*`);
//! [`DmlWrite::read`] assembles that statement.

use tidb_ast::{
    DeleteKind, DeleteStmt, Join, JoinNode, JoinType, SelectField, SelectFieldList, SelectStmt, TableRef,
    UpdateKind, UpdateStmt,
};

/// The UPDATE or DELETE being planned.
#[derive(Clone, Copy)]
pub enum DmlWrite<'a> {
    /// An UPDATE.
    Update(&'a UpdateStmt),
    /// A DELETE.
    Delete(&'a DeleteStmt),
}

impl<'a> DmlWrite<'a> {
    /// The one table a single-table statement writes.
    #[must_use]
    pub fn single_table(self) -> Option<&'a TableRef> {
        match self {
            Self::Update(UpdateStmt { kind: UpdateKind::Single(table), .. })
            | Self::Delete(DeleteStmt { kind: DeleteKind::Single(table), .. }) => Some(table),
            _ => None,
        }
    }

    /// The read of the statement: its tables with the `WHERE`, `ORDER BY` and
    /// `LIMIT` above them, carrying its `WITH` clause and hints.
    #[must_use]
    pub fn read(self) -> SelectStmt {
        let (with, hints, where_clause, order_by, limit) = match self {
            Self::Update(update) => (&update.with, &update.hints, &update.where_clause, &update.order_by, &update.limit),
            Self::Delete(delete) => (&delete.with, &delete.hints, &delete.where_clause, &delete.order_by, &delete.limit),
        };
        let from = match self {
            Self::Update(UpdateStmt { kind: UpdateKind::Single(table), .. })
            | Self::Delete(DeleteStmt { kind: DeleteKind::Single(table), .. }) => single_table_join(table),
            Self::Update(UpdateStmt { kind: UpdateKind::Multi { from, .. }, .. })
            | Self::Delete(DeleteStmt { kind: DeleteKind::Multi { from, .. }, .. }) => (**from).clone(),
        };
        let mut fields = SelectFieldList::default();
        fields.push(SelectField::Wildcard(Vec::new()));
        SelectStmt {
            kind: Default::default(),
            is_in_braces: false,
            with_before_braces: false,
            with: with.clone(),
            hints: hints.to_vec().into(),
            priority: Default::default(),
            sql_small_result: false,
            sql_big_result: false,
            sql_buffer_result: false,
            sql_no_cache: false,
            straight_join: false,
            calc_found_rows: false,
            distinct: false,
            all: false,
            fields,
            values: Vec::new(),
            from: Some(from),
            where_clause: where_clause.clone(),
            group_by: Vec::new(),
            rollup: false,
            having: None,
            windows: Vec::new(),
            order_by: order_by.clone(),
            limit: limit.clone(),
            lock: None,
            into_outfile: None,
            query_block_offset: tidb_ast::QueryBlockOffset::default(),
            as_view_schema: false,
        }
    }
}

/// The `FROM` of a single-table write: the table alone.
fn single_table_join(table_ref: &TableRef) -> Join {
    Join {
        left: JoinNode::Table(table_ref.clone()),
        right: None,
        tp: JoinType::Cross,
        straight: false,
        on: None,
        using: Vec::new(),
        natural: false,
        explicit_parens: false,
    }
}
