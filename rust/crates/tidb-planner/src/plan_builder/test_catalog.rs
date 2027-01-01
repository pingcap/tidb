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

//! What the builder tests share: a catalog of the tables a test names, and
//! the statement state around a [`PlanBuilder`].

use tidb_ast::{QueryStmt, SelectStmt, Stmt};
use tidb_datatype::{FieldType, FieldTypeCode, UNSPECIFIED_LENGTH};
use tidb_infoschema::table_source::{SourceColumn, SourceTable, TableSource};
use tidb_model::TableInfoHolder;
use tidb_planner_core_base::{ColumnIdAllocator, PlanIdAllocator};
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_sessionctx::StmtContext;

use super::PlanBuilder;

pub(super) struct TestCatalog {
    pub(super) current_database: String,
    pub(super) tables: Vec<SourceTable>,
}

/// Gives a copy of the table's `TableInfo` a `PartitionInfo`.
pub(crate) fn set_partitioned(table: &mut SourceTable) {
    table.update_table_info(|info| {
        info.partition =
            Some(tidb_model::GoShared::new(tidb_model::PartitionInfo { enable: true, ..Default::default() }));
    });
}

impl TableSource for TestCatalog {
    fn current_database(&self) -> &str {
        &self.current_database
    }

    fn find_table(&self, db_name: &str, table_name: &str) -> Option<&SourceTable> {
        self.tables.iter().find(|table| {
            table.db_name.eq_ignore_ascii_case(db_name)
                && table.table_name().eq_ignore_ascii_case(table_name)
        })
    }

    fn database_exists(&self, db_name: &str) -> bool {
        self.tables
            .iter()
            .any(|table| table.db_name.eq_ignore_ascii_case(db_name))
    }
}

pub(super) fn column(offset: usize, name: &str, ret_type: FieldType) -> SourceColumn {
    tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
            id: offset as i64 + 1,
            name: tidb_ast::CiString::new(name.to_owned()),
            offset: (offset) as i64,
            field_type: ret_type,
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::ColumnInfo::default()
    }))
}

pub(super) fn bigint() -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::LongLong);
    ft.set_flen(20);
    ft.set_decimal(0);
    ft
}

pub(super) fn varchar(flen: i64) -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::Varchar);
    ft.set_flen(flen);
    ft.set_decimal(UNSPECIFIED_LENGTH);
    ft.set_charset_name("utf8mb4");
    ft.set_collation_name("utf8mb4_bin");
    ft
}

pub(super) struct Harness<C = TestCatalog> {
    pub(super) catalog: C,
    pub(super) ctx: StmtContext,
    pub(super) plan_ids: PlanIdAllocator,
    pub(super) column_ids: ColumnIdAllocator,
}

impl<C: TableSource> Harness<C> {
    pub(super) fn new(catalog: C) -> Self {
        Self {
            catalog,
            ctx: StmtContext::for_query(),
            plan_ids: PlanIdAllocator::default(),
            column_ids: ColumnIdAllocator::new(),
        }
    }

    pub(super) fn builder(&self) -> PlanBuilder<'_, C> {
        PlanBuilder::new(
            &self.catalog,
            &self.ctx,
            &self.plan_ids,
            &self.column_ids,
        )
    }
}

pub(super) fn parse_query(sql: &str) -> QueryStmt {
    match tidb_parser::parse(sql).expect("the seam's SQL parses") {
        Stmt::Query(query) => query.into_inner(),
        other => panic!("expected a query, got {other:?}"),
    }
}

pub(super) fn parse_select(sql: &str) -> SelectStmt {
    match parse_query(sql) {
        QueryStmt::Select(select) => *select,
        other => panic!("expected a SELECT, got {other:?}"),
    }
}

/// The first operator of the given kind on the way down from the root.
pub(super) fn find<'a>(plan: &'a LogicalPlan, tp: &str) -> Option<&'a LogicalPlan> {
    if plan.tp() == tp {
        return Some(plan);
    }
    plan.children().iter().find_map(|child| find(child, tp))
}

pub(super) fn operator_names(plan: &LogicalPlan) -> Vec<String> {
    let mut names = vec![plan.tp().to_owned()];
    for child in plan.children() {
        names.extend(operator_names(child));
    }
    names
}

pub(super) fn column_names(plan: &LogicalPlan) -> Vec<String> {
    plan.output_names()
        .iter()
        .map(|name| name.names.column.original.to_string())
        .collect()
}
