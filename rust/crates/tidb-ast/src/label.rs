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

//! Statement labels used by TiDB metrics and diagnostics.

use crate::{AdminStmt, DdlStmt, DmlStmt, QueryStmt, SessionStmt, Stmt};

impl Stmt {
    /// Returns the same coarse statement label as Go's `ast.GetStmtLabel`.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Query(query) => query.label(),
            Self::Dml(dml) => dml.label(),
            Self::Ddl(ddl) => ddl.label(),
            Self::Admin(admin) => admin.label(),
            Self::Session(session) => session.label(),
        }
    }

    fn is_show_statement(&self) -> bool {
        matches!(self, Self::Admin(admin) if admin.is_show())
    }
}

impl QueryStmt {
    fn label(&self) -> &'static str {
        match self {
            Self::Select(_) => "Select",
            Self::SetOpr(_) => "other",
        }
    }
}

impl DmlStmt {
    fn label(&self) -> &'static str {
        match self {
            Self::Insert(insert) if insert.replace => "Replace",
            Self::Insert(_) => "Insert",
            Self::Update(_) => "Update",
            Self::Delete(_) => "Delete",
            Self::ImportInto(_) => "ImportInto",
            Self::LoadData(_) => "LoadData",
            Self::Call(_) => "Call",
            Self::Batch(_) | Self::DistributeTable(_) => "other",
        }
    }
}

impl DdlStmt {
    fn label(&self) -> &'static str {
        match self {
            Self::AlterTable(_) => "AlterTable",
            Self::CreateDatabase { .. } => "CreateDatabase",
            Self::CreateIndex(_) => "CreateIndex",
            Self::CreateTable(_) => "CreateTable",
            Self::CreateView(_) => "CreateView",
            Self::DropDatabase { .. } => "DropDatabase",
            Self::DropIndex(_) => "DropIndex",
            Self::DropTable(_) => "DropTable",
            Self::DropView { .. } => "DropView",
            Self::TruncateTable(_) => "TruncateTable",
            Self::CreateMaterializedView(_) => "CreateMaterializedView",
            Self::CreateMaterializedViewLog(_) => "CreateMaterializedViewLog",
            Self::AlterMaterializedView(_) => "AlterMaterializedView",
            Self::AlterMaterializedViewLog(_) => "AlterMaterializedViewLog",
            Self::DropMaterializedView(_) => "DropMaterializedView",
            Self::DropMaterializedViewLog(_) => "DropMaterializedViewLog",
            _ => "other",
        }
    }
}

impl SessionStmt {
    fn label(&self) -> &'static str {
        match self {
            Self::Use(_) => "Use",
            Self::Set(_) | Self::SetPassword(_) => "Set",
            Self::Prepare { .. } => "Prepare",
            Self::Execute { .. } => "Execute",
            Self::Deallocate(_) => "Deallocate",
            Self::Begin(_) => "Begin",
            Self::Commit(_) => "Commit",
            Self::Rollback { .. } => "Rollback",
            Self::Savepoint(_) => "Savepoint",
            _ => "other",
        }
    }
}

/// Go `ast.RecommendIndexStmtLabel`: the statement label used while
/// analyzing a RECOMMEND INDEX workload.
pub const RECOMMEND_INDEX_STMT_LABEL: &str = "RecommendIndex";

impl AdminStmt {
    fn label(&self) -> &'static str {
        match self {
            Self::CreateUser { .. } => "CreateUser",
            Self::Grant(_) => "Grant",
            Self::Revoke(_) => "Revoke",
            Self::CreateBinding(_) => "CreateBinding",
            Self::DropBinding(_) => "DropBinding",
            Self::CompactTable(_) => "CompactTable",
            Self::AnalyzeTable(_) | Self::AnalyzeIncremental(_) => "AnalyzeTable",
            Self::Explain(explain) if explain.statement().is_some_and(Stmt::is_show_statement) => {
                "DescTable"
            }
            Self::Explain(explain) if explain.analyze => "ExplainAnalyzeSQL",
            Self::Explain(_) => "ExplainSQL",
            Self::PurgeMaterializedViewLog(_) => "PurgeMaterializedViewLog",
            Self::CompareMaterializedView(_) => "CompareMaterializedView",
            Self::RefreshMaterializedView(_) => "RefreshMaterializedView",
            Self::CancelMaterializedViewJob(_) => "CancelMaterializedViewJob",
            Self::RecommendIndex(_) => RECOMMEND_INDEX_STMT_LABEL,
            statement if statement.is_show() => "Show",
            _ => "other",
        }
    }

    fn is_show(&self) -> bool {
        matches!(
            self,
            Self::ShowBdrRole
                | Self::ShowSlow(_)
                | Self::ShowDdl
                | Self::ShowDdlJobs(_)
                | Self::ShowDdlJobQueries(_)
                | Self::ShowNextRowId(_)
                | Self::Show(_)
        )
    }
}
