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

//! The catalog a statement is planned against.

use tidb_infoschema::{PlannerCatalog, SessionExtendedInfoSchema};
use tidb_sessionctx::StmtContext;

use crate::stmt_ctx::PlannerStmtCtx as _;

/// `catalog` as the statement of `ctx` plans against it: with the tables its
/// transaction wrote, its hypothetical indexes, the checker of `visitInfo`,
/// and the record of the tables it names (Go `RelatedTableIDs` and
/// `MDLRelatedTableIDs`).
#[must_use]
pub fn statement_catalog(
    catalog: &SessionExtendedInfoSchema,
    current_database: &str,
    ctx: &StmtContext,
) -> PlannerCatalog {
    let mut planned = catalog.planner_catalog(current_database, ctx.latest_index_schema());
    // Go `hypoIndexes` / `hypoTiFlashReplicas`, read under EXPLAIN only.
    if ctx.in_explain_stmt() {
        planned = planned
            .with_explain_hypo_state(ctx.hypo_indexes_shared(), ctx.hypo_tiflash_replicas_shared());
    } else if ctx.hypo_indexes().is_some_and(tidb_variable::hypo_index::HypoIndexes::has_hinted) {
        planned = planned.with_hypo_index_hint_outside_explain();
    }
    // Go `tableHasDirtyContent` -> `session.HasDirtyContent`: a table the
    // transaction wrote. An autocommit statement's own writes are dirty
    // content only to the foreign-key cascade statements it plans after
    // them, which read those tables through a `UnionScan`.
    if ctx.pessimistic_transaction() || ctx.optimistic_transaction() || ctx.plans_fk_cascade() {
        planned = planned.with_dirty_tables(ctx.staged_writes().dirty_table_ids());
    }
    planned
        .with_privilege_verifier(ctx.view_definer_privilege().cloned(), ctx.session_privilege().cloned())
        .with_related_tables_for_mdl(ctx.mdl_related_table().cloned())
        .with_related_table_ids(ctx.related_table_ids().cloned())
}
