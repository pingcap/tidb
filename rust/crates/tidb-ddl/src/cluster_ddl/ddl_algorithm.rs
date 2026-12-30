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

//! Go `pkg/ddl/ddl_algorithm.go`: the ALGORITHM an ALTER TABLE action runs with.

use super::*;

/// Go `ResolveAlterAlgorithm` + `getProperAlgorithm`: ADD CONSTRAINT runs
/// INPLACE, everything else INSTANT. A specified algorithm the spec cannot
/// run is an error when no supported one is at least as cheap, else the
/// 1846 lands as an error-level warning.
pub(super) fn resolve_alter_algorithm(
    spec: &tidb_ast::AlterTableAction,
    specify: tidb_ast::AlterTableAlgorithm,
    context: &dyn DdlSessionContext,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_ast::{AlterTableAction, AlterTableAlgorithm};
    fn name(algorithm: AlterTableAlgorithm) -> &'static str {
        match algorithm {
            AlterTableAlgorithm::Default => "DEFAULT",
            AlterTableAlgorithm::Copy => "COPY",
            AlterTableAlgorithm::Inplace => "INPLACE",
            AlterTableAlgorithm::Instant => "INSTANT",
        }
    }
    fn rank(algorithm: AlterTableAlgorithm) -> u8 {
        match algorithm {
            AlterTableAlgorithm::Default => 0,
            AlterTableAlgorithm::Copy => 1,
            AlterTableAlgorithm::Inplace => 2,
            AlterTableAlgorithm::Instant => 3,
        }
    }
    let supported = match spec {
        AlterTableAction::AddIndexConstraint(_)
        | AlterTableAction::AddForeignKey(_)
        | AlterTableAction::AddCheck(_) => AlterTableAlgorithm::Inplace,
        _ => AlterTableAlgorithm::Instant,
    };
    if specify == AlterTableAlgorithm::Default || specify == supported {
        return Ok(());
    }
    let message = format!(
        "ALGORITHM={specify} is not supported. Reason: Cannot alter table by {specify}. Try ALGORITHM={supported}.",
        specify = name(specify),
        supported = name(supported),
    );
    if rank(specify) > rank(supported) {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED.gen_with_stack(message),
        ));
    }
    context.append_sql_warn(tidb_context::SqlWarn::of(
        WarningLevel::Error,
        &tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED,
        message,
    ));
    Ok(())
}
