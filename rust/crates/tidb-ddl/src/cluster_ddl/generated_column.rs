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

//! Go `pkg/ddl/generated_column.go`: the rules of MODIFY COLUMN for generated
//! columns.

use super::*;

/// Go `hasDependentByGeneratedColumn`: whether a generated column, or an
/// expression index's hidden one, reads the column named `name` (folded), and
/// if so whether that column is hidden.
pub(super) fn has_dependent_by_generated_column(info: &TableInfo, name: &str) -> Option<bool> {
    info.columns
        .iter_deref()
        .find(|column| column.read().dependences.contains(name))
        .map(|column| column.read().hidden)
}

/// Go `generatedColumnDependencyError`.
pub(super) fn generated_column_dependency_error(name: &str, hidden: bool) -> TerrorError {
    let proto: &TerrorError = if hidden {
        &tidb_dbterror::ERR_DEPENDENT_BY_FUNCTIONAL_INDEX
    } else {
        &tidb_dbterror::ERR_DEPENDENT_BY_GENERATED_COLUMN
    };
    proto.gen_with_stack_by_args(&[name.to_owned().into()])
}

/// Go `isGeneratedRelatedColumn`: a change that may rewrite the data may not
/// touch a generated column or one a generated column reads.
pub(super) fn is_generated_related_column(
    stored: &TableInfo,
    new: &tidb_model::ColumnInfo,
    old: &tidb_model::ColumnInfo,
) -> Result<(), DdlPlanError> {
    let unsupported = |reason: String| {
        coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_MODIFY_COLUMN,
            format!("Unsupported modify column: {reason}"),
        )
    };
    if new.is_generated() {
        return Err(unsupported("new column is generated".to_owned()));
    }
    if old.is_generated() {
        return Err(unsupported("old column is generated".to_owned()));
    }
    let name = old.name.lowercase();
    if has_dependent_by_generated_column(stored, name).is_some() {
        return Err(unsupported(format!(
            "oldCol is a dependent column '{name}' for generated column"
        )));
    }
    Ok(())
}

/// Go `checkModifyGeneratedColumn` (`pkg/ddl/generated_column.go`): the five
/// rules a MODIFY / CHANGE of (or to) a generated column must pass.
pub(super) fn check_modify_generated_column(
    stored: &TableInfo,
    schema: &str,
    position: usize,
    old: &tidb_model::ColumnInfo,
    new: &tidb_model::ColumnInfo,
    new_def: &tidb_ast::ColumnDef,
    requested_position: &tidb_ast::ColumnPosition,
    context: &dyn DdlSessionContext,
) -> Result<(), DdlPlanError> {
    let unsupported_on_generated = |what: &str| {
        coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
            format!("'{what}' is not supported for generated columns."),
        )
    };
    let bad_field = |column: &str| {
        coded_refusal(
            &tidb_dbterror::ERR_BAD_FIELD,
            format!("Unknown column '{column}' in 'generated column function'"),
        )
    };
    // Rule 1: the STORED status stays.
    if old.is_virtual_generated() != new.is_virtual_generated() {
        return Err(unsupported_on_generated("Changing the STORED status"));
    }

    // Rule 2: every generated column reads only columns that exist and
    // generated columns before it, with this column at its new place.
    let columns = stored
        .columns
        .iter_deref()
        .map(|column| column.read().clone_like_go())
        .collect::<Vec<_>>();
    let mut generation: BTreeMap<String, (usize, bool, Vec<String>)> = BTreeMap::new();
    for (offset, column) in columns.iter().enumerate() {
        if offset == position {
            // Go `findPositionRelativeColumn` over the table's columns.
            let at = match requested_position {
                tidb_ast::ColumnPosition::Default => offset,
                tidb_ast::ColumnPosition::First => 0,
                tidb_ast::ColumnPosition::After(anchor) => {
                    let anchor = anchor.last().map(|name| name.go_to_lower()).unwrap_or_default();
                    let Some(relative) = columns
                        .iter()
                        .find(|candidate| candidate.name.lowercase() == anchor)
                    else {
                        return Err(bad_field(&anchor));
                    };
                    usize::try_from(relative.offset).unwrap_or(0) + 1
                }
            };
            generation.insert(
                new.name.lowercase().to_owned(),
                (
                    at,
                    new.is_generated(),
                    new.dependences
                        .snapshot()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                ),
            );
        } else {
            generation.insert(
                column.name.lowercase().to_owned(),
                (
                    offset,
                    column.is_generated(),
                    column
                        .dependences
                        .snapshot()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                ),
            );
        }
    }
    // Go `verifyColumnGeneration`, for every column, changed or not.
    for (offset, column) in columns.iter().enumerate() {
        let name = if offset == position {
            new.name.lowercase()
        } else {
            column.name.lowercase()
        };
        let (at, generated, dependences) = &generation[name];
        if !generated {
            continue;
        }
        for dependency in dependences {
            let Some((dependency_at, dependency_generated, _)) = generation.get(dependency) else {
                return Err(bad_field(dependency));
            };
            if *dependency_generated && at <= dependency_at {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR,
                    "Generated column can refer only to generated columns defined prior to it."
                        .to_owned(),
                ));
            }
        }
    }

    if new.is_generated() {
        fn admission(error: impl Into<tidb_terror::MysqlError>) -> DdlPlanError {
            DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error.into()))
        }
        // Rule 3: Go `checkIllegalFn4Generated(newCol.Name.L, typeColumn, ...)`.
        if let Some(tidb_ast::ColumnOption::Generated { expression, .. }) = new_def
            .options
            .iter()
            .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        {
            tidb_ddl_build::expression_index::check_illegal_fn_4_generated(
                &context.metabuild_context(),
                stored,
                new.name.lowercase(),
                tidb_ddl_build::expression_index::GenType::Column,
                expression,
            )
            .map_err(admission)?;
        }
        // Rule 4: Go `findDependedColumnNames` with the qualifier check, and
        // `checkAutoIncrementRef` unless the session allows it.
        let (_, dependences) = tidb_ddl_build::generated_column::find_depended_column_names(
            schema,
            stored.name.lowercase(),
            new_def,
        )
        .map_err(admission)?;
        if !context.auto_increment_in_generated() {
            tidb_ddl_build::generated_column::check_auto_increment_ref(new.name.lowercase(), &dependences, stored)
                .map_err(admission)?;
        }
        // Rule 5: Go `checkIndexOrStored`.
        let indexed = stored.indices.iter_deref().any(|index| {
            index.read().columns.iter_deref().any(|part| {
                let part = part.read();
                part.name.lowercase() == old.name.lowercase()
                    || part.name.lowercase() == new.name.lowercase()
            })
        });
        let covered_by_index = || {
            coded_refusal(
                &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
                "Unsupported modification for generated columns covered by an index".to_owned(),
            )
        };
        if old.generated_expr_string == new.generated_expr_string {
            if !old.field_type.equal(&new.field_type) && indexed {
                return Err(covered_by_index());
            }
        } else if new.generated_stored {
            return Err(unsupported_on_generated("modifying a stored column"));
        } else if indexed {
            return Err(covered_by_index());
        }
        // Go `checkGeneratedColumnExprs` (2cceb0728ea), after rule 5.
        if let Some(tidb_ast::ColumnOption::Generated { expression, .. }) = new_def
            .options
            .iter()
            .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        {
            tidb_ddl_build::generated_column::check_generated_column_exprs(
                stored,
                &[expression],
                &context.session_zone(),
                context.like_default_escape(),
            )
            .map_err(|error| DdlPlanError::Admission(tidb_ddl_build::table_info_build::generated_column_admission_error(error)))?;
        }
    }
    Ok(())
}
