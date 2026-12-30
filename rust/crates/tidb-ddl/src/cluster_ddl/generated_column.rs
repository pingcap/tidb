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
use tidb_ddl_build::expression_index::{check_illegal_fn_4_generated, GenType};
use tidb_ddl_build::generated_column::{
    check_auto_increment_ref, check_generated_column_exprs, find_depended_column_names, find_position_relative_column,
    verify_column_generation, ColumnGenerationInDdl,
};
use tidb_ddl_build::table_info_build::generated_column_admission_error;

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

/// Go `checkModifyGeneratedColumn`: the five rules a MODIFY / CHANGE of (or
/// to) a generated column must pass.
pub(super) fn check_modify_generated_column(
    stored: &TableInfo,
    schema: &str,
    old: &tidb_model::ColumnInfo,
    new: &tidb_model::ColumnInfo,
    new_def: &tidb_ast::ColumnDef,
    pos: &tidb_ast::ColumnPosition,
    context: &dyn DdlSessionContext,
) -> Result<(), DdlPlanError> {
    // rule 1.
    if old.is_virtual_generated() != new.is_virtual_generated() {
        return Err(unsupported_on_generated_column("Changing the STORED status"));
    }

    // rule 2.
    let origin_cols = stored.cols();
    let mut col_name_2_generation = std::collections::HashMap::new();
    for (i, column) in origin_cols.iter_deref().enumerate() {
        let column = column.read();
        let mut position = i as i64;
        let column = if column.id != old.id {
            &column
        } else {
            if !matches!(pos, tidb_ast::ColumnPosition::Default) {
                position = find_position_relative_column(stored, pos).map_err(DdlPlanError::Admission)?;
            }
            new
        };
        let (generated, dependences) = (column.is_generated(), column.dependences.snapshot());
        let dependences = dependences.iter().map(ToString::to_string).collect();
        let generation = ColumnGenerationInDdl { position, generated, dependences };
        col_name_2_generation.insert(column.name.lowercase().to_owned(), generation);
    }
    // We always need test all columns, even if it's not changed
    // because other can depend on it so its name can't be changed.
    for column in origin_cols.iter_deref() {
        let column = column.read();
        let name = if column.id == old.id { &new.name } else { &column.name };
        verify_column_generation(&col_name_2_generation, name.lowercase()).map_err(DdlPlanError::Admission)?;
    }

    let expression = new_def.options.iter().find_map(|option| match option {
        tidb_ast::ColumnOption::Generated { expression, .. } => Some(expression),
        _ => None,
    });
    if let Some(expression) = expression.filter(|_| new.is_generated()) {
        // rule 3.
        check_illegal_fn_4_generated(
            &context.metabuild_context(),
            stored,
            new.name.lowercase(),
            GenType::Column,
            expression,
        )
        .map_err(DdlPlanError::Admission)?;

        // rule 4.
        let (_, dependences) =
            find_depended_column_names(schema, stored.name.lowercase(), new_def).map_err(DdlPlanError::Admission)?;
        if !context.auto_increment_in_generated() {
            check_auto_increment_ref(new.name.lowercase(), &dependences, stored).map_err(DdlPlanError::Admission)?;
        }

        // rule 5.
        check_index_or_stored(stored, old, new)?;
        check_generated_column_exprs(stored, &[expression], &context.session_zone(), context.like_default_escape())
            .map_err(|error| DdlPlanError::Admission(generated_column_admission_error(error)))?;
    }
    Ok(())
}

fn unsupported_on_generated_column(what: &str) -> DdlPlanError {
    tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN.gen_with_stack_by_args(&[what.into()]).into()
}

/// Go `checkIndexOrStored`.
fn check_index_or_stored(
    stored: &TableInfo,
    old: &tidb_model::ColumnInfo,
    new: &tidb_model::ColumnInfo,
) -> Result<(), DdlPlanError> {
    let is_indexed = stored.indices.iter_deref().any(|index| {
        index.read().columns.iter_deref().any(|col| {
            let col = col.read();
            col.name.lowercase() == old.name.lowercase() || col.name.lowercase() == new.name.lowercase()
        })
    });
    let same = old.generated_expr_string == new.generated_expr_string;
    if same && old.field_type.equal(&new.field_type) {
        return Ok(());
    }
    if !same && new.generated_stored {
        return Err(unsupported_on_generated_column("modifying a stored column"));
    }
    if is_indexed {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
            "Unsupported modification for generated columns covered by an index".to_owned(),
        ));
    }
    Ok(())
}
