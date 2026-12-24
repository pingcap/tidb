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

//! Scalar `PARTITION BY LIST (expr)` definition folding and validation.
//!
//! Scalar LIST folds one integer expression, while LIST COLUMNS compares typed
//! tuples. Both definition forms are normalized here before runtime routing.

use std::collections::HashMap;

use tidb_ast::{Expr, PartitionDefinition, PartitionDefinitionClause, PartitionValue};
use tidb_datatype::FieldType;

use tidb_table::partition_routing::PartitionKind;
use tidb_terror::MysqlError;

use tidb_table::partition_fold::check_and_convert_column_value;


/// Builds `LIST COLUMNS`' typed tuple key set, beside the 1495 of a repeated
/// value, which Go raises after its partition-level checks
/// (`checkListPartitionValue`).
///
/// `definition_tail` runs after each definition's values, as Go's per-definition
/// name check does.
pub fn build_list_columns_values(
    field_types: &[FieldType],
    definitions: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
    definition_tail: &mut dyn FnMut(usize) -> Result<(), MysqlError>,
) -> Result<(PartitionKind, Option<MysqlError>), MysqlError> {
    let mut values = Vec::new();
    let mut keys = HashMap::new();
    let mut default_partition = None;
    let mut duplicate = None;
    for (ordinal, definition) in definitions.iter().enumerate() {
        definition
            .clause
            .validate(tidb_ast::PartitionType::LIST, field_types.len())
            .map_err(|error| MysqlError::from_terror(&error.to_terror()))?;
        let items = match &definition.clause {
            PartitionDefinitionClause::In(items) => items.as_slice(),
            _ => &[PartitionValue::Default],
        };
        for item in items {
            let exprs: &[Expr] = match item {
                PartitionValue::Expr(expr) => std::slice::from_ref(expr),
                PartitionValue::Tuple(exprs) => exprs,
                PartitionValue::Default => {
                    if default_partition.replace(ordinal).is_some() {
                        duplicate.get_or_insert_with(multiple_definition);
                    }
                    continue;
                }
                PartitionValue::MaxValue => {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]),
                    ))
                }
            };
            let tuple = exprs
                .iter()
                .zip(field_types)
                .map(|(expr, field_type)| check_and_convert_column_value(expr, field_type, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let key = tidb_codec::encode_key_in_timezone(
                &ctx.get_expr_ctx().get_eval_ctx().time_zone(),
                &tuple,
            )
            .map_err(|_| {
                MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]),
                )
            })?;
            if keys.insert(key, ordinal).is_some() {
                duplicate.get_or_insert_with(multiple_definition);
            }
            values.push((tuple, ordinal));
        }
        definition_tail(ordinal)?;
    }
    Ok((
        PartitionKind::ListColumns {
            values,
            keys,
            default_partition,
            field_types: field_types.to_vec(),
        },
        duplicate,
    ))
}

fn multiple_definition() -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_MULTIPLE_DEF_CONST_IN_LIST_PART.gen_with_stack_by_args(&[]),
    )
}

/// Go `checkListColumnsTypeAndValuesMatch`'s type check: whether a LIST
/// COLUMNS column may have `field_type`.
pub fn list_columns_type_allowed(field_type: &FieldType) -> bool {
    use tidb_datatype::FieldTypeCode;
    matches!(
        field_type.code(),
        FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Date
            | FieldTypeCode::Datetime
            | FieldTypeCode::Duration
            | FieldTypeCode::Varchar
            | FieldTypeCode::String
    )
}
