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

//! How a partition bound or `VALUES IN` value FOLDS, shared by Go's two
//! partition paths: the DDL's validation of a written clause
//! (`pkg/ddl/partition.go`) and the table layer's rebuild of stored metadata
//! (`pkg/table/tables/partition.go`). The two disagree on what they CHECK;
//! a bound must fold the same way on both, so the folding lives once, here.


use tidb_ast::{Expr, PartitionDefinition, PartitionDefinitionClause, PartitionValue};
use tidb_datatype::{Datum, DatumKind, FieldType, FieldTypeCode};
use tidb_expr::EvalErrorSql;
use tidb_terror::MysqlError;

use crate::partition_routing::PartitionKind;

/// A stored LIST COLUMNS value folded through its column's type (Go
/// `generateListColumnsPartitionExprStr`'s `ParseSimpleExpr` with
/// `WithCastExprTo`).
pub fn fold_column_value(
    expr: &Expr,
    field_type: &FieldType,
    ctx: &tidb_metabuild::Context,
) -> Result<Datum, MysqlError> {
    let value = eval_column_value(expr, ctx)?;
    convert_column_value(value, field_type, ctx)
}

/// Go `checkAndGetColumnsTypeAndValuesMatch` for one value of a RANGE COLUMNS
/// or LIST COLUMNS definition: the evaluated value must already be of the
/// column's kind (an integer for a DATETIME column is refused), and is then
/// converted to the column's type.
pub fn check_and_convert_column_value(
    expr: &Expr,
    field_type: &FieldType,
    ctx: &tidb_metabuild::Context,
) -> Result<Datum, MysqlError> {
    // Go refuses `DEFAULT(column)` before it evaluates anything.
    if matches!(expr, Expr::Default(Some(_))) {
        return Err(wrong_type_column_value());
    }
    let value = eval_column_value(expr, ctx)?;
    if !column_value_kind_allowed(value.kind(), field_type.code()) {
        return Err(wrong_type_column_value());
    }
    convert_column_value(value, field_type, ctx)
}

fn wrong_type_column_value() -> MysqlError {
    MysqlError::from_terror(&tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]))
}

/// The session context Go's partition DDL evaluates a bound under
/// (`EvalSimpleAst`, `ParseSimpleExpr`): its zone, `LIKE` escape and
/// connection charset, so a string literal takes `collation_connection`.
pub fn partition_value_resolver(
    ctx: &tidb_metabuild::Context,
) -> tidb_expr::column_resolver::ZonedNoResolver {
    let (charset, collation) = ctx.get_expr_ctx().get_charset_info();
    tidb_expr::column_resolver::ZonedNoResolver::with_like_default_escape(
        ctx.get_expr_ctx().get_eval_ctx().time_zone(),
        ctx.get_expr_ctx().get_eval_ctx().like_default_escape(),
    )
    .with_connection_charset(charset, collation)
}

/// Go `EvalSimpleAst`: a partition value evaluated as a constant under `ctx`.
/// The error is the expression's own; a column is 1054 ("Unknown column 'a'
/// in 'expression'").
pub fn eval_column_value(
    expr: &Expr,
    ctx: &tidb_metabuild::Context,
) -> Result<Datum, MysqlError> {
    let rewritten =
        tidb_expr::column_resolver::rewrite_expr_resolved(expr, &partition_value_resolver(ctx))
            .map_err(|error| match error {
                tidb_exprctx::EvalError::UnknownColumnInClause(column, clause) => {
                    MysqlError::from_terror(&tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                        tidb_hack::go_to_lower(column).into(),
                        clause.to_owned().into(),
                    ]))
                }
                error => error.to_mysql_error(),
            })?;
    let mut dual = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    dual.set_num_virtual_rows(1);
    rewritten
        .eval(ctx.get_expr_ctx().get_eval_ctx(), dual.get_row(0))
        .map_err(|error| error.to_mysql_error())
}

fn convert_column_value(
    value: Datum,
    field_type: &FieldType,
    ctx: &tidb_metabuild::Context,
) -> Result<Datum, MysqlError> {
    let zone = ctx.get_expr_ctx().get_eval_ctx().time_zone();
    let converted = value
        .convert_to_in_context(
            field_type,
            &tidb_datatype::ConversionContext::new(
                ctx.get_expr_ctx().get_eval_ctx().type_ctx_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&zone),
                &tidb_context::IGNORE_CONVERSION_WARNINGS,
            ),
            &zone,
        )
        .map_err(|_| wrong_type_column_value())?;
    if converted.error.is_some() {
        return Err(wrong_type_column_value());
    }
    Ok(converted.value)
}

fn column_value_kind_allowed(kind: DatumKind, code: FieldTypeCode) -> bool {
    match code {
        FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Duration => {
            matches!(kind, DatumKind::String | DatumKind::Bytes | DatumKind::Null)
        }
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            matches!(kind, DatumKind::Int | DatumKind::UInt | DatumKind::Null)
        }
        FieldTypeCode::Float | FieldTypeCode::Double => {
            matches!(kind, DatumKind::Float32 | DatumKind::Real | DatumKind::Null)
        }
        FieldTypeCode::String | FieldTypeCode::VarString => matches!(
            kind,
            DatumKind::String | DatumKind::Bytes | DatumKind::Null | DatumKind::BinaryLiteral
        ),
        _ => true,
    }
}

/// Folds scalar LIST definitions (Go `buildListPartitionDefinitions` with no
/// columns), beside the 1495 of a value two partitions define. Go raises that
/// one from `checkListPartitionValue`, after its partition-level checks.
///
/// `definition_tail` runs after each definition's values: Go checks one
/// definition's name before it reads the next one's values.
pub fn build_list_values(
    definitions: &[PartitionDefinition],
    unsigned: bool,
    ctx: &tidb_metabuild::Context,
    definition_tail: &mut dyn FnMut(usize) -> Result<(), MysqlError>,
) -> Result<(PartitionKind, Option<MysqlError>), MysqlError> {
    let multiple_definition = || {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_MULTIPLE_DEF_CONST_IN_LIST_PART.gen_with_stack_by_args(&[]),
        )
    };
    let mut values: Vec<(i64, usize)> = Vec::new();
    // Where `values` holds each value: Go's loader fills a map, so the last
    // definition that names a value owns it.
    let mut offsets = std::collections::HashMap::new();
    let mut null_partition = None;
    let mut default_partition = None;
    let mut duplicate = None;
    for (ordinal, definition) in definitions.iter().enumerate() {
        definition
            .clause
            .validate(tidb_ast::PartitionType::LIST, 0)
            .map_err(|error| MysqlError::from_terror(&error.to_terror()))?;
        let items = match &definition.clause {
            PartitionDefinitionClause::In(items) => items.as_slice(),
            _ => &[PartitionValue::Default],
        };
        for item in items {
            let previous = match item {
                PartitionValue::Default => default_partition.replace(ordinal),
                PartitionValue::Expr(expr) => {
                    match partition_value_int(expr, &definition.name, unsigned, ctx)? {
                        None => null_partition.replace(ordinal),
                        Some(value) => match offsets.entry(value) {
                            std::collections::hash_map::Entry::Vacant(entry) => {
                                entry.insert(values.len());
                                values.push((value, ordinal));
                                None
                            }
                            std::collections::hash_map::Entry::Occupied(entry) => {
                                Some(std::mem::replace(&mut values[*entry.get()].1, ordinal))
                            }
                        },
                    }
                }
                PartitionValue::Tuple(_) | PartitionValue::MaxValue => {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_VALUES_IS_NOT_INT_TYPE
                            .gen_with_stack_by_args(&[definition.name.clone().into()]),
                    ))
                }
            };
            if previous.is_some() {
                duplicate.get_or_insert_with(multiple_definition);
            }
        }
        definition_tail(ordinal)?;
    }
    let kind = PartitionKind::List { values, null_partition, default_partition, unsigned };
    Ok((kind, duplicate))
}

/// Go `checkPartitionValuesIsInt` for one bound or `VALUES IN` value: `None`
/// for NULL, an unsigned value in the same 64 bits. A value that is not an
/// integer is 1697 naming the partition; one an unsigned partition expression
/// cannot reach is 1563.
///
/// The value can depend on the session's `time_zone`:
/// `UNIX_TIMESTAMP('2020-01-03 15:10:00')` is 1578064200 under `+00:00` and
/// 1578035400 under `+08:00`.
pub fn partition_value_int(
    expr: &Expr,
    partition: &str,
    unsigned: bool,
    ctx: &tidb_metabuild::Context,
) -> Result<Option<i64>, MysqlError> {
    let out_of_domain =
        || MysqlError::from_terror(&tidb_dbterror::ERR_PARTITION_CONST_DOMAIN.gen_with_stack_by_args(&[]));
    // Go refuses `DEFAULT(column)` before it evaluates anything.
    if matches!(expr, Expr::Default(Some(_))) {
        return Err(out_of_domain());
    }
    match eval_column_value(expr, ctx)? {
        Datum::Int(value) if unsigned && value < 0 => Err(out_of_domain()),
        Datum::Int(value) => Ok(Some(value)),
        Datum::UInt(value) => Ok(Some(value as i64)),
        Datum::Null => Ok(None),
        _ => Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_VALUES_IS_NOT_INT_TYPE
                .gen_with_stack_by_args(&[partition.to_owned().into()]),
        )),
    }
}

/// Go `isPartExprUnsigned` (`ddl/partition.go:4875`): whether the partition
/// expression's own result type carries `mysql.UnsignedFlag`.
///
/// Go builds the expression and reads the flag off it -- nothing more -- and
/// on a build FAILURE it logs and answers `false`. It never refuses the
/// table over this question.
///
/// The previous port answered only for a bare column and refused any
/// arithmetic over an unsigned one rather than guess MySQL's promotion
/// rules. But the promotion rules are already ported:
/// `builtin_arithmetic::infer_arithmetic_type_with_context` sets
/// `UNSIGNED` when either operand carries it, with Go's own
/// `NO_UNSIGNED_SUBTRACTION` exception. So the built expression ALREADY
/// knows the answer, and asking it is both exact and unable to refuse --
/// which matters most on the LOAD path, where the refusal made a table a Go
/// cluster serves unreadable here.
pub fn is_part_expr_unsigned(built: &tidb_expr::expression::Expression) -> bool {
    built.static_type().is_some_and(FieldType::is_unsigned)
}
