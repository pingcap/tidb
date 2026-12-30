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

//! Go `pkg/table/tables/partition.go`'s `newPartitionedTable` ->
//! `newPartitionExpr`: a table's routing rebuilt from the partition metadata
//! a cluster STORED.
//!
//! This is the LOAD side of partitioning, and Go keeps it apart from the DDL
//! side (`pkg/ddl/partition.go`): the DDL decides whether a written
//! `PARTITION BY` is legal, the loader rebuilds what was accepted and
//! re-judges almost nothing, so a table a Go cluster serves never becomes
//! unreadable here. Both fold a bound the same way, through
//! [`crate::partition_fold`].

use std::collections::HashMap;

use tidb_ast::{PartitionDefinition, PartitionDefinitionClause, PartitionType, PartitionValue};
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_terror::MysqlError;
use tidb_hack::GoCaseCompare;

use crate::partition_routing::{PartitionKind, PartitionExpr, RangeBound, RangeColumnBound};

/// Go's `partitionMaxValue`, stored as that literal word and matched back
/// with `strings.EqualFold`.
pub const PARTITION_MAX_VALUE: &str = "MAXVALUE";

/// Go `tables.NewPartitionExprBuildCtx` (`table/tables/partition.go:284`):
/// the FIXED context a metadata load folds bounds under.
///
/// `newPartitionExpr` discards the caller's context and builds this one
/// (`partition.go:306`), which is the whole point: routing must not depend on
/// who loaded the table. Threading the SESSION context through instead meant
/// the same stored table could fold to different bounds under
/// `SET time_zone = '+08:00'` than under UTC -- two nodes, or the same node
/// on two connections, routing the same row to different partitions.
///
/// It is deliberately NON-STRICT: truncation is ignored, zero and invalid
/// dates are accepted. A stored bound was already validated when it was
/// written, so a load that re-imposed CREATE-time strictness could refuse a
/// table the cluster is serving.
fn new_partition_expr_build_ctx() -> tidb_metabuild::Context {
    // Go `tables.NewPartitionExprBuildCtx()` is an `exprstatic.ExprContext`
    // over that evaluation context; every other metabuild option keeps its
    // `NewContext` default.
    let eval = crate::partition_routing::partition_expr_build_ctx();
    tidb_metabuild::Context::new([tidb_metabuild::with_expr_ctx(
        std::sync::Arc::new(tidb_exprstatic::ExprContext::new([
            tidb_exprstatic::with_eval_ctx(std::sync::Arc::new(eval)),
        ])),
    )])
}

/// Go `dataForRangePruning` (`table/tables/partition.go`): how the LOADER
/// reads a scalar RANGE bound back.
///
/// It does not evaluate an expression. It runs `strconv.ParseInt` on the
/// stored text, retries as `ParseUint` when that overflows, and only then
/// gives up. Re-folding the text as an expression instead meant the loader
/// re-applied the CREATE-time rules -- the unsigned-domain refusal (1563),
/// the must-be-integer refusal (1697) -- to metadata a Go cluster had already
/// accepted, so a table this node could not re-derive a verdict for became
/// unreadable rather than merely unpruned.
fn range_bound_from_stored_text(text: &str) -> Option<RangeBound> {
    if text.eq_ignore_ascii_case(PARTITION_MAX_VALUE) {
        return Some(RangeBound::MaxValue);
    }
    if let Ok(value) = text.parse::<i64>() {
        return Some(RangeBound::Value(value));
    }
    // Go's `ErrRange` retry: a bound above `i64::MAX` is stored as its
    // unsigned spelling and kept in the same slot, reinterpreted.
    if let Ok(value) = text.parse::<u64>() {
        return Some(RangeBound::Value(value as i64));
    }
    None
}

/// Rebuild the AST value clause a stored definition was written from, so the
/// bound folding reads it exactly as it read the original `CREATE TABLE`.
///
/// Go keeps `MAXVALUE` and `DEFAULT` as those literal words in the stored
/// text and matches them case-insensitively (`strings.EqualFold`) before
/// parsing, because neither is an expression.
fn stored_clause(
    definition: &tidb_model::partition::PartitionDefinition,
) -> Result<PartitionDefinitionClause, MysqlError> {
    let less_than = definition.less_than.snapshot();
    let in_values: Vec<Vec<String>> = definition
        .in_values
        .snapshot()
        .into_iter()
        .map(|tuple| tuple.snapshot())
        .collect();
    let parse = |text: &String| {
        tidb_model::generated_expr::parse_expression(text).map_err(|error| {
            tidb_terror::MysqlError::from_terror(&tidb_util::misc::syntax_error(
                error.message,
            ))
        })
    };
    if !less_than.is_empty() {
        let mut values = Vec::with_capacity(less_than.len());
        for bound in &less_than {
            values.push(if bound.eq_ignore_ascii_case("MAXVALUE") {
                PartitionValue::MaxValue
            } else {
                PartitionValue::Expr(parse(bound)?)
            });
        }
        return Ok(PartitionDefinitionClause::LessThan(values));
    }
    if !in_values.is_empty() {
        let mut values = Vec::with_capacity(in_values.len());
        for tuple in &in_values {
            // Go `buildListPartitionValueMap`: `DEFAULT` is recognised on the
            // FIRST component only, and the rest of the tuple is not read.
            if tuple
                .first()
                .is_some_and(|first| first.eq_ignore_ascii_case("DEFAULT"))
            {
                values.push(PartitionValue::Default);
                continue;
            }
            values.push(match tuple.as_slice() {
                [single] => PartitionValue::Expr(parse(single)?),
                many => {
                    PartitionValue::Tuple(many.iter().map(parse).collect::<Result<Vec<_>, _>>()?)
                }
            });
        }
        return Ok(PartitionDefinitionClause::In(values));
    }
    Ok(PartitionDefinitionClause::None)
}

/// The stored definitions as the AST nodes the bound folding reads, which is
/// the shape Go reconstructs when it re-parses `LessThan`/`InValues`.
pub fn stored_definitions_as_ast(
    definitions: &[tidb_model::partition::PartitionDefinition],
) -> Result<Vec<PartitionDefinition>, MysqlError> {
    definitions
        .iter()
        .map(|definition| {
            Ok(PartitionDefinition {
                name: definition.name.original().to_owned(),
                clause: stored_clause(definition)?,
                options: Vec::new(),
                sub_partitions: Vec::new(),
            })
        })
        .collect()
}

/// Rebuild a table's routing from the partition metadata a Go cluster
/// STORED, which is Go `newPartitionedTable` -> `newPartitionExpr`
/// (`table/tables/partition.go`).
///
/// Go refuses only a definition list that is empty
/// (`table.ErrUnknownPartition`) and otherwise rebuilds; re-running the DDL
/// checks at load would let this node refuse a table a Go cluster is
/// serving, which is the one outcome a loader must not produce.
///
/// `columns` is Go's `PartitionInfo.Columns`, the explicit column list that
/// KEY and the `COLUMNS` variants carry instead of an expression; Go
/// dispatches on it the same way (`len(partCols) < 1` chooses RANGE over
/// RANGE COLUMNS in `generateRangePartitionExpr`).
///
/// # Errors
///
/// 1735 for an empty definition list, and a parse or fold error when the
/// stored expression or a stored bound no longer resolves against the
/// table's current columns.
pub fn new_partition_expr(
    table_name: &str,
    kind: PartitionType,
    expr_text: &str,
    columns: &[String],
    definitions: &[tidb_model::partition::PartitionDefinition],
    names: &[String],
    types: &[FieldType],
) -> Result<PartitionExpr, MysqlError> {
    // With `ErrUnknownPartition` (1735), not the 1504 a CREATE gives for
    // `PARTITIONS 0`.
    if definitions.is_empty() {
        return Err(MysqlError::from_terror(&crate::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[])));
    }
    // Go builds its own context; the caller's is deliberately not used here.
    let ctx = new_partition_expr_build_ctx();
    let stored = StoredPartitioning { table_name, expr_text, columns, definitions, names, types, ctx: &ctx };
    match kind {
        PartitionType::RANGE => generate_range_partition_expr(&stored),
        PartitionType::HASH => generate_hash_partition_expr(&stored),
        PartitionType::KEY => generate_key_partition_expr(&stored),
        PartitionType::LIST => generate_list_partition_expr(&stored),
        // Go returns nil and every row routes to partition 0. A table has this
        // shape while `ALTER TABLE ... PARTITION BY` reorganises it.
        PartitionType::NONE => Ok(PartitionExpr {
            kind: PartitionKind::None,
            expr: placeholder(),
            dependencies: Vec::new(),
        }),
        other => {
            let name = other.sql();
            Err(MysqlError::unknown(format!("loading a PARTITION BY {name} table is not supported by this node")))
        }
    }
}

/// What a table stores of its partitioning, with the columns it is built over.
struct StoredPartitioning<'a> {
    table_name: &'a str,
    expr_text: &'a str,
    columns: &'a [String],
    definitions: &'a [tidb_model::partition::PartitionDefinition],
    names: &'a [String],
    types: &'a [FieldType],
    ctx: &'a tidb_metabuild::Context,
}

impl StoredPartitioning<'_> {
    /// The expression slot of the forms that route off the stored column list.
    fn expression(&self) -> Result<(tidb_expr::expression::Expression, Vec<String>), MysqlError> {
        extract_partition_expr_columns(self.table_name, self.expr_text, self.names, self.types, self.ctx)
    }

    /// The column list as the parser's qualified paths, whose last component
    /// is the column name.
    fn column_paths(&self) -> Vec<Vec<String>> {
        self.columns.iter().map(|name| vec![name.clone()]).collect()
    }
}

/// The expression of a form that has none.
fn placeholder() -> tidb_expr::expression::Expression {
    tidb_expr::expression::Expression::Constant(tidb_expr::expression::Constant::new(
        tidb_datatype::Datum::Null,
        FieldType::new(FieldTypeCode::LongLong),
    ))
}

/// Go `generateHashPartitionExpr`.
fn generate_hash_partition_expr(stored: &StoredPartitioning<'_>) -> Result<PartitionExpr, MysqlError> {
    let (expr, dependencies) = stored.expression()?;
    Ok(PartitionExpr { kind: PartitionKind::Hash, expr, dependencies })
}

/// Go `generateKeyPartitionExpr`: the stored column list is the routing
/// input, so only its names are resolved.
fn generate_key_partition_expr(stored: &StoredPartitioning<'_>) -> Result<PartitionExpr, MysqlError> {
    if stored.columns.is_empty() {
        // `KEY ()` on a table without a primary key.
        stored.expression()?;
    }
    for column in stored.columns {
        if !stored.names.iter().any(|candidate| candidate.go_lower_eq(column)) {
            return Err(MysqlError::from_terror(&tidb_dbterror::ERR_FIELD_NOT_FOUND_PART.gen_with_stack_by_args(&[])));
        }
    }
    Ok(PartitionExpr { kind: PartitionKind::Key, expr: placeholder(), dependencies: stored.columns.to_vec() })
}

/// Go `generateRangePartitionExpr`.
fn generate_range_partition_expr(stored: &StoredPartitioning<'_>) -> Result<PartitionExpr, MysqlError> {
    if !stored.columns.is_empty() {
        let (dependencies, field_types, less_than) = load_range_columns_bounds(
            &stored.column_paths(),
            &stored_definitions_as_ast(stored.definitions)?,
            stored.names,
            stored.types,
            stored.ctx,
        )?;
        let kind = PartitionKind::RangeColumns { less_than, field_types };
        return Ok(PartitionExpr { kind, expr: placeholder(), dependencies });
    }
    let (expr, dependencies) = stored.expression()?;
    // Go reads each bound with `strconv` (`dataForRangePruning`). Only one it
    // cannot parse that way is folded as an expression, which is where Go
    // reaches `fixOldVersionPartitionInfo`.
    let bounds = stored.definitions.iter().map(|definition| {
        definition.less_than.snapshot().first().and_then(|text| range_bound_from_stored_text(text))
    });
    let less_than = match bounds.collect::<Option<Vec<RangeBound>>>() {
        Some(less_than) => less_than,
        None => load_range_bounds(&stored_definitions_as_ast(stored.definitions)?, stored.ctx)?,
    };
    // The EXPRESSION's own signedness: Go's second, text-derived `Unsigned`
    // only steers pruning, and a row is routed by the expression's real type.
    let unsigned = expr.static_type().is_some_and(FieldType::is_unsigned);
    Ok(PartitionExpr { kind: PartitionKind::Range { less_than, unsigned }, expr, dependencies })
}

/// Go `generateListPartitionExpr`. It never judges a repeated value: that one
/// ends up owned by the last definition that claims it, and the 1495 belongs
/// to CREATE only.
fn generate_list_partition_expr(stored: &StoredPartitioning<'_>) -> Result<PartitionExpr, MysqlError> {
    let definitions = || stored_definitions_as_ast(stored.definitions);
    if !stored.columns.is_empty() {
        let (dependencies, kind) =
            load_list_columns_values(&stored.column_paths(), &definitions()?, stored.names, stored.types, stored.ctx)?;
        return Ok(PartitionExpr { kind, expr: placeholder(), dependencies });
    }
    let (expr, dependencies) = stored.expression()?;
    let unsigned = expr.static_type().is_some_and(FieldType::is_unsigned);
    let kind = crate::partition_fold::build_list_values(&definitions()?, unsigned, stored.ctx)?;
    Ok(PartitionExpr { kind, expr, dependencies })
}

/// Go `extractPartitionExprColumns` without partition columns: the stored
/// expression built against the table's columns, and the columns it reads.
fn extract_partition_expr_columns(
    table_name: &str,
    expr_text: &str,
    names: &[String],
    types: &[FieldType],
    ctx: &tidb_metabuild::Context,
) -> Result<(tidb_expr::expression::Expression, Vec<String>), MysqlError> {
    if expr_text.is_empty() {
        return Err(MysqlError::unknown("expression should not be an empty string"));
    }
    let expr = tidb_model::generated_expr::parse_expression(expr_text)
        .map_err(|error| MysqlError::from_terror(&tidb_util::misc::syntax_error(error.message)))?;
    // The stored text stays as it is; restoring the parsed form again would
    // bracket it a second time.
    let eval = ctx.get_expr_ctx();
    let eval = eval.get_eval_ctx();
    let resolver = crate::generated_column::TableColumnResolver::with_like_default_escape(
        names,
        types,
        eval.time_zone(),
        eval.like_default_escape(),
    )
    .with_qualifier(table_name.to_owned());
    let built = rewrite_partition_expr(&expr, &resolver)?;
    Ok((built, resolver.dependency_names()))
}

/// The build of a partitioning expression against the table's columns, which
/// `resolver` holds: parsed and built, never judged (the whitelist and the
/// no-column rule are `checkPartitionFuncValid`'s, which only the DDL runs).
///
/// # Errors
/// 1054 for an unknown column.
pub fn rewrite_partition_expr(
    expr: &tidb_ast::Expr,
    resolver: &crate::generated_column::TableColumnResolver<'_>,
) -> Result<tidb_expr::expression::Expression, MysqlError> {
    let built = tidb_expr::column_resolver::rewrite_expr_resolved(expr, resolver);
    // A rewrite can succeed while a branch failed to resolve only if the
    // resolver was never consulted, so the missing name is still the
    // authority on 1054. Go's `extractColumns` quotes the folded name.
    if let Some(name) = resolver.missing_name() {
        return Err(MysqlError::from_terror(&tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
            tidb_hack::go_to_lower(&name).into(),
            "partition function".into(),
        ])));
    }
    built.map_err(|_| MysqlError::unknown("this partition expression is not supported yet".to_owned()))
}

/// Go `generateRangePartitionExpr`'s bounds when a stored bound is not a
/// plain integer (`fixOldVersionPartitionInfo`): each folded as written, the
/// trailing-`MAXVALUE` and unsigned-domain rules left to the DDL that wrote
/// them.
fn load_range_bounds(
    definitions: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<Vec<RangeBound>, MysqlError> {
    if definitions.is_empty() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                .gen_with_stack_by_args(&["RANGE".into()]),
        ));
    }
    let mut bounds = Vec::with_capacity(definitions.len());
    for definition in definitions {
        let values = match &definition.clause {
            PartitionDefinitionClause::LessThan(values) => values,
            PartitionDefinitionClause::In(_) => {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES
                        .gen_with_stack_by_args(&["LIST".into(), "IN".into()]),
                ))
            }
            _ => {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                        .gen_with_stack_by_args(&["RANGE".into()]),
                ))
            }
        };
        let [value] = values.as_slice() else {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                    .gen_with_stack_by_args(&["RANGE".into()]),
            ));
        };
        bounds.push(match value {
            PartitionValue::MaxValue => RangeBound::MaxValue,
            PartitionValue::Expr(expr) => RangeBound::Value(
                crate::partition_fold::partition_value_int(expr, &definition.name, false, ctx)?
                    .ok_or_else(|| {
                        tidb_terror::MysqlError::from_terror(
                            &tidb_dbterror::ERR_NOT_ALLOWED_TYPE_IN_PARTITION
                                .gen_with_stack_by_args(&["NULL".into()]),
                        )
                    })?,
            ),
            PartitionValue::Default | PartitionValue::Tuple(_) => {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_VALUES_IS_NOT_INT_TYPE.gen_with_stack_by_args(
                        &[(definition.name.clone()).to_string().into()],
                    ),
                ))
            }
        });
    }
    Ok(bounds)
}

/// The partition columns of a `COLUMNS` form resolved against the table:
/// `checkColumnsPartitionType`'s missing name (1488) is the one thing a load
/// still refuses; its uniqueness and type rules are the DDL's.
fn load_partition_columns(
    columns: &[Vec<String>],
    names: &[String],
    types: &[FieldType],
) -> Result<(Vec<String>, Vec<FieldType>), MysqlError> {
    let mut dependency_names = Vec::with_capacity(columns.len());
    let mut field_types = Vec::with_capacity(columns.len());
    for path in columns {
        let name = path.last().ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]),
            )
        })?;
        let offset = names
            .iter()
            .position(|candidate| candidate.go_lower_eq(name))
            .ok_or_else(|| {
                tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_FIELD_NOT_FOUND_PART.gen_with_stack_by_args(&[]),
                )
            })?;
        dependency_names.push(name.clone());
        field_types.push(types[offset].clone());
    }
    Ok((dependency_names, field_types))
}

/// Go `generateRangePartitionExpr` with `partCols`
/// (`dataForRangeColumnsPruning`): each stored bound folded through its
/// column's type. Go repeats exactly ONE semantic check when loading: the
/// bound must fold to a CONSTANT (`tables/partition.go:423`), raising 1563
/// when it does not.
fn load_range_columns_bounds(
    columns: &[Vec<String>],
    definitions: &[PartitionDefinition],
    names: &[String],
    types: &[FieldType],
    ctx: &tidb_metabuild::Context,
) -> Result<(Vec<String>, Vec<FieldType>, Vec<Vec<RangeColumnBound>>), MysqlError> {
    if columns.is_empty() || definitions.is_empty() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                .gen_with_stack_by_args(&["RANGE".into()]),
        ));
    }
    let (dependency_names, field_types) = load_partition_columns(columns, names, types)?;
    let mut less_than = Vec::with_capacity(definitions.len());
    for definition in definitions {
        let PartitionDefinitionClause::LessThan(values) = &definition.clause else {
            return match &definition.clause {
                PartitionDefinitionClause::In(_) => {
                    Err(tidb_terror::MysqlError::from_terror(
                        &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES
                            .gen_with_stack_by_args(&["LIST".into(), "IN".into()]),
                    ))
                }
                _ => Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                        .gen_with_stack_by_args(&["RANGE".into()]),
                )),
            };
        };
        let bound = values
            .iter()
            .zip(&field_types)
            .map(|(value, field_type)| match value {
                PartitionValue::MaxValue => Ok(RangeColumnBound::MaxValue),
                PartitionValue::Expr(expr) => {
                    crate::partition_fold::check_and_convert_column_value(expr, field_type, ctx)
                        .map(RangeColumnBound::Value)
                        .map_err(|_| {
                            tidb_terror::MysqlError::from_terror(
                                &tidb_dbterror::ERR_PARTITION_CONST_DOMAIN
                                    .gen_with_stack_by_args(&[]),
                            )
                        })
                }
                PartitionValue::Default | PartitionValue::Tuple(_) => {
                    Err(tidb_terror::MysqlError::from_terror(
                        &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE
                            .gen_with_stack_by_args(&[]),
                    ))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        less_than.push(bound);
    }
    Ok((dependency_names, field_types, less_than))
}

/// Go `generateListPartitionExpr` with `partCols`: the stored tuples folded
/// through the columns' types into a map, where a repeated tuple or a second
/// `DEFAULT` simply ends up owned by the LAST definition that claims it (the
/// 1495 is `checkListPartitionValue`'s, the DDL's).
fn load_list_columns_values(
    columns: &[Vec<String>],
    definitions: &[PartitionDefinition],
    names: &[String],
    types: &[FieldType],
    ctx: &tidb_metabuild::Context,
) -> Result<(Vec<String>, PartitionKind), MysqlError> {
    if columns.is_empty() || definitions.is_empty() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                .gen_with_stack_by_args(&["LIST".into()]),
        ));
    }
    let (dependency_names, field_types) = load_partition_columns(columns, names, types)?;
    let mut values = Vec::new();
    let mut keys = HashMap::new();
    let mut default_partition = None;
    for (ordinal, definition) in definitions.iter().enumerate() {
        match &definition.clause {
            PartitionDefinitionClause::Default => default_partition = Some(ordinal),
            PartitionDefinitionClause::In(items) => {
                for item in items {
                    if matches!(item, PartitionValue::Default) {
                        default_partition = Some(ordinal);
                        continue;
                    }
                    let exprs: &[tidb_ast::Expr] = match item {
                        PartitionValue::Expr(expr) if field_types.len() == 1 => {
                            std::slice::from_ref(expr)
                        }
                        PartitionValue::Tuple(exprs) if exprs.len() == field_types.len() => exprs,
                        _ => {
                            return Err(tidb_terror::MysqlError::from_terror(
                                &tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST
                                    .gen_with_stack_by_args(&[]),
                            ))
                        }
                    };
                    let tuple = exprs
                        .iter()
                        .zip(&field_types)
                        .map(|(expr, field_type)| {
                            crate::partition_fold::fold_column_value(expr, field_type, ctx)
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let key = tidb_codec::encode_key_in_timezone(
                        &ctx.get_expr_ctx().get_eval_ctx().time_zone(),
                        &tuple,
                    )
                    .map_err(|_| {
                        tidb_terror::MysqlError::from_terror(
                            &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE
                                .gen_with_stack_by_args(&[]),
                        )
                    })?;
                    keys.insert(key, ordinal);
                    values.push((tuple, ordinal));
                }
            }
            PartitionDefinitionClause::LessThan(_) => {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES
                        .gen_with_stack_by_args(&["RANGE".into(), "LESS THAN".into()]),
                ));
            }
            _ => {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                        .gen_with_stack_by_args(&["LIST".into()]),
                ))
            }
        }
    }
    Ok((
        dependency_names,
        PartitionKind::ListColumns {
            values,
            keys,
            default_partition,
            field_types,
        },
    ))
}
