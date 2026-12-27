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

//! Go `pkg/ddl/partition.go`: building a table's partitioning from its
//! clause, and checking the result over the table's own metadata.
//!
//! `buildTablePartitionInfo` leaves the partitioning on the table;
//! `checkPartitionDefinitionConstraints` then reads it back from there, so
//! CREATE TABLE, every ALTER TABLE ... PARTITION and the owner's recheck run
//! the same functions over the same stored text.

use tidb_ast::{
    Expr, PartitionDefinition, PartitionDefinitionClause, PartitionType, PartitionValue,
    TablePartitioning,
};
use tidb_datatype::{CollationCollator, Datum, EvalType, FieldType, FieldTypeCode};
use tidb_expr::simple_expr::{parse_simple_expr, BuildOptions};
use tidb_expr::EvalErrorSql;
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_model::column::ColumnInfo;
use tidb_model::partition::{
    partition_name_position, PartitionDefinition as StoredDefinition, PartitionInfo, UpdateIndexInfo,
};
use tidb_model::table_info::TableInfo;
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_model::{GoShared, GoSharedPointerSlice, IndexColumn};
use tidb_table::generated_column::TableColumnResolver;
use tidb_table::partition_fold::{
    check_and_convert_column_value, convert_column_value, eval_without_row, partition_value_int, partition_value_resolver,
};
use tidb_table::partition_metadata::PARTITION_MAX_VALUE;
use tidb_terror::{MysqlError, TerrorError};

use crate::{validate_comment_length, CommentOwner};

/// An error without arguments.
fn refuse(prototype: &TerrorError) -> MysqlError {
    MysqlError::from_terror(&prototype.gen_with_stack_by_args(&[]))
}

/// The partitioning of a table that has one. The copy shares its slices with
/// the table, as a Go struct copy does.
fn partition_of(tb_info: &TableInfo) -> PartitionInfo {
    tb_info
        .partition
        .as_ref()
        .expect("the table is partitioned")
        .read()
        .clone()
}

fn is_max_value(text: &str) -> bool {
    text.eq_ignore_ascii_case(PARTITION_MAX_VALUE)
}

/// Go `buildTablePartitionInfo`: `partitioning` checked against the table
/// built so far and stored on it. The checks over the whole definition list
/// are [`check_partition_definition_constraints`]'s.
///
/// A type TiDB does not support warns and leaves the table unpartitioned.
///
/// # Errors
///
/// What is wrong with the clause, its expression or columns, one definition
/// alone, or an index that misses a partition column.
pub fn build_table_partition_info(
    ctx: &tidb_metabuild::Context,
    partitioning: Option<&TablePartitioning>,
    tb_info: &mut TableInfo,
) -> Result<(), MysqlError> {
    let Some(partitioning) = partitioning else {
        return Ok(());
    };
    let method = &partitioning.method;
    // Go `FastGen(fmt.Sprintf(...))`: the text replaces the template.
    let warn = |message: String| {
        ctx.append_warning(tidb_context::WarnErr::Terror(
            tidb_dbterror::ERR_UNSUPPORTED_CREATE_PARTITION.fast_gen(&message, &[]),
        ));
    };
    let kind = method.kind.sql();
    match method.kind {
        PartitionType::RANGE => {}
        PartitionType::LIST => check_list_partitions(&partitioning.definitions)?,
        PartitionType::HASH | PartitionType::KEY => {
            // Subpartitioning is only allowed with RANGE or LIST.
            if partitioning.subpartition.is_some() {
                return Err(refuse(&tidb_ast::ast_errors::ERR_SUBPARTITION));
            }
            if method.linear {
                warn(format!("LINEAR {kind} is not supported, using non-linear {kind} instead"));
            }
        }
        _ => {
            warn(format!("Unsupported partition type {kind}, treat as normal table"));
            return Ok(());
        }
    }
    if partitioning.subpartition.is_some() {
        warn(format!("Unsupported subpartitioning, only using {kind} partitioning"));
    }

    let mut pi = PartitionInfo {
        partition_type: method.kind,
        enable: true,
        num: method.count,
        ..PartitionInfo::default()
    };
    if let Some(expr) = &method.expr {
        check_partition_func_valid(tb_info, expr)?;
        pi.expr = expr.restore_with_flags(partition_restore_flags());
        tb_info.partition = Some(GoShared::new(pi));
    } else {
        let mut columns = method
            .columns
            .iter()
            .filter_map(|path| path.last())
            .map(|name| tidb_ast::CiString::from(name.as_str()))
            .collect::<Vec<_>>();
        if method.kind == PartitionType::KEY && columns.is_empty() {
            if tb_info.pk_is_handle {
                columns.push(tb_info.get_pk_name());
                pi.is_empty_columns = true;
            } else if let Some(key) = tb_info.get_primary_key() {
                columns.extend(key.read().columns.iter_deref().map(|column| column.read().name.clone()));
                pi.is_empty_columns = true;
            }
        }
        pi.columns = columns.into();
        tb_info.partition = Some(GoShared::new(pi));
        check_columns_partition_type(tb_info)?;
    }

    let written = crate::partition_interval::generate_partition_definitions_from_interval(
        ctx,
        method.interval.as_deref(),
        &partitioning.definitions,
        tb_info,
    )?;
    let definitions = build_partition_definitions_info(ctx, &written, tb_info, method.count)?;
    let partition = tb_info.partition.clone().expect("set above");
    partition.write().definitions = definitions.into();

    let mut updates = Vec::with_capacity(partitioning.update_indexes.len());
    let mut seen = std::collections::HashSet::new();
    for update in &partitioning.update_indexes {
        let found = tb_info
            .indices
            .iter_deref()
            .find(|index| index.read().name.lowercase().go_equal_fold(&update.name));
        let wrong_name = || {
            MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX.gen_with_stack_by_args(&[update.name.clone().into()]),
            )
        };
        let Some(index) = found else {
            if update.name.go_equal_fold("primary") && tb_info.pk_is_handle {
                return Err(clustered_index_misses_partition_columns());
            }
            return Err(wrong_name());
        };
        if !seen.insert(go_to_lower(&update.name)) {
            return Err(wrong_name());
        }
        let mut index = index.write();
        index.global = update.global;
        crate::index::set_global_index_version(tb_info, &mut index);
        updates.push(UpdateIndexInfo { index_name: update.name.clone(), global: update.global });
    }
    if !updates.is_empty() {
        partition.write().ddl_update_indexes = updates.into();
    }

    let pi = partition_of(tb_info);
    for index in tb_info.indices.iter_deref() {
        let index = index.read();
        if index.unique && !check_partition_keys_constraint(&pi, &index.columns, tb_info)? {
            if index.primary && tb_info.is_common_handle {
                return Err(clustered_index_misses_partition_columns());
            }
            if !index.global {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_GLOBAL_INDEX_NOT_EXPLICITLY_SET
                        .gen_with_stack_by_args(&[index.name.original().into()]),
                ));
            }
        }
        if index.has_condition() {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
                    .gen_with_stack_by_args(&["partial index is not supported on partitioned table".into()]),
            ));
        }
    }
    // An integer handle has no entry in the indexes.
    if tb_info.pk_is_handle && !check_partition_keys_constraint(&pi, &handle_index_columns(tb_info), tb_info)? {
        return Err(clustered_index_misses_partition_columns());
    }
    Ok(())
}

/// The clustered primary key is the row key and can never be global (1503).
fn clustered_index_misses_partition_columns() -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_UNIQUE_KEY_NEED_ALL_FIELDS_IN_PF.gen_with_stack_by_args(&["CLUSTERED INDEX".into()]),
    )
}

/// The key columns of an integer handle, as an index would list them.
fn handle_index_columns(tb_info: &TableInfo) -> GoSharedPointerSlice<IndexColumn> {
    let mut columns = GoSharedPointerSlice::default();
    columns.push_go(IndexColumn {
        name: tb_info.get_pk_name(),
        length: tidb_datatype::UNSPECIFIED_LENGTH,
        ..IndexColumn::default()
    });
    columns
}

/// Go `checkListPartitions`.
///
/// # Errors
///
/// A definition without `VALUES IN`.
pub fn check_list_partitions(definitions: &[PartitionDefinition]) -> Result<(), MysqlError> {
    use tidb_ast::ast_errors::{ERR_PARTITION_REQUIRES_VALUES, ERR_PARTITION_WRONG_VALUES};
    for definition in definitions {
        return Err(MysqlError::from_terror(&match &definition.clause {
            // `DEFAULT` is Go's `VALUES IN (DEFAULT)`.
            PartitionDefinitionClause::In(_) | PartitionDefinitionClause::Default => continue,
            PartitionDefinitionClause::LessThan(_) => {
                ERR_PARTITION_WRONG_VALUES.gen_with_stack_by_args(&["RANGE".into(), "LESS THAN".into()])
            }
            PartitionDefinitionClause::None => {
                ERR_PARTITION_REQUIRES_VALUES.gen_with_stack_by_args(&["LIST".into(), "IN".into()])
            }
            PartitionDefinitionClause::History { .. } => tidb_dbterror::ERR_UNSUPPORTED_CREATE_PARTITION
                .gen_with_stack("Only VALUES IN () is supported for LIST partitioning"),
        }));
    }
    Ok(())
}

/// Go's restore flags for `PartitionInfo.Expr`
/// (`format.DefaultRestoreFlags | RestoreBracketAroundBinaryOperation |
/// RestoreWithoutSchemaName | RestoreWithoutTableName`).
///
/// The bracket flag is why `hash(a+b)` is stored -- and printed -- as
/// ``(`a`+`b`)``, with no spaces around the operator, unlike a generated
/// column's ``(`a` + 1)``. Captured: ``PARTITION BY HASH ((`a`+`b`))``.
pub fn partition_restore_flags() -> tidb_parser_format::RestoreFlags {
    tidb_parser_format::RestoreFlags::STRING_SINGLE_QUOTES
        | tidb_parser_format::RestoreFlags::KEYWORD_UPPERCASE
        | tidb_parser_format::RestoreFlags::NAME_BACK_QUOTES
        | tidb_parser_format::RestoreFlags::BRACKET_AROUND_BINARY_OPERATION
        | tidb_parser_format::RestoreFlags::WITHOUT_SCHEMA_NAME
        | tidb_parser_format::RestoreFlags::WITHOUT_TABLE_NAME
}

/// Go `isValidKeyPartitionColType` (`ddl/partition.go:798`): only LOB/JSON/
/// geometry/vector columns are rejected. Character and temporal values hash
/// through their datum keys.
///
/// Go's list is `TypeBlob, TypeMediumBlob, TypeLongBlob, TypeJSON,
/// TypeGeometry, TypeTiDBVectorFloat32` -- `mysql.TypeTinyBlob` is NOT in it,
/// so TINYBLOB and TINYTEXT fall to `default: return true` and are legal KEY
/// partitioning columns. Adding TinyBlob here "corrected" a quirk Go does not
/// have and rejected `PARTITION BY KEY (a)` over a TINYTEXT that Go accepts.
fn is_valid_key_partition_col_type(field_type: &FieldType) -> bool {
    !matches!(
        field_type.code(),
        FieldTypeCode::Blob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob
            | FieldTypeCode::Json
            | FieldTypeCode::Geometry
            | FieldTypeCode::VectorFloat32
    )
}

/// Go `isColTypeAllowedAsPartitioningCol`: KEY takes what
/// [`is_valid_key_partition_col_type`] does; the COLUMNS forms take the
/// integer types, DATE, DATETIME, TIME and the CHAR/VARCHAR family.
#[must_use]
pub fn is_col_type_allowed_as_partitioning_col(
    part_type: tidb_ast::PartitionType,
    field_type: &FieldType,
) -> bool {
    if part_type == tidb_ast::PartitionType::KEY {
        return is_valid_key_partition_col_type(field_type);
    }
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

/// Go `checkColumnsPartitionType`: the columns of a COLUMNS or KEY list exist
/// (1488) and have a type that can partition (1659).
///
/// # Errors
///
/// The first column that does not.
pub fn check_columns_partition_type(tb_info: &TableInfo) -> Result<(), MysqlError> {
    let pi = partition_of(tb_info);
    for column in pi.columns.snapshot().iter() {
        let Some(info) = tb_info.find_public_column_by_name(column.lowercase()) else {
            return Err(refuse(&tidb_dbterror::ERR_FIELD_NOT_FOUND_PART));
        };
        if !is_col_type_allowed_as_partitioning_col(pi.partition_type, &info.read().field_type) {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_NOT_ALLOWED_TYPE_IN_PARTITION
                    .gen_with_stack_by_args(&[column.original().into()]),
            ));
        }
    }
    Ok(())
}

/// Go `findColumnByName`.
pub(crate) fn find_column_by_name(name_l: &str, table: &TableInfo) -> Option<GoShared<ColumnInfo>> {
    table
        .columns
        .iter_deref()
        .find(|column| column.read().name.lowercase() == name_l)
}

/// Go `buildPartitionDefinitionsInfo`: the stored form of `definitions` for
/// the partitioning `tb_info` has, each checked alone, with their storage
/// classes.
///
/// # Errors
///
/// What is wrong with one definition: its clause (1479, 1480, 1653, 1657), a
/// value (1054, 1563, 1564, 1566, 1654, 1697), its comment's or name's length
/// (1793, 1059); or 1499 for HASH and KEY.
pub fn build_partition_definitions_info(
    ctx: &tidb_metabuild::Context,
    definitions: &[PartitionDefinition],
    tb_info: &TableInfo,
    num_parts: u64,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let partition_type = partition_of(tb_info).partition_type;
    let mut partitions = match partition_type {
        PartitionType::NONE => {
            let [definition] = definitions else {
                return Err(refuse(&tidb_dbterror::ERR_UNSUPPORTED_PARTITION_TYPE));
            };
            vec![StoredDefinition {
                name: tidb_ast::CiString::from(definition.name.as_str()),
                comment: partition_definition_comment(definition).to_owned(),
                ..StoredDefinition::default()
            }]
        }
        PartitionType::RANGE => build_range_partition_definitions(ctx, definitions, tb_info)?,
        PartitionType::HASH | PartitionType::KEY => {
            build_hash_partition_definitions(definitions, tb_info, num_parts)?
        }
        PartitionType::LIST => build_list_partition_definitions(ctx, definitions, tb_info)?,
        _ => return Err(refuse(&tidb_dbterror::ERR_UNSUPPORTED_PARTITION_TYPE)),
    };
    rebuild_storage_class_for_partition_definitions(tb_info, &mut partitions)?;
    Ok(partitions)
}

/// Go `rebuildStorageClassForPartitionDefinitions`.
fn rebuild_storage_class_for_partition_definitions(
    tb_info: &TableInfo,
    definitions: &mut [StoredDefinition],
) -> Result<(), MysqlError> {
    if partition_of(tb_info).partition_type == PartitionType::NONE {
        return Ok(());
    }
    crate::storage_class::rebuild_storage_class_for_partitions(tb_info, definitions)
}

/// Go `setPartitionPlacementFromOptions` (`ddl/partition.go`): the policy a
/// partition definition names for ITSELF.
///
/// Go's comment there is the important part: a partition does NOT inherit a
/// copy of the table's policy. The table's rules cover the partition's key
/// range already, so copying would freeze a snapshot and break the cascade
/// when the policy is altered. Only a policy written on this definition is
/// recorded.
pub fn partition_definition_placement(
    definition: &PartitionDefinition,
) -> Option<tidb_model::PolicyRefInfo> {
    // The ID is left at zero here and stamped where the catalog is in reach
    // (the DDL jobs that store the table), as Go resolves a table's and its
    // partitions' references in one place (`CreateTableWithInfo`).
    written_placement_policy(&definition.options).map(|name| tidb_model::PolicyRefInfo {
        id: 0,
        name: tidb_ast::CiString::from(name),
    })
}

/// The `PLACEMENT POLICY` an option list names. Go assigns the options in
/// order, so the last one wins.
pub fn written_placement_policy(options: &[tidb_ast::TableOption]) -> Option<&str> {
    options.iter().rev().find_map(|option| match option {
        tidb_ast::TableOption::PlacementPolicy(name) => Some(name.as_str()),
        _ => None,
    })
}

/// A partition definition's COMMENT option, empty when it has none.
fn partition_definition_comment(definition: &PartitionDefinition) -> &str {
    definition
        .options
        .iter()
        .find_map(|option| match option {
            tidb_ast::TableOption::Comment(comment) => Some(comment.as_str()),
            _ => None,
        })
        .unwrap_or_default()
}

/// Go `buildHashPartitionDefinitions`: the table's definitions, then the
/// written ones, then `p<n>` up to `num_parts`.
fn build_hash_partition_definitions(
    written: &[PartitionDefinition],
    tb_info: &TableInfo,
    num_parts: u64,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let pi = partition_of(tb_info);
    check_add_partition_too_many_partitions(pi.num)?;
    let old = pi.definitions.snapshot();
    Ok((0..num_parts as usize)
        .map(|ordinal| {
            if let Some(definition) = old.get(ordinal) {
                return StoredDefinition {
                    name: definition.name.clone(),
                    comment: definition.comment.clone(),
                    placement_policy_ref: definition.placement_policy_ref.clone(),
                    ..StoredDefinition::default()
                };
            }
            match written.get(ordinal - old.len()) {
                Some(definition) => StoredDefinition {
                    name: tidb_ast::CiString::from(definition.name.as_str()),
                    comment: partition_definition_comment(definition).to_owned(),
                    placement_policy_ref: partition_definition_placement(definition).map(GoShared::new),
                    ..StoredDefinition::default()
                },
                None => StoredDefinition {
                    name: tidb_ast::CiString::new(format!("p{ordinal}")),
                    ..StoredDefinition::default()
                },
            }
        })
        .collect())
}

/// Go `collectColumnsType` with its callers' check: the types of a COLUMNS
/// list, empty for an expression.
pub(crate) fn collect_columns_type(tb_info: &TableInfo) -> Result<Vec<FieldType>, MysqlError> {
    partition_of(tb_info).columns.snapshot().iter()
        .map(|column| find_column_by_name(column.lowercase(), tb_info).map(|info| info.read().field_type.clone()))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_PARTITION_NAME.gen_with_stack("partition column name cannot be found"),
            )
        })
}

/// What `PartitionDefinitionClause.Validate` refuses.
fn validate_clause(
    definition: &PartitionDefinition,
    partition_type: PartitionType,
    columns: usize,
) -> Result<(), MysqlError> {
    definition
        .clause
        .validate(partition_type, columns)
        .map_err(|error| MysqlError::from_terror(&error.to_terror()))
}

/// Go `buildListPartitionDefinitions`.
fn build_list_partition_definitions(
    ctx: &tidb_metabuild::Context,
    definitions: &[PartitionDefinition],
    tb_info: &TableInfo,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    const DEFAULT_ONLY: &[PartitionValue] = &[PartitionValue::Default];
    let col_types = collect_columns_type(tb_info)?;
    let unsigned = col_types.is_empty() && is_part_expr_unsigned(ctx, tb_info);
    definitions
        .iter()
        .map(|definition| {
            validate_clause(definition, PartitionType::LIST, col_types.len())?;
            let values = match &definition.clause {
                PartitionDefinitionClause::In(values) => values.as_slice(),
                // The parser's form of `VALUES IN (DEFAULT)`.
                _ => DEFAULT_ONLY,
            };
            let tuples = values
                .iter()
                .map(|value| match value {
                    PartitionValue::Expr(expr) => Some(std::slice::from_ref(expr)),
                    PartitionValue::Tuple(exprs) => Some(exprs.as_slice()),
                    PartitionValue::Default | PartitionValue::MaxValue => None,
                })
                .collect::<Vec<_>>();
            let mut part_vals = Vec::with_capacity(tuples.len());
            for exprs in tuples.iter().copied().flatten() {
                if col_types.is_empty() {
                    for expr in exprs {
                        partition_value_int(expr, &definition.name, unsigned, ctx)?;
                    }
                } else {
                    part_vals.push(
                        exprs
                            .iter()
                            .zip(&col_types)
                            .map(|(expr, tp)| check_and_convert_column_value(expr, tp, ctx))
                            .collect::<Result<Vec<_>, _>>()?,
                    );
                }
            }
            check_too_long_table(&definition.name)?;
            let mut part_vals = part_vals.iter();
            let in_values = values
                .iter()
                .zip(&tuples)
                .map(|(value, exprs)| {
                    let Some(exprs) = exprs else {
                        let word = if matches!(value, PartitionValue::Default) { "DEFAULT" } else { PARTITION_MAX_VALUE };
                        return Ok(vec![word.to_owned()].into());
                    };
                    let texts = if col_types.is_empty() {
                        exprs
                            .iter()
                            .map(|expr| {
                                check_partition_expr_allowed(expr, None)?;
                                Ok(expr.format())
                            })
                            .collect::<Result<Vec<_>, MysqlError>>()?
                    } else {
                        part_vals
                            .next()
                            .expect("one evaluated tuple for each written one")
                            .iter()
                            .zip(&col_types)
                            .map(|(value, tp)| generate_part_values_with_tp(value, tp))
                            .collect::<Result<Vec<_>, _>>()?
                    };
                    Ok(texts.into())
                })
                .collect::<Result<Vec<GoSharedSlice<String>>, MysqlError>>()?;
            Ok(StoredDefinition {
                name: tidb_ast::CiString::from(definition.name.as_str()),
                // Only RANGE checks the comment's length.
                comment: partition_definition_comment(definition).to_owned(),
                placement_policy_ref: partition_definition_placement(definition).map(GoShared::new),
                in_values: in_values.into(),
                ..StoredDefinition::default()
            })
        })
        .collect()
}

/// Go `buildRangePartitionDefinitions`.
fn build_range_partition_definitions(
    ctx: &tidb_metabuild::Context,
    definitions: &[PartitionDefinition],
    tb_info: &TableInfo,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let col_types = collect_columns_type(tb_info)?;
    let unsigned = col_types.is_empty() && is_part_expr_unsigned(ctx, tb_info);
    definitions
        .iter()
        .map(|definition| {
            validate_clause(definition, PartitionType::RANGE, col_types.len())?;
            let PartitionDefinitionClause::LessThan(values) = &definition.clause else {
                unreachable!("the clause was validated");
            };
            // `None` is MAXVALUE.
            let exprs = values
                .iter()
                .map(|value| match value {
                    PartitionValue::Expr(expr) => Ok(Some(expr)),
                    PartitionValue::MaxValue => Ok(None),
                    PartitionValue::Default | PartitionValue::Tuple(_) => {
                        Err(refuse(&tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut part_vals = Vec::with_capacity(col_types.len());
            if col_types.is_empty() {
                for expr in exprs.iter().flatten() {
                    partition_value_int(expr, &definition.name, unsigned, ctx)?;
                }
            } else {
                for (expr, tp) in exprs.iter().zip(&col_types) {
                    part_vals.push(expr.map(|expr| check_and_convert_column_value(expr, tp, ctx)).transpose()?);
                }
            }
            let comment = validate_comment_length(
                partition_definition_comment(definition),
                &go_to_lower(&definition.name),
                CommentOwner::Partition,
                ctx,
            )?;
            check_too_long_table(&definition.name)?;
            let less_than = exprs
                .iter()
                .enumerate()
                .map(|(ordinal, expr)| {
                    let Some(expr) = expr else {
                        return Ok(PARTITION_MAX_VALUE.to_owned());
                    };
                    check_partition_expr_allowed(expr, None)?;
                    match part_vals.get(ordinal) {
                        Some(Some(Datum::Null)) => {
                            Err(MysqlError::from_terror(&tidb_dbterror::ERR_NULL_IN_VALUES_LESS_THAN))
                        }
                        Some(Some(value)) => generate_part_values_with_tp(value, &col_types[ordinal]),
                        // The written expression; the check over the whole
                        // list folds it.
                        _ => Ok(expr.format()),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(StoredDefinition {
                name: tidb_ast::CiString::from(definition.name.as_str()),
                comment,
                placement_policy_ref: partition_definition_placement(definition).map(GoShared::new),
                less_than: less_than.into(),
                ..StoredDefinition::default()
            })
        })
        .collect()
}

/// Go `checkPartitionNameUnique`: 1517 for the later of two partitions with
/// one name.
fn check_partition_name_unique(pi: &PartitionInfo) -> Result<(), MysqlError> {
    let mut seen = std::collections::HashSet::with_capacity(pi.definitions.len());
    for definition in pi.definitions.snapshot().iter() {
        if !seen.insert(definition.name.lowercase().to_owned()) {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_SAME_NAME_PARTITION
                    .gen_with_stack_by_args(&[definition.name.original().into()]),
            ));
        }
    }
    Ok(())
}

/// Whether two partition names denote the same partition.
///
/// Go compares `ast.CIStr.L` against `ast.CIStr.L` -- the `strings.ToLower`
/// fold the parser already applied -- so the comparison is Unicode-simple,
/// not ASCII-only. `eq_ignore_ascii_case` leaves every non-ASCII letter
/// case-sensitive, which made `DROP PARTITION` miss a partition named with a
/// non-ASCII capital that Go drops for the lowercase spelling.
#[must_use]
pub fn partition_names_equal(left: &str, right: &str) -> bool {
    go_to_lower(left) == go_to_lower(right)
}

/// Go `strings.ToLower`, which is what `ast.NewCIStr` stores as `.L` and what
/// every partition-name comparison is made on (`ast/model.go:300`).
///
/// This is Unicode SIMPLE lowercase -- one rune in, one rune out. It is
/// neither ASCII-only folding nor Rust's `char::to_lowercase`, and all three
/// disagree: comparing with `eq_ignore_ascii_case` let `PARTITION Á` and
/// `PARTITION á` coexist where Go calls them the same name (1517), while
/// Rust's FULL mapping turns `İ` into two runes where Go's simple mapping
/// gives a single `i`.
///
/// `ß` stays `ß` under the simple map -- it does NOT expand to `ss` -- so `ß`
/// and `SS` remain distinct partition names.
pub fn go_to_lower(name: &str) -> String {
    tidb_mysql::to_lowercase(name)
}

/// Go `checkTooLongTable` (`ddl/executor.go:864`), applied to a partition
/// name because a partition IS a physical table and reuses
/// `mysql.MaxTableNameLength`.
///
/// Counts RUNES, not bytes, so 64 CJK characters are legal where 65 ASCII
/// ones are not. Go runs it INSIDE the per-definition loop for RANGE and
/// LIST only -- HASH and KEY partition names are never length-checked at all,
/// which is a quirk of where the call sits rather than a rule.
pub fn check_too_long_table(name: &str) -> Result<(), MysqlError> {
    const MAX_TABLE_NAME_LENGTH: usize = 64;
    if name.chars().count() > MAX_TABLE_NAME_LENGTH {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_LONG_IDENT
                .gen_with_stack_by_args(&[name.to_owned().into()]),
        ));
    }
    Ok(())
}

/// Go `checkPartitionFuncValid`: the partition expression uses only allowed
/// functions over columns of the table, and at least one column (1486).
fn check_partition_func_valid(tb_info: &TableInfo, expr: &Expr) -> Result<(), MysqlError> {
    check_partition_expr_allowed(expr, Some(tb_info))?;
    if !partition_expr_reads_a_column(expr) {
        return Err(refuse(&tidb_dbterror::ERR_WRONG_EXPR_IN_PARTITION_FUNC));
    }
    Ok(())
}

/// The two forms of partition expression Go `checkPartitionFuncType` takes.
#[derive(Clone, Copy)]
pub enum PartitionFuncExpr<'a> {
    /// `PartitionInfo.Expr`.
    Stored(&'a str),
    /// The statement's own expression.
    Written(&'a Expr),
}

/// Go `checkPartitionFuncType`: the partition expression is an integer.
///
/// # Errors
///
/// 1659 for a column of another type, 1491 for any other expression, or what
/// building the expression answers.
pub fn check_partition_func_type(
    ctx: &tidb_metabuild::Context,
    expr: PartitionFuncExpr<'_>,
    schema: &str,
    tb_info: &TableInfo,
) -> Result<(), MysqlError> {
    let parsed;
    let (node, written) = match expr {
        PartitionFuncExpr::Stored("") => return Ok(()),
        PartitionFuncExpr::Stored(text) => {
            parsed = parse_expression(text)?;
            (&parsed, false)
        }
        PartitionFuncExpr::Written(node) => (node, true),
    };
    let built = with_table_columns(ctx, tb_info, |resolver| {
        tidb_expr::column_resolver::rewrite_expr_resolved(
            node,
            &resolver.with_source_table(tb_info.name.original()),
        )
        .map_err(|error| error.to_mysql_error())
    })?;
    if built.static_type().is_some_and(|tp| tp.eval_type() == EvalType::Int) {
        return Ok(());
    }
    let not_allowed = |name: String| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_NOT_ALLOWED_TYPE_IN_PARTITION.gen_with_stack_by_args(&[name.into()]),
        )
    };
    let column = |path: &tidb_ast::NamePath| path.last().map(|name| name.go_to_lower()).unwrap_or_default();
    match node {
        // Go asserts the node itself, so a parenthesized column is not one.
        Expr::Column(path) if written => return Err(not_allowed(column(path))),
        _ => {}
    }
    if let Expr::Column(path) = unwrap_parentheses(node) {
        // `Column.OrigName`.
        let current_db;
        let schema = if schema.is_empty() {
            current_db = ctx.get_expr_ctx().get_eval_ctx().current_database().clone().unwrap_or_default();
            &current_db
        } else {
            schema
        };
        return Err(not_allowed(format!(
            "{}.{}.{}",
            go_to_lower(schema),
            tb_info.name.lowercase(),
            column(path)
        )));
    }
    Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_PARTITION_FUNC_NOT_ALLOWED.gen_with_stack_by_args(&["PARTITION".into()]),
    ))
}

/// Go `unwrapParentheses`.
pub(crate) fn unwrap_parentheses(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(inner) = expr {
        expr = inner;
    }
    expr
}

fn parse_expression(text: &str) -> Result<Expr, MysqlError> {
    tidb_model::generated_expr::parse_expression(text)
        .map_err(|error| MysqlError::from_terror(&tidb_util::misc::syntax_error(error.message)))
}

/// Runs `build` with Go's `expression.WithTableInfo` for the table's columns.
fn with_table_columns<T>(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
    build: impl FnOnce(TableColumnResolver<'_>) -> T,
) -> T {
    let (names, types): (Vec<_>, Vec<_>) = tb_info
        .columns
        .iter_deref()
        .map(|column| column.read().name_and_type())
        .unzip();
    let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
    build(TableColumnResolver::with_like_default_escape(
        &names,
        &types,
        eval_ctx.time_zone(),
        eval_ctx.like_default_escape(),
    ))
}

/// Go `isPartExprUnsigned`.
pub(crate) fn is_part_expr_unsigned(ctx: &tidb_metabuild::Context, tb_info: &TableInfo) -> bool {
    let expr = partition_of(tb_info).expr;
    let built = parse_expression(&expr).and_then(|expr| {
        with_table_columns(ctx, tb_info, |resolver| {
            tidb_table::partition_metadata::rewrite_partition_expr(&expr, &resolver)
        })
    });
    match built {
        Ok(built) => built.static_type().is_some_and(FieldType::is_unsigned),
        Err(error) => {
            tidb_ddl_logutil::ddl_logger().error(
                "isPartExpr failed parsing expression!",
                &[tidb_log::Field::string("error", error.message)],
            );
            false
        }
    }
}

/// Go `checkRangePartitionValue`: only the last bound may be MAXVALUE (1481)
/// and the others are integers (1659) that increase (1493). A bound written
/// as an expression is stored folded.
fn check_range_partition_value(ctx: &tidb_metabuild::Context, tb_info: &TableInfo) -> Result<(), MysqlError> {
    let definitions = partition_of(tb_info).definitions;
    let bounds = definitions.snapshot().iter()
        .map(|definition| definition.less_than.snapshot().swap_remove(0))
        .collect::<Vec<_>>();
    let Some((last, others)) = bounds.split_last() else {
        return Ok(());
    };
    let bounds = if is_max_value(last) { others } else { &bounds };
    let unsigned = is_part_expr_unsigned(ctx, tb_info);
    let mut previous = None;
    for (ordinal, bound) in bounds.iter().enumerate() {
        if is_max_value(bound) {
            return Err(refuse(&tidb_dbterror::ERR_PARTITION_MAXVALUE));
        }
        let (current, from_expr) = get_range_value(ctx, bound, unsigned)?;
        if from_expr {
            definitions.update(ordinal, |definition| {
                definition.less_than = vec![current.to_string()].into();
            });
        }
        if previous.is_some_and(|previous| current <= previous) {
            return Err(refuse(&tidb_dbterror::ERR_RANGE_NOT_INCREASING));
        }
        previous = Some(current);
    }
    Ok(())
}

/// Go `getRangeValue`: the integer a stored bound stands for, and whether it
/// had to be evaluated. `i128` holds Go's `int64` and `uint64`.
///
/// # Errors
///
/// 1659 for a bound that is no integer.
pub(crate) fn get_range_value(
    ctx: &tidb_metabuild::Context,
    text: &str,
    unsigned: bool,
) -> Result<(i128, bool), MysqlError> {
    let literal = if unsigned {
        text.parse::<u64>().map(i128::from)
    } else {
        text.parse::<i64>().map(i128::from)
    };
    if let Ok(value) = literal {
        return Ok((value, false));
    }
    let not_allowed = || {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_NOT_ALLOWED_TYPE_IN_PARTITION.gen_with_stack_by_args(&[text.into()]),
        )
    };
    let bits = match eval_stored_value(ctx, text, None)? {
        Ok(Datum::Int(value)) => value,
        Ok(Datum::UInt(value)) => value as i64,
        // Go `Constant.EvalInt` reads a string by `Datum.ToInt64`.
        Ok(value @ (Datum::String(_) | Datum::Bytes(_))) => {
            convert_column_value(value, &FieldType::new(FieldTypeCode::LongLong), ctx)
                .ok()
                .and_then(|value| value.int_bits())
                .ok_or_else(not_allowed)?
        }
        // NULL, no integer, or an evaluation error.
        _ => return Err(not_allowed()),
    };
    Ok((if unsigned { i128::from(bits as u64) } else { i128::from(bits) }, true))
}

/// Go `expression.ParseSimpleExpr(ctx, text, WithCastExprTo(tp))` and its
/// value: the outer error is the build's, the inner one the evaluation's.
#[allow(clippy::type_complexity)]
fn eval_stored_value(
    ctx: &tidb_metabuild::Context,
    text: &str,
    tp: Option<&FieldType>,
) -> Result<Result<Datum, MysqlError>, MysqlError> {
    let mut options = BuildOptions::new();
    if let Some(tp) = tp {
        options = options.with_cast_expr_to(tp.clone());
    }
    let expr = parse_simple_expr(&partition_value_resolver(ctx), text, &options)
        .map_err(|error| error.to_mysql_error())?;
    Ok(eval_without_row(&expr, ctx))
}

/// Go `parseAndEvalBoolExpr`: two stored values compared as the column's
/// type and collation: 1 when `left` is above `right`, 0 when they are equal,
/// and -1 otherwise, NULL included.
///
/// # Errors
///
/// A value that does not parse or evaluate.
pub(crate) fn parse_and_eval_bool_expr(
    ctx: &tidb_metabuild::Context,
    left: &str,
    right: &str,
    tp: &FieldType,
) -> Result<i32, MysqlError> {
    let left = eval_stored_value(ctx, left, Some(tp))?;
    let right = eval_stored_value(ctx, right, Some(tp))?;
    let (left, right) = (left?, right?);
    if left.is_null() || right.is_null() {
        return Ok(-1);
    }
    let order = tidb_expr::compare_datums_with_collation(&left, &right, tp.collation())
        .map_err(|_| refuse(&tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE))?;
    Ok(order as i32)
}

/// Go `checkListPartitionValue`: no value belongs to two partitions (1495).
fn check_list_partition_value(ctx: &tidb_metabuild::Context, tb_info: &TableInfo) -> Result<(), MysqlError> {
    if partition_of(tb_info).definitions.is_empty() {
        return Err(partitions_must_be_defined(PartitionType::LIST));
    }
    let mut seen = std::collections::HashSet::new();
    for value in format_list_partition_value(ctx, tb_info)? {
        if !seen.insert(value) {
            return Err(refuse(&tidb_dbterror::ERR_MULTIPLE_DEF_CONST_IN_LIST_PART));
        }
    }
    Ok(())
}

/// Go `ErrPartitionsMustBeDefined`.
pub(crate) fn partitions_must_be_defined(partition_type: PartitionType) -> MysqlError {
    MysqlError::from_terror(
        &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
            .gen_with_stack_by_args(&[partition_type.sql().into()]),
    )
}

/// Go `formatListPartitionValue`: every value as the bytes that tell two
/// values apart, a string by its collation key. An integer value is stored
/// folded. DEFAULT is left out; a second one is 1495.
fn format_list_partition_value(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
) -> Result<Vec<Vec<u8>>, MysqlError> {
    let pi = partition_of(tb_info);
    let col_types = if pi.columns.is_empty() {
        let mut tp = FieldType::new(FieldTypeCode::LongLong);
        if is_part_expr_unsigned(ctx, tb_info) {
            tp.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
        }
        vec![tp]
    } else {
        pi.columns.snapshot().iter()
            .map(|column| {
                find_column_by_name(column.lowercase(), tb_info)
                    .map(|info| info.read().field_type.clone())
                    .ok_or_else(|| refuse(&tidb_dbterror::ERR_FIELD_NOT_FOUND_PART))
            })
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut have_default = false;
    let mut formatted = Vec::new();
    for (ordinal, definition) in pi.definitions.snapshot().into_iter().enumerate() {
        let mut in_values = definition.in_values.snapshot().iter().map(|tuple| tuple.snapshot()).collect::<Vec<_>>();
        let mut folded = false;
        for tuple in &mut in_values {
            // A string 'DEFAULT' is stored with its quotes.
            if let [only] = tuple.as_slice() {
                if only.eq_ignore_ascii_case("DEFAULT") {
                    if std::mem::replace(&mut have_default, true) {
                        return Err(refuse(&tidb_dbterror::ERR_MULTIPLE_DEF_CONST_IN_LIST_PART));
                    }
                    continue;
                }
            }
            let mut key = Vec::new();
            for (position, (text, tp)) in tuple.iter_mut().zip(&col_types).enumerate() {
                if is_max_value(text) {
                    return Err(refuse(&tidb_dbterror::ERR_MAXVALUE_IN_VALUES_IN));
                }
                if position > 0 {
                    key.push(b',');
                }
                let value = eval_stored_value(ctx, text, Some(tp))??;
                if value.is_null() {
                    key.extend_from_slice(b"NULL");
                    continue;
                }
                let bytes = value.to_bytes().map_err(|_| refuse(&tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE))?;
                match tp.eval_type() {
                    EvalType::Int => {
                        let value: String = String::from_utf8_lossy(&bytes).into_owned();
                        folded |= *text != value;
                        *text = value;
                        key.extend_from_slice(&bytes);
                    }
                    EvalType::String => {
                        key.extend_from_slice(&tidb_datatype::wrap_in_single_quotes(&tp.collation().key(&bytes)));
                    }
                    _ => key.extend_from_slice(&bytes),
                }
            }
            formatted.push(key);
        }
        if folded {
            pi.definitions.update(ordinal, |definition| {
                definition.in_values = in_values.into_iter().map(Into::into).collect::<Vec<_>>().into();
            });
        }
    }
    Ok(formatted)
}

/// Go `checkAddPartitionTooManyPartitions`: at most
/// `mysql.PartitionCountLimit` partitions (1499).
///
/// # Errors
///
/// 1499.
pub fn check_add_partition_too_many_partitions(count: u64) -> Result<(), MysqlError> {
    if count > tidb_mysql::consts::PartitionCountLimit as u64 {
        return Err(refuse(&tidb_dbterror::ERR_TOO_MANY_PARTITIONS));
    }
    Ok(())
}

/// Go `checkAddPartitionOnTemporaryMode`.
fn check_add_partition_on_temporary_mode(tb_info: &TableInfo) -> Result<(), MysqlError> {
    if tb_info.partition.is_some() && tb_info.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(refuse(&tidb_dbterror::ERR_PARTITION_NO_TEMPORARY));
    }
    Ok(())
}

/// Go `checkPartitionColumnsUnique`: 1652 for a column listed twice.
fn check_partition_columns_unique(pi: &PartitionInfo) -> Result<(), MysqlError> {
    let mut seen = std::collections::HashSet::new();
    for column in pi.columns.snapshot().iter() {
        if !seen.insert(column.lowercase().to_owned()) {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_SAME_NAME_PARTITION_FIELD.gen_with_stack_by_args(&[column.lowercase().into()]),
            ));
        }
    }
    Ok(())
}

/// Go `checkNoHashPartitions`.
fn check_no_hash_partitions(num: u64) -> Result<(), MysqlError> {
    if num == 0 {
        return Err(MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_NO_PARTS.gen_with_stack_by_args(&["partitions".into()]),
        ));
    }
    Ok(())
}

/// Go `checkPartitioningKeysConstraints`: the clustered primary key has every
/// column of the statement's partitioning.
///
/// # Errors
///
/// 1503, or 1105 for KEY () on a table whose keys give it no column.
pub fn check_partitioning_keys_constraints(
    partitioning: &TablePartitioning,
    tb_info: &TableInfo,
) -> Result<(), MysqlError> {
    // Returns directly if there are no unique keys in the table.
    if tb_info.indices.is_empty() && !tb_info.pk_is_handle {
        return Ok(());
    }
    let part_cols = get_partition_col_slices(partitioning, tb_info)?;
    let uncovered = if tb_info.pk_is_handle {
        !check_unique_key_include_part_key(&part_cols, &handle_index_columns(tb_info))
    } else {
        // A global index covers any other key.
        tb_info.is_common_handle
            && tb_info.indices.iter_deref().any(|index| {
                let index = index.read();
                index.primary && !check_unique_key_include_part_key(&part_cols, &index.columns)
            })
    };
    if uncovered {
        return Err(clustered_index_misses_partition_columns());
    }
    Ok(())
}

/// Go `getPartitionColSlices`: the lower-case names of the columns the
/// written clause partitions by.
fn get_partition_col_slices(
    partitioning: &TablePartitioning,
    tb_info: &TableInfo,
) -> Result<Vec<String>, MysqlError> {
    let method = &partitioning.method;
    if let Some(expr) = &method.expr {
        let mut columns = Vec::new();
        crate::generated_column::visit_column_paths(expr, &mut |path| {
            let name = path.last().map(|name| name.go_to_lower()).unwrap_or_default();
            if find_column_by_name(&name, tb_info).is_none() {
                return Err(unknown_partition_column(&name));
            }
            columns.push(name);
            Ok(())
        })?;
        return Ok(columns);
    }
    if !method.columns.is_empty() {
        return Ok(method.columns.iter().filter_map(|path| path.last()).map(|name| name.go_to_lower()).collect());
    }
    if tb_info.pk_is_handle {
        return Ok(vec![tb_info.get_pk_name().lowercase().to_owned()]);
    }
    if let Some(key) = tb_info.get_primary_key() {
        return Ok(key
            .read()
            .columns
            .iter_deref()
            .map(|column| column.read().name.lowercase().to_owned())
            .collect());
    }
    Err(MysqlError::unknown(
        "Table partition metadata not correct, neither partition expression or list of partition columns",
    ))
}

/// Go `extractPartitionColumns`: the columns the partition expression names.
///
/// # Errors
///
/// The expression does not parse, or names no column of the table (1054).
pub fn extract_partition_columns(
    part_expr: &str,
    table: &TableInfo,
) -> Result<Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>, MysqlError> {
    let expr = tidb_model::generated_expr::parse_expression(part_expr)
        .map_err(|error| MysqlError::from_terror(&tidb_util::misc::syntax_error(error.message)))?;
    let mut extracted = Vec::new();
    crate::generated_column::visit_column_paths(&expr, &mut |path| {
        let Some(name) = path.last() else { return Ok(()) };
        let lower = name.go_to_lower();
        let column = find_column_by_name(&lower, table).ok_or_else(|| {
                MysqlError::from_terror(
                    &tidb_dbterror::ERR_BAD_FIELD
                        .gen_with_stack_by_args(&[name.as_str().into(), "expression".into()]),
                )
            })?;
        extracted.push(column);
        Ok(())
    })?;
    Ok(extracted)
}

/// Go `checkPartitionKeysConstraint`: whether an index over `index_columns`
/// has every column of the partitioning. Every unique key must, or be GLOBAL.
///
/// # Errors
///
/// The partitioning names a column the table does not have.
pub fn check_partition_keys_constraint(
    pi: &tidb_model::partition::PartitionInfo,
    index_columns: &tidb_model::GoSharedPointerSlice<tidb_model::IndexColumn>,
    table: &TableInfo,
) -> Result<bool, MysqlError> {
    if pi.partition_type == PartitionType::NONE {
        return Ok(true);
    }
    // The expression is empty for PARTITION BY RANGE COLUMNS (...).
    let part_cols = if pi.expr.is_empty() {
        pi.columns
            .snapshot()
            .into_iter()
            .map(|column| {
                table.find_public_column_by_name(column.lowercase()).ok_or_else(|| {
                    MysqlError::from_terror(
                        &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(&[
                            column.original().into(),
                            table.name.original().into(),
                        ]),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        extract_partition_columns(&pi.expr, table)?
    };
    let part_cols = part_cols
        .iter()
        .map(|column| column.read().name.lowercase().to_owned())
        .collect::<Vec<_>>();
    Ok(check_unique_key_include_part_key(&part_cols, index_columns))
}

/// Go `PartitionedTable.GetPartitionColumnNames`: the lower-case names of the
/// columns the table is partitioned by.
///
/// # Errors
///
/// A stored expression that does not read the table's columns.
pub fn get_partition_column_names(pi: &PartitionInfo, table: &TableInfo) -> Result<Vec<String>, MysqlError> {
    if !pi.columns.is_empty() {
        return Ok(pi.columns.snapshot().iter().map(|column| column.lowercase().to_owned()).collect());
    }
    Ok(extract_partition_columns(&pi.expr, table)?
        .iter()
        .map(|column| column.read().name.lowercase().to_owned())
        .collect())
}

/// Go `checkUniqueKeyIncludePartKey`: whether the index has every partition
/// column (lower-case names) as a whole key part; a prefix (`Length > 0`)
/// does not cover its column.
fn check_unique_key_include_part_key(
    part_cols: &[String],
    index_columns: &GoSharedPointerSlice<IndexColumn>,
) -> bool {
    part_cols.iter().all(|part_col| {
        index_columns
            .iter_deref()
            .find(|part| part.read().name.lowercase() == part_col)
            .is_some_and(|part| part.read().length <= 0)
    })
}

/// Go `AllowedPartitionFuncMap`, by lowercase function name.
const ALLOWED_PARTITION_FUNCTIONS: &[&str] = &[
    "to_days",
    "to_seconds",
    "dayofmonth",
    "month",
    "dayofyear",
    "quarter",
    "yearweek",
    "year",
    "weekday",
    "dayofweek",
    "day",
    "hour",
    "minute",
    "second",
    "time_to_sec",
    "microsecond",
    "unix_timestamp",
    "from_days",
    "extract",
    "abs",
    "ceiling",
    "datediff",
    "floor",
    "mod",
];

/// Go `checkPartitionExprAllowed`: every node of a partition expression must
/// be in the whitelist, or 1564.
///
/// Go's list is [`ALLOWED_PARTITION_FUNCTIONS`],
/// `AllowedPartition4BinaryOpMap` (`+ - * DIV %`),
/// `AllowedPartition4UnaryOpMap` (unary `+ -`), and the leaf forms: a column
/// reference, parentheses, a literal, `MAXVALUE`, `DEFAULT`, a time unit.
/// Everything else -- `rand()` being the captured case -- is refused.
///
/// `table` is the one whose partition expression this is; a partition's own
/// values are checked without it.
fn check_partition_expr_allowed(
    expr: &Expr,
    table: Option<&TableInfo>,
) -> Result<(), MysqlError> {
    // Go runs `checkPartitionExprArgs` as the FIRST processor on every node
    // of a PRE-ORDER walk (`partition.go:1849`), so the parent's argument
    // rule fires before its children are looked at: `unix_timestamp(date(dt))`
    // is 1486 from the outer call and never reaches `date` to report 1564
    // (`ddl/tests/partition/db_partition_test.go:315`).
    if let Some(table) = table {
        check_partition_expr_args(expr, table)?;
    }
    // Go's operator nodes return `checkNoTimestampArgs` of their operands
    // before the walk descends.
    let no_timestamp_args = |args: &[&Expr]| match table {
        Some(table) => check_no_timestamp_args(args, table),
        None => Ok(()),
    };
    match expr {
        // Go's leaves: a column, a literal (`driver.ValueExpr`, which NULL
        // and a string with a charset introducer are too) and DEFAULT.
        Expr::Column(path) => {
            // The walk's last processor, `extractColumns`.
            let name = path.last().map(|name| name.go_to_lower()).unwrap_or_default();
            match table.and_then(|table| find_column_by_name(&name, table)) {
                Some(_) => Ok(()),
                None => Err(unknown_partition_column(&name)),
            }
        }
        Expr::Default(_) => Ok(()),
        _ if expr.is_value_expr() => Ok(()),
        Expr::Paren(inner) => check_partition_expr_allowed(inner, table),
        Expr::Extract { value, .. } => check_partition_expr_allowed(value, table),
        // Go `AllowedPartition4UnaryOpMap`.
        Expr::Unary(tidb_ast::UnaryOp::Plus | tidb_ast::UnaryOp::Minus, inner) => {
            no_timestamp_args(&[inner.as_ref()])?;
            check_partition_expr_allowed(inner, table)
        }
        // Go `AllowedPartition4BinaryOpMap`.
        Expr::Binary(
            tidb_ast::BinaryOp::Plus
            | tidb_ast::BinaryOp::Minus
            | tidb_ast::BinaryOp::Mul
            | tidb_ast::BinaryOp::IntDiv
            | tidb_ast::BinaryOp::Mod,
            left,
            right,
        ) => {
            no_timestamp_args(&[left.as_ref(), right.as_ref()])?;
            check_partition_expr_allowed(left, table)?;
            check_partition_expr_allowed(right, table)
        }
        Expr::Func { name, args, .. }
            if ALLOWED_PARTITION_FUNCTIONS.contains(&name.to_ascii_lowercase().as_str()) =>
        {
            args.iter().try_for_each(|arg| check_partition_expr_allowed(arg, table))
        }
        _ => Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_FUNCTION_IS_NOT_ALLOWED.gen_with_stack_by_args(&[]),
        )),
    }
}

/// Go `checkPartitionExprArgs` (`ddl/partition.go:4981`): the ARGUMENT types
/// a whitelisted partition function will accept.
///
/// Go runs this as the FIRST of three processors on every node of a pre-order
/// walk (`checkPartitionFuncValid`, `partition.go:1849`), so it fires before
/// the whitelist check on the same node and the first error aborts the walk.
///
/// `collectArgsType` silently SKIPS any argument that is not a plain column
/// (`partition.go:5029`), and every predicate is an ANY over the collected
/// bytes -- so a call with no column arguments collects nothing, every
/// predicate is false, and `checkResultOK` raises 1486. That is how
/// `YEAR(1)` is refused.
fn check_partition_expr_args(
    expr: &Expr,
    table: &TableInfo,
) -> Result<(), MysqlError> {
    // Go's parser keeps `EXTRACT(unit FROM v)` as an `*ast.FuncCallExpr`
    // whose `Args[0]` is the time unit, so it arrives here through the same
    // door as every other call. THIS parser gives `EXTRACT` a dedicated
    // `Expr::Extract`, so the arm has to be entered on its own -- and the
    // unit Go reads out of `Args[0]` is the variant's own field. Matching
    // only `Expr::Func` skipped the entire `case ast.Extract:` rule set.
    match expr {
        Expr::Func { name, args, .. } => {
            let borrowed: Vec<&Expr> = args.iter().collect();
            check_partition_call_args(&name.to_ascii_lowercase(), None, &borrowed, table)
        }
        Expr::Extract { unit, value, .. } => check_partition_call_args(
            "extract",
            Some(unit.as_str()),
            &[value.as_ref()],
            table,
        ),
        _ => Ok(()),
    }
}

/// Go `collectArgsType` (`ddl/partition.go:5024`): the declared type of each
/// COLUMN argument, in order; a non-column argument contributes nothing.
///
/// Go type-asserts `*ast.ColumnNameExpr` DIRECTLY and skips anything else, so
/// it does NOT look through parentheses -- `YEAR((d))` collects no argument
/// type at all, every positive rule then fails, and the call is 1486.
fn collect_args_type(
    args: &[&Expr],
    table: &TableInfo,
) -> Result<Vec<FieldTypeCode>, MysqlError> {
    let mut arg_types = Vec::new();
    for arg in args {
        let Expr::Column(path) = arg else {
            continue;
        };
        let Some(column) = path.last() else { continue };
        let name = column.go_to_lower();
        let column = find_column_by_name(&name, table).ok_or_else(|| unknown_partition_column(&name))?;
        arg_types.push(column.read().field_type.code());
    }
    Ok(arg_types)
}

/// Go `dbterror.ErrBadField` (1054) for a column the partition expression
/// names, spelled as the parser folded it.
fn unknown_partition_column(name: &str) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_BAD_FIELD.gen_with_stack_by_args(&[name.into(), "partition function".into()]),
    )
}

/// Go `checkNoTimestampArgs` (`ddl/partition.go:5065`): the whitelisted
/// binary and unary operators refuse a TIMESTAMP operand, because a
/// TIMESTAMP's numeric value depends on the session time zone and rows would
/// route to different partitions for different sessions.
///
/// Go applies this INSIDE `checkPartitionExprAllowed`, on the operator node
/// itself, before the walk descends -- which is also why a missing column
/// under an operator reports 1054 from here rather than 1564 from the child.
fn check_no_timestamp_args(
    args: &[&Expr],
    table: &TableInfo,
) -> Result<(), MysqlError> {
    let arg_types = collect_args_type(args, table)?;
    if arg_types
        .iter()
        .any(|code| matches!(code, FieldTypeCode::Timestamp))
    {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_EXPR_IN_PARTITION_FUNC.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// The `switch expr.FnName.L` of Go's `checkPartitionExprArgs`, shared by the
/// `Expr::Func` and `Expr::Extract` spellings of a call.
fn check_partition_call_args(
    name: &str,
    extract_unit: Option<&str>,
    args: &[&Expr],
    table: &TableInfo,
) -> Result<(), MysqlError> {
    let arg_types = collect_args_type(args, table)?;
    let has_date = arg_types
        .iter()
        .any(|code| matches!(code, FieldTypeCode::Date | FieldTypeCode::Datetime));
    let has_time = arg_types
        .iter()
        .any(|code| matches!(code, FieldTypeCode::Duration | FieldTypeCode::Datetime));
    let has_timestamp = arg_types
        .iter()
        .any(|code| matches!(code, FieldTypeCode::Timestamp));
    // Go `hasDatetimeArgs` is DATETIME only -- a DATE column does not satisfy
    // it, which is what separates the `DAY_HOUR` family from `DAY`.
    let has_datetime = arg_types
        .iter()
        .any(|code| matches!(code, FieldTypeCode::Datetime));
    let ok = |accepted: bool| {
        if accepted {
            Ok(())
        } else {
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_EXPR_IN_PARTITION_FUNC
                    .gen_with_stack_by_args(&[]),
            ))
        }
    };
    match name {
        "to_days" | "to_seconds" | "dayofmonth" | "month" | "dayofyear" | "quarter"
        | "yearweek" | "year" | "weekday" | "dayofweek" | "day" => ok(has_date),
        "hour" | "minute" | "second" | "time_to_sec" | "microsecond" => ok(has_time),
        "unix_timestamp" => ok(has_timestamp),
        "from_days" => ok(has_date || has_time),
        // Go `slice.AllOf` over an EMPTY slice is TRUE, so `DATEDIFF` with
        // no column arguments passes this check (and is caught later, by the
        // no-columns rule).
        "datediff" => ok(arg_types
            .iter()
            .all(|code| matches!(code, FieldTypeCode::Date | FieldTypeCode::Datetime))),
        // Go's `case ast.Extract:` switches on the UNIT, and its `default:`
        // is an unconditional 1486 -- so `EXTRACT(WEEK FROM d)` is refused
        // however good the argument is.
        "extract" => match extract_unit.unwrap_or_default() {
            "YEAR" | "YEAR_MONTH" | "QUARTER" | "MONTH" | "DAY" => ok(has_date),
            "DAY_MICROSECOND" | "DAY_HOUR" | "DAY_MINUTE" | "DAY_SECOND" => ok(has_datetime),
            "HOUR" | "HOUR_MINUTE" | "HOUR_SECOND" | "MINUTE" | "MINUTE_SECOND" | "SECOND"
            | "MICROSECOND" | "HOUR_MICROSECOND" | "MINUTE_MICROSECOND" | "SECOND_MICROSECOND" => {
                ok(has_time)
            }
            _ => Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_EXPR_IN_PARTITION_FUNC
                    .gen_with_stack_by_args(&[]),
            )),
        },
        // Go raises 1486 for a TIMESTAMP argument to these, because their
        // value depends on the session time zone.
        "abs" | "ceiling" | "floor" | "mod" => {
            if has_timestamp {
                Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_EXPR_IN_PARTITION_FUNC
                        .gen_with_stack_by_args(&[]),
                ))
            } else {
                Ok(())
            }
        }
        _ => Ok(()),
    }
}

/// Go's `if len(checker.columns) == 0` (`ddl/partition.go:1855`): a partition
/// expression that reads NO column is 1486, however well-formed it is.
///
/// `PARTITION BY HASH (1+1)` is constant, so every row would route to the
/// same partition -- which is what the error's own wording is about.
fn partition_expr_reads_a_column(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Paren(inner) | Expr::Unary(_, inner) => partition_expr_reads_a_column(inner),
        Expr::Extract { value, .. } => partition_expr_reads_a_column(value),
        Expr::Binary(_, left, right) => {
            partition_expr_reads_a_column(left) || partition_expr_reads_a_column(right)
        }
        Expr::Func { args, .. } => args.iter().any(partition_expr_reads_a_column),
        _ => false,
    }
}

/// Go `hexIfNonPrint` (`ddl/partition.go:5079`): how a stored bound or
/// `VALUES IN` value is spelled back out by `SHOW CREATE TABLE`.
///
/// Printable text is returned untouched. Otherwise the six escapes MySQL
/// interprets are substituted (`\0 \b \t \n \r \Z`), and if anything
/// unprintable survives that, the whole value becomes a `0x...` hex literal
/// -- which is the only form that round-trips bytes MySQL cannot quote.
///
/// Go's inner `break` leaves the SWITCH rather than the loop, so a rune that
/// is not printable and not one of the six sets the flag and is DROPPED from
/// the interpreted attempt while iteration continues. That attempt is then
/// discarded in favour of the hex form, so the dropped runes never reach the
/// output -- but the control flow is reproduced here so the two agree if that
/// ever stops being true.
#[must_use]
pub fn hex_if_non_print(value: &str) -> String {
    use tidb_go_strconv::is_print as go_is_print;
    if value.chars().all(go_is_print) {
        return value.to_owned();
    }
    let mut interpreted = String::with_capacity(value.len());
    let mut printable = true;
    for character in value.chars() {
        match character {
            '\0' => interpreted.push_str("\\0"),
            '\u{7}' => interpreted.push_str("\\b"),
            '\t' => interpreted.push_str("\\t"),
            '\n' => interpreted.push_str("\\n"),
            '\r' => interpreted.push_str("\\r"),
            '\u{1a}' => interpreted.push_str("\\Z"),
            other => {
                if go_is_print(other) {
                    interpreted.push(other);
                } else {
                    printable = false;
                }
            }
        }
    }
    if printable {
        return interpreted;
    }
    // Go unwraps the single quotes first, so the hex covers the VALUE and not
    // the quoting around it.
    let unwrapped = unwrap_from_single_quotes(value);
    // Go `hex.EncodeToString` emits LOWERCASE digits, so the literal reads
    // `0x7f` and not `0x7F`. Captured against a recorded TiDB catalog read.
    format!("0x{}", tidb_goruntime::go_hex::encode_to_string(unwrapped.as_bytes()))
}

/// Go's ` COMMENT '<c>'` tail on a partition definition
/// (`ddl/partition.go:5237`), or nothing when the partition carries none.
#[must_use]
pub fn partition_comment_text(comment: &str) -> String {
    if comment.is_empty() {
        return String::new();
    }
    format!(" COMMENT '{}'", tidb_parser_format::output_format(comment))
}

/// Go `driver.UnwrapFromSingleQuotes` (`types/parser_driver/value_expr.go:196`).
///
/// It is not a quote strip: inside the quotes it also collapses the doubled
/// backslash and the doubled single quote that the stored spelling escaped
/// with. Removing only the outer quotes hexed the escape characters as well
/// as the value.
///
/// The guard is Go's own: a string shorter than two characters, or one that
/// is not quoted at BOTH ends, is returned untouched.
pub fn unwrap_from_single_quotes(value: &str) -> String {
    String::from_utf8(tidb_datatype::unwrap_from_single_quotes(value.as_bytes()))
        .expect("removing ASCII escape bytes preserves UTF-8")
}

/// Go `stringutil.Escape(def.Name.O, sqlMode)` (`ddl/partition.go:5201`):
/// the partition name as an escaped identifier.
///
/// The doubling is what makes the output re-parseable -- a partition named
/// ``p`0`` printed as ``` `p`0` ``` reads as three tokens, and reloading the
/// dump fails. Go doubles the quote character it chose: a double quote under
/// `ANSI_QUOTES`, a backtick otherwise.
#[must_use]
pub fn escape_identifier(name: &str, ansi_quotes: bool) -> String {
    let quote = if ansi_quotes { '"' } else { '`' };
    let doubled: String = [quote, quote].iter().collect();
    format!("{quote}{}{quote}", name.replace(quote, &doubled))
}

/// Go `AppendPartitionInfo`: the `PARTITION BY ...` clause as SHOW CREATE TABLE
/// prints it, starting with a newline. HASH and KEY print `PARTITIONS n` while
/// every partition is still the one that generates.
#[must_use]
pub fn append_partition_info(pi: &PartitionInfo, ansi_quotes: bool) -> String {
    let definitions = pi.definitions.snapshot();
    // Go `writeColumnListToBuffer`: nothing for KEY (), so that it reads back
    // as written and resolves the key again.
    let column_list = || {
        if pi.is_empty_columns {
            return String::new();
        }
        let names = pi.columns.snapshot();
        names
            .iter()
            .map(|column| escape_identifier(column.original(), ansi_quotes))
            .collect::<Vec<_>>()
            .join(",")
    };
    let kind = pi.partition_type.sql();
    let head = if pi.columns.is_empty() && pi.partition_type != PartitionType::KEY {
        format!("\nPARTITION BY {kind} ({})", pi.expr)
    } else if pi.partition_type == PartitionType::KEY {
        format!("\nPARTITION BY KEY ({})", column_list())
    } else {
        format!("\nPARTITION BY {kind} COLUMNS({})", column_list())
    };
    let generated = matches!(pi.partition_type, PartitionType::HASH | PartitionType::KEY)
        && definitions.iter().enumerate().all(|(ordinal, definition)| {
            definition.name.original() == format!("p{ordinal}")
                && definition.comment.is_empty()
                && definition.placement_policy_ref.is_none()
        });
    if generated {
        return format!("{head} PARTITIONS {}", pi.num);
    }
    format!("{head}{}", append_partition_defs(&definitions, pi.partition_type, ansi_quotes))
}

/// Go `AppendPartitionDefs` (`ddl/partition.go:5196`): the whole definition
/// list, for every partitioning method.
///
/// Go has ONE of these. It prints each definition's name, then switches on
/// the partition TYPE for the values clause -- `VALUES LESS THAN` for RANGE,
/// `VALUES IN`/`DEFAULT` for LIST, and nothing at all for HASH, KEY and NONE
/// -- and every value it prints comes from the STORED text
/// (`def.LessThan`, `def.InValues`) run through `hexIfNonPrint`.
///
/// Five separate renderers stood here, four of which re-derived the values
/// from the folded routing structures. That is a second source of truth for
/// something Go reads straight out of the metadata, and it drifted in ways
/// only a comparison against Go could find: a LIST COLUMNS partition carrying
/// both real values and `DEFAULT` printed as a bare `DEFAULT`, losing the
/// values, and RANGE COLUMNS lost Go's `_binary` spelling.
#[must_use]
pub fn append_partition_defs(
    definitions: &[StoredDefinition],
    partition_type: PartitionType,
    ansi_quotes: bool,
) -> String {
    let mut out = String::from("\n(");
    for (ordinal, definition) in definitions.iter().enumerate() {
        if ordinal > 0 {
            out.push_str(",\n ");
        }
        let less_than = definition.less_than.snapshot();
        let in_values = definition
            .in_values
            .snapshot()
            .into_iter()
            .map(|tuple| tuple.snapshot())
            .collect::<Vec<_>>();
        out.push_str("PARTITION ");
        out.push_str(&escape_identifier(definition.name.original(), ansi_quotes));
        match partition_type {
            PartitionType::RANGE => {
                out.push_str(" VALUES LESS THAN (");
                for (position, bound) in less_than.iter().enumerate() {
                    if position > 0 {
                        out.push(',');
                    }
                    out.push_str(&hex_if_non_print(bound));
                }
                out.push(')');
            }
            PartitionType::LIST => {
                // Go's two spellings of a DEFAULT partition: no stored values
                // at all, or the single literal word.
                let bare_default = in_values.is_empty()
                    || (in_values.len() == 1
                        && in_values[0].len() == 1
                        && in_values[0][0].eq_ignore_ascii_case("DEFAULT"));
                if bare_default {
                    out.push_str(" DEFAULT");
                } else {
                    out.push_str(" VALUES IN (");
                    for (index, tuple) in in_values.iter().enumerate() {
                        if index > 0 {
                            out.push(',');
                        }
                        match tuple.as_slice() {
                            [single] => out.push_str(&hex_if_non_print(single)),
                            many => {
                                out.push('(');
                                for (position, value) in many.iter().enumerate() {
                                    if position > 0 {
                                        out.push(',');
                                    }
                                    out.push_str(&hex_if_non_print(value));
                                }
                                out.push(')');
                            }
                        }
                    }
                    out.push(')');
                }
            }
            // HASH, KEY and NONE have no values clause.
            _ => {}
        }
        out.push_str(&partition_comment_text(&definition.comment));
        let placement = definition
            .placement_policy_ref
            .as_ref()
            .map(|reference| reference.read().clone());
        out.push_str(&partition_placement_text(placement.as_ref(), ansi_quotes));
    }
    out.push(')');
    out
}

/// Go `AppendPartitionDefs` (`ddl/partition.go:5241`): the
/// ` /*T![placement] PLACEMENT POLICY=<name> */` tail a definition carrying
/// a policy earns, after its comment.
///
/// The `/*T![placement] ... */` wrapper is TiDB's feature-gated comment
/// syntax: another MySQL-compatible parser skips it, while TiDB reads it
/// back. Printing the clause bare would make the dump unloadable elsewhere.
#[must_use]
pub fn partition_placement_text(
    reference: Option<&tidb_model::PolicyRefInfo>,
    ansi_quotes: bool,
) -> String {
    let Some(reference) = reference else {
        return String::new();
    };
    // Go escapes the policy NAME as an identifier, so one needing quoting
    // round-trips.
    format!(
        " /*T![placement] PLACEMENT POLICY={} */",
        escape_identifier(reference.name.original(), ansi_quotes)
    )
}

/// Go `generatePartValuesWithTp`: one evaluated value in the text form the
/// metadata stores.
///
/// The dispatch is on the COLUMN's type, not the datum's, exactly as Go's
/// is: a value has already been converted to its column's type when it was
/// folded, and the one case that cannot be read off the datum -- a BINARY
/// column, whose bytes need not be valid UTF-8 -- is a property of the
/// column alone.
fn generate_part_values_with_tp(datum: &Datum, field_type: &FieldType) -> Result<String, MysqlError> {
    use tidb_datatype::EvalType;
    if matches!(datum, Datum::Null) {
        return Ok("NULL".to_owned());
    }
    let rendered = || {
        datum
            .restore_value_expr()
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .map_err(|_| {
                tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE
                        .gen_with_stack_by_args(&[]),
                )
            })
    };
    // Go switches on the COLUMN's EvalType first, and the `_binary 0x..`
    // form lives INSIDE the ETString arm (`ddl/partition.go:5260-5266`).
    //
    // Hoisting the charset test above the switch broke every numeric and
    // temporal column: those carry charset `binary` in MySQL, so an INT
    // bound took the hex path, found no bytes to render, and failed the
    // whole CREATE. The nesting is the rule, not decoration.
    match field_type.eval_type() {
        EvalType::Int => rendered(),
        EvalType::String => {
            let binary = field_type.charset() == tidb_charset::Charset::Binary;
            let bytes = match datum {
                Datum::Bytes(value) => Some(value.as_slice()),
                Datum::String(value) => Some(value.bytes()),
                _ => None,
            };
            match (binary, bytes) {
                // Go emits the hex only for a NON-EMPTY binary value.
                (true, Some(bytes)) if !bytes.is_empty() => {
                    Ok(format!("_binary 0x{}", tidb_goruntime::go_hex::encode_to_string(bytes)))
                }
                _ => rendered(),
            }
        }
        // Go's arm is `case types.ETDatetime, types.ETDuration:` -- there is
        // no `ETTimestamp` in it. A TIMESTAMP partitioning column is refused
        // long before this by `isColTypeAllowedAsPartitioningCol` (1659), so
        // the extra arm was unreachable rather than wrong; it is dropped so
        // the two switches read alike and cannot diverge if that changes.
        EvalType::Datetime | EvalType::Duration => rendered(),
        // Go's switch has no other arm and returns
        // `ErrWrongTypeColumnValue` for anything else.
        _ => Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]),
        )),
    }
}

/// Go `checkPartitionDefinitionConstraints`: the table's definitions checked
/// as one list -- a repeated name (1517), too many of them (1499), a
/// temporary table (1562), a repeated COLUMNS column (1652), and then the
/// values, which are stored folded.
///
/// # Errors
///
/// The first of them.
pub fn check_partition_definition_constraints(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
) -> Result<(), MysqlError> {
    let pi = partition_of(tb_info);
    check_partition_name_unique(&pi)?;
    check_add_partition_too_many_partitions(pi.definitions.len() as u64)?;
    check_add_partition_on_temporary_mode(tb_info)?;
    check_partition_columns_unique(&pi)?;
    match pi.partition_type {
        PartitionType::RANGE => {
            // A panic the executor's `exec.Next` recovers into the
            // statement's error.
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/CheckPartitionByRangeErr", |_| {
                panic!("mockCheckPartitionByRangeErr");
            });
            check_partition_by_range(ctx, tb_info)
        }
        PartitionType::HASH | PartitionType::KEY => check_no_hash_partitions(pi.num),
        PartitionType::LIST => check_list_partition_value(ctx, tb_info),
        _ => Ok(()),
    }
}

/// Go `checkPartitionByRange`.
fn check_partition_by_range(ctx: &tidb_metabuild::Context, tb_info: &TableInfo) -> Result<(), MysqlError> {
    if partition_of(tb_info).columns.is_empty() {
        check_range_partition_value(ctx, tb_info)
    } else {
        check_range_columns_partition_value(ctx, tb_info)
    }
}

/// Go `checkRangeColumnsPartitionValue`: the bounds of RANGE COLUMNS strictly
/// increase.
fn check_range_columns_partition_value(ctx: &tidb_metabuild::Context, tb_info: &TableInfo) -> Result<(), MysqlError> {
    let pi = partition_of(tb_info);
    let definitions = pi.definitions.snapshot();
    let Some(first) = definitions.first() else {
        return Err(partitions_must_be_defined(PartitionType::RANGE));
    };
    if first.less_than.len() != pi.columns.len() {
        return Err(refuse(&tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST));
    }
    for pair in definitions.windows(2) {
        if !check_two_range_columns(ctx, &pair[1], &pair[0], &pi, tb_info)? {
            return Err(refuse(&tidb_dbterror::ERR_RANGE_NOT_INCREASING));
        }
    }
    Ok(())
}

/// Go `checkTwoRangeColumns`: whether `curr`'s tuple is strictly above
/// `prev`'s.
///
/// # Errors
///
/// A tuple of another width, or a value that does not evaluate.
pub(crate) fn check_two_range_columns(
    ctx: &tidb_metabuild::Context,
    curr: &StoredDefinition,
    prev: &StoredDefinition,
    pi: &PartitionInfo,
    tb_info: &TableInfo,
) -> Result<bool, MysqlError> {
    let (curr, prev) = (curr.less_than.snapshot(), prev.less_than.snapshot());
    if curr.len() != pi.columns.len() {
        return Err(refuse(&tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST));
    }
    for ((column, curr), prev) in pi.columns.snapshot().iter().zip(&curr).zip(&prev) {
        match (is_max_value(curr), is_max_value(prev)) {
            (true, false) => return Ok(true),
            (_, true) => return Ok(false),
            (false, false) => {}
        }
        let info = find_column_by_name(column.lowercase(), tb_info)
            .ok_or_else(|| refuse(&tidb_dbterror::ERR_FIELD_NOT_FOUND_PART))?;
        let order = parse_and_eval_bool_expr(ctx, curr, prev, &info.read().field_type)?;
        if order != 0 {
            return Ok(order > 0);
        }
    }
    Ok(false)
}

/// Go `CheckDropTablePartition`.
pub fn check_drop_table_partition(meta: &TableInfo, part_lower_names: &[String]) -> Result<(), MysqlError> {
    let pi = meta
        .partition
        .as_ref()
        .expect("CheckDropTablePartition runs on a partitioned table");
    let pi = pi.read();
    if !matches!(pi.partition_type, tidb_ast::PartitionType::RANGE | tidb_ast::PartitionType::LIST) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_ONLY_ON_RANGE_LIST_PARTITION.gen_with_stack_by_args(&["DROP".into()]),
        ));
    }
    if meta.affinity.is_some() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&["DROP PARTITION of a table with AFFINITY option".into()]),
        ));
    }
    // To be error compatible with MySQL, we need to do this first!
    if pi.definitions.len() <= part_lower_names.len() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_DROP_LAST_PARTITION.gen_with_stack_by_args(&[]),
        ));
    }
    if !part_lower_names.is_empty()
        && !pi
            .definitions
            .with_visible(|defs| contains_drop_partition_names(defs, part_lower_names))
    {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_DROP_PARTITION_NON_EXISTENT.gen_with_stack_by_args(&["DROP".into()]),
        ));
    }
    Ok(())
}

fn contains_drop_partition_names(
    definitions: &[StoredDefinition],
    part_lower_names: &[String],
) -> bool {
    // Short DROP lists can check for duplicates and matches without allocating.
    if part_lower_names.len() <= 16 {
        return part_lower_names.iter().enumerate().all(|(i, name)| {
            !part_lower_names[..i].contains(name)
                && partition_name_position(definitions, name).is_some()
        });
    }
    // A duplicate request and a missing name produce the same MySQL error.
    let mut remaining: std::collections::HashSet<_> =
        part_lower_names.iter().map(String::as_str).collect();
    if remaining.len() != part_lower_names.len() {
        return false;
    }
    definitions.iter().any(|def| {
        remaining.remove(def.name.lowercase());
        remaining.is_empty()
    })
}

/// Go `clonePartitionDefinitions`.
fn clone_partition_definitions(definitions: &[StoredDefinition]) -> Vec<StoredDefinition> {
    definitions
        .iter()
        .map(|definition| {
            let mut cloned = definition.clone_like_go();
            cloned.in_values = definition
                .in_values
                .snapshot()
                .iter()
                .map(|tuple| tuple.snapshot().into())
                .collect::<Vec<GoSharedSlice<String>>>()
                .into();
            cloned
        })
        .collect()
}

/// Go `checkAndNormalizePartitionDefinitions`: the table's definitions
/// checked as one list and folded, with their storage classes; the answer is
/// the `count` ones from `offset`. The table is left as it was.
///
/// # Errors
///
/// What [`check_partition_definition_constraints`] answers.
pub(crate) fn check_and_normalize_partition_definitions(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
    offset: isize,
    count: usize,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let mut checked = tb_info.clone();
    let mut partition = partition_of(tb_info);
    partition.definitions = clone_partition_definitions(&partition.definitions.snapshot()).into();
    checked.partition = Some(GoShared::new(partition));
    check_partition_definition_constraints(ctx, &checked)?;
    let mut definitions = partition_of(&checked).definitions.snapshot();
    rebuild_storage_class_for_partition_definitions(&checked, &mut definitions)?;
    let end = offset + count as isize;
    if offset < 0 || end > definitions.len() as isize {
        return Err(MysqlError::unknown(format!(
            "invalid partition definition range [{offset}, {end}) for {} final definitions",
            definitions.len()
        )));
    }
    Ok(definitions.drain(offset as usize..end as usize).collect())
}

/// Go `CheckAndUpdateAddedPartitionDefinitions`: the definitions
/// `part_info` adds, checked behind the ones `meta` has and folded in place.
///
/// # Errors
///
/// What [`check_partition_definition_constraints`] answers.
pub fn check_and_update_added_partition_definitions(
    ctx: &tidb_metabuild::Context,
    meta: &TableInfo,
    part_info: &mut PartitionInfo,
    offset: usize,
) -> Result<(), MysqlError> {
    let mut cloned = meta.clone();
    let mut partition = part_info.clone();
    let mut definitions = partition_of(meta).definitions.snapshot();
    let added = part_info.definitions.snapshot();
    let count = added.len();
    definitions.extend(added);
    partition.definitions = definitions.into();
    cloned.partition = Some(GoShared::new(partition));
    part_info.definitions = check_and_normalize_partition_definitions(ctx, &cloned, offset as isize, count)?.into();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_bound_rejects_named_default_before_evaluation() {
        let mut column = tidb_ast::NamePath::new();
        column.push("a");
        let expr = Expr::Default(Some(column));
        let ctx = tidb_metabuild::Context::new([]);
        for unsigned in [false, true] {
            let error = partition_value_int(&expr, "p0", unsigned, &ctx).unwrap_err();
            assert_eq!(error.code, 1563);
        }
    }

    /// The captured `SHOW CREATE TABLE` tail, character for character.
    #[test]
    fn the_definition_list_matches_gos_own_spelling() {
        let definitions = [("p0", "10"), ("p1", "20"), ("pm", "MAXVALUE")].map(|(name, bound)| StoredDefinition {
            name: tidb_ast::CiString::new(name),
            less_than: vec![bound.to_owned()].into(),
            ..Default::default()
        });
        assert_eq!(
            append_partition_defs(&definitions, PartitionType::RANGE, false),
            "\n(PARTITION `p0` VALUES LESS THAN (10),\n PARTITION `p1` VALUES LESS THAN (20),\n \
             PARTITION `pm` VALUES LESS THAN (MAXVALUE))"
        );
    }

    /// The partitioning Go `BuildTableInfoFromAST` leaves for a statement.
    fn build(sql: &str) -> Result<PartitionInfo, MysqlError> {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).unwrap() else { panic!("{sql} is DDL") };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else { panic!("{sql} creates a table") };
        crate::table_info_build::build_table_info_from_ast(
            create,
            "utf8mb4",
            "utf8mb4_bin",
            &tidb_metabuild::Context::new([]),
            false,
        )
        .map(|info| partition_of(&info))
        .map_err(|error| error.to_mysql_error())
    }

    /// The stored bounds of a table partitioned by `column` RANGE, or the
    /// error's code.
    fn checked_bounds(column: &str, bounds: &[&str]) -> Result<Vec<String>, u16> {
        let definitions = bounds
            .iter()
            .enumerate()
            .map(|(ordinal, bound)| format!("partition p{ordinal} values less than ({bound})"))
            .collect::<Vec<_>>()
            .join(", ");
        build(&format!("create table t (a {column}) partition by range (a) ({definitions})"))
            .map(|pi| {
                let definitions = pi.definitions.snapshot();
                definitions.iter().map(|definition| definition.less_than.snapshot().remove(0)).collect()
            })
            .map_err(|error| error.code)
    }

    /// A trailing `MAXVALUE` is above every bound; one before the end is 1481.
    #[test]
    fn only_strictly_increasing_bounds_are_accepted() {
        let check = checked_bounds;
        let texts = |texts: &[&str]| Ok(texts.iter().map(|text| (*text).to_owned()).collect::<Vec<_>>());
        assert_eq!(check("bigint", &["10", "5 * 4", "maxvalue"]), texts(&["10", "20", "MAXVALUE"]));
        assert_eq!(check("bigint", &["10", "5"]), Err(1493));
        assert_eq!(check("bigint", &["10", "10"]), Err(1493));
        assert_eq!(check("bigint", &["10", "maxvalue", "20"]), Err(1481));
        assert_eq!(check("bigint unsigned", &["10", "18446744073709551615"]), texts(&["10", "18446744073709551615"]));
        assert_eq!(check("bigint", &["10", "-1"]), Err(1493));
    }
    /// Go exempts a GLOBAL unique index from the covering rule because its
    /// logical-table keyspace enforces the constraint across partitions.
    #[test]
    fn a_global_unique_index_need_not_cover_the_partition_column() {
        let sql = |global: &str| {
            format!("create table t (id bigint, v bigint, unique key uv (v) {global}) partition by hash (id) partitions 2")
        };
        build(&sql("global")).unwrap();
        assert_eq!(build(&sql("")).unwrap_err().code, 8264);
    }

    /// Go's own matrix for `PARTITION BY KEY ()`
    /// (`tests/integrationtest/r/ddl/partition.result`): which key the empty
    /// column list resolves to, and when the statement is refused.
    #[test]
    fn an_empty_key_clause_resolves_the_key_go_resolves() {
        let columns = |definitions: &str| {
            build(&format!("create table t ({definitions}) partition by key () partitions 2"))
                .map(|pi| pi.columns.snapshot().iter().map(|column| column.lowercase().to_owned()).collect::<Vec<_>>())
                .map_err(|error| error.code)
        };
        // k1: the primary key is the handle.
        assert_eq!(columns("id bigint primary key clustered, id1 bigint"), Ok(vec!["id".to_owned()]));
        // k2: the implicit primary key is the first UNIQUE key whose columns
        // are all NOT NULL.
        assert_eq!(columns("id bigint not null, id1 bigint, unique key (id)"), Ok(vec!["id".to_owned()]));
        // k3: an explicit PRIMARY KEY wins, nonclustered too.
        assert_eq!(
            columns("id bigint not null, id1 bigint, unique key (id), primary key (id) nonclustered"),
            Ok(vec!["id".to_owned()])
        );
        // k4: a unique key over a nullable column cannot be it, and without
        // any key there is nothing to partition by.
        assert_eq!(columns("id bigint not null, id1 bigint, unique key (id, id1)"), Err(1105));
        assert_eq!(columns("id bigint, id1 bigint"), Err(1105));
    }

    /// Go `checkPartitionFuncType` judges the RESULT type of an allowed
    /// function, after `checkPartitionExprArgs` judged its arguments.
    #[test]
    fn a_partition_function_is_admitted_on_its_result_type_not_its_name() {
        let error = |expr: &str| {
            build(&format!(
                "create table t (c1 bigint, c2 float, d date, ts0 timestamp, dt0 datetime) \
                 partition by range ({expr}) (partition p0 values less than (100))"
            ))
            .err()
            .map(|error| error.code)
        };
        // Go `ddl/tests/partition/db_partition_test.go:241`.
        assert_eq!(error("floor(c2)"), Some(1491), "FLOOR over a float is a REAL");
        assert_eq!(error("floor(c1)"), None, "FLOOR over an int is an int");
        assert_eq!(error("abs(c2)"), Some(1491));
        assert_eq!(error("ceiling(c2)"), Some(1491));
        // FROM_DAYS wants a date-or-time argument, and answers a DATE.
        assert_eq!(error("from_days(c1)"), Some(1486));
        assert_eq!(error("from_days(d)"), Some(1491));
        assert_eq!(error("year(c1)"), Some(1486));
        assert_eq!(error("floor(ts0)"), Some(1486));
        // No column at all.
        assert_eq!(error("1 + 1"), Some(1486));
        assert_eq!(error("to_days(d)"), None);
    }

    /// A string value is stored quoted, its backslashes doubled
    /// (`driver.WrapInSingleQuotes`), since every load parses it again.
    #[test]
    fn a_value_needing_escaping_is_stored_escaped() {
        let pi = build(
            "create table t (id bigint, v varchar(16)) partition by list columns (v) \
             (partition p0 values in ('it''s'), partition p1 values in ('a\\\\b'), partition pd values in (default))",
        )
        .unwrap();
        let values = pi
            .definitions
            .snapshot()
            .iter()
            .map(|definition| definition.in_values.snapshot()[0].snapshot().remove(0))
            .collect::<Vec<_>>();
        assert_eq!(values, ["'it''s'", "'a\\\\b'", "DEFAULT"]);
    }
}

#[cfg(test)]
mod load_permissiveness_tests {
    use super::*;
    use tidb_table::partition_metadata::partition_spec_from_metadata;
    use tidb_table::partition_routing::PartitionKind;

    /// Go's LOADER re-judges nothing. `newPartitionExpr`
    /// (`tables/partition.go:306`) rebuilds what a DDL already validated, and
    /// the CREATE-time rules live on the CREATE path alone.
    ///
    /// That asymmetry is the whole point: a table a Go cluster is serving
    /// must open here even when this node's CREATE would refuse the same
    /// shape. Round-trip tests cannot cover it, because they start from a
    /// CREATE and so only ever produce metadata CREATE accepts.
    fn definition(
        id: i64,
        name: &str,
        less_than: &[&str],
        in_values: &[&[&str]],
    ) -> tidb_model::partition::PartitionDefinition {
        tidb_model::partition::PartitionDefinition {
            id,
            name: tidb_ast::CiString::new(name),
            less_than: less_than
                .iter()
                .map(|bound| (*bound).to_owned())
                .collect::<Vec<_>>()
                .into(),
            in_values: in_values
                .iter()
                .map(|tuple| {
                    tuple
                        .iter()
                        .map(|value| (*value).to_owned())
                        .collect::<Vec<_>>()
                        .into()
                })
                .collect::<Vec<_>>()
                .into(),
            ..Default::default()
        }
    }

    fn int_column() -> (Vec<String>, Vec<FieldType>) {
        (
            vec!["a".to_owned()],
            vec![FieldType::new(FieldTypeCode::Long)],
        )
    }

    #[test]
    fn a_list_table_with_a_repeated_value_loads() {
        // `checkListPartitionValue`'s 1495 is CREATE-only. Go's loader fills a
        // map, so a repeated value is simply owned by the LAST definition that
        // claims it -- refusing here would make a table a Go cluster serves
        // unopenable.
        let (names, types) = int_column();
        let spec = partition_spec_from_metadata(
            "t",
            PartitionType::LIST,
            "`a`",
            &[],
            &[
                definition(1, "p0", &[], &[&["1"], &["2"]]),
                definition(2, "p1", &[], &[&["2"], &["3"]]),
            ],
            &names,
            &types,
        )
        .expect("a Go cluster's LIST metadata loads even with a repeated value");
        let PartitionKind::List { values, .. } = &spec.kind else {
            panic!("a scalar LIST spec");
        };
        // The repeated value belongs to the LAST claimant, as Go's map does.
        let owner = values
            .iter()
            .find(|(value, _)| *value == 2)
            .map(|(_, ordinal)| *ordinal);
        assert_eq!(owner, Some(1), "the later definition owns the repeat");
    }

    #[test]
    fn a_range_table_whose_bounds_do_not_increase_loads() {
        // `checkPartitionByRange`'s 1493 is CREATE-only for the same reason.
        let (names, types) = int_column();
        partition_spec_from_metadata(
            "t",
            PartitionType::RANGE,
            "`a`",
            &[],
            &[
                definition(1, "p0", &["10"], &[]),
                definition(2, "p1", &["5"], &[]),
            ],
            &names,
            &types,
        )
        .expect("the loader does not re-judge bounds it did not write");
    }

    #[test]
    fn a_table_mid_repartition_loads_and_routes_to_partition_zero() {
        // `PartitionTypeNone` is what a table WEARS during
        // `ALTER TABLE ... PARTITION BY`. Go returns a nil expression for it
        // (`tables/partition.go:313`) and routes every row to index 0
        // (`:1453`). Refusing it made an ordinary table unreadable for the
        // length of the reorg.
        let (names, types) = int_column();
        let spec = partition_spec_from_metadata(
            "t",
            PartitionType::NONE,
            "",
            &[],
            &[definition(1, "p0", &[], &[])],
            &names,
            &types,
        )
        .expect("a table mid-repartition opens");
        assert!(matches!(spec.kind, PartitionKind::None));
    }
}
