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

//! Go `pkg/ddl/index.go`: an index definition's key parts built into
//! `IndexColumn`s (`buildIndexColumns`, with `checkIndexColumn`,
//! `getIndexColumnLength`, `checkIndexPrefixLength` and `indexColumnsLen`),
//! and the checks on its condition and expression parts.
//!
//! `buildIndexColumns` is the ONE place a key part's declared length is
//! judged and normalized. CREATE TABLE (`BuildTableInfo` -> `BuildIndexInfo`),
//! ADD INDEX (`createIndex`, the in-process catalog and the cluster job alike)
//! and the hypothetical index all run it over the table's `ColumnInfo`s, so
//! whether `a(10)` is legal and what length TiDB then stores cannot differ by
//! route. The read side of an accepted prefix -- the index encoding
//! (`tidb_tablecodec::cut_datum_by_prefix_len`) and every read-path decision that would
//! otherwise assume an index entry holds the whole column value -- is not
//! decided here.

use tidb_datatype::{FieldTypeCode, FieldTypeFlags, UNSPECIFIED_LENGTH};
use tidb_terror::MysqlError;

use tidb_model::column::ColumnInfo;
use tidb_model::index::{ColumnarIndexType, IndexColumn, IndexInfo};
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_model::{GoShared, GoSharedPointerSlice};
use tidb_ast::{CiString, IndexOption, IndexPart, IndexType};
use crate::table_info_build::{DdlAdmissionError, Refusal};
use tidb_hack::GoCaseCompare;
use tidb_context::WarnErr;
use tidb_hack::GoToLower;


/// Go `CheckAndBuildIndexConditionString`: the checked condition restored as
/// `IndexInfo.ConditionExprString`, empty without one. The condition's plain
/// string literals carry the connection charset of `ctx`, where Go's parser
/// typed them with it; without one they carry the server's default.
pub fn check_and_build_index_condition_string(
    ctx: Option<&tidb_metabuild::Context>,
    tbl_info: &TableInfo,
    condition: Option<&tidb_ast::Expr>,
) -> Result<String, MysqlError> {
    let Some(condition) = condition else {
        return Ok(String::new());
    };
    if tbl_info.partition.is_some() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX.gen_with_stack_by_args(&[
                "partial index on partitioned table is not supported".into(),
            ]),
        ));
    }
    let connection = ctx.map_or(
        (tidb_mysql::charset::DefaultCharset, tidb_mysql::charset::DefaultCollationName),
        |ctx| ctx.get_expr_ctx().get_charset_info(),
    );
    check_index_condition(tbl_info, condition, connection)?;
    Ok(condition.restore_with_flags_and_string_charset(
        tidb_table::generated_column::generated_restore_flags(),
        connection.0,
    ))
}

/// The type Go's parser driver gives an `ast.ValueExpr` literal
/// (`types.DefaultTypeForValue`, under the connection's charset and
/// collation); `None` for any other expression.
pub fn index_condition_literal_type(
    expression: &tidb_ast::Expr,
    (charset, collation): (&str, &str),
) -> Option<tidb_datatype::FieldType> {
    use tidb_datatype::{default_field_type_for_value, FieldTypeValue};
    Some(match expression {
        tidb_ast::Expr::Int(text) => match text.parse::<i64>() {
            Ok(value) => {
                default_field_type_for_value(FieldTypeValue::Signed(value), charset, collation)
            }
            Err(_) => default_field_type_for_value(
                FieldTypeValue::Unsigned(text.parse().ok()?),
                charset,
                collation,
            ),
        },
        tidb_ast::Expr::Decimal(text) => {
            let (decimal, _) = tidb_datatype::MyDecimal::from_string(text.as_bytes());
            default_field_type_for_value(
                FieldTypeValue::Decimal {
                    display_len: decimal.to_string_bytes().len() as i64,
                    fraction_digits: i64::from(decimal.digits_frac()),
                },
                charset,
                collation,
            )
        }
        tidb_ast::Expr::Float(value) => {
            default_field_type_for_value(FieldTypeValue::Float64(*value), charset, collation)
        }
        tidb_ast::Expr::Hex(digits) => {
            let literal = tidb_datatype::parse_hex_str(&format!("0x{digits}")).ok()?;
            default_field_type_for_value(
                FieldTypeValue::HexLiteral(literal.as_bytes()),
                charset,
                collation,
            )
        }
        tidb_ast::Expr::Bit(value) => default_field_type_for_value(
            FieldTypeValue::BitLiteral(value.as_bytes()),
            charset,
            collation,
        ),
        tidb_ast::Expr::String(value) | tidb_ast::Expr::RawString(value) => {
            default_field_type_for_value(FieldTypeValue::String(value), charset, collation)
        }
        tidb_ast::Expr::CharsetString {
            charset: introducer,
            value,
        } => {
            let introducer = introducer.to_ascii_lowercase();
            let collation = tidb_charset::get_default_collation(&introducer).ok()?;
            default_field_type_for_value(FieldTypeValue::String(value), &introducer, &collation)
        }
        tidb_ast::Expr::CharsetBinary {
            charset: introducer,
            value,
        } => {
            let introducer = introducer.to_ascii_lowercase();
            let collation = tidb_charset::get_default_collation(&introducer).ok()?;
            index_condition_literal_type(value, (charset, collation.as_str()))?
                .with_charset_name(&introducer)
                .with_collation_name(&collation)
        }
        tidb_ast::Expr::Null => {
            default_field_type_for_value(FieldTypeValue::Null, charset, collation)
        }
        tidb_ast::Expr::Bool(value) => {
            default_field_type_for_value(FieldTypeValue::Bool(*value), charset, collation)
        }
        _ => return None,
    })
}

/// Go `checkIndexCondition` (`pkg/ddl/index.go`): a partial index's
/// condition is `column IS [NOT] NULL`, or `column <op> literal` with `op`
/// one of `= != > < >= <=`, over a column that is not generated and a
/// literal whose type fits the column's. `connection` is the charset and
/// collation a literal takes.
fn check_index_condition(
    tbl_info: &TableInfo,
    condition: &tidb_ast::Expr,
    connection: (&str, &str),
) -> Result<(), MysqlError> {
    use tidb_datatype::FieldTypeCode as Tp;
    let name_of = |expression: &tidb_ast::Expr| match expression {
        tidb_ast::Expr::Column(path) => path.last().map(|name| tidb_hack::go_to_lower(name)),
        _ => None,
    };
    let column = |name: &str| tidb_model::column::find_column_info(&tbl_info.columns, name);
    let generated = |name: &str| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX.gen_with_stack_by_args(&[
                (format!("generated column {name} cannot be used in partial index condition"))
                    .into(),
            ]),
        )
    };
    match condition {
        tidb_ast::Expr::Is {
            expr,
            target: tidb_ast::IsTarget::Null,
            ..
        } => {
            let Some(name) = name_of(expr) else {
                return Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&["partial index condition must include a column name in the IS NULL expression".into()]),
    ));
            };
            let Some(info) = column(&name) else {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
                        .gen_with_stack_by_args(&[(format!(
                    "column name {name} referenced in partial index condition is not found in table"
                ))
                        .into()]),
                ));
            };
            if info.read().is_generated() {
                return Err(generated(&name));
            }
            Ok(())
        }
        tidb_ast::Expr::Binary(op, left, right) => {
            if !matches!(
                op,
                tidb_ast::BinaryOp::Eq
                    | tidb_ast::BinaryOp::Ne
                    | tidb_ast::BinaryOp::Gt
                    | tidb_ast::BinaryOp::Lt
                    | tidb_ast::BinaryOp::Ge
                    | tidb_ast::BinaryOp::Le
            ) {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
                        .gen_with_stack_by_args(&[(format!(
                            "binary operation {} is not supported",
                            op.opcode().name()
                        ))
                        .into()]),
                ));
            }
            let (name, another_side) = match (name_of(left), name_of(right)) {
                (Some(name), _) => (name, right.as_ref()),
                (None, Some(name)) => (name, left.as_ref()),
                (None, None) => {
                    return Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&["partial index condition must include a column name in the binary operation".into()]),
    ));
                }
            };
            let Some(info) = column(&name) else {
                return Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&[(format!(
                    "column name `{name}` referenced in partial index condition is not found in table"
                )).into()]),
    ));
            };
            if info.read().is_generated() {
                return Err(generated(&name));
            }
            let Some(literal) = index_condition_literal_type(another_side, connection) else {
                return Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&["partial index condition must include a literal value on the other side of the binary operation".into()]),
    ));
            };
            let incompatible = || {
                MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&[(format!(
                    "the type {} of the column `{name}` in partial index condition is not compatible with the literal value type {literal}",
                    info.read().field_type
                )).into()]),
    )
            };
            let column_tp = info.read().field_type.code();
            match literal.code() {
                Tp::Tiny | Tp::Short | Tp::Long | Tp::LongLong | Tp::Int24 | Tp::Bit | Tp::Year => {
                    if !matches!(
                        column_tp,
                        Tp::Tiny
                            | Tp::Short
                            | Tp::Long
                            | Tp::LongLong
                            | Tp::Int24
                            | Tp::Bit
                            | Tp::Year
                            | Tp::Enum
                            | Tp::Set
                    ) {
                        return Err(incompatible());
                    }
                    Ok(())
                }
                Tp::Float | Tp::Double | Tp::NewDecimal => {
                    if !matches!(column_tp, Tp::Float | Tp::Double | Tp::NewDecimal) {
                        return Err(incompatible());
                    }
                    Ok(())
                }
                Tp::Varchar
                | Tp::VarString
                | Tp::String
                | Tp::TinyBlob
                | Tp::MediumBlob
                | Tp::LongBlob
                | Tp::Blob => {
                    // Go `types.IsString`.
                    if matches!(
                        column_tp,
                        Tp::String
                            | Tp::Varchar
                            | Tp::VarString
                            | Tp::TinyBlob
                            | Tp::MediumBlob
                            | Tp::LongBlob
                            | Tp::Blob
                            | Tp::Unspecified
                    ) {
                        if info.read().field_type.charset_name() != literal.charset_name() {
                            return Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&[(format!(
                                "the charset {} of the column `{name}` in partial index condition is not compatible with the literal value charset {}",
                                info.read().field_type.charset_name(),
                                literal.charset_name()
                            )).into()]),
    ));
                        }
                        return Ok(());
                    }
                    if matches!(
                        column_tp,
                        Tp::Timestamp | Tp::Date | Tp::Duration | Tp::NewDate | Tp::Datetime
                    ) || matches!(column_tp, Tp::Enum | Tp::Set)
                    {
                        return Ok(());
                    }
                    Err(incompatible())
                }
                Tp::Null => Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&["= NULL is not supported in partial index condition because it is always false".into()]),
    )),
                _ => Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
            .gen_with_stack_by_args(&[(format!(
                    "the type {literal} of the literal value in partial index condition is not supported"
                )).into()]),
    )),
            }
        }
        _ => Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX.gen_with_stack_by_args(&[
                "the kind of partial index condition is not supported".into(),
            ]),
        )),
    }
}

/// Go `AddIndexColumnFlag`: a primary key's columns take PRI; any other
/// index flags its first column UNI (a one-column unique index) or MUL.
pub fn add_index_column_flag(info: &TableInfo, index: &IndexInfo) {
    let flag_column = |offset: i64, flag| {
        if let Some(column) = usize::try_from(offset)
            .ok()
            .and_then(|offset| info.columns.get(offset))
        {
            column.write().field_type.add_flags(flag);
        }
    };
    if index.primary {
        for part in index.columns.iter_deref() {
            flag_column(part.read().offset, FieldTypeFlags::PRI_KEY);
        }
        return;
    }
    let Some(first) = index.columns.get(0) else {
        return;
    };
    let offset = first.read().offset;
    if index.unique && index.columns.len() == 1 {
        flag_column(offset, FieldTypeFlags::UNIQUE_KEY);
    } else {
        flag_column(offset, FieldTypeFlags::MULTIPLE_KEY);
    }
}

/// Go `setGlobalIndexVersion`: chooses the persisted key format for a newly
/// created global index from the cluster capability and table/index shape.
#[inline]
pub fn set_global_index_version(table: &TableInfo, index: &mut IndexInfo) {
    index.global_index_version = choose_global_index_version(
        index.global,
        table.has_clustered_index(),
        index.unique,
        || has_nullable_index_column(table, index),
    );
    if index.global_index_version == tidb_model::index::GLOBAL_INDEX_VERSION_V1 {
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/SetGlobalIndexVersion", |val| {
            if let Some(version) = val.as_int() {
                index.global_index_version = version as u8;
            }
        });
    }
}

/// Resolve all key parts against the first matching table column, including
/// hidden columns. A composite index needs only one scan of a wide table.
fn has_nullable_index_column(table: &TableInfo, index: &IndexInfo) -> bool {
    use std::ops::ControlFlow;

    if index.columns.len() <= 1 {
        return index.columns.iter_deref().any(|part| {
            let name = part.read().name.clone();
            tidb_model::column::find_column_info(&table.columns, name.lowercase())
                .is_some_and(|column| permits_null(&column.read().field_type))
        });
    }
    let mut pending = std::collections::HashSet::with_capacity(index.columns.len());
    for part in index.columns.iter_deref() {
        pending.insert(tidb_mysql::to_lowercase_cow(part.read().name.lowercase()).into_owned());
    }
    table
        .columns
        .visit_deref(|_, column| {
            if pending.remove(column.name.lowercase()) {
                if permits_null(&column.field_type) {
                    return ControlFlow::Break(true);
                }
                if pending.is_empty() {
                    return ControlFlow::Break(false);
                }
            }
            ControlFlow::Continue(())
        })
        .break_value()
        .unwrap_or(false)
}


/// Go `setGlobalIndexVersion`'s decision: V1 (entries keyed by partition
/// too) for a global index on a table without a clustered index that is not
/// unique or covers a column that may hold NULL (no NOT NULL, or
/// PreventNullInsert), when the cluster supports it; legacy otherwise.
#[must_use]
pub fn global_index_version(
    global: bool,
    clustered: bool,
    unique: bool,
    part_types: &[tidb_datatype::FieldType],
) -> u8 {
    choose_global_index_version(global, clustered, unique, || {
        part_types.iter().any(permits_null)
    })
}

fn permits_null(field_type: &tidb_datatype::FieldType) -> bool {
    !field_type.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL)
        || field_type.has_flag(tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT)
}

fn choose_global_index_version(
    global: bool,
    clustered: bool,
    unique: bool,
    has_nullable_part: impl FnOnce() -> bool,
) -> u8 {
    if global
        && !clustered
        && tidb_model::index::get_global_index_v_1_supported()
        && (!unique || has_nullable_part())
    {
        tidb_model::index::GLOBAL_INDEX_VERSION_V1
    } else {
        tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
    }
}

/// Go `types.ErrorLength`: a key part declared with length zero.
const ERROR_LENGTH: i64 = 0;

/// Go `config.GetGlobalConfig().MaxIndexLength`, read where Go reads it.
fn max_index_length() -> i64 {
    tidb_config::config_tree::config::get_global_config().max_index_length
}

impl<'a> From<&'a tidb_ast::IndexPart> for IndexPartSpecification<'a> {
    fn from(part: &'a tidb_ast::IndexPart) -> Self {
        let tidb_ast::IndexPart::Column { name, prefix_len, .. } = part else {
            unreachable!("BuildHiddenColumnInfo names an expression part's column")
        };
        Self {
            column: name,
            length: prefix_len.unwrap_or(UNSPECIFIED_LENGTH),
        }
    }
}

/// Go `ast.IndexPartSpecification` as `buildIndexColumns` reads it: the
/// column the part names -- an expression part already rewritten to its
/// hidden column by `BuildHiddenColumnInfo` -- and its declared length
/// (`types.UnspecifiedLength` when none was written).
#[derive(Clone, Copy, Debug)]
pub struct IndexPartSpecification<'a> {
    /// Go `ip.Column.Name`.
    pub column: &'a str,
    /// Go `ip.Length`.
    pub length: i64,
}

/// Go `model.FindColumnInfo` over a plain column slice.
fn find_column_info<'a>(columns: &'a [ColumnInfo], name: &str) -> Option<&'a ColumnInfo> {
    let name = tidb_mysql::to_lowercase_cow(name);
    columns.iter().find(|column| column.name.lowercase() == name)
}

/// Go `buildIndexColumns` (`pkg/ddl/index.go:116`): each key part resolved to
/// its column, checked (`checkIndexColumn`, for a non-columnar index), its
/// full-length CHAR prefix normalized away, and the running byte total held
/// to `config.MaxIndexLength`. Returns the `IndexColumn`s and whether one
/// part is an ARRAY (`IndexInfo.MVIndex`).
///
/// `ctx` is Go's `*metabuild.Context`, `None` where Go passes `nil` (the
/// job worker's `BuildIndexInfo`), which is the strictest reading: the
/// per-part length check is never suppressed and an over-long total is
/// always an error.
///
/// # Errors
///
/// Go's key-part errors (1072, 1089, 1167, 1170, 1391, 3152, 3753, 3757,
/// 3761, 1071, 1235, 8200).
pub fn build_index_columns(
    ctx: Option<&tidb_metabuild::Context>,
    columns: &GoSharedPointerSlice<ColumnInfo>,
    index_part_specifications: &[IndexPartSpecification<'_>],
    columnar_index_type: ColumnarIndexType,
) -> Result<(Vec<IndexColumn>, bool), MysqlError> {
    let mut idx_parts = Vec::with_capacity(index_part_specifications.len());
    let mut mv_index = false;
    let max_index_length = max_index_length();
    // The sum of length of all index columns.
    let mut sum_length = 0;
    for ip in index_part_specifications {
        let Some(column) = tidb_model::column::find_column_info(columns, ip.column) else {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_KEY_COLUMN_DOES_NOT_EXITS
                    .gen_with_stack(format!("column does not exist: {}", ip.column)),
            ));
        };
        let col = &*column.read();
        let code = col.field_type.code();
        if columnar_index_type == ColumnarIndexType::VECTOR && code != FieldTypeCode::VectorFloat32
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_ADD_VECTOR_INDEX.gen_with_stack_by_args(
                    &[format!(
                        "only support vector type, but this is type: {}",
                        col.field_type
                    )
                    .into()],
                ),
            ));
        }
        if columnar_index_type == ColumnarIndexType::INVERTED && !code.is_type_stored_as_integer() {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                    .gen_with_stack_by_args(&[format!(
                        "only support integer type, but this is type: {}",
                        col.field_type
                    )
                    .into()]),
            ));
        }
        if columnar_index_type == ColumnarIndexType::FULLTEXT
            && !is_supported_full_text_column_type(&col.field_type)
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                    .gen_with_stack_by_args(&[format!(
                        "fulltext index does not support column type: {}",
                        col.field_type
                    )
                    .into()]),
            ));
        }

        // return error in strict sql mode
        if columnar_index_type == ColumnarIndexType::NA {
            check_index_column(
                col,
                ip.length,
                ctx.is_some_and(|ctx| {
                    !ctx.get_sql_mode().has_strict_mode() || ctx.suppress_too_long_index_err()
                }),
            )?;
        }
        if col.field_type.is_array() {
            if mv_index {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                        "more than one multi-valued key part per index".into(),
                    ]),
                ));
            }
            mv_index = true;
        }
        let mut index_col_len = normalize_index_column_length(col, ip.length);
        sum_length += get_index_column_length(col, index_col_len, columnar_index_type)?;

        if !ctx.is_some_and(tidb_metabuild::Context::suppress_too_long_index_err)
            && sum_length > max_index_length
        {
            // The sum of all lengths must be shorter than the max length for
            // prefix. A multi-column or unique key over the limit is an error
            // rather than a warning.
            let truncate = ctx.filter(|ctx| {
                !ctx.get_sql_mode().has_strict_mode()
                    && col.get_flag() & u64::from(FieldTypeFlags::UNIQUE_KEY) == 0
                    && index_part_specifications.len() <= 1
            });
            let Some(ctx) = truncate else {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_TOO_LONG_KEY
                        .gen_with_stack_by_args(&[sum_length.into(), max_index_length.into()]),
                ));
            };
            // Truncate the index length and warn in non-strict SQL mode.
            let col_len_per_uint = get_index_column_length(col, 1, columnar_index_type)?;
            index_col_len = max_index_length / col_len_per_uint;
            ctx.append_warning(WarnErr::Terror(tidb_dbterror::ERR_TOO_LONG_KEY.generate(
                format!(
                    "Specified key was too long ({sum_length} bytes); max key length is \
                     {max_index_length} bytes"
                ),
            )));
        }

        idx_parts.push(IndexColumn {
            name: col.name.clone(),
            offset: col.offset,
            length: index_col_len,
            ..IndexColumn::default()
        });
    }
    Ok((idx_parts, mv_index))
}

/// Go `checkIndexPrefixLength` (`pkg/ddl/index.go:216`): the bytes of every
/// key part of one index ([`index_columns_len`]) may not total more than
/// `config.MaxIndexLength`. Unlike [`build_index_columns`]' running sum there
/// is no downgrade and the error reports the whole total.
///
/// # Errors
///
/// 1072 for a part naming no column, 1071 carrying the total.
pub fn check_index_prefix_length(
    columns: &[ColumnInfo],
    idx_columns: &[IndexColumn],
    columnar_index_type: ColumnarIndexType,
) -> Result<(), MysqlError> {
    let idx_len = index_columns_len(columns, idx_columns, columnar_index_type)?;
    let max_index_length = max_index_length();
    if idx_len > max_index_length {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_LONG_KEY
                .gen_with_stack_by_args(&[idx_len.into(), max_index_length.into()]),
        ));
    }
    Ok(())
}

/// Go `indexColumnsLen`: the bytes every key part of `idx_cols` occupies,
/// each resolved against `cols` by name.
///
/// # Errors
///
/// 1072 for a part naming no column, or [`get_index_column_length`]'s.
pub fn index_columns_len(
    cols: &[ColumnInfo],
    idx_cols: &[IndexColumn],
    columnar_index_type: ColumnarIndexType,
) -> Result<i64, MysqlError> {
    let mut col_len = 0;
    for idx_col in idx_cols {
        let Some(col) = find_column_info(cols, idx_col.name.lowercase()) else {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_KEY_COLUMN_DOES_NOT_EXITS.gen_with_stack(format!(
                    "column does not exist: {}",
                    idx_col.name.lowercase()
                )),
            ));
        };
        col_len += get_index_column_length(col, idx_col.length, columnar_index_type)?;
    }
    Ok(col_len)
}

/// Go `checkIndexColumn` (`pkg/ddl/index.go:240`), run for every
/// non-columnar key part INCLUDING the hidden column an expression part was
/// rewritten into: four of its arms report a different error for a hidden
/// column (3761 for 1167, 3753 for 3152, 3757 for 1170), naming
/// `col.GeneratedExprString` rather than the column.
///
/// The order of the arms is observable -- a `blob` key part with a zero
/// length is 1391 and not 1170, and a `json` key part with a prefix is 3152
/// and not 1089 -- and is Go's.
///
/// # Errors
///
/// The first of Go's key-part errors the part trips.
pub fn check_index_column(
    col: &ColumnInfo,
    index_column_len: i64,
    suppress_too_long_key_err: bool,
) -> Result<(), MysqlError> {
    let code = col.field_type.code();
    let flen = col.field_type.flen();
    if code == FieldTypeCode::Null
        || (flen == 0 && (code.is_type_char() || code.is_type_varchar()))
    {
        if col.hidden {
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_WRONG_KEY_COLUMN_FUNCTIONAL_INDEX.gen_with_stack_by_args(&[(col.generated_expr_string.clone()).to_string().into()])));
        }
        return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_WRONG_KEY_COLUMN.gen_with_stack_by_args(&[(col.name.original().to_owned()).to_string().into()])));
    }

    // JSON column cannot index.
    if code == FieldTypeCode::Json && !col.field_type.is_array() {
        if col.hidden {
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_FUNCTIONAL_INDEX_ON_JSON_OR_GEOMETRY_FUNCTION.gen_with_stack_by_args(&[])));
        }
        return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_JSON_USED_AS_KEY.gen_with_stack_by_args(&[(col.name.original().to_owned()).to_string().into()])));
    }

    // MySQL turns any index with a geometry column into a spatial index,
    // which TiDB does not support yet.
    if code == FieldTypeCode::Geometry {
        return Err(MysqlError::from_terror(&if col.hidden {
            tidb_dbterror::ERR_SPATIAL_FUNCTIONAL_INDEX.gen_with_stack_by_args(&[])
        } else {
            tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE.gen_with_stack("SPATIAL index is not supported")
        }));
    }

    if code == FieldTypeCode::VectorFloat32 {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                .gen_with_stack("only VECTOR INDEX can be added to vector column"),
        ));
    }

    // Length must be specified and non-zero for BLOB and TEXT column indexes.
    if code.is_type_blob() {
        if index_column_len == UNSPECIFIED_LENGTH {
            if col.hidden {
                return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_FUNCTIONAL_INDEX_ON_BLOB.gen_with_stack_by_args(&[])));
            }
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_BLOB_KEY_WITHOUT_LENGTH.gen_with_stack_by_args(&[(col.name.original().to_owned()).to_string().into()])));
        }
        if index_column_len == ERROR_LENGTH {
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_KEY_PART0.gen_with_stack_by_args(&[(col.name.original().to_owned()).to_string().into()])));
        }
    }

    // Length can only be specified for specifiable types.
    if index_column_len != UNSPECIFIED_LENGTH && !code.is_type_prefixable() {
        return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INCORRECT_PREFIX_KEY.gen_with_stack_by_args(&[])));
    }

    // Key length must be shorter or equal to the column length.
    if index_column_len != UNSPECIFIED_LENGTH && code.is_type_char() {
        if flen < index_column_len {
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INCORRECT_PREFIX_KEY.gen_with_stack_by_args(&[])));
        }
        // Length must be non-zero for char.
        if index_column_len == ERROR_LENGTH {
            return Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_KEY_PART0.gen_with_stack_by_args(&[(col.name.original().to_owned()).to_string().into()])));
        }
    }

    let mut index_column_len = index_column_len;
    if code.is_string() {
        index_column_len *= charset_maxlen(col.field_type.charset_name())
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
    }
    // Specified length must be shorter than the max length for prefix.
    let max_index_length = max_index_length();
    if index_column_len > max_index_length && !suppress_too_long_key_err {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_LONG_KEY
                .gen_with_stack_by_args(&[index_column_len.into(), max_index_length.into()]),
        ));
    }
    Ok(())
}

/// Go `charset.GetCharsetInfo(cs).Maxlen`, with Go's lookup error text.
fn charset_maxlen(charset: &str) -> Result<i64, tidb_charset::CharsetError> {
    tidb_charset::charset::get_charset_maxlen(charset)
        .map(|width| i64::try_from(width).expect("a charset's maxlen fits in i64"))
}

/// Go `getIndexColumnLength` (`pkg/ddl/index.go:307`): the BYTES one key part
/// occupies in the index.
///
/// This is not the declared length. A key part with no declared length takes
/// the COLUMN's own `flen` -- which is why `KEY(a, b)` over two
/// `varchar(600)` utf8mb4 columns is 4800 bytes even though neither part
/// carries a prefix -- and a fixed-width type takes its storage size from
/// `mysql.DefaultLengthOfMysqlTypes` regardless of its display width. A
/// columnar index writes no KV index, so each of its parts counts 1.
///
/// # Errors
///
/// Go `ErrUnsupportedCharset` for a string column whose charset is unknown.
pub fn get_index_column_length(
    col: &ColumnInfo,
    col_len: i64,
    columnar_index_type: ColumnarIndexType,
) -> Result<i64, MysqlError> {
    use tidb_datatype::FieldTypeCode as Code;

    if columnar_index_type != ColumnarIndexType::NA {
        // Columnar index does not actually create KV index, so it has length
        // of 0; 1 keeps the other calculations away from 0.
        return Ok(1);
    }

    let length = if col_len != UNSPECIFIED_LENGTH {
        col_len
    } else {
        // Go keeps `UnspecifiedLength` when the column's own flen is, which
        // is the same number.
        col.field_type.flen()
    };

    Ok(match col.field_type.code() {
        // A BIT column is packed eight values to the byte.
        Code::Bit => (length + 7) >> 3,
        Code::Varchar
        | Code::String
        | Code::VarString
        | Code::TinyBlob
        | Code::MediumBlob
        | Code::Blob
        | Code::LongBlob => {
            // Different charsets occupy different numbers of bytes on each
            // character.
            let maxlen = charset_maxlen(col.field_type.charset_name()).map_err(|_| {
                MysqlError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_CHARSET.gen_with_stack_by_args(&[
                        col.field_type.charset_name().into(),
                        col.field_type.collation_name().into(),
                    ]),
                )
            })?;
            maxlen * length
        }
        Code::Tiny => 1,
        Code::Short => 2,
        Code::Int24 => 3,
        Code::Long => 4,
        Code::LongLong | Code::Double => 8,
        // `mysql.MaxFloatPrecisionLength` is 24: above it a FLOAT is stored
        // with double precision, so it costs a DOUBLE's eight bytes.
        Code::Float => {
            if length <= 24 {
                4
            } else {
                8
            }
        }
        Code::NewDecimal => (length / 9 * 4) + ((length % 9) + 1) / 2,
        Code::Year => 1,
        Code::Date | Code::Duration => 3,
        Code::Datetime => 8,
        Code::Timestamp => 4,
        // Go's `default` arm, which ENUM and SET reach too -- they are absent
        // from its switch even though `DefaultLengthOfMysqlTypes` names them.
        _ => length,
    })
}

#[cfg(test)]
mod index_column_tests {
    use super::*;

    #[test]
    fn local_index_version_does_not_read_key_parts() {
        let mut index = IndexInfo {
            global_index_version: 91,
            columns: tidb_model::GoSharedPointerSlice::from_nullable(vec![None]),
            ..IndexInfo::default()
        };
        set_global_index_version(&TableInfo::default(), &mut index);
        assert_eq!(
            index.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );
    }

    #[test]
    fn nullable_lookup_uses_stored_lookup_name_and_first_matching_column() {
        let mut first = ColumnInfo {
            name: tidb_ast::CiString::new("Alpha"),
            ..Default::default()
        };
        first.field_type.add_flags(FieldTypeFlags::NOT_NULL);
        let mut duplicate = first.clone();
        duplicate.field_type.set_flag(0);
        let table = TableInfo {
            columns: vec![first, duplicate].into(),
            ..Default::default()
        };
        let mut name = tidb_ast::CiString::new("unrelated");
        name.merge_spellings(None, Some("ALPHA".into()));
        let part = IndexColumn {
            name,
            ..Default::default()
        };
        for parts in [vec![part.clone()], vec![part.clone(), part.clone()]] {
            let index = IndexInfo {
                columns: parts.into(),
                ..Default::default()
            };
            assert!(!has_nullable_index_column(&table, &index));
            let first = table.columns.get(0).unwrap();
            first
                .write()
                .field_type
                .add_flags(FieldTypeFlags::PREVENT_NULL_INSERT);
            assert!(has_nullable_index_column(&table, &index));
            first.write().field_type.set_flag(FieldTypeFlags::NOT_NULL);
        }
    }

    /// Go `config.MaxIndexLength`'s default, in bytes.
    const MAX_INDEX_LENGTH: i64 = 3072;

    fn column(name: &str, field_type: tidb_datatype::FieldType) -> ColumnInfo {
        ColumnInfo {
            name: tidb_ast::CiString::new(name.to_owned()),
            field_type,
            ..ColumnInfo::default()
        }
    }

    fn char_type(code: FieldTypeCode, flen: i64, charset: &str) -> tidb_datatype::FieldType {
        let mut field_type = tidb_datatype::FieldType::new(code);
        field_type.set_flen(flen);
        field_type.set_charset_name(charset);
        field_type
    }

    /// Captured from real TiDB: `create table e1 (a int, key idx(a(3)))` is
    /// refused.
    #[test]
    fn a_length_on_a_non_prefixable_type_is_1089() {
        let int = column("a", tidb_datatype::FieldType::new(FieldTypeCode::Long));
        assert_eq!(check_index_column(&int, 3, false), Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_INCORRECT_PREFIX_KEY.gen_with_stack_by_args(&[]))));
        assert!(matches!(check_index_column(&int, UNSPECIFIED_LENGTH, false), Ok(())));
    }

    /// Captured: `create table e2 (a blob, key idx(a))` is refused, and
    /// `create table e5 (a text, key idx(a(5)))` is accepted.
    #[test]
    fn a_blob_key_part_must_carry_a_length() {
        let blob = column("a", tidb_datatype::FieldType::new(FieldTypeCode::Blob));
        assert_eq!(
            check_index_column(&blob, UNSPECIFIED_LENGTH, false),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_BLOB_KEY_WITHOUT_LENGTH
                    .gen_with_stack_by_args(&["a".into()])
            ))
        );
        assert!(matches!(check_index_column(&blob, 5, false), Ok(())));
        // Zero is a different error from absent, and is checked first.
        assert_eq!(
            check_index_column(&blob, 0, false),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_KEY_PART0.gen_with_stack_by_args(&["a".into()])
            ))
        );
    }

    /// Captured: `create table e3 (a varchar(5), key idx(a(10)))` is refused,
    /// and `create table e6 (a varchar(20), key idx(a(0)))` is refused with
    /// the other error.
    #[test]
    fn a_char_key_part_may_not_outrun_its_column() {
        let short = column("a", char_type(FieldTypeCode::Varchar, 5, "utf8mb4"));
        assert_eq!(
            check_index_column(&short, 10, false),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_INCORRECT_PREFIX_KEY.gen_with_stack_by_args(&[])
            ))
        );
        assert_eq!(
            check_index_column(&short, 0, false),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_KEY_PART0.gen_with_stack_by_args(&["a".into()])
            ))
        );
        assert!(matches!(check_index_column(&short, 3, false), Ok(())));
    }

    /// Go `buildIndexColumns` normalizes a full-length CHAR prefix away, so
    /// the index is an ordinary one and `SHOW CREATE TABLE` prints no `(n)`.
    /// A BLOB is NOT normalized: its declared length is kept as written.
    #[test]
    fn a_full_length_char_prefix_is_stored_as_no_prefix() {
        let mut text = tidb_datatype::FieldType::new(FieldTypeCode::Blob);
        text.set_flen(10);
        text.set_charset_name("utf8mb4");
        let columns = vec![column("a", char_type(FieldTypeCode::Varchar, 10, "utf8mb4")), column("t", text)].into();
        let lengths = |part: IndexPartSpecification<'_>| {
            build_index_columns(None, &columns, &[part], ColumnarIndexType::NA)
                .map(|(parts, _)| parts[0].length)
        };
        assert!(matches!(lengths(IndexPartSpecification { column: "a", length: 10 }), Ok(UNSPECIFIED_LENGTH)));
        // One short of the column is a real prefix.
        assert!(matches!(lengths(IndexPartSpecification { column: "a", length: 9 }), Ok(9)));
        assert!(matches!(lengths(IndexPartSpecification { column: "t", length: 10 }), Ok(10)));
    }

    /// Go multiplies the length by the charset's bytes per character before
    /// comparing against `MaxIndexLength`, and reports the MULTIPLIED number.
    /// Outside strict mode the check is suppressed.
    #[test]
    fn the_length_limit_counts_bytes_not_characters() {
        let wide = column("a", char_type(FieldTypeCode::Varchar, 2000, "utf8mb4"));
        assert_eq!(
            check_index_column(&wide, 1000, false),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_TOO_LONG_KEY
                    .gen_with_stack_by_args(&[4000.into(), MAX_INDEX_LENGTH.into()])
            ))
        );
        // The same 1000 characters fit in a single-byte charset.
        let narrow = column("a", char_type(FieldTypeCode::Varchar, 2000, "latin1"));
        assert!(matches!(check_index_column(&narrow, 1000, false), Ok(())));
        // Non-strict suppresses the check, as Go's suppressTooLongKeyErr does.
        assert!(matches!(check_index_column(&wide, 1000, true), Ok(())));
    }

    /// Go `checkIndexPrefixLength` reports the TOTAL, where the running sum
    /// in `buildIndexColumns` reports the sum at the part that crossed.
    #[test]
    fn the_prefix_length_check_reports_the_whole_total() {
        let columns = [
            column("a", char_type(FieldTypeCode::Varchar, 500, "utf8mb4")),
            column("b", char_type(FieldTypeCode::Varchar, 500, "utf8mb4")),
        ];
        let part = |name: &str| IndexColumn {
            name: tidb_ast::CiString::new(name.to_owned()),
            length: UNSPECIFIED_LENGTH,
            ..IndexColumn::default()
        };
        assert_eq!(
            check_index_prefix_length(&columns, &[part("a"), part("b")], ColumnarIndexType::NA),
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_TOO_LONG_KEY
                    .gen_with_stack_by_args(&[4000.into(), MAX_INDEX_LENGTH.into()])
            ))
        );
        assert!(matches!(
            check_index_prefix_length(&columns, &[part("a"), part("b")], ColumnarIndexType::VECTOR),
            Ok(())
        ));
    }
}

/// Go `GetName4AnonymousIndex` (`pkg/ddl/executor.go`): the name an `ADD INDEX`
/// or `CREATE INDEX` written without one takes, given the names of the
/// table's existing indexes.
///
/// The base is `column_name` (the first key column, or `expression_index`),
/// or `index_name` when the caller passes a truncated retry. `PRIMARY` is
/// reserved, so a column of that name starts at `primary_2`. A collision
/// (compared lowercased) tries `<column>_2`, `<column>_3`, ... from the first
/// index again; a candidate longer than 64 characters restarts from the
/// column's first 30 bytes, exactly as Go recurses.
pub fn get_name_for_anonymous_index(
    existing: &[&str],
    column_name: &str,
    index_name: &str,
) -> String {
    let mut id = 2;
    let mut name = column_name.to_owned();
    if !index_name.is_empty() {
        name = index_name.to_owned();
        id = 3;
    }
    if name.go_to_lower().go_equal_fold("PRIMARY") {
        name = format!("{column_name}_{id}");
        id = 3;
    }
    let mut position = 0;
    while position < existing.len() {
        if existing[position].go_to_lower() == name.go_to_lower() {
            name = format!("{column_name}_{id}");
            if crate::check_too_long_identifier(&name).is_err() {
                let truncated = tidb_hack::raw_bytes::byte_prefix(column_name, 30).0;
                name = get_name_for_anonymous_index(existing, &truncated, &format!("{truncated}_2"));
            }
            position = 0;
            id += 1;
            continue;
        }
        position += 1;
    }
    name
}

/// Go `checkCreateGlobalIndex`: GLOBAL needs a partitioned table; a unique
/// index on one must have every column of the partitioning unless it is
/// GLOBAL; and a global index over a prefix or virtual part warns that auto
/// analyze skips it.
///
/// # Errors
///
/// 8200 for GLOBAL on an unpartitioned table, 8264 for an uncovered unique
/// key.
pub fn check_create_global_index(
    append_warning: &mut dyn FnMut(WarnErr),
    table: &TableInfo,
    index_name: &str,
    index_columns: &tidb_model::GoSharedPointerSlice<IndexColumn>,
    unique: bool,
    global: bool,
) -> Result<(), MysqlError> {
    let partition = table.get_partition_info();
    if global && partition.is_none() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&["Global Index on non-partitioned table".into()]),
        ));
    }
    if let Some(partition) = partition.filter(|_| unique) {
        let includes_all =
            crate::partition::check_partition_keys_constraint(&partition.read(), index_columns, table)?;
        if !includes_all && !global {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_GLOBAL_INDEX_NOT_EXPLICITLY_SET.gen_with_stack_by_args(&[index_name.into()]),
            ));
        }
    }
    if global {
        crate::table_info_build::validate_global_index_with_generated_columns(
            append_warning,
            table,
            index_name,
            index_columns,
        );
    }
    Ok(())
}

#[cfg(test)]
mod anonymous_index_tests {
    use super::get_name_for_anonymous_index;

    /// Go `GetName4AnonymousIndex`: the first column names the index, a
    /// collision (compared lowercased) restarts the scan with `_2`, `_3`, ...,
    /// and `PRIMARY` is never taken.
    #[test]
    fn an_anonymous_index_is_named_as_go_names_it() {
        assert_eq!(get_name_for_anonymous_index(&[], "a", ""), "a");
        assert_eq!(get_name_for_anonymous_index(&["a_2", "A"], "a", ""), "a_3");
        assert_eq!(
            get_name_for_anonymous_index(&["x"], "primary", ""),
            "primary_2"
        );
        assert_eq!(
            get_name_for_anonymous_index(&["primary_2"], "Primary", ""),
            "Primary_3"
        );
        assert_eq!(
            get_name_for_anonymous_index(&["expression_index"], "expression_index", ""),
            "expression_index_2"
        );
    }

    /// A candidate past 64 characters restarts from the column's first 30
    /// bytes, with `<prefix>_2` as the first try.
    #[test]
    fn a_too_long_candidate_restarts_from_a_thirty_byte_prefix() {
        let column = "c".repeat(64);
        let prefix = "c".repeat(30);
        assert_eq!(
            get_name_for_anonymous_index(&[column.as_str()], &column, ""),
            format!("{prefix}_2")
        );
        let taken = format!("{prefix}_2");
        assert_eq!(
            get_name_for_anonymous_index(&[column.as_str(), taken.as_str()], &column, ""),
            format!("{prefix}_3")
        );
    }
}

/// Go `BuildIndexInfo`. `ctx` is `None` where Go passes nil: the owner's step,
/// which reads the job rather than a session. `condition` is Go's
/// `indexOption.Condition`.
///
/// # Errors
///
/// What Go's `checkTooLongIndex`, `build*InfoWithCheck`, `buildIndexColumns`
/// and `CheckAndBuildIndexConditionString` refuse.
#[allow(clippy::too_many_arguments)]
pub fn build_index_info(
    ctx: Option<&tidb_metabuild::Context>,
    tbl_info: &TableInfo,
    index_name: &CiString,
    is_primary: bool,
    is_unique: bool,
    columnar_index_type: ColumnarIndexType,
    index_part_specifications: &[IndexPart],
    index_option: Option<&IndexOption>,
    condition: Option<&tidb_ast::Expr>,
    state: SchemaState,
) -> Refusal<IndexInfo> {
    crate::check_too_long_identifier(index_name.original())?;
    let mut idx_info = IndexInfo {
        name: index_name.clone(),
        state,
        primary: is_primary,
        unique: is_unique,
        // Use btree as default index type.
        tp: IndexType::BTREE,
        ..IndexInfo::default()
    };
    let (columns, mv_index) = if columnar_index_type == ColumnarIndexType::NA {
        let parts: Vec<_> = index_part_specifications.iter().map(IndexPartSpecification::from).collect();
        build_index_columns(ctx, &tbl_info.columns, &parts, columnar_index_type)?
    } else {
        let info = crate::table_info_build::build_columnar_info_with_check(
            columnar_index_type,
            index_part_specifications,
            index_option.and_then(IndexOption::normalized_full_text_parser).as_deref(),
            tbl_info,
        )?;
        let part = IndexPartSpecification {
            column: info.column.original(),
            length: info.length,
        };
        let built = build_index_columns(ctx, &tbl_info.columns, &[part], columnar_index_type)?;
        idx_info.vector_info = info.vector_info.map(GoShared::new);
        idx_info.inverted_info = info.inverted_info.map(GoShared::new);
        idx_info.full_text_info = info.full_text_info.map(GoShared::new);
        built
    };
    idx_info.columns = columns.into();
    idx_info.mv_index = mv_index;

    if let Some(option) = index_option {
        idx_info.comment.clone_from(&option.comment);
        idx_info.invisible = option.visibility == IndexOption::INVISIBLE;
        if option.tp != IndexType::INVALID.0 {
            idx_info.tp = IndexType(option.tp);
        }
        idx_info.global = option.global;
        set_global_index_version(tbl_info, &mut idx_info);
        idx_info.condition_expr_string = check_and_build_index_condition_string(ctx, tbl_info, condition)?;
        idx_info.affect_column = build_affect_column(&idx_info, tbl_info)?;
    }
    Ok(idx_info)
}

/// Go `buildAffectColumn`: the columns a partial index's condition reads.
///
/// # Errors
///
/// A stored condition this build cannot read.
pub fn build_affect_column(
    idx_info: &IndexInfo,
    tbl_info: &TableInfo,
) -> Refusal<GoSharedPointerSlice<IndexColumn>> {
    if !idx_info.has_condition() {
        return Ok(GoSharedPointerSlice::default());
    }
    let columns = tidb_table::tables::extract_columns_from_condition(idx_info, tbl_info, true)
        .map_err(DdlAdmissionError::plain)?;
    let columns = tidb_table::tables::dedup_index_columns(columns);
    Ok(GoSharedPointerSlice::from_handles(columns.into_iter().map(Some).collect()))
}

/// The columnar index a `USING` type means, of the switches over
/// `IndexOption.Tp` in Go `BuildTableInfo` and `createColumnarIndex`.
///
/// # Errors
///
/// `ErrUnsupportedIndexType` for any other type.
pub fn columnar_index_type_of(tp: IndexType) -> Refusal<ColumnarIndexType> {
    Ok(match tp {
        IndexType::VECTOR => ColumnarIndexType::VECTOR,
        IndexType::INVERTED => ColumnarIndexType::INVERTED,
        IndexType::FULLTEXT => ColumnarIndexType::FULLTEXT,
        _ => {
            return Err(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE.gen_with_stack_by_args(&[tp.sql().into()]),
            ))
        }
    })
}

/// Go `CheckPKOnGeneratedColumn`: every key part names a public column, and
/// none is a VIRTUAL generated column -- a hidden one is an expression index
/// (3756), any other is 3106.
pub fn check_pk_on_generated_column(tbl_info: &TableInfo, index_part_specifications: &[IndexPart]) -> Refusal<()> {
    check_pk_columns(tbl_info, index_part_specifications, false)
}

/// Go `checkPKColumns`: with `allow_adding`, a key part may name a column an
/// earlier ADD COLUMN sub-job stopped at write reorganization, until the
/// multi-schema change publishes all of its sub-jobs together.
pub fn check_pk_columns(tbl_info: &TableInfo, parts: &[IndexPart], allow_adding: bool) -> Refusal<()> {
    use tidb_model::SchemaState;
    for part in parts {
        let name = IndexPartSpecification::from(part).column;
        let column = tidb_model::column::find_column_info(&tbl_info.columns, &name.go_to_lower()).filter(|column| {
            let column = column.read();
            column.state == SchemaState::PUBLIC
                || (allow_adding
                    && column.state == SchemaState::WRITE_REORGANIZATION
                    && column.change_state_info.is_none()
                    && !column.hidden)
        });
        let Some(column) = column else {
            return Err(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_KEY_COLUMN_DOES_NOT_EXITS.gen_with_stack_by_args(&[name.into()]),
            ));
        };
        let column = column.read();
        if column.is_virtual_generated() {
            return Err(DdlAdmissionError::from_terror(&if column.hidden {
                tidb_dbterror::ERR_FUNCTIONAL_INDEX_PRIMARY_KEY.gen_with_stack_by_args(&[])
            } else {
                tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN
                    .gen_with_stack_by_args(&["Defining a virtual generated column as primary key".into()])
            }));
        }
    }
    Ok(())
}

/// Go `normalizeIndexColumnLength`: a prefix as long as its CHAR column is no
/// prefix.
#[must_use]
pub fn normalize_index_column_length(col: &ColumnInfo, length: i64) -> i64 {
    if col.field_type.code().is_type_char() && length == col.field_type.flen() {
        return UNSPECIFIED_LENGTH;
    }
    length
}

/// Go `isFullTextStringColumnType` (dcce6845eaa): a string type, binary
/// strings included. Legacy FULLTEXT indexes were created without a
/// column-level parser and accepted binary string columns, so their
/// persisted definitions must remain replayable.
pub(crate) fn is_full_text_string_column_type(field_type: &tidb_datatype::FieldType) -> bool {
    field_type.code().is_string()
}

/// Go `isFullTextTextColumnType`: non-binary text, which the parsers
/// introduced with column-level definitions rely on (`types.IsNonBinaryStr`).
pub(crate) fn is_full_text_text_column_type(field_type: &tidb_datatype::FieldType) -> bool {
    field_type.collation_name() != "binary" && field_type.code().is_string()
}

/// Go `isFullTextExactNativeColumnType`.
pub(crate) fn is_full_text_exact_native_column_type(code: FieldTypeCode) -> bool {
    matches!(
        code,
        FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Bit
            | FieldTypeCode::Year
            | FieldTypeCode::Float
            | FieldTypeCode::Double
            | FieldTypeCode::Date
            | FieldTypeCode::NewDate
            | FieldTypeCode::Datetime
            | FieldTypeCode::Timestamp
            | FieldTypeCode::Duration
            | FieldTypeCode::Enum
    )
}

/// Go `isSupportedFullTextColumnType`.
pub(crate) fn is_supported_full_text_column_type(field_type: &tidb_datatype::FieldType) -> bool {
    is_full_text_string_column_type(field_type)
        || is_full_text_exact_native_column_type(field_type.code())
}

fn unsupported_add_columnar_index(message: String) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen_by_args(&[message.into()]),
    )
}

/// Go `checkFullTextParserColumnType` (dcce6845eaa): whether `parser_type`
/// can index `col`.
pub fn check_full_text_parser_column_type(
    col: &tidb_model::ColumnInfo,
    parser_type: &str,
) -> Result<(), MysqlError> {
    use tidb_model::index::{full_text_parser_sql_name, full_text_parser_type};
    let field_type = &col.field_type;
    let sql_name = full_text_parser_sql_name(parser_type);
    match parser_type {
        full_text_parser_type::EXACT_VALUE_V1 => {
            if is_full_text_text_column_type(field_type)
                || is_full_text_exact_native_column_type(field_type.code())
            {
                return Ok(());
            }
            Err(unsupported_add_columnar_index(format!(
                "fulltext parser {sql_name} does not support column {} of type {field_type}",
                col.name.original()
            )))
        }
        // These parsers predate column-level parser definitions and were
        // also accepted on binary string columns. Keep that behavior so SHOW
        // CREATE output of existing tables can be replayed.
        full_text_parser_type::STANDARD_V1 | full_text_parser_type::MULTILINGUAL_V1 => {
            if is_full_text_string_column_type(field_type) {
                return Ok(());
            }
            Err(unsupported_add_columnar_index(format!(
                "fulltext parser {sql_name} can only be used on a string-like column, but column {} has type {field_type}",
                col.name.original()
            )))
        }
        full_text_parser_type::NGRAM_V1 | full_text_parser_type::PATH_HIERARCHY_V1 => {
            if is_full_text_text_column_type(field_type) {
                return Ok(());
            }
            Err(unsupported_add_columnar_index(format!(
                "fulltext parser {sql_name} can only be used on a non-binary string-like column, but column {} has type {field_type}",
                col.name.original()
            )))
        }
        _ => Err(unsupported_add_columnar_index(format!(
            "unknown fulltext parser {parser_type} for column {}",
            col.name.original()
        ))),
    }
}

/// Go `maxFullTextNgramGram`.
const MAX_FULL_TEXT_NGRAM_GRAM: u64 = 5;

/// Go `buildFullTextIndexFieldOption`.
pub(crate) fn build_full_text_index_field_option(
    parser: &tidb_ast::FullTextParserSpec,
) -> Result<tidb_model::index::FullTextIndexFieldOption, MysqlError> {
    use tidb_model::index::full_text_parser_type;
    let mut field_option = tidb_model::index::FullTextIndexFieldOption {
        analyzer_type: parser.parser_type.clone(),
        enable_bm25: true,
        ..Default::default()
    };
    parser.validate_params().map_err(unsupported_add_columnar_index)?;
    match parser.parser_type.as_str() {
        full_text_parser_type::NGRAM_V1 => {
            field_option.ngram = Some(Box::new(build_full_text_ngram_option(parser.ngram.as_ref())?));
        }
        full_text_parser_type::PATH_HIERARCHY_V1 => {
            field_option.path_hierarchy =
                Some(Box::new(build_full_text_path_hierarchy_option(parser.path_hierarchy.as_ref())?));
        }
        // These parsers accept no parameters.
        full_text_parser_type::STANDARD_V1
        | full_text_parser_type::MULTILINGUAL_V1
        | full_text_parser_type::EXACT_VALUE_V1 => {}
        _ => {
            return Err(unsupported_add_columnar_index(
                "fulltext index must specify a valid parser".to_owned(),
            ))
        }
    }
    Ok(field_option)
}

/// Go `buildFullTextNgramOption`.
fn build_full_text_ngram_option(
    params: Option<&tidb_ast::FullTextNgramParserParams>,
) -> Result<tidb_model::index::FullTextNgramOption, MysqlError> {
    let mut option = tidb_model::index::FullTextNgramOption {
        min_gram: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_MIN_GRAM,
        max_gram: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_MAX_GRAM,
        granularity: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_GRANULARITY.to_owned(),
        lower_case: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_LOWER_CASE,
    };
    let Some(params) = params else {
        return Ok(option);
    };
    option.min_gram = params.min_gram.unwrap_or(option.min_gram);
    option.max_gram = params.max_gram.unwrap_or(option.max_gram);
    if let Some(name) = &params.granularity {
        option.granularity = tidb_model::index::get_full_text_ngram_granularity_by_sql_name(name)
            .ok_or_else(|| unsupported_add_columnar_index("GRANULARITY must be 'word' or 'char'".to_owned()))?
            .to_owned();
    }
    option.lower_case = params.lower_case.unwrap_or(option.lower_case);
    validate_full_text_ngram_option(&option)?;
    Ok(option)
}

/// Go `buildFullTextPathHierarchyOption`.
fn build_full_text_path_hierarchy_option(
    params: Option<&tidb_ast::FullTextPathHierarchyParserParams>,
) -> Result<tidb_model::index::FullTextPathHierarchyOption, MysqlError> {
    let delimiter = params
        .and_then(|params| params.delimiter.as_deref())
        .unwrap_or(tidb_model::index::DEFAULT_FULL_TEXT_PATH_HIERARCHY_DELIMITER);
    if delimiter.is_empty() {
        return Err(unsupported_add_columnar_index("DELIMITER must not be empty".to_owned()));
    }
    Ok(tidb_model::index::FullTextPathHierarchyOption {
        delimiter: delimiter.to_owned(),
    })
}

/// Go `validateFullTextNgramOption`.
fn validate_full_text_ngram_option(
    option: &tidb_model::index::FullTextNgramOption,
) -> Result<(), MysqlError> {
    if option.min_gram < 2 {
        return Err(unsupported_add_columnar_index(
            "MIN_GRAM must be greater than or equal to 2".to_owned(),
        ));
    }
    if option.max_gram < option.min_gram {
        return Err(unsupported_add_columnar_index(
            "MAX_GRAM must be greater than or equal to MIN_GRAM".to_owned(),
        ));
    }
    if option.max_gram > MAX_FULL_TEXT_NGRAM_GRAM {
        return Err(unsupported_add_columnar_index(format!(
            "MAX_GRAM must be less than or equal to {MAX_FULL_TEXT_NGRAM_GRAM}"
        )));
    }
    Ok(())
}
