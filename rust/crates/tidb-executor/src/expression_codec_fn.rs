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

//! Go `pkg/planner/core/expression_codec_fn.go` (`tidbCodecFuncHelper`):
//! the functions `planner/core`'s `init` sets as `expression`'s
//! `DecodeKeyFromString`, `EncodeRecordKeyFromRow` and
//! `EncodeIndexKeyFromRow`, which `TIDB_DECODE_KEY`,
//! `TIDB_ENCODE_RECORD_KEY` and `TIDB_ENCODE_INDEX_KEY` call.

use std::any::Any;

use tidb_datatype::{Datum, FieldType};
use tidb_exprctx::{Columns, EncodeKeyArgs, EncodeKeyError, EvalError};
use tidb_expropt::PrivilegeChecker;
use tidb_infoschema::table_source::LatestIndexSchema;
use tidb_infoschema::TableEntry;
use tidb_infoschema_context::MetaOnlyInfoSchema;
use tidb_table::tables::{TableCommon, TableHandle};

/// Go `planner/core`'s `init` (`core_init.go`) for the codec helpers: sets
/// `expression.DecodeKeyFromString`, `EncodeRecordKeyFromRow` and
/// `EncodeIndexKeyFromRow`. Go runs it when the binary loads; Rust runs it
/// once, before the first statement context is built.
pub(crate) fn init() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        tidb_expr::set_decode_key_from_string(decode_key_from_string);
        tidb_expr::set_encode_record_key_from_row(encode_key_from_row);
        tidb_expr::set_encode_index_key_from_row(encode_key_from_row);
    });
}

fn raw(message: impl Into<String>) -> EncodeKeyError {
    EncodeKeyError::Eval(EvalError::Raw(message.into()))
}

/// Go `tidbCodecFuncHelper.decodeKeyFromString`: the key decoded against the
/// infoschema, or the input with the decoding's warning.
fn decode_key_from_string(ctx: &dyn Columns, is_ver: &dyn MetaOnlyInfoSchema, input: &[u8]) -> Vec<u8> {
    // Go `isVer.(infoschema.InfoSchema)`.
    let Some(is) = (is_ver as &dyn Any).downcast_ref::<LatestIndexSchema>() else {
        ctx.append_warning(1105, "infoschema not found when decoding key");
        return input.to_vec();
    };
    match is.codec.decode(input, &ctx.time_zone()) {
        Ok(decoded) => decoded,
        Err(error) => {
            ctx.append_warning(error.code, &error.message);
            input.to_vec()
        }
    }
}

/// Go `encodeHandleFromRow` (no index) and `encodeIndexKeyFromRow`.
fn encode_key_from_row(
    ctx: &dyn Columns,
    checker: &dyn PrivilegeChecker,
    is_ver: &dyn MetaOnlyInfoSchema,
    args: &EncodeKeyArgs<'_>,
) -> Result<Vec<u8>, EncodeKeyError> {
    // Go `isVer.(infoschema.InfoSchema)`.
    let Some(is) = (is_ver as &dyn Any).downcast_ref::<LatestIndexSchema>() else {
        return Err(raw("interface conversion: the infoschema is not an infoschema.InfoSchema"));
    };
    let (entry, physical_id) = find_common_or_partitioned_table(checker, &is.codec, args.db, args.table)?;
    let TableEntry::Kv(tbl) = &*entry else {
        // A view or a sequence: no index and no common handle.
        return match (args.index, args.values.first()) {
            (Some(_), _) => Err(raw("index not found")),
            (None, handle) => Ok(record_key(physical_id, &TableHandle::Int(eval_int(ctx, handle)?))),
        };
    };
    let tbl: &TableCommon = tbl;
    let Some(idx_name) = args.index else {
        let record_id = build_handle(ctx, tbl, args.values)?;
        return Ok(record_key(physical_id, &record_id));
    };
    let tbl_info = tbl.meta();
    let tbl_info = tbl_info.read();
    let idx_name = idx_name.to_lowercase();
    let Some(idx_info) = tbl_info
        .indices
        .iter_deref()
        .find(|index| index.read().name.lowercase() == idx_name)
    else {
        return Err(raw("index not found"));
    };
    let idx_info = idx_info.read().clone();
    let pk_len = if tbl_info.is_common_handle { tbl.common_handle_offsets().len() } else { 1 };
    let idx_columns: Vec<_> = idx_info.columns.iter_deref().map(|column| column.read().clone()).collect();
    if idx_columns.len() + pk_len != args.values.len() {
        return Err(raw(format!(
            "column count mismatch, expected {} (index length + pk/rowid length), got {}",
            idx_columns.len() + pk_len,
            args.values.len()
        )));
    }
    let handle = build_handle(ctx, tbl, &args.values[idx_columns.len()..])?;
    let mut idx_dts = Vec::with_capacity(idx_columns.len());
    for (value, idx_col) in args.values.iter().zip(&idx_columns) {
        let col = tbl_info.columns.get(idx_col.offset as usize).expect("an index column's offset");
        let ft = col.read().field_type.clone();
        idx_dts.push(convert_to(ctx, value.clone(), &ft)?);
    }
    let zone = ctx.time_zone();
    tbl.gen_index_key(idx_info.id, idx_dts, Some(&handle), physical_id, &zone)
        .map(|(key, _)| key)
        .map_err(|error| raw(error.into_mysql_error().message))
}

/// Go `findCommonOrPartitionedTable`: the table (or the partition
/// `table(partition)` names) and its physical ID, after Go's any-privilege
/// check on the table. A view or a sequence is found too, by its own ID.
fn find_common_or_partitioned_table(
    checker: &dyn PrivilegeChecker,
    is: &crate::TidbDecodeKeySnapshot,
    db_name: &str,
    tbl_name: &str,
) -> Result<(std::sync::Arc<TableEntry>, i64), EncodeKeyError> {
    let (tbl_name, part_name) = extract_table_partition(tbl_name);
    let Some(entry) = is.table_by_name(db_name, tbl_name) else {
        return Err(EncodeKeyError::Eval(EvalError::Conversion(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[db_name.to_owned().into(), tbl_name.to_owned().into()]),
        )));
    };
    if !checker.request_verification(db_name, tbl_name, "", tidb_mysql::AllPrivMask) {
        // The arguments will be filled by caller.
        return Err(EncodeKeyError::SpecificAccessDenied);
    }
    let tbl = match &*entry {
        TableEntry::Kv(tbl) => tbl,
        TableEntry::View(_) | TableEntry::Sequence(_) if !part_name.is_empty() => {
            return Err(raw("not a partitioned table"));
        }
        TableEntry::View(view) => {
            let id = view.read().id;
            return Ok((entry, id));
        }
        TableEntry::Sequence(sequence) => {
            let id = sequence.id;
            return Ok((entry, id));
        }
    };
    let tbl_info = tbl.meta();
    let tbl_info = tbl_info.read();
    if !part_name.is_empty() {
        let Some(pi) = tbl_info.get_partition_info() else {
            return Err(raw("not a partitioned table"));
        };
        // Go `tables.FindPartitionByName`.
        let part_name = part_name.to_lowercase();
        let pid = pi.read().definitions.snapshot().iter().find(|def| def.name.lowercase() == part_name).map(|def| def.id);
        return match pid {
            Some(pid) => Ok((std::sync::Arc::clone(&entry), pid)),
            None => Err(EncodeKeyError::Eval(EvalError::Conversion(
                tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                    .gen_with_stack_by_args(&[part_name.into(), tbl_info.name.original().to_owned().into()]),
            ))),
        };
    }
    let id = tbl_info.id;
    drop(tbl_info);
    Ok((entry, id))
}

/// Go `extractTablePartition`: `table(partition)`.
fn extract_table_partition(s: &str) -> (&str, &str) {
    let Some(start) = s.find('(') else {
        return (s, "");
    };
    match s.find(')') {
        Some(end) if end >= start => (&s[..start], &s[start + 1..end]),
        _ => (s, ""),
    }
}

/// Go `Constant.EvalInt` of the handle argument, 0 for NULL: a string or a bit
/// converts, and any other value that is not an integer gives its datum's
/// unset integer field.
fn eval_int(ctx: &dyn Columns, arg: Option<&Datum>) -> Result<i64, EncodeKeyError> {
    let Some(arg) = arg else {
        return Err(raw("pk column count mismatch, expected 1, got 0"));
    };
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let context = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    match arg {
        Datum::Int(value) => Ok(*value),
        Datum::UInt(value) => Ok(*value as i64),
        Datum::Real(value) => Ok(value.to_bits() as i64),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => match value.to_int_with_context(&context) {
            (integer, None) => Ok(integer as i64),
            (_, Some(error)) => Err(EncodeKeyError::Eval(EvalError::Conversion(error))),
        },
        Datum::String(_) | Datum::Bytes(_) | Datum::Enum(..) | Datum::Set(..) => {
            convert_to(ctx, arg.clone(), &FieldType::new(tidb_datatype::FieldTypeCode::LongLong)).map(|value| value.get_int64())
        }
        _ => Ok(0),
    }
}

/// Go `buildHandle`: the `_tidb_rowid` (or integer primary key), or the
/// clustered primary key's values converted to its columns' types.
fn build_handle(ctx: &dyn Columns, tbl: &TableCommon, pk_args: &[Datum]) -> Result<TableHandle, EncodeKeyError> {
    let tbl_info = tbl.meta();
    let tbl_info = tbl_info.read();
    if !tbl_info.is_common_handle {
        let Some(arg) = pk_args.first() else {
            return Err(raw("pk column count mismatch, expected 1, got 0"));
        };
        return Ok(TableHandle::Int(eval_int(ctx, Some(arg))?));
    }
    let offsets = tbl.common_handle_offsets();
    if offsets.len() != pk_args.len() {
        return Err(raw(format!("pk column count mismatch, expected {}, got {}", offsets.len(), pk_args.len())));
    }
    let mut pk_dts = Vec::with_capacity(offsets.len());
    for (arg, offset) in pk_args.iter().zip(offsets) {
        let ft = tbl.columns()[*offset].read().field_type.clone();
        pk_dts.push(convert_to(ctx, arg.clone(), &ft)?);
    }
    tbl.common_handle_from_values(&pk_dts, &ctx.time_zone()).map_err(|error| raw(error.into_mysql_error().message))
}

/// Go `tablecodec.EncodeRecordKey(tbl.RecordPrefix(), recordID)`.
fn record_key(physical_id: i64, handle: &TableHandle) -> Vec<u8> {
    let handle = match handle {
        TableHandle::Int(value) => tidb_tablecodec::table_key::RecordHandle::Int(*value),
        TableHandle::Common(bytes) => tidb_tablecodec::table_key::RecordHandle::Common(bytes.clone()),
    };
    tidb_tablecodec::table_key::encode_row_key_with_handle(physical_id, &handle)
}

/// Go `Datum.ConvertTo(ctx.TypeCtx(), ft)`.
fn convert_to(ctx: &dyn Columns, value: Datum, target: &FieldType) -> Result<Datum, EncodeKeyError> {
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let context = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let converted = value.convert_to_in_context(target, &context, &zone).map_err(|error| raw(error.to_string()))?;
    match converted.error {
        Some(error) => Err(EncodeKeyError::Eval(EvalError::Conversion(error))),
        None => Ok(converted.value),
    }
}
