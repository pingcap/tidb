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

//! Go `pkg/util/regionsplit` (`split_handle.go`): the split keys a table's
//! or an index's region split policy produces, shared by the planner's
//! `SPLIT` value conversion and the DDL that applies persisted policies.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_datatype::{ConversionContext, Datum, SessionTimeZone};
use tidb_model::{ColumnInfo, GoShared, IndexInfo, TableInfo};
use tidb_tablecodec::table_key::{
    encode_record_key, encode_table_index_prefix, gen_table_record_prefix, RecordHandle,
};
use tidb_terror::{MysqlError, TerrorError};

/// Go `MinRegionStepValue`: the minimum step.
pub const MIN_REGION_STEP_VALUE: i64 = 1000;

/// Go `GetHandleColumnInfos`: the columns used to encode a table handle.
#[must_use]
pub fn get_handle_column_infos(tb_info: &TableInfo) -> Vec<GoShared<ColumnInfo>> {
    if tb_info.pk_is_handle {
        return tb_info.get_pk_col_info().into_iter().collect();
    }
    if tb_info.is_common_handle {
        let Some(pk_idx) = tidb_table::tables::scan_from_infos::find_primary_index(tb_info) else {
            return Vec::new();
        };
        let pk_idx = pk_idx.read();
        return pk_idx
            .columns
            .iter_deref()
            .filter_map(|idx_col| tb_info.columns.get(idx_col.read().offset as usize))
            .collect();
    }
    vec![GoShared::new(ColumnInfo::new_extra_handle_col_info())]
}

/// Go `ConvertValueToColumnType`: converts `value` to the column's type and
/// normalizes the conversion errors region split statements and policies
/// report.
///
/// # Errors
///
/// The conversion's error; a truncation (`ErrTruncated`,
/// `ErrTruncatedWrongVal`, `ErrBadNumber`) as Go's `Incorrect value`.
pub fn convert_value_to_column_type(
    value: &Datum,
    col: &ColumnInfo,
    type_ctx: &ConversionContext<'_>,
    zone: &SessionTimeZone,
) -> Result<Datum, MysqlError> {
    let converted = value
        .convert_to_in_context(&col.field_type, type_ctx, zone)
        .map_err(|error| MysqlError::unknown(error.to_string()))?;
    let Some(error) = converted.error else {
        return Ok(converted.value);
    };
    let reported = error.to_sql_error();
    if !matches!(
        reported.code,
        tidb_errno::errcode::WarnDataTruncated
            | tidb_errno::errcode::ErrTruncatedWrongValue
            | tidb_errno::errcode::ErrBadNumber
    ) {
        return Err(MysqlError::from_sql_error(reported));
    }
    let Ok(val_str) = value.sql_string() else {
        return Err(MysqlError::from_sql_error(reported));
    };
    Err(MysqlError::from_terror(
        &tidb_datatype::types_errors::ERR_TRUNCATED.gen_with_stack(format!(
            "Incorrect value: '{}' for column '{}'",
            val_str.chars().take(128).collect::<String>(),
            col.name.original().chars().take(192).collect::<String>()
        )),
    ))
}

/// Go `Datum.GetInt64` / `GetUint64`: an integer datum's 64 bits.
fn int64_bits(value: &Datum) -> u64 {
    match value {
        Datum::Int(value) => *value as u64,
        Datum::UInt(value) => *value,
        _ => 0,
    }
}

fn split_range_err(split_range_error: &TerrorError, message: String) -> MysqlError {
    MysqlError::from_terror(&split_range_error.gen_with_stack_by_args(&[message.into()]))
}

/// Go `calculateIntBoundValue`: the lower handle and the step for an int
/// handle split, compared and divided as unsigned for an UNSIGNED primary
/// key handle.
fn calculate_int_bound_value(
    tb_info: &TableInfo,
    lower: &[Datum],
    upper: &[Datum],
    num: usize,
    split_range_error: &TerrorError,
) -> Result<(i64, i64), MysqlError> {
    let is_unsigned = tb_info.pk_is_handle
        && tb_info
            .get_pk_col_info()
            .is_some_and(|pk_col| tidb_mysql::has_unsigned_flag(pk_col.read().get_flag() as usize));
    let lower_bits = lower.first().map_or(0, int64_bits);
    let upper_bits = upper.first().map_or(0, int64_bits);
    let (lower_value, step) = if is_unsigned {
        if upper_bits <= lower_bits {
            return Err(split_range_err(
                split_range_error,
                format!("lower value {lower_bits} should less than the upper value {upper_bits}"),
            ));
        }
        (
            lower_bits as i64,
            ((upper_bits - lower_bits) / num as u64) as i64,
        )
    } else {
        let (lower_record_id, upper_record_id) = (lower_bits as i64, upper_bits as i64);
        if upper_record_id <= lower_record_id {
            return Err(split_range_err(
                split_range_error,
                format!("lower value {lower_record_id} should less than the upper value {upper_record_id}"),
            ));
        }
        (
            lower_record_id,
            (upper_record_id.wrapping_sub(lower_record_id) as u64 / num as u64) as i64,
        )
    };
    if step < MIN_REGION_STEP_VALUE {
        return Err(split_range_err(
            split_range_error,
            format!(
                "the region size is too small, expected at least {MIN_REGION_STEP_VALUE}, but got {step}"
            ),
        ));
    }
    Ok((lower_value, step))
}

/// Go `SplitHandleCols` as `BuildHandleColsForSplit` builds it: an int
/// handle, or the table's common handle.
pub enum SplitHandleCols {
    /// Go `intHandleCols`.
    Int,
    /// Go `commonHandleCols`: the table, which truncates and encodes the
    /// primary key's values.
    Common(Box<tidb_table::tables::TableCommon>),
}

impl SplitHandleCols {
    /// Go `BuildHandleByDatums`.
    ///
    /// # Errors
    ///
    /// The common handle's encoding error.
    pub fn build_handle_by_datums(
        &self,
        zone: &SessionTimeZone,
        row: &[Datum],
    ) -> Result<RecordHandle, MysqlError> {
        match self {
            Self::Int => Ok(RecordHandle::Int(row.first().map_or(0, int64_bits) as i64)),
            Self::Common(table) => match table
                .common_handle_of_values(row, zone)
                .map_err(|error| MysqlError::unknown(format!("{error:?}")))?
            {
                tidb_table::tables::TableHandle::Common(bytes) => Ok(RecordHandle::Common(bytes)),
                tidb_table::tables::TableHandle::Int(value) => Ok(RecordHandle::Int(value)),
            },
        }
    }

    /// Go `IsInt`.
    #[must_use]
    pub fn is_int(&self) -> bool {
        matches!(self, Self::Int)
    }
}

/// Go `BuildHandleColsForSplit`.
///
/// # Errors
///
/// A common-handle table whose metadata does not build a table.
pub fn build_handle_cols_for_split(tb_info: &TableInfo) -> Result<SplitHandleCols, MysqlError> {
    if !tb_info.is_common_handle {
        return Ok(SplitHandleCols::Int);
    }
    tidb_table::table_from_meta::table_from_meta(
        tb_info,
        &tidb_table::table_from_meta::AutoIdSource::Unavailable,
    )
    .map(|table| SplitHandleCols::Common(Box::new(table)))
    .map_err(MysqlError::unknown)
}

fn handle_bytes(handle: &RecordHandle) -> &[u8] {
    match handle {
        RecordHandle::Common(bytes) => bytes,
        _ => &[],
    }
}

/// Go `GetSplitTableKeys`: the split keys of a table's record data, after
/// `keys`.
///
/// # Errors
///
/// `split_range_error` for empty or too small ranges, or an encoding error.
#[allow(clippy::too_many_arguments)]
pub fn get_split_table_keys(
    zone: &SessionTimeZone,
    tb_info: &TableInfo,
    handle_cols: &SplitHandleCols,
    physical_id: i64,
    lower: &[Datum],
    upper: &[Datum],
    num: usize,
    mut keys: Vec<Vec<u8>>,
    split_range_error: &TerrorError,
) -> Result<Vec<Vec<u8>>, MysqlError> {
    let record_prefix = gen_table_record_prefix(physical_id);
    // Split a separate region for index.
    let contains_index =
        !tb_info.indices.is_empty() && !(tb_info.is_common_handle && tb_info.indices.len() == 1);
    if contains_index {
        keys.push(record_prefix.clone());
    }
    if handle_cols.is_int() {
        let (low, step) = calculate_int_bound_value(tb_info, lower, upper, num, split_range_error)?;
        let mut record_id = low;
        for _ in 1..num {
            record_id = record_id.wrapping_add(step);
            keys.push(encode_record_key(
                &record_prefix,
                &RecordHandle::Int(record_id),
            ));
        }
        return Ok(keys);
    }
    // For common handle
    let lower_handle = handle_cols.build_handle_by_datums(zone, lower)?;
    let upper_handle = handle_cols.build_handle_by_datums(zone, upper)?;
    if handle_bytes(&lower_handle) >= handle_bytes(&upper_handle) {
        return Err(split_range_err(
            split_range_error,
            format!(
                "Split table `{}` region lower value {} should less than the upper value {}",
                tb_info.name.original(),
                datum_slice_to_string(lower),
                datum_slice_to_string(upper)
            ),
        ));
    }
    let low = encode_record_key(&record_prefix, &lower_handle);
    let up = encode_record_key(&record_prefix, &upper_handle);
    tidb_util::split::get_values_list(&low, &up, num, &mut keys);
    Ok(keys)
}

/// Go `GetSplitIdxPhysicalStartAndOtherIdxKeys`: the index's start key
/// (unless it is the first index, whose start would only cut off the useless
/// `[t{id}, t{id}_i1)`) and its end key, after `keys`.
pub fn get_split_idx_physical_start_and_other_idx_keys(
    tb_info: &TableInfo,
    index_info: &IndexInfo,
    physical_id: i64,
    keys: &mut Vec<Vec<u8>>,
) {
    if tb_info
        .indices
        .iter_deref()
        .next()
        .is_some_and(|first| first.read().id != index_info.id)
    {
        keys.push(encode_table_index_prefix(physical_id, index_info.id));
    }
    keys.push(encode_table_index_prefix(physical_id, index_info.id + 1));
}

/// Go `GetSplitIndexKeys`: the split keys of an index, after `keys`.
///
/// # Errors
///
/// `split_range_error` for an empty range, or an encoding error.
#[allow(clippy::too_many_arguments)]
pub fn get_split_index_keys(
    zone: &SessionTimeZone,
    tb_info: &TableInfo,
    index_info: &GoShared<IndexInfo>,
    physical_id: i64,
    lower: &[Datum],
    upper: &[Datum],
    num: usize,
    keys: Vec<Vec<u8>>,
    split_range_error: &TerrorError,
) -> Result<Vec<Vec<u8>>, MysqlError> {
    let mut new_keys = keys;
    get_split_idx_physical_start_and_other_idx_keys(
        tb_info,
        &index_info.read(),
        physical_id,
        &mut new_keys,
    );
    let table = tidb_table::table_from_meta::table_from_meta(
        tb_info,
        &tidb_table::table_from_meta::AutoIdSource::Unavailable,
    )
    .map_err(MysqlError::unknown)?;
    let index = tidb_table::table_from_meta::kv_index(index_info, table.deletable_columns())
        .map_err(MysqlError::unknown)?;
    let gen_index_key = |values: &[Datum]| {
        // Go `GenIndexKey` with `kv.IntHandle(math.MinInt64)`, which does not
        // affect the split point.
        table
            .split_index_key(&index, values.to_vec(), physical_id, zone)
            .map_err(|error| MysqlError::unknown(format!("{error:?}")))
    };
    let lower_idx_key = gen_index_key(lower)?;
    let upper_idx_key = gen_index_key(upper)?;
    if lower_idx_key >= upper_idx_key {
        return Err(split_range_err(
            split_range_error,
            format!(
                "Split index `{}` region lower value {} should less than the upper value {}",
                index_info.read().name,
                datum_slice_to_string(lower),
                datum_slice_to_string(upper)
            ),
        ));
    }
    tidb_util::split::get_values_list(&lower_idx_key, &upper_idx_key, num, &mut new_keys);
    Ok(new_keys)
}

/// Go `datumSliceToString`.
fn datum_slice_to_string(ds: &[Datum]) -> String {
    let mut parts = Vec::with_capacity(ds.len());
    for d in ds {
        match d.sql_string() {
            Ok(s) => parts.push(s),
            Err(_) => return format!("{ds:?}"),
        }
    }
    format!("({})", parts.join(","))
}
