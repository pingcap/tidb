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

//! The `SPLIT [REGION FOR] [PARTITION] TABLE ... [INDEX ...]` statement.
//!
//! Go plans it in `PlanBuilder.buildSplitRegion` (`pkg/planner/core/
//! planbuilder.go`), which validates the clause and converts every value to
//! its column's type, and runs it in `SplitTableRegionExec` /
//! `SplitIndexRegionExec` (`pkg/executor/split.go`) with the split-key
//! arithmetic of `pkg/util/regionsplit` and `util.GetValuesList`. The keys go
//! to the store's `SplitRegions`; the answer is how many regions they created
//! and the fraction that finished scattering.

use tidb_table::tables::TableCommon;
use tidb_table::tables::Index;
use crate::{DriverError, ExecError, MysqlError, StmtContext};
use tidb_tablecodec::table_key::encode_record_key;
use tidb_util_regionsplit::{
    build_handle_cols_for_split, get_split_idx_physical_start_and_other_idx_keys, get_split_index_keys,
    get_split_table_keys, SplitHandleCols,
};
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags, SessionTimeZone};
use tidb_hack::GoCaseCompare;
use tidb_log::{Field, Value};

/// Go `buildSplitRegionsSchema`: `TOTAL_SPLIT_REGION` and
/// `SCATTER_FINISH_RATIO`, both built by `buildColumnWithName`, which marks a
/// numeric column UNSIGNED and binary.
#[must_use]
pub fn build_split_regions_schema() -> Vec<(String, FieldType)> {
    let column = |code: FieldTypeCode, flen: i64| {
        let mut field_type = FieldType::new(code);
        field_type.set_flen(flen);
        field_type.add_flags(FieldTypeFlags::UNSIGNED);
        field_type.set_charset_name("binary");
        field_type.set_collation_name("binary");
        field_type
    };
    vec![
        (
            "TOTAL_SPLIT_REGION".to_owned(),
            column(FieldTypeCode::LongLong, 4),
        ),
        (
            "SCATTER_FINISH_RATIO".to_owned(),
            column(FieldTypeCode::Double, 8),
        ),
    ]
}

/// Go `checkScatterRegionFinishBackOff`: the backoff a region still gets
/// once the split's time budget is spent.
const CHECK_SCATTER_REGION_FINISH_BACKOFF: i64 = 50;

/// Plans and runs one SPLIT statement over `table`, answering Go's one row
/// (`appendSplitRegionResultToChunk`). `wait_finish` is
/// `@@tidb_wait_split_region_finish`: without it Go reports no region as
/// scattered; `timeout` is `@@tidb_wait_split_region_timeout`
/// (`GetSplitRegionTimeout`).
pub fn split_region(
    stmt: &tidb_ast::SplitRegionStmt,
    table: &TableCommon,
    catalog: &crate::SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &StmtContext,
    wait_finish: bool,
    timeout: std::time::Duration,
) -> Result<Vec<Datum>, DriverError> {
    let stored_name = table.name();
    let table_name = match stored_name.as_str() {
        "" => stmt.table.last().map_or("", |part| part.as_str()),
        name => name,
    };
    if table.is_temporary() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["split table".into()]),
        ));
    }
    if stmt.partition_syntax && table.partition().is_none() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    }
    let database = match &*stmt.table {
        [database, _] => database.as_str(),
        _ => current_db,
    };
    let meta = table.meta();
    let meta = meta.read();
    let converter = ValueConverter { catalog, current_db, table: (database, &meta), ctx };
    let zone = ctx.session_zone();
    let keys = match stmt.index.as_deref() {
        Some(index_name) if !index_name.is_empty() => {
            let (index, values) =
                plan_index_split(stmt, index_name, table, table_name, &converter)?;
            physical_ids(stmt, &meta)?.into_iter().try_fold(Vec::new(), |keys, physical_id| {
                index_split_keys(table, &meta, index, physical_id, &values, &zone, keys)
            })?
        }
        _ => {
            let values = plan_table_split(stmt, table, &converter)?;
            let handle_cols = build_handle_cols_for_split(&meta)?;
            physical_ids(stmt, &meta)?.into_iter().try_fold(Vec::new(), |keys, physical_id| {
                table_split_keys(&meta, &handle_cols, physical_id, &values, &zone, keys)
            })?
        }
    };
    // Go `SplitTableRegionExec.splitTableRegion` / `splitIndexRegion`: a
    // failed split is logged, and the regions it did create are reported.
    let start = std::time::Instant::now();
    let store = ctx.region_store();
    let call = statement_call(ctx);
    let (call, _cancel) = tidb_gocontext::Context::with_timeout(&call, timeout);
    let index = stmt.index.as_deref().filter(|index| !index.is_empty());
    // Go `splitTableRegion` splits as a DDL's internal request;
    // `splitIndexRegion` as the statement's own.
    let call = match index {
        Some(_) => call,
        None => tidb_kv::with_internal_source_type(&call, tidb_kv::INTERNAL_TXN_DDL),
    };
    let log_failure = |message: &str, region_id: Option<u64>, error: String| {
        let mut fields = Vec::with_capacity(4);
        fields.extend(region_id.map(|id| Field::new("regionID", Value::U64(id))));
        fields.push(Field::new("table", Value::Str(meta.name.lowercase().to_owned())));
        fields.extend(index.map(|index| Field::new("index", Value::Str(tidb_hack::go_to_lower(index).to_string()))));
        fields.push(Field::new("error", Value::Str(error)));
        tidb_logutil::bg_logger().warn(message, &fields);
    };
    let (region_ids, error) = store.split_regions(&call, keys, true, Some(table.table_id()));
    if let Some(error) = error {
        let message = if index.is_some() { "split table index region failed" } else { "split table region failed" };
        log_failure(message, None, error);
    }
    let regions = region_ids.len();
    let mut finished = 0;
    if regions > 0 && wait_finish {
        // Go `waitScatterRegionFinish`: each region waits for what remains of
        // the split's budget, or the short backoff once it is spent.
        for region_id in region_ids {
            let remain = if call.err().is_some() {
                CHECK_SCATTER_REGION_FINISH_BACKOFF
            } else {
                i64::try_from(timeout.saturating_sub(start.elapsed()).as_millis()).unwrap_or(i64::MAX)
            };
            match store.wait_scatter_region_finish(&call, region_id, remain) {
                Ok(()) => finished += 1,
                Err(error) => log_failure("wait scatter region failed", Some(region_id), error),
            }
        }
    }
    let ratio = if finished > 0 && regions > 0 {
        finished as f64 / regions as f64
    } else {
        0.0
    };
    Ok(vec![Datum::Int(regions as i64), Datum::Real(ratio)])
}

/// Go's `ctx` of the statement's executors: its cancel, and the values a
/// client call reads from it.
fn statement_call(ctx: &StmtContext) -> tidb_gocontext::Context {
    let call = ctx.statement_memory().execution_context();
    match ctx.statement_kv_context().and_then(|kv| kv.with(tidb_kv::StatementKvContext::trace_context)) {
        Some(trace) => tidb_gocontext::Context::with_value::<tidb_kv::TraceContextKey, _>(&call, trace),
        None => call,
    }
}

/// The converted values of one statement: Go `SplitRegion.ValueLists`, or its
/// `Lower`/`Upper`/`Num`.
enum SplitValues {
    Lists(Vec<Vec<Datum>>),
    Bounds {
        lower: Vec<Datum>,
        upper: Vec<Datum>,
        num: usize,
    },
}

/// Go `buildSplitIndexRegion`.
fn plan_index_split<'a>(
    stmt: &tidb_ast::SplitRegionStmt,
    index_name: &str,
    table: &'a TableCommon,
    table_name: &str,
    converter: &ValueConverter<'_>,
) -> Result<(&'a Index, SplitValues), DriverError> {
    let clustered = table.pk_handle_offset().is_some() || !table.common_handle_offsets().is_empty();
    if index_name.go_lower_eq("primary") && clustered {
        return Err(DriverError::Mysql(MysqlError::from_terror(
            &tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST.gen_with_stack(
                "unable to split clustered index, please split table instead.",
            ),
        )));
    }
    let index = table
        .indexes()
        .iter()
        .find(|index| index.read().name.original().go_lower_eq(index_name))
        .ok_or_else(|| {
            // Go `buildSplitIndexRegion`: `plannererrors.ErrKeyDoesNotExist`.
            DriverError::from(
                tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST.gen_with_stack_by_args(&[
                    index_name.to_owned().into(),
                    table_name.to_owned().into(),
                ]),
            )
        })?;
    let convert_tuple = |values: &[tidb_ast::Expr]| {
        values
            .iter()
            .zip(&index.column_offsets)
            .map(|(value, offset)| {
                let column = &table.columns()[*offset];
                converter.convert(value, &column.read())
            })
            .collect::<Result<Vec<_>, _>>()
    };
    match &stmt.option {
        tidb_ast::SplitOption::By(lists) => {
            let mut values = Vec::with_capacity(lists.len());
            for (position, list) in lists.iter().enumerate() {
                if list.len() > index.column_offsets.len() {
                    return Err(DriverError::from(
                        tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                            .gen_with_stack_by_args(&[(position + 1).into()]),
                    ));
                }
                values.push(convert_tuple(list)?);
            }
            Ok((index, SplitValues::Lists(values)))
        }
        tidb_ast::SplitOption::Between {
            lower,
            upper,
            regions,
        } => {
            let check_bound = |values: &[tidb_ast::Expr], which: &str| {
                if values.is_empty() {
                    return Err(unknown(format!(
                        "Split index `{}` region {which} value count should more than 0",
                        index.read().name
                    )));
                }
                if values.len() > index.column_offsets.len() {
                    return Err(unknown(format!(
                        "Split index `{}` region column count doesn't match value count at {which}",
                        index.read().name
                    )));
                }
                convert_tuple(values)
            };
            let lower = check_bound(lower, "lower")?;
            let upper = check_bound(upper, "upper")?;
            let num = checked_region_num(*regions, "index")?;
            Ok((index, SplitValues::Bounds { lower, upper, num }))
        }
    }
}

/// Go `buildSplitTableRegion` over `regionsplit.GetHandleColumnInfos`.
fn plan_table_split(
    stmt: &tidb_ast::SplitRegionStmt,
    table: &TableCommon,
    converter: &ValueConverter<'_>,
) -> Result<SplitValues, DriverError> {
    let handle_columns = tidb_util_regionsplit::get_handle_column_infos(&table.read_meta());
    // Go `convertValueListToData`: a value-count mismatch names the bound, or
    // the row by its ZERO-based position.
    let convert_list = |values: &[tidb_ast::Expr], mismatch: DriverError| {
        if values.len() != handle_columns.len() {
            return Err(mismatch);
        }
        values
            .iter()
            .zip(&handle_columns)
            .map(|(value, column)| {
                let column = column.read();
                let converted = converter.convert(value, &column)?;
                if converted.is_null() {
                    return Err(DriverError::from(
                        tidb_table::table_errors::ERR_COLUMN_CANT_NULL
                            .gen_with_stack_by_args(&[column.name.original().to_owned().into()]),
                    ));
                }
                Ok(converted)
            })
            .collect::<Result<Vec<_>, _>>()
    };
    match &stmt.option {
        tidb_ast::SplitOption::By(lists) => lists
            .iter()
            .enumerate()
            .map(|(position, list)| {
                convert_list(
                    list,
                    DriverError::from(
                        tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                            .gen_with_stack_by_args(&[position.into()]),
                    ),
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map(SplitValues::Lists),
        tidb_ast::SplitOption::Between {
            lower,
            upper,
            regions,
        } => {
            let count_error = |which: &str| {
                unknown(format!(
                    "Split table region {which} value count should be {}",
                    handle_columns.len()
                ))
            };
            let lower = convert_list(lower, count_error("lower"))?;
            let upper = convert_list(upper, count_error("upper"))?;
            let num = checked_region_num(*regions, "table")?;
            Ok(SplitValues::Bounds { lower, upper, num })
        }
    }
}

/// The `REGIONS n` checks both builders make after converting the bounds.
fn checked_region_num(regions: i64, what: &str) -> Result<usize, DriverError> {
    let max_split_region_num = tidb_config::config_tree::config::get_global_config().split_region_max_num as i64;
    if regions > max_split_region_num {
        return Err(unknown(format!(
            "Split {what} region num exceeded the limit {max_split_region_num}"
        )));
    }
    if regions < 1 {
        return Err(unknown(format!(
            "Split {what} region num should more than 0"
        )));
    }
    Ok(regions as usize)
}

/// The physical tables the executor splits: the table itself, every
/// partition, or the named ones.
fn physical_ids(
    stmt: &tidb_ast::SplitRegionStmt,
    tb_info: &tidb_model::TableInfo,
) -> Result<Vec<i64>, DriverError> {
    let Some(pi) = tb_info.get_partition_info() else {
        return Ok(vec![tb_info.id]);
    };
    if stmt.partitions.is_empty() {
        return Ok(pi.read().definitions.map_visible(|definition| definition.id));
    }
    stmt.partitions
        .iter()
        .map(|name| Ok(tidb_table::partition_routing::find_partition_by_name(tb_info, name)?))
        .collect()
}

/// Go `getSplitIdxPhysicalKeysFromValueList` and
/// `getSplitIdxPhysicalKeysFromBound`: `keys` with one physical table's after.
fn index_split_keys(
    table: &TableCommon,
    tb_info: &tidb_model::TableInfo,
    index: &Index,
    physical_id: i64,
    values: &SplitValues,
    zone: &SessionTimeZone,
    mut keys: Vec<Vec<u8>>,
) -> Result<Vec<Vec<u8>>, DriverError> {
    match values {
        SplitValues::Lists(lists) => {
            get_split_idx_physical_start_and_other_idx_keys(tb_info, &index.read(), physical_id, &mut keys);
            for list in lists {
                let key = table
                    .split_index_key(index, list.clone(), physical_id, zone)
                    .map_err(|error| DriverError::from(ExecError::from(error)))?;
                keys.push(key);
            }
            Ok(keys)
        }
        SplitValues::Bounds { lower, upper, num } => Ok(get_split_index_keys(
            zone,
            tb_info,
            &index.info,
            physical_id,
            lower,
            upper,
            *num,
            keys,
            &tidb_exeerrors::ERR_INVALID_SPLIT_REGION_RANGES,
        )?),
    }
}

/// Go `getSplitTablePhysicalKeysFromValueList` and
/// `getSplitTablePhysicalKeysFromBound`: `keys` with one physical table's after.
fn table_split_keys(
    tb_info: &tidb_model::TableInfo,
    handle_cols: &SplitHandleCols,
    physical_id: i64,
    values: &SplitValues,
    zone: &SessionTimeZone,
    mut keys: Vec<Vec<u8>>,
) -> Result<Vec<Vec<u8>>, DriverError> {
    match values {
        SplitValues::Lists(lists) => {
            let record_prefix = tidb_tablecodec::table_key::gen_table_record_prefix(physical_id);
            for list in lists {
                keys.push(encode_record_key(&record_prefix, &handle_cols.build_handle_by_datums(zone, list)?));
            }
            Ok(keys)
        }
        SplitValues::Bounds { lower, upper, num } => Ok(get_split_table_keys(
            zone,
            tb_info,
            handle_cols,
            physical_id,
            lower,
            upper,
            *num,
            keys,
            &tidb_exeerrors::ERR_INVALID_SPLIT_REGION_RANGES,
        )?),
    }
}

/// Go `PlanBuilder.convertValue` over the statement's table: a constant
/// expression, rewritten over the table's columns (Go's mock
/// `LogicalTableDual`, so a column reference is refused as not constant),
/// evaluated and converted to its column's type under the SPLIT statement's
/// strict type flags.
struct ValueConverter<'a> {
    catalog: &'a crate::SessionExtendedInfoSchema,
    current_db: &'a str,
    table: (&'a str, &'a tidb_model::TableInfo),
    ctx: &'a StmtContext,
}

impl ValueConverter<'_> {
    fn convert(&self, value: &tidb_ast::Expr, column: &tidb_model::ColumnInfo) -> Result<Datum, DriverError> {
        let built = crate::driver::planner_bridge::rewrite_statement_value(
            &crate::driver::planner_bridge::driver_hooks(self.catalog),
            value,
            self.table,
            self.catalog,
            self.current_db,
            self.ctx,
        )
        .map_err(crate::driver::planner_error_to_driver)?;
        if !matches!(built, tidb_expr::expression::Expression::Constant(_)) {
            return Err(unknown("Expect constant values".to_owned()));
        }
        let value = built
            .eval(self.ctx, tidb_chunk::row::Row::empty())
            .map_err(ExecError::Eval)?;
        // Go `ResetContextOfStmt` for a `SplitRegionStmt`: truncation is an
        // error, zero-in-date is ignored, invalid dates follow the mode.
        let flags = tidb_exprctx::Columns::type_flags(self.ctx)
            .with_ignore_truncate_err(false)
            .with_truncate_as_warning(false)
            .with_ignore_zero_in_date_err(true)
            .with_ignore_invalid_date_err(self.ctx.date_modes().allow_invalid_dates)
            .with_allow_negative_to_unsigned(true);
        let warnings = tidb_expr::constant::ConversionWarnings(self.ctx);
        let zone = self.ctx.session_zone();
        let context = tidb_datatype::ConversionContext::new(
            flags,
            tidb_datatype::ConversionLocation::from_time_zone(&zone),
            &warnings,
        );
        tidb_util_regionsplit::convert_value_to_column_type(&value, column, &context, &zone)
            .map_err(DriverError::Mysql)
    }
}

/// Go `errors.Errorf`: an unclassified error, 1105 on the wire.
fn unknown(message: String) -> DriverError {
    DriverError::Mysql(MysqlError::unknown(message))
}

#[cfg(test)]
mod tests {
    #[test]
    fn values_list_spaces_keys_over_the_bytes_after_the_common_prefix() {
        let mut keys = Vec::new();
        tidb_util::split::get_values_list(b"t\x00a", b"t\x00b", 2, &mut keys);
        // lower suffix "a" pads to 0x61000000_00000000, upper "b" to
        // 0x62ffffff_ffffffff; half the gap past the lower.
        let expected_value =
            0x6100_0000_0000_0000_u64 + (0x62ff_ffff_ffff_ffff_u64 - 0x6100_0000_0000_0000_u64) / 2;
        let mut expected = b"t\x00".to_vec();
        expected.extend_from_slice(&expected_value.to_be_bytes());
        assert_eq!(keys, vec![expected]);
    }
}
