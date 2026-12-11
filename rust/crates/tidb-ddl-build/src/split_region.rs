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

//! Go `pkg/ddl/split_region.go`'s region split POLICIES
//! (`normalizeSplitPolicy`): the `SPLIT [PRIMARY KEY | INDEX name] BETWEEN
//! (...) AND (...) REGIONS n` clauses of CREATE TABLE and ALTER TABLE,
//! recorded on the table (`TableInfo.TableSplitPolicy`) or on an index
//! (`IndexInfo.RegionSplitPolicy`) and printed back by SHOW CREATE TABLE.

use tidb_terror::MysqlError;

use tidb_expr::EvalErrorSql;
use tidb_hack::GoToLower;
use tidb_model::RegionSplitPolicy;

/// Which keyspace a split clause names.
#[derive(Clone, Copy, Debug)]
pub enum SplitPolicyTarget<'a> {
    /// The table's record keyspace (`TableLevel`).
    Table,
    /// `SPLIT PRIMARY KEY`.
    PrimaryKey,
    /// `SPLIT INDEX name`.
    Index(&'a str),
}

/// Go `normalizeSplitPolicy`: validates one clause against `tb_info` and
/// returns the lower-cased index name it targets (`""` for the table) with
/// the policy to record. Each bound is built, evaluated and converted to the
/// column it bounds in a detached strict context (fa3d56e6c65), then stored
/// as its restored SQL text beside the session's zone (`location`), in which
/// it is applied later.
pub fn normalize_split_policy(
    target: SplitPolicyTarget<'_>,
    option: &tidb_ast::SplitOption,
    tb_info: &tidb_model::TableInfo,
    location: &tidb_datatype::SessionTimeZone,
) -> Result<(String, RegionSplitPolicy), MysqlError> {
    let primary_name = "primary";
    let (index_name, primary_key) = match target {
        SplitPolicyTarget::Table => (String::new(), false),
        SplitPolicyTarget::PrimaryKey => (primary_name.to_owned(), true),
        SplitPolicyTarget::Index(name) => {
            let name = name.go_to_lower();
            let primary_key = name == primary_name;
            (name, primary_key)
        }
    };
    let table_level = matches!(target, SplitPolicyTarget::Table);
    if tb_info.has_clustered_index() && primary_key {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_FORBIDDEN_DDL
                .gen_with_stack_by_args(&["SPLIT PRIMARY is only for non-clustered table".into()]),
        ));
    }
    let (lower, upper, regions) = match option {
        tidb_ast::SplitOption::Between {
            lower,
            upper,
            regions,
        } => (lower.as_slice(), upper.as_slice(), *regions),
        // The BY form carries no region count.
        tidb_ast::SplitOption::By(_) => (&[][..], &[][..], 0),
    };
    if regions < 1 {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_FORBIDDEN_DDL.gen_with_stack_by_args(&[
                "SPLIT REGION number must not be zero or negative".into(),
            ]),
        ));
    }
    // Resolve the columns the bound values are compared against so they can
    // be converted to the same types as the one-shot `SPLIT TABLE` / `SPLIT
    // INDEX` statements.
    let bound_cols = if table_level {
        tidb_util_regionsplit::get_handle_column_infos(tb_info)
    } else {
        let Some(idx) = tb_info.find_index_by_name(&index_name) else {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX
                    .gen_with_stack_by_args(&[index_name.into()]),
            ));
        };
        let idx = idx.read();
        split_policy_index_columns(tb_info, &idx)
    };
    if bound_cols.len() != upper.len() || bound_cols.len() != lower.len() {
        return Err(MysqlError::from_terror(
            &tidb_exeerrors::ERR_INVALID_SPLIT_REGION_RANGES.gen_with_stack_by_args(&[
                "length of index columns and split values differ".into(),
            ]),
        ));
    }
    let loc = timeutil_location(location);
    let expr_ctx = split_policy_expr_ctx(&loc);
    let policy = RegionSplitPolicy {
        lower: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(normalize_split_policy_bounds(
            &expr_ctx,
            location,
            lower,
            &bound_cols,
            table_level,
        )?),
        upper: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(normalize_split_policy_bounds(
            &expr_ctx,
            location,
            upper,
            &bound_cols,
            table_level,
        )?),
        regions,
        time_zone: tidb_timeutil::zone_name(&loc),
    };
    Ok((index_name, policy))
}

/// Go `normalizeSplitPolicyBounds`: builds and evaluates each bound
/// (`BuildSimpleExpr` + `Eval`), converts it to its column's type, refuses a
/// NULL table bound, and keeps its `format.DefaultRestoreFlags` text.
fn normalize_split_policy_bounds(
    expr_ctx: &tidb_exprstatic::EvalContext,
    location: &tidb_datatype::SessionTimeZone,
    exprs: &[tidb_ast::Expr],
    bound_cols: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
    reject_null: bool,
) -> Result<Vec<String>, MysqlError> {
    exprs
        .iter()
        .zip(bound_cols)
        .map(|(expr, bound_col)| {
            let built = tidb_expr::simple_expr::build_simple_expr(
                &NoColumns(location.clone()),
                expr,
                &tidb_expr::simple_expr::BuildOptions::default(),
            )
            .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?;
            let value = built
                .eval(expr_ctx, tidb_chunk::row::Row::empty())
                .map_err(|error| error.to_mysql_error())?;
            // Convert with a detached strict context so an unconvertible
            // bound is rejected here instead of being stored and skipped when
            // the policy is applied later.
            let bound_col = bound_col.read();
            let converted = convert_in(expr_ctx, location, &value, &bound_col)?;
            if reject_null && converted.is_null() {
                return Err(MysqlError::from_terror(
                    &tidb_plannererrors::ERR_BAD_NULL.gen_with_stack_by_args(&[bound_col
                        .name
                        .original()
                        .to_owned()
                        .into()]),
                ));
            }
            Ok(expr.restore_with_flags(tidb_parser_format::RestoreFlags::DEFAULT))
        })
        .collect()
}

/// Go `regionsplit.ConvertValueToColumnType` under `expr_ctx`'s type flags.
fn convert_in(
    expr_ctx: &tidb_exprstatic::EvalContext,
    location: &tidb_datatype::SessionTimeZone,
    value: &tidb_datatype::Datum,
    col: &tidb_model::ColumnInfo,
) -> Result<tidb_datatype::Datum, MysqlError> {
    let context = tidb_datatype::ConversionContext::new(
        expr_ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(location),
        &tidb_context::IGNORE_CONVERSION_WARNINGS,
    );
    tidb_util_regionsplit::convert_value_to_column_type(value, col, &context, location)
}

/// Go `parseValuesToDatums`: evaluates the persisted bound expressions and
/// converts the results to the target column types, as the one-shot `SPLIT
/// TABLE` / `SPLIT INDEX` statements do. A bound count that differs from
/// the columns' is a malformed policy, whose values stay unconverted.
///
/// # Errors
///
/// A bound that does not parse, evaluate or convert.
pub fn parse_values_to_datums(
    location: &tidb_datatype::SessionTimeZone,
    values: &[String],
    cols: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
) -> Result<Vec<tidb_datatype::Datum>, MysqlError> {
    let expr_ctx = split_policy_expr_ctx(&timeutil_location(location));
    let convert = cols.len() == values.len();
    values
        .iter()
        .enumerate()
        .map(|(i, val)| {
            let parsed = tidb_model::generated_expr::parse_expression(val)
                .map_err(|error| MysqlError::unknown(format!("{error:?}")))?;
            let built = tidb_expr::simple_expr::build_simple_expr(
                &NoColumns(location.clone()),
                &parsed,
                &tidb_expr::simple_expr::BuildOptions::default(),
            )
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
            let datum = built
                .eval(&expr_ctx, tidb_chunk::row::Row::empty())
                .map_err(|error| error.to_mysql_error())?;
            if convert {
                return convert_in(&expr_ctx, location, &datum, &cols[i].read());
            }
            Ok(datum)
        })
        .collect()
}

/// Go `checkSplitPolicyBoundsNotNull`.
///
/// # Errors
///
/// `ErrBadNull` naming the first NULL bound's column.
pub fn check_split_policy_bounds_not_null(
    values: &[tidb_datatype::Datum],
    bound_cols: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
) -> Result<(), MysqlError> {
    let Some(i) = values.iter().position(tidb_datatype::Datum::is_null) else {
        return Ok(());
    };
    let column_name = bound_cols
        .get(i)
        .map(|col| col.read().name.original().to_owned())
        .unwrap_or_default();
    Err(MysqlError::from_terror(
        &tidb_plannererrors::ERR_BAD_NULL.gen_with_stack_by_args(&[column_name.into()]),
    ))
}

/// Go `splitPolicyExprCtx`: deterministic defaults in the policy's zone,
/// independent of the applying session, under Go's strict flags with
/// one-shot SPLIT's negative-to-unsigned conversion.
fn split_policy_expr_ctx(loc: &tidb_timeutil::TimeZone) -> tidb_exprstatic::EvalContext {
    tidb_exprstatic::EvalContext::new([
        tidb_exprstatic::evalctx::with_location(loc.clone()),
        tidb_exprstatic::evalctx::with_type_flags(
            tidb_datatype::STRICT_FLAGS.with_allow_negative_to_unsigned(true),
        ),
    ])
}

/// Go `splitPolicyApplyCtx`'s zone: the policy's own, or the applying
/// session's for a policy stored before the zone was persisted.
///
/// # Errors
///
/// A stored zone that no longer parses.
pub fn split_policy_apply_zone(
    session_zone: &tidb_datatype::SessionTimeZone,
    time_zone: &str,
) -> Result<tidb_datatype::SessionTimeZone, MysqlError> {
    if time_zone.is_empty() {
        return Ok(session_zone.clone());
    }
    let parsed = tidb_timeutil::parse_time_zone(time_zone)
        .map_err(|error| MysqlError::from_terror(&error))?;
    Ok(match parsed {
        tidb_timeutil::TimeZone::Local => tidb_datatype::SessionTimeZone::Local,
        tidb_timeutil::TimeZone::Named(zone) => tidb_datatype::SessionTimeZone::Named(zone),
        tidb_timeutil::TimeZone::Fixed { name, offset_secs } => {
            tidb_datatype::SessionTimeZone::Fixed { name, offset_secs }
        }
    })
}

/// Go `*time.Location` of a session zone.
fn timeutil_location(zone: &tidb_datatype::SessionTimeZone) -> tidb_timeutil::TimeZone {
    match zone {
        tidb_datatype::SessionTimeZone::Local => tidb_timeutil::TimeZone::Local,
        tidb_datatype::SessionTimeZone::Named(zone) => tidb_timeutil::TimeZone::Named(*zone),
        tidb_datatype::SessionTimeZone::Fixed { name, offset_secs } => {
            tidb_timeutil::TimeZone::Fixed {
                name: name.clone(),
                offset_secs: *offset_secs,
            }
        }
    }
}

/// Go `splitPolicyIndexColumns`: the columns an index split policy bound is
/// compared against.
#[must_use]
pub fn split_policy_index_columns(
    tb_info: &tidb_model::TableInfo,
    index_info: &tidb_model::IndexInfo,
) -> Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> {
    index_info
        .columns
        .iter_deref()
        .filter_map(|idx_col| tb_info.columns.get(idx_col.read().offset as usize))
        .collect()
}

/// The empty column scope Go's DDL expression context gives a split bound.
struct NoColumns(tidb_datatype::SessionTimeZone);

impl tidb_expr::column_resolver::ColumnResolver for NoColumns {
    fn resolve(&self, _path: &[String]) -> Option<(usize, tidb_datatype::FieldType, i64)> {
        None
    }
    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.0.clone()
    }
}
