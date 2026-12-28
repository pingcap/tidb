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

//! Go's RANGE INTERVAL partitioning (`pkg/ddl/partition.go`):
//! `generatePartitionDefinitionsFromInterval`, `GeneratePartDefsFromInterval`
//! and `comparePartitionDefinitions`. INTERVAL is syntactic sugar: it expands
//! into ordinary RANGE definitions, which the CREATE TABLE battery then
//! checks like written ones.

use crate::ddl_executor::general_unsupported_ddl as unsupported;
use std::borrow::Cow;

use tidb_ast::{Expr, PartitionDefinition, PartitionDefinitionClause, PartitionInterval, PartitionType, PartitionValue};
use tidb_datatype::{Datum, EvalType, FieldType};

use tidb_model::partition::PartitionInfo;
use tidb_model::table_info::TableInfo;
use tidb_mysql::consts::PartitionCountLimit;
use tidb_terror::MysqlError;

use crate::partition::{check_add_partition_too_many_partitions, collect_columns_type, find_column_by_name, is_part_expr_unsigned};


fn parse(text: &str) -> Result<Expr, MysqlError> {
    tidb_model::generated_expr::parse_expression(text).map_err(|error| {
        tidb_terror::MysqlError::from_terror(&tidb_util::misc::syntax_error(error.message))
    })
}

fn restore(expr: &Expr) -> String {
    expr.restore_with_flags(tidb_parser_format::RestoreFlags::DEFAULT)
}

fn eval(expr: &Expr, ctx: &tidb_metabuild::Context) -> Result<Datum, MysqlError> {
    tidb_table::partition_fold::eval_column_value(expr, ctx)
}

/// Go `Datum.ConvertTo` into the RANGE COLUMNS column, when there is one.
fn convert(
    value: Datum,
    column: Option<&FieldType>,
    ctx: &tidb_metabuild::Context,
) -> Result<Datum, MysqlError> {
    let Some(column) = column else {
        return Ok(value);
    };
    let zone = ctx.get_expr_ctx().get_eval_ctx().time_zone();
    value
        .convert_to_in_context(
            column,
            &tidb_datatype::ConversionContext::new(
                ctx.get_expr_ctx().get_eval_ctx().type_ctx_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&zone),
                &tidb_context::IGNORE_CONVERSION_WARNINGS,
            ),
            &zone,
        )
        .map_err(|error| error.to_string())
        .and_then(|converted| match converted.error {
            None => Ok(converted.value),
            Some(error) => Err(error.message().to_owned()),
        })
        .map_err(|error| tidb_terror::MysqlError::from_terror(&tidb_util::misc::syntax_error(error)))
}

fn compare(left: &Datum, right: &Datum) -> Result<std::cmp::Ordering, MysqlError> {
    tidb_expr::compare_datums_with_collation(left, right, tidb_charset::Collation::Binary).map_err(
        |error| {
            tidb_terror::MysqlError::from_terror(&tidb_util::misc::syntax_error(format!(
                "{error:?}"
            )))
        },
    )
}

fn value_string(value: &Datum) -> Result<String, MysqlError> {
    value.sql_string().map_err(|error| {
        tidb_terror::MysqlError::from_terror(&tidb_util::misc::syntax_error(format!(
            "{error:?}"
        )))
    })
}

/// Go `TimeUnitType.String()` for the units INTERVAL partitioning accepts;
/// `None` is `TimeUnitInvalid`, a plain integer step.
fn time_unit(unit: Option<&str>) -> Result<Option<&'static str>, MysqlError> {
    let Some(unit) = unit else {
        return Ok(None);
    };
    const UNITS: [&str; 8] = [
        "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND",
    ];
    UNITS
        .iter()
        .find(|candidate| candidate.eq_ignore_ascii_case(unit))
        .map(|unit| Some(*unit))
        .ok_or_else(|| {
            MysqlError::from_terror(
        &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
            .gen_with_stack_by_args(&["INTERVAL partitioning, only supports YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE and SECOND as time unit".into()]),
    )
        })
}

/// The type of the RANGE COLUMNS column, when the table has exactly one.
fn interval_column_type(tb_info: &TableInfo, missing: &str) -> Result<Option<FieldType>, MysqlError> {
    let columns = tb_info.partition.as_ref().map(|partition| partition.read().columns.snapshot());
    let Some([column]) = columns.as_deref() else {
        return Ok(None);
    };
    find_column_by_name(column.lowercase(), tb_info)
        .map(|column| Some(column.read().field_type.clone()))
        .ok_or_else(|| unsupported(missing))
}

/// Which INTERVAL statement generates the definitions
/// (`GeneratePartDefsFromInterval`'s `tp`).
pub enum IntervalStatement<'a> {
    /// CREATE TABLE / PARTITION BY: FIRST through LAST.
    Create,
    /// `ALTER TABLE ... FIRST PARTITION LESS THAN (expr)`.
    DropFirst(&'a Expr),
    /// `ALTER TABLE ... LAST PARTITION LESS THAN (expr)`.
    AddLast(&'a Expr),
}

/// Go `generatePartDefsFromInterval`: `definitions` followed by the RANGE
/// definitions from the start in INTERVAL steps up to and including the
/// statement's end value, named `P_LT_<bound>`.
pub fn generate_part_defs_from_interval(
    ctx: &tidb_metabuild::Context,
    statement: IntervalStatement<'_>,
    tb_info: &TableInfo,
    interval: &PartitionInterval,
    mut definitions: Vec<PartitionDefinition>,
) -> Result<Vec<PartitionDefinition>, MysqlError> {
    let step_text = restore(&interval.expr);
    let step_bytes = tidb_datatype::unwrap_from_single_quotes_ref(step_text.as_bytes());
    let step_value = String::from_utf8_lossy(&step_bytes);
    if !step_value.starts_with(|first: char| ('1'..='9').contains(&first)) {
        return Err(unsupported("INTERVAL, should be a positive number"));
    }
    let column = interval_column_type(tb_info, "INTERVAL COLUMNS partitioning: could not find partitioning column")?;
    let column = column.as_ref();
    let unit = time_unit(interval.unit.as_deref())?;
    let (Some(first), Some(last)) = (&interval.first_range_end, &interval.last_range_end) else {
        return Err(unsupported(FIRST_AND_LAST_REQUIRED));
    };
    let (start, last, skip_start) = match statement {
        IntervalStatement::Create => (first, last, false),
        IntervalStatement::DropFirst(end) => (first, end, false),
        IntervalStatement::AddLast(end) => (last, end, true),
    };
    let last_value = convert(eval(last, ctx)?, column, ctx)?;
    let start_text = restore(start);
    for ordinal in 0..PartitionCountLimit {
        let current = if ordinal == 0 {
            if skip_start {
                // The current LAST partition already exists.
                continue;
            }
            start.clone()
        } else {
            match unit {
                None => parse(&format!("({start_text}) + {ordinal} * ({step_text})"))?,
                Some(unit) => parse(&format!(
                    "DATE_ADD({start_text}, INTERVAL ({ordinal} * ({step_text})) {unit})"
                ))?,
            }
        };
        let value = convert(eval(&current, ctx)?, column, ctx)?;
        let order = compare(&value, &last_value)?;
        if order == std::cmp::Ordering::Greater {
            let mut message = format!(
                "INTERVAL: expr ({}) not matching FIRST + n INTERVALs ({start_text} + n * {step_value}",
                value_string(&last_value)?
            );
            if let Some(unit) = unit {
                message.push(' ');
                message.push_str(unit);
            }
            message.push(')');
            return Err(unsupported(message));
        }
        let text = value_string(&value)?;
        if text.is_empty() || text.starts_with('\'') {
            return Err(unsupported("INTERVAL partitioning: Error when generating partition values"));
        }
        let bound = if unit.is_some() {
            parse(&tidb_datatype::wrap_str_in_single_quotes(&text))?
        } else {
            parse(&text)?
        };
        definitions.push(PartitionDefinition {
            name: format!("P_LT_{text}"),
            clause: PartitionDefinitionClause::LessThan(vec![PartitionValue::Expr(bound)]),
            options: Vec::new(),
            sub_partitions: Vec::new(),
        });
        if order == std::cmp::Ordering::Equal {
            break;
        }
        if ordinal == PartitionCountLimit - 1 {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_TOO_MANY_PARTITIONS.gen_with_stack_by_args(&[]),
            ));
        }
    }
    let existing = tb_info.partition.as_ref().map_or(0, |partition| partition.read().definitions.len());
    check_add_partition_too_many_partitions((existing + definitions.len()) as u64)?;
    Ok(definitions)
}

/// Go `getLowerBoundInt` for one column.
fn lower_bound_int(column: &FieldType) -> i64 {
    if column.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED) {
        return 0;
    }
    tidb_datatype::integer_signed_lower_bound(column.code()).min(0)
}

const FIRST_AND_LAST_REQUIRED: &str =
    "INTERVAL partitioning, currently requires FIRST and LAST partitions to be defined";

/// Go `generatePartitionDefinitionsFromInterval`: the `written` definitions
/// of a clause without INTERVAL, and the INTERVAL expanded otherwise. Written
/// definitions beside an INTERVAL must match the generated ones and are kept
/// for their names; without any, the ones the table has must match.
pub fn generate_partition_definitions_from_interval<'a>(
    ctx: &tidb_metabuild::Context,
    interval: Option<&PartitionInterval>,
    written: &'a [PartitionDefinition],
    tb_info: &TableInfo,
) -> Result<Cow<'a, [PartitionDefinition]>, MysqlError> {
    let Some(interval) = interval else {
        return Ok(Cow::Borrowed(written));
    };
    let partition = tb_info.partition.as_ref().expect("the table is partitioned").read().clone();
    if partition.partition_type != PartitionType::RANGE {
        return Err(unsupported("INTERVAL partitioning, only allowed on RANGE partitioning"));
    }
    if partition.columns.len() > 1 {
        return Err(unsupported("INTERVAL partitioning, does not allow RANGE COLUMNS with more than one column"));
    }
    let column = interval_column_type(tb_info, "INTERVAL partitioning, could not find any RANGE COLUMNS")?;
    if column.as_ref().is_some_and(|column| !matches!(column.eval_type(), EvalType::Int | EvalType::Datetime)) {
        return Err(unsupported("INTERVAL partitioning, only supports Date, Datetime and INT types"));
    }
    let (Some(first), Some(last)) = (&interval.first_range_end, &interval.last_range_end) else {
        return Err(unsupported(FIRST_AND_LAST_REQUIRED));
    };
    let unit = time_unit(interval.unit.as_deref())?;
    let unsigned = column.is_none() && is_part_expr_unsigned(ctx, tb_info);
    if column.is_some() {
        for column in &collect_columns_type(tb_info)? {
            tidb_table::partition_fold::check_and_convert_column_value(first, column, ctx)?;
            tidb_table::partition_fold::check_and_convert_column_value(last, column, ctx)?;
        }
    } else {
        for (bound, name) in [(first, "FIRST PARTITION"), (last, "LAST PARTITION")] {
            tidb_table::partition_fold::partition_value_int(bound, name, unsigned, ctx)?;
        }
    }
    let less_than = |name: &str, value: PartitionValue| PartitionDefinition {
        name: name.to_owned(),
        clause: PartitionDefinitionClause::LessThan(vec![value]),
        options: Vec::new(),
        sub_partitions: Vec::new(),
    };
    let mut definitions = Vec::new();
    if interval.null_partition {
        let bound = if column.is_some() && unit.is_some() {
            parse("'0000-01-01'")?
        } else {
            let lowest = match &column {
                Some(column) => lower_bound_int(column),
                None if unsigned => 0,
                None => i64::MIN,
            };
            parse(&lowest.to_string())?
        };
        definitions.push(less_than("P_NULL", PartitionValue::Expr(bound)));
    }
    definitions =
        generate_part_defs_from_interval(ctx, IntervalStatement::Create, tb_info, interval, definitions)?;
    if interval.maxvalue_partition {
        definitions.push(less_than("P_MAXVALUE", PartitionValue::MaxValue));
    }
    if !written.is_empty() {
        compare_partition_definitions(&definitions, written, ctx)?;
        return Ok(Cow::Borrowed(written));
    }
    if !partition.definitions.is_empty() {
        compare_partition_ast_and_model(ctx, &definitions, &partition, column.as_ref())?;
    }
    Ok(Cow::Owned(definitions))
}

/// Go `comparePartitionAstAndModel`: the generated definitions have the
/// bounds the table's have, names and options aside.
fn compare_partition_ast_and_model(
    ctx: &tidb_metabuild::Context,
    generated: &[PartitionDefinition],
    partition: &PartitionInfo,
    column: Option<&FieldType>,
) -> Result<(), MysqlError> {
    if generated.len() != partition.definitions.len() {
        return Err(unsupported("INTERVAL partitioning: number of partitions generated != partition defined"));
    }
    for (generated, stored) in generated.iter().zip(partition.definitions.snapshot().iter()) {
        let PartitionDefinitionClause::LessThan(values) = &generated.clause else {
            unreachable!("INTERVAL generates LESS THAN definitions")
        };
        let text = &stored.less_than.snapshot()[0];
        let differs = |what: &str| {
            Err(unsupported(format!(
                "INTERVAL partitioning: {what} for partition {} differs between generated and defined",
                stored.name.original()
            )))
        };
        let expr = match (&values[0], text.eq_ignore_ascii_case(tidb_table::partition_metadata::PARTITION_MAX_VALUE)) {
            (PartitionValue::MaxValue, true) => continue,
            (PartitionValue::Expr(expr), false) => expr,
            _ => return differs("MAXVALUE clause defined"),
        };
        let text = crate::partition::unwrap_from_single_quotes(text);
        let stored = if column.is_some() {
            convert(eval(&parse(&tidb_datatype::wrap_str_in_single_quotes(&text))?, ctx)?, column, ctx)?
        } else {
            eval(&parse(&text)?, ctx)?
        };
        if compare(&stored, &convert(eval(expr, ctx)?, column, ctx)?)? != std::cmp::Ordering::Equal {
            return differs("LESS THAN");
        }
    }
    Ok(())
}

/// Go `comparePartitionDefinitions`: written definitions beside an INTERVAL
/// must be the generated ones, names aside.
fn compare_partition_definitions(
    generated: &[PartitionDefinition],
    defined: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<(), MysqlError> {
    if generated.len() != defined.len() {
        // Go passes the counts as extra arguments to a one-verb format.
        return Err(unsupported(format!(
            "number of partitions generated != partition defined (%d != %d)%!(EXTRA int={}, int={})",
            generated.len(),
            defined.len()
        )));
    }
    for (generated, defined) in generated.iter().zip(defined) {
        let name = &defined.name;
        if !defined.sub_partitions.is_empty() {
            return Err(unsupported(format!("partition {name} does have unsupported subpartitions")));
        }
        if !defined.options.is_empty() {
            return Err(unsupported(format!("partition {name} does have unsupported options")));
        }
        let PartitionDefinitionClause::LessThan(defined_values) = &defined.clause else {
            return Err(unsupported(format!("partition {name} does not have the right type for LESS THAN")));
        };
        let PartitionDefinitionClause::LessThan(generated_values) = &generated.clause else {
            unreachable!("INTERVAL generates LESS THAN definitions")
        };
        match (&defined_values[0], &generated_values[0]) {
            (PartitionValue::MaxValue, PartitionValue::MaxValue) => continue,
            (PartitionValue::MaxValue, _) | (_, PartitionValue::MaxValue) => {
                return Err(unsupported(format!(
                            "partition {name} differs between generated and defined for MAXVALUE"
                        )))
            }
            (PartitionValue::Expr(defined), PartitionValue::Expr(generated)) => {
                let equal = eval(
                    &parse(&format!(
                        "({}) = ({})",
                        restore(defined),
                        restore(generated)
                    ))?,
                    ctx,
                )?;
                if !matches!(equal, Datum::Int(1)) {
                    return Err(unsupported(format!(
                        "partition {name} differs between generated and defined for expression"
                    )));
                }
            }
            _ => {
                return Err(unsupported(format!(
                            "partition {name} differs between generated and defined for expression"
                        )))
            }
        }
    }
    Ok(())
}

/// Go `getPartitionIntervalFromTable`: the INTERVAL that would have
/// generated the table's definitions, or `None` when none would.
pub fn get_partition_interval_from_table(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
) -> Option<PartitionInterval> {
    let partition = tb_info.partition.as_ref()?.read().clone();
    if partition.partition_type != PartitionType::RANGE || partition.columns.len() > 1 {
        return None;
    }
    let definitions = partition.definitions.snapshot();
    if definitions.len() < 2 {
        return None;
    }
    let column = interval_column_type(tb_info, "").ok()?;
    let (is_int, min_value) = match &column {
        Some(column) if column.eval_type() == EvalType::Int => {
            (true, lower_bound_int(column).to_string())
        }
        Some(column) if column.eval_type() == EvalType::Datetime => {
            (false, "0000-01-01".to_owned())
        }
        Some(_) => return None,
        None if is_part_expr_unsigned(ctx, tb_info) => (true, "0".to_owned()),
        None => (true, i64::MIN.to_string()),
    };
    let bound = |ordinal: usize| {
        definitions[ordinal]
            .less_than
            .snapshot()
            .first()
            .map(|text| crate::partition::unwrap_from_single_quotes(text))
    };
    let mut start = 0;
    let mut end = definitions.len() - 1;
    let mut null_partition = false;
    let mut maxvalue_partition = false;
    let mut first = bound(start)?;
    if first.eq_ignore_ascii_case(&min_value) {
        null_partition = true;
        start += 1;
        first = bound(start)?;
    }
    let mut last = bound(end)?;
    if last.eq_ignore_ascii_case(tidb_table::partition_metadata::PARTITION_MAX_VALUE) {
        maxvalue_partition = true;
        end -= 1;
        last = bound(end)?;
    }
    if start >= end {
        return None;
    }
    let steps = (end - start) as i64;
    let eval_int = |text: String| -> Option<i64> {
        match eval(&parse(&text).ok()?, ctx).ok()? {
            Datum::Int(value) => Some(value),
            Datum::UInt(value) => i64::try_from(value).ok(),
            _ => None,
        }
    };
    let (step, unit, first_expr, last_expr) = if is_int {
        let step = eval_int(format!("(({last}) - ({first})) DIV {steps}"))?;
        if step < 1 {
            return None;
        }
        let literal = |text: &str| -> Option<Expr> {
            if min_value == "0" {
                text.parse::<u64>().ok()?;
            } else {
                text.parse::<i64>().ok()?;
            }
            parse(text).ok()
        };
        (
            parse(&step.to_string()).ok()?,
            None,
            literal(&first)?,
            literal(&last)?,
        )
    } else {
        let seconds = eval_int(format!("TIMESTAMPDIFF(SECOND, '{first}', '{last}')"))?;
        if seconds < 1 {
            return None;
        }
        const DAY: i64 = 24 * 60 * 60;
        let step = seconds / steps;
        let (step, unit) = if step < 28 * DAY {
            (step, "SECOND")
        } else if steps <= 3 {
            (step / (28 * DAY), "MONTH")
        } else {
            (step / (30 * DAY), "MONTH")
        };
        (
            parse(&step.to_string()).ok()?,
            Some(unit),
            // Go `ast.NewValueExpr(text, "", "")`: a string with no charset.
            Expr::RawString(first.to_string()),
            Expr::RawString(last.to_string()),
        )
    };
    let interval = PartitionInterval {
        expr: step,
        unit: unit.map(str::to_owned),
        first_range_end: Some(first_expr),
        last_range_end: Some(last_expr),
        null_partition,
        maxvalue_partition,
    };
    // The guess holds only when it generates the definitions again.
    generate_partition_definitions_from_interval(ctx, Some(&interval), &[], tb_info).ok()?;
    Some(interval)
}


#[cfg(test)]
mod tests {
    use super::*;

    /// Go `getPartitionIntervalFromTable` generates the definitions again
    /// beside the table's own, and `checkAddPartitionTooManyPartitions` counts
    /// both: above half the limit FIRST and LAST PARTITION find no INTERVAL.
    #[test]
    fn a_table_above_half_the_partition_limit_has_no_interval() {
        for (last, found) in [(4000, true), (4200, false)] {
            let sql = format!(
                "create table t (a int) partition by range (a) interval (1) \
                 first partition less than (1) last partition less than ({last})"
            );
            let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(&sql).unwrap() else { panic!("{sql} is DDL") };
            let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else { panic!("{sql} creates a table") };
            let ctx = tidb_metabuild::Context::new([]);
            let info =
                crate::table_info_build::build_table_info_from_ast(create, "utf8mb4", "utf8mb4_bin", &ctx, false).unwrap();
            assert_eq!(info.partition.as_ref().unwrap().read().definitions.len(), last);
            assert_eq!(get_partition_interval_from_table(&ctx, &info).is_some(), found, "{last}");
        }
    }
}
