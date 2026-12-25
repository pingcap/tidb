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

//! `PARTITION BY RANGE (expr)`: the `VALUES LESS THAN` bounds, folded and
//! checked.
//!
//! Mirrors Go `pkg/ddl/partition.go`'s `buildRangePartitionDefinitions`
//! together with `checkPartitionValuesIsInt` and the `checkRangePartitionValue`
//! that `checkPartitionDefinitionConstraints` runs after it. The result is the
//! bound list [`tidb_table::partition_routing::PartitionKind::Range`] carries, in
//! definition order.
//!
//! # A bound is a VALUE, not an expression
//!
//! Go EVALUATES each bound at `CREATE` (`expression.EvalSimpleAst`) and
//! stores the folded integer, which `SHOW CREATE TABLE` then prints back.
//! Captured: `VALUES LESS THAN (5+20)` is stored and printed as `25`. So a
//! bound cannot depend on a row, and the routing compares integers.
//!
//! # RANGE COLUMNS is a typed tuple method
//!
//! `PARTITION BY RANGE COLUMNS (a, b)` compares tuples with each column's own
//! type and collation (Go's `locateRangeColumnPartition` over
//! `UpperBounds`), so its bounds live alongside the scalar integer bounds but
//! are represented separately below.

use std::cmp::Ordering;

use tidb_ast::{PartitionDefinition, PartitionDefinitionClause, PartitionValue};
use tidb_datatype::FieldType;

use tidb_table::partition_routing::{RangeBound, RangeColumnBound};
use tidb_terror::MysqlError;


/// The DDL-owned metadata that becomes one routed `RANGE COLUMNS` spec.
pub type RangeColumnsMetadata = (Vec<String>, Vec<FieldType>, Vec<Vec<RangeColumnBound>>);

/// Go `buildRangePartitionDefinitions` for a scalar RANGE table: each
/// definition's exclusive upper bound, compared as unsigned when `unsigned`.
/// A bound that evaluates to NULL is carried as the 1659 that
/// [`check_range_partition_value`] raises when it reaches it.
///
/// `definition_tail` runs after each definition's value: Go checks one
/// definition's comment, name and functions before it reads the next one's
/// value.
///
/// # Errors
///
/// 1563 (a negative bound under an unsigned
/// expression), 1697 (a bound that is not an integer), and whatever
/// `definition_tail` raises.
pub fn build_range_bounds(
    definitions: &[PartitionDefinition],
    unsigned: bool,
    ctx: &tidb_metabuild::Context,
    definition_tail: &mut dyn FnMut(usize) -> Result<(), MysqlError>,
) -> Result<Vec<Result<RangeBound, MysqlError>>, MysqlError> {
    let mut bounds = Vec::with_capacity(definitions.len());
    for (index, definition) in definitions.iter().enumerate() {
        definition
            .clause
            .validate(tidb_ast::PartitionType::RANGE, 0)
            .map_err(|error| MysqlError::from_terror(&error.to_terror()))?;
        let PartitionDefinitionClause::LessThan(values) = &definition.clause else {
            unreachable!("the clause was validated");
        };
        bounds.push(match &values[0] {
            PartitionValue::MaxValue => Ok(RangeBound::MaxValue),
            PartitionValue::Expr(expr) => {
                tidb_table::partition_fold::partition_value_int(expr, &definition.name, unsigned, ctx)?
                    .map(RangeBound::Value)
                    .ok_or_else(|| {
                        // Go `getRangeValue` over the bound's text.
                        MysqlError::from_terror(
                            &tidb_dbterror::ERR_NOT_ALLOWED_TYPE_IN_PARTITION.gen_with_stack_by_args(&[expr
                                .restore_with_flags(super::table_partition::partition_restore_flags()
                                    // Go prints a bound without its charset introducer.
                                    | tidb_parser_format::RestoreFlags::STRING_WITHOUT_CHARSET)
                                .into()]),
                        )
                    })
            }
            PartitionValue::Default | PartitionValue::Tuple(_) => {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_VALUES_IS_NOT_INT_TYPE
                        .gen_with_stack_by_args(&[definition.name.to_string().into()]),
                ))
            }
        });
        definition_tail(index)?;
    }
    Ok(bounds)
}

/// Builds `RANGE COLUMNS`' typed, lexicographic upper-bound tuples.
///
/// Go folds each written bound through the declared column type during DDL,
/// then compares the tuples left-to-right with that column's collation.  The
/// stored model retains `MAXVALUE` as a sentinel, so `(2, MAXVALUE)` is an
/// ordinary lexicographic upper bound rather than a fabricated string or
/// integer maximum.
pub fn build_range_columns_bounds(
    field_types: &[FieldType],
    definitions: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
    definition_tail: &mut dyn FnMut(usize) -> Result<(), MysqlError>,
) -> Result<Vec<Vec<RangeColumnBound>>, MysqlError> {
    let mut less_than = Vec::with_capacity(definitions.len());
    for (index, definition) in definitions.iter().enumerate() {
        definition
            .clause
            .validate(tidb_ast::PartitionType::RANGE, field_types.len())
            .map_err(|error| MysqlError::from_terror(&error.to_terror()))?;
        let PartitionDefinitionClause::LessThan(values) = &definition.clause else {
            unreachable!("the clause was validated");
        };
        let bound = values
            .iter()
            .zip(field_types)
            .map(|(value, field_type)| match value {
                PartitionValue::MaxValue => Ok(RangeColumnBound::MaxValue),
                PartitionValue::Expr(expr) => {
                    tidb_table::partition_fold::check_and_convert_column_value(expr, field_type, ctx)
                        .map(RangeColumnBound::Value)
                }
                PartitionValue::Default | PartitionValue::Tuple(_) => Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[]),
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        definition_tail(index)?;
        if bound
            .iter()
            .any(|bound| matches!(bound, RangeColumnBound::Value(value) if value.is_null()))
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_NULL_IN_VALUES_LESS_THAN.gen_with_stack_by_args(&[]),
            ));
        }
        less_than.push(bound);
    }
    Ok(less_than)
}

/// The failpoint of `checkPartitionDefinitionConstraints`'s RANGE branch
/// (`ddl/partition.go:5538`), ahead of `checkPartitionByRange`: a panic the
/// executor's `exec.Next` recovers into the statement's error.
pub(crate) fn check_partition_by_range_err() {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/CheckPartitionByRangeErr", |_| {
        panic!("mockCheckPartitionByRangeErr");
    });
}

/// Go `checkPartitionByRange` -> `checkRangeColumnsPartitionValue`
/// (`ddl/partition.go:5296`): the bounds must strictly increase.
///
/// Go reaches it from `checkPartitionDefinitionConstraints`, AFTER the
/// name-uniqueness (1517), partition-count (1499) and duplicate-column
/// (1652) checks -- so a statement wrong in two ways reports the one Go
/// reports. Folding it into the per-definition loop above made 1493 win over
/// all three.
pub fn check_partition_by_range(
    less_than: &[Vec<RangeColumnBound>],
    field_types: &[FieldType],
) -> Result<(), MysqlError> {
    for pair in less_than.windows(2) {
        if !range_columns_bound_increases(&pair[0], &pair[1], field_types)? {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_RANGE_NOT_INCREASING.gen_with_stack_by_args(&[]),
            ));
        }
    }
    Ok(())
}

/// Go `checkTwoRangeColumns`: whether `current` is strictly greater than
/// `previous`.
pub fn range_columns_bound_increases(
    previous: &[RangeColumnBound],
    current: &[RangeColumnBound],
    field_types: &[FieldType],
) -> Result<bool, MysqlError> {
    for ((previous, current), field_type) in previous.iter().zip(current).zip(field_types) {
        match (previous, current) {
            (RangeColumnBound::MaxValue, _) => return Ok(false),
            (_, RangeColumnBound::MaxValue) => return Ok(true),
            (RangeColumnBound::Value(previous), RangeColumnBound::Value(current)) => {
                let order = tidb_expr::compare_datums_with_collation(
                    current,
                    previous,
                    field_type.collation(),
                )
                .map_err(|_| tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE.gen_with_stack_by_args(&[])))?;
                match order {
                    Ordering::Greater => return Ok(true),
                    Ordering::Less => return Ok(false),
                    Ordering::Equal => {}
                }
            }
        }
    }
    Ok(false)
}

/// Go `checkRangePartitionValue`: only the last bound may be `MAXVALUE`
/// (1481), none may be NULL (1659), and they strictly increase (1493).
pub fn check_range_partition_value(
    bounds: Vec<Result<RangeBound, MysqlError>>,
    unsigned: bool,
) -> Result<Vec<RangeBound>, MysqlError> {
    let count = bounds.len();
    let mut previous: Option<i64> = None;
    let mut checked = Vec::with_capacity(count);
    for (index, bound) in bounds.into_iter().enumerate() {
        let bound = bound?;
        match bound {
            RangeBound::MaxValue if index + 1 == count => {}
            RangeBound::MaxValue => {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_PARTITION_MAXVALUE.gen_with_stack_by_args(&[]),
                ))
            }
            RangeBound::Value(value) => {
                let increases = previous.map_or(true, |previous| {
                    if unsigned {
                        (value as u64) > (previous as u64)
                    } else {
                        value > previous
                    }
                });
                if !increases {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_RANGE_NOT_INCREASING.gen_with_stack_by_args(&[]),
                    ));
                }
                previous = Some(value);
            }
        }
        checked.push(bound);
    }
    Ok(checked)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_bound_rejects_named_default_before_evaluation() {
        let mut column = tidb_ast::NamePath::new();
        column.push("a");
        let expr = tidb_ast::Expr::Default(Some(column));
        let ctx = tidb_metabuild::Context::new([]);
        for unsigned in [false, true] {
            let error = tidb_table::partition_fold::partition_value_int(&expr, "p0", unsigned, &ctx)
                .unwrap_err();
            assert_eq!(error.code, 1563);
        }
    }

    /// The captured `SHOW CREATE TABLE` tail, character for character.
    #[test]
    fn the_definition_list_matches_gos_own_spelling() {
        let definitions = [("p0", "10"), ("p1", "20"), ("pm", "MAXVALUE")].map(|(name, bound)| {
            tidb_model::partition::PartitionDefinition {
                name: tidb_ast::CiString::new(name),
                less_than: vec![bound.to_owned()].into(),
                ..Default::default()
            }
        });
        assert_eq!(
            super::super::table_partition::append_partition_defs(
                &definitions,
                &tidb_table::partition_routing::PartitionKind::Range {
                    less_than: Vec::new(),
                    unsigned: false,
                },
                false,
            ),
            "\n(PARTITION `p0` VALUES LESS THAN (10),\n PARTITION `p1` VALUES LESS THAN (20),\n \
             PARTITION `pm` VALUES LESS THAN (MAXVALUE))"
        );
    }

    /// A trailing `MAXVALUE` is above every bound; one before the end is 1481.
    #[test]
    fn only_strictly_increasing_bounds_are_accepted() {
        let check = |bounds: &[RangeBound], unsigned| {
            check_range_partition_value(bounds.iter().copied().map(Ok).collect(), unsigned)
                .map_err(|error| error.code)
        };
        let (ten, twenty, max) = (RangeBound::Value(10), RangeBound::Value(20), RangeBound::MaxValue);
        assert_eq!(check(&[ten, twenty, max], false), Ok(vec![ten, twenty, max]));
        assert_eq!(check(&[ten, RangeBound::Value(5)], false), Err(1493));
        assert_eq!(check(&[ten, ten], false), Err(1493));
        assert_eq!(check(&[ten, max, twenty], false), Err(1481));
        // Read as unsigned, the pattern -1 is above 10.
        assert!(check(&[ten, RangeBound::Value(-1)], true).is_ok());
        assert_eq!(check(&[ten, RangeBound::Value(-1)], false), Err(1493));
    }
}
