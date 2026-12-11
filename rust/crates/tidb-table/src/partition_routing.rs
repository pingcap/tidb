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

//! Which physical table one row of a partitioned table is stored in.
//!
//! This is Go `pkg/table/tables/partition.go`'s `locatePartition` family,
//! reduced to the one question the storage layer asks: given a row, which
//! partition's id does its record key carry? In Go a partition IS a physical
//! table -- `PartitionDefinition.ID` is the `t{id}` a record key is written
//! under -- and that is exactly the shape kept here, so a partitioned table
//! is one [`crate::TableCommon`] whose rows are spread over N key prefixes
//! rather than one.
//!
//! # Why the unpartitioned table is not a special case
//!
//! [`PartitionExpr`] is what a table has INSTEAD of nothing; every key the
//! table writes goes through [`PartitionExpr::locate`] when it has one and
//! through the table id when it does not, which is the same statement as
//! "an unpartitioned table is a table with one partition whose id is its
//! own". The routing code therefore has no "is this partitioned" branch
//! inside it -- the branch is the `Option`, taken once at the key site.
//!
//! # NOT MODELLED here (each refused at DDL, see the DDL package's `table_partition`)
//!
//! Subpartitioning and every `ALTER TABLE ... PARTITION` action. HASH, KEY,
//! scalar RANGE, RANGE COLUMNS, scalar LIST, and LIST COLUMNS are routed; the
//! rest are refused.

/// A storage-class tier and its transitions, the pair Go stores as
/// `StorageClassTier` and `StorageClassTransitions` on a table and on each
/// partition definition.
pub type StorageClass = (String, Vec<tidb_model::StorageClassTransitRule>);

use std::cmp::Ordering;
use std::collections::HashMap;

use tidb_datatype::{CollationCollator, Datum, FieldType, FieldTypeCode};
use tidb_expr::expression::Expression;
use tidb_hack::GoCaseCompare;

/// One partition's exclusive upper bound under RANGE: Go
/// `model.PartitionDefinition.LessThan[0]`, already constant-folded to the
/// integer Go stores.
///
/// Captured: `VALUES LESS THAN (5+20)` is stored -- and printed back by
/// `SHOW CREATE TABLE` -- as `25`, so the bound is a VALUE here and not an
/// expression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeBound {
    /// A folded integer bound, read as a 64-bit pattern; whether it compares
    /// as signed or unsigned is [`PartitionKind::Range`]'s `unsigned`.
    Value(i64),
    /// `MAXVALUE`, which only the LAST partition may carry (1481).
    MaxValue,
}

/// One component of a `RANGE COLUMNS` upper-bound tuple.
///
/// `MAXVALUE` is an ordered sentinel rather than an integer stand-in: the
/// tuple `(2, MAXVALUE)` admits every `(2, x)` while `(MAXVALUE, anything)`
/// admits every row.  Keeping it in the value model makes DDL validation,
/// routing and pruning use the same lexicographic comparison.
#[derive(Clone, Debug, PartialEq)]
pub enum RangeColumnBound {
    /// A folded bound value, converted to its declared column type at DDL.
    Value(Datum),
    /// Go's `MAXVALUE`, above every concrete value in this tuple position.
    MaxValue,
}

/// The partition method a table was created with.
///
/// Go's `ast.PartitionType` has six values; this tier stores the methods it
/// can route. The rest never reach a `PartitionExpr` because DDL refuses them.
#[derive(Clone, Debug, PartialEq)]
pub enum PartitionKind {
    /// Go `ast.PartitionTypeHash`: `PARTITION BY HASH (expr) PARTITIONS n`.
    Hash,
    /// Go `ast.PartitionTypeKey`: the ordered partition columns are encoded
    /// through `Datum.ToHashKey` and fed to IEEE CRC32.
    Key,
    /// Go `ast.PartitionTypeRange` without `COLUMNS`:
    /// `PARTITION BY RANGE (expr) (PARTITION p VALUES LESS THAN (v), ...)`.
    Range {
        /// Go `ForRangePruning.LessThan`/`MaxValue`: each partition's
        /// EXCLUSIVE upper bound, in definition order and strictly
        /// increasing (1493). Always the same length as
        /// `PartitionInfo.Definitions`.
        less_than: Vec<RangeBound>,
        /// Whether the partition expression's type is unsigned, which is
        /// Go's `isPartExprUnsigned` and decides how a bound compares.
        unsigned: bool,
    },
    /// Go `PARTITION BY RANGE COLUMNS`: typed lexicographic upper bounds.
    RangeColumns {
        /// One exclusive upper-bound tuple per partition, in definition
        /// order. `MAXVALUE` is represented per component, not as a datum.
        less_than: Vec<Vec<RangeColumnBound>>,
        /// The declared type and collation for each tuple component.
        field_types: Vec<FieldType>,
    },
    /// Go `ast.PartitionTypeList` without `COLUMNS`.
    List {
        /// Folded non-NULL values and their owning partition ordinals.
        values: Vec<(i64, usize)>,
        /// The partition that explicitly owns `NULL`, if any.
        null_partition: Option<usize>,
        /// The `DEFAULT` partition, if any.
        default_partition: Option<usize>,
        /// Whether the partition expression is unsigned.
        unsigned: bool,
    },
    /// Go `ast.PartitionTypeList` with `COLUMNS`: typed, normalized tuples.
    ListColumns {
        /// Each fully converted `VALUES IN` tuple and its owner ordinal.
        values: Vec<(Vec<Datum>, usize)>,
        /// Encoded normalized tuples indexed as Go's list-columns pruner
        /// does. Routing must be a lookup, not a scan of every definition.
        keys: HashMap<Vec<u8>, usize>,
        /// The catch-all `DEFAULT` partition, if written.
        default_partition: Option<usize>,
        /// The declared types of each tuple position.
        field_types: Vec<tidb_datatype::FieldType>,
    },
    /// Go `ast.PartitionTypeNone`: the single-partition shape a table wears
    /// WHILE `ALTER TABLE ... PARTITION BY` reorganises it.
    ///
    /// Go's `newPartitionExpr` returns a nil `PartitionExpr` for it
    /// (`tables/partition.go:313`) and `locatePartitionCommon` routes every
    /// row to `idx = 0` (`:1453`). It is a real, readable table state, not a
    /// corrupt one -- refusing to load it made the table disappear for the
    /// whole reorg.
    None,
}

impl PartitionKind {
    /// The method's name as `SHOW CREATE TABLE` prints it (Go
    /// `PartitionType.String()`).
    #[must_use]
    pub const fn sql(&self) -> &'static str {
        match self {
            PartitionKind::Hash => "HASH",
            PartitionKind::Key => "KEY",
            PartitionKind::Range { .. } => "RANGE",
            PartitionKind::RangeColumns { .. } => "RANGE",
            PartitionKind::List { .. } => "LIST",
            PartitionKind::ListColumns { .. } => "LIST",
            PartitionKind::None => "NONE",
        }
    }
}

/// Go `tables.PartitionExpr`: the built partition expression and the
/// pruning data Go derives from `model.PartitionInfo` when it loads the table.
/// The definitions themselves stay on `TableInfo.Partition`.
#[derive(Clone, Debug)]
pub struct PartitionExpr {
    /// The method.
    pub kind: PartitionKind,
    /// The evaluable form, whose `Column` nodes index [`Self::dependencies`]
    /// -- the same convention a generated column uses
    /// (`crate::generated_column::GeneratedColumn::expr`), and for the same
    /// reason: an `ALTER TABLE` that moves a column must not be able to
    /// re-point the routing at a different column, which would send new rows
    /// to a different partition than the existing ones with no error.
    pub expr: Expression,
    /// Go `PartitionInfo.Columns`: the NAMES of the columns the expression
    /// reads, in the order [`Self::expr`] indexes them. A projected scan must
    /// decode these or routing would evaluate over holes.
    pub dependencies: Vec<String>,
}

/// A row that no partition accepts, or an expression that failed to evaluate.
#[derive(Clone, Debug)]
pub enum RoutingError {
    /// Go `table.ErrNoPartitionForGivenValue` (1526): `Table has no partition
    /// for value %s`. HASH never raises it -- every value maps into
    /// `0..num` -- but RANGE and LIST will, so the error lives with the
    /// routing rather than with one method.
    NoPartitionForValue(String),
    /// Go `types.ErrOverflow` (1690), raised by the `ConvertTo(TypeLonglong)`
    /// inside `locateHashPartition`: a value above `i64::MAX` has no signed
    /// reading, so the row is REJECTED rather than routed by a clamped one.
    ///
    /// CAPTURED from real TiDB: on
    /// `create table tc (a bit(64), b int) partition by hash(a) partitions 3`,
    /// `insert into tc values(b'1111...1' /* 64 ones */, 1)` answers
    /// `[types:1690]constant 18446744073709551615 overflows bigint`.
    ValueOverflowsBigint(String),
    /// The partition expression could not be evaluated over this row.
    Eval(tidb_exprctx::EvalError),
    /// A LIST COLUMNS value could not be normalized into its declared field
    /// type or codec key. Stored rows normally make this unreachable.
    Conversion(String),
}

impl PartitionExpr {
    pub fn update_dependency_type(&mut self, name: &str, field_type: &FieldType) {
        let Some(index) = self
            .dependencies
            .iter()
            .position(|dependency| dependency.go_lower_eq(name))
        else {
            return;
        };
        update_expression_dependency_type(&mut self.expr, index, field_type);
        match &mut self.kind {
            PartitionKind::RangeColumns { field_types, .. }
            | PartitionKind::ListColumns { field_types, .. } => {
                field_types[index] = field_type.clone();
            }
            PartitionKind::None
            | PartitionKind::Hash
            | PartitionKind::Key
            | PartitionKind::Range { .. }
            | PartitionKind::List { .. } => {}
        }
    }

    /// Go `locatePartitionCommon`: the ordinal, among the `num` definitions
    /// this expression routes over, that `row` belongs in -- the number
    /// `EXPLAIN`'s access object indexes `Partition.Definitions` with.
    ///
    /// `columns` is the table's CURRENT column list, which is where the
    /// dependency names become offsets; `ctx` is the statement's evaluation
    /// context, so the expression is evaluated under the SQL mode of the
    /// statement that writes the row.
    ///
    /// # Errors
    ///
    /// [`RoutingError::Eval`] when the partition expression fails.
    pub fn locate_partition_common<S: crate::generated_column::GeneratedColumnSlot>(
        &self,
        num: u64,
        row: &[Datum],
        columns: &[S],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<usize, RoutingError> {
        match &self.kind {
            PartitionKind::Key => key_partition_index(row, columns, &self.dependencies, num),
            PartitionKind::RangeColumns {
                less_than,
                field_types,
            } => range_columns_partition_index(
                row,
                columns,
                &self.dependencies,
                field_types,
                less_than,
                ctx,
            ),
            PartitionKind::ListColumns {
                keys,
                default_partition,
                field_types,
                ..
            } => list_columns_partition_index(
                row,
                columns,
                &self.dependencies,
                field_types,
                keys,
                *default_partition,
                ctx,
            ),
            // Go routes NONE to partition 0 without touching an expression
            // (`tables/partition.go:1453`); there is none to touch.
            PartitionKind::None => Ok(0),
            kind => {
                let evaluated;
                let value = if let Some(value) = self.integer_column_value(row, columns)? {
                    value
                } else {
                    evaluated = crate::generated_column::eval_over_dependencies(
                        &self.expr,
                        &self.dependencies,
                        columns,
                        row,
                        ctx,
                    )
                    .map_err(RoutingError::Eval)?;
                    &evaluated
                };
                match kind {
                    PartitionKind::Hash => locate_hash_partition(value, num),
                    PartitionKind::Key => unreachable!("matched above"),
                    PartitionKind::Range {
                        less_than,
                        unsigned,
                    } => range_partition_index(value, less_than, *unsigned),
                    PartitionKind::RangeColumns { .. } => unreachable!("matched above"),
                    PartitionKind::List {
                        values,
                        null_partition,
                        default_partition,
                        unsigned,
                    } => list_partition_index(
                        value,
                        values,
                        *null_partition,
                        *default_partition,
                        *unsigned,
                    ),
                    PartitionKind::ListColumns { .. } | PartitionKind::None => {
                        unreachable!("matched above")
                    }
                }
            }
        }
    }

    /// Go's bare integer-column path reads the stored word directly.
    fn integer_column_value<'a, S: crate::generated_column::GeneratedColumnSlot>(
        &self,
        row: &'a [Datum],
        columns: &[S],
    ) -> Result<Option<&'a Datum>, RoutingError> {
        let (Expression::Column(column), [name]) = (&self.expr, self.dependencies.as_slice())
        else {
            return Ok(None);
        };
        if column.index != 0
            || !column.ret_type.as_ref().is_some_and(|field_type| {
                matches!(
                    field_type.code(),
                    FieldTypeCode::Tiny
                        | FieldTypeCode::Short
                        | FieldTypeCode::Int24
                        | FieldTypeCode::Long
                        | FieldTypeCode::LongLong
                        | FieldTypeCode::Year
                )
            })
        {
            return Ok(None);
        }
        let offset =
            crate::generated_column::offset_of(columns, name)
                .ok_or(RoutingError::Eval(tidb_exprctx::EvalError::Unsupported(
                "a generated or partition expression names a column the table no longer defines",
            )))?;
        let value = row.get(offset).unwrap_or(&Datum::Null);
        Ok(matches!(value, Datum::Int(_) | Datum::UInt(_) | Datum::Null).then_some(value))
    }
}

fn update_expression_dependency_type(
    expression: &mut Expression,
    index: usize,
    field_type: &FieldType,
) {
    match expression {
        Expression::Column(column) if column.index == index as i64 => {
            column.ret_type = Some(field_type.clone());
        }
        Expression::ScalarFunction(function) => {
            for argument in &mut function.args {
                update_expression_dependency_type(argument, index, field_type);
            }
        }
        Expression::Column(_)
        | Expression::Constant(_)
        | Expression::CorrelatedColumn(_)
        | Expression::ScalarSubQuery(_) => {}
    }
}

/// Go `ForKeyPruning.LocateKeyPartition`: hash the stored values in partition
/// column order.  This intentionally does not run `convert_to_in`; Go hashes
/// the row datum after normal table coercion, so converting a second time can
/// change a collation key or turn a stored value into a warning.
fn key_partition_index<S: crate::generated_column::GeneratedColumnSlot>(
    row: &[Datum],
    columns: &[S],
    names: &[String],
    num: u64,
) -> Result<usize, RoutingError> {
    debug_assert!(num > 0, "DDL rejects PARTITIONS 0 before routing");
    let mut hash = crc32fast::Hasher::new();
    for name in names {
        let offset = crate::generated_column::offset_of(columns, name).ok_or_else(|| {
            RoutingError::Conversion(format!("partition column '{name}' no longer exists"))
        })?;
        update_key_partition_hash(&mut hash, row.get(offset).unwrap_or(&Datum::Null))?;
    }
    Ok((hash.finalize() as u64 % num) as usize)
}

/// The pure KEY router is shared by write routing and exact point pruning.
pub fn key_partition_index_for_tuple(tuple: &[Datum], num: u64) -> Result<usize, RoutingError> {
    debug_assert!(num > 0, "DDL rejects PARTITIONS 0 before routing");
    let mut hash = crc32fast::Hasher::new();
    for value in tuple {
        update_key_partition_hash(&mut hash, value)?;
    }
    Ok((hash.finalize() as u64 % num) as usize)
}

fn update_key_partition_hash(
    hash: &mut crc32fast::Hasher,
    value: &Datum,
) -> Result<(), RoutingError> {
    match value {
        Datum::Null => hash.update(&[0]),
        Datum::Int(value) => hash.update(value.to_string().as_bytes()),
        Datum::UInt(value) => hash.update(value.to_string().as_bytes()),
        Datum::Bytes(bytes) => hash.update(bytes),
        Datum::String(text) => hash.update(&text.collation().immutable_key(text.bytes())),
        _ => {
            let key = value
                .to_hash_key()
                .map_err(|error| RoutingError::Conversion(error.to_string()))?;
            hash.update(&key);
        }
    }
    Ok(())
}

fn range_columns_partition_index<S: crate::generated_column::GeneratedColumnSlot>(
    row: &[Datum],
    columns: &[S],
    names: &[String],
    field_types: &[FieldType],
    less_than: &[Vec<RangeColumnBound>],
    ctx: &dyn tidb_exprctx::Columns,
) -> Result<usize, RoutingError> {
    let tuple = partition_column_tuple(row, columns, names, field_types, ctx)?;
    range_columns_partition_index_for_tuple(&tuple, less_than, field_types)
}

/// The one conversion boundary shared by LIST COLUMNS and RANGE COLUMNS.
/// A stored table row reaches this through the same declared types that DDL
/// used to fold its definition values, so the comparison never mixes an
/// untyped literal with a stored column datum.
fn partition_column_tuple<S: crate::generated_column::GeneratedColumnSlot>(
    row: &[Datum],
    columns: &[S],
    names: &[String],
    field_types: &[FieldType],
    ctx: &dyn tidb_exprctx::Columns,
) -> Result<Vec<Datum>, RoutingError> {
    let mut tuple = Vec::with_capacity(names.len());
    for (name, field_type) in names.iter().zip(field_types) {
        let offset = crate::generated_column::offset_of(columns, name).ok_or_else(|| {
            RoutingError::Conversion(format!("partition column '{name}' no longer exists"))
        })?;
        let zone = ctx.time_zone();
        let converted = row
            .get(offset)
            .unwrap_or(&Datum::Null)
            .convert_to_in_context(
                field_type,
                &tidb_datatype::ConversionContext::new(
                    tidb_datatype::ConversionFlags::default(),
                    tidb_datatype::ConversionLocation::from_time_zone(&zone),
                    &tidb_context::IGNORE_CONVERSION_WARNINGS,
                ),
                &zone,
            )
            .map_err(|error| RoutingError::Conversion(error.to_string()))?;
        if converted.error.is_some() {
            return Err(RoutingError::Conversion(format!(
                "partition column '{name}' does not convert exactly"
            )));
        }
        tuple.push(converted.value);
    }
    Ok(tuple)
}

pub(crate) fn range_columns_partition_index_for_tuple(
    tuple: &[Datum],
    less_than: &[Vec<RangeColumnBound>],
    field_types: &[FieldType],
) -> Result<usize, RoutingError> {
    let mut lo = 0;
    let mut hi = less_than.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if range_columns_tuple_cmp(tuple, &less_than[mid], field_types)? == Ordering::Less {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    if lo == less_than.len() {
        Err(RoutingError::NoPartitionForValue(
            "from column_list".to_owned(),
        ))
    } else {
        Ok(lo)
    }
}

pub(crate) fn range_columns_tuple_cmp(
    tuple: &[Datum],
    bound: &[RangeColumnBound],
    field_types: &[FieldType],
) -> Result<Ordering, RoutingError> {
    if tuple.len() != bound.len() || tuple.len() != field_types.len() {
        return Err(RoutingError::Conversion(
            "RANGE COLUMNS tuple arity changed".to_owned(),
        ));
    }
    for ((value, bound), field_type) in tuple.iter().zip(bound).zip(field_types) {
        match bound {
            RangeColumnBound::MaxValue => return Ok(Ordering::Less),
            RangeColumnBound::Value(bound) => {
                let order =
                    tidb_expr::compare_datums_with_collation(value, bound, field_type.collation())
                        .map_err(RoutingError::Eval)?;
                if order != Ordering::Equal {
                    return Ok(order);
                }
            }
        }
    }
    Ok(Ordering::Equal)
}

fn list_columns_partition_index<S: crate::generated_column::GeneratedColumnSlot>(
    row: &[Datum],
    columns: &[S],
    names: &[String],
    field_types: &[tidb_datatype::FieldType],
    keys: &HashMap<Vec<u8>, usize>,
    default_partition: Option<usize>,
    ctx: &dyn tidb_exprctx::Columns,
) -> Result<usize, RoutingError> {
    let tuple = partition_column_tuple(row, columns, names, field_types, ctx)?;
    let key = tidb_codec::encode_key_in_timezone(&ctx.time_zone(), &tuple)
        .map_err(|error| RoutingError::Conversion(error.to_string()))?;
    if let Some(ordinal) = keys.get(&key) {
        return Ok(*ordinal);
    }
    default_partition
        .ok_or_else(|| RoutingError::NoPartitionForValue("from column_list".to_owned()))
}

/// Go `ForListPruning.LocatePartition`: an exact folded-value match, then
/// `NULL`/`DEFAULT`, otherwise 1526.
fn list_partition_index(
    value: &Datum,
    values: &[(i64, usize)],
    null_partition: Option<usize>,
    default_partition: Option<usize>,
    unsigned: bool,
) -> Result<usize, RoutingError> {
    let bits = match value {
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        Datum::Null => {
            return null_partition
                .or(default_partition)
                .ok_or_else(|| RoutingError::NoPartitionForValue("NULL".to_owned()))
        }
        // Go `Column.EvalInt` has a HYBRID arm (`expression/column.go:583`):
        // a `KindMysqlBit` datum is converted with `BinaryLiteral.ToInt` --
        // big-endian, leading zero bytes trimmed -- and everything else with
        // `ToInt64`. Scalar LIST reaches routing through `EvalInt`, so the
        // conversion has already happened by the time Go compares.
        //
        // Refusing these outright was wrong three times over: a routable BIT
        // value failed; it failed even when the table HAD a DEFAULT
        // partition, which Go never does; and the 1526 it raised carried a
        // Rust `Debug` rendering (`Bit(BinaryLiteral([10]))`) where Go's
        // message holds the decimal `10`.
        //
        // RANGE does NOT share this: its bare-column fast path uses
        // `GetInt64` and never converts, which `range_partition_index`
        // reproduces separately.
        Datum::Bit(literal) | Datum::BinaryLiteral(literal) => literal.to_int().value() as i64,
        other => {
            return Err(RoutingError::NoPartitionForValue(format!("{other:?}")));
        }
    };
    if let Some((_, ordinal)) = values.iter().find(|(candidate, _)| *candidate == bits) {
        return Ok(*ordinal);
    }
    default_partition.ok_or_else(|| {
        RoutingError::NoPartitionForValue(if unsigned {
            format!("{}", bits as u64)
        } else {
            format!("{bits}")
        })
    })
}

/// Go `locateRangePartition`: the ordinal a range-partitioned row lands in.
///
/// The rule is `sort.Search` for the FIRST partition whose exclusive upper
/// bound is strictly greater than the value, with two edges Go states
/// explicitly and this unit captured:
///
/// * NULL goes to the LOWEST partition -- `pos = 0` unconditionally, even
///   when that partition's bound would exclude any real value. Captured on a
///   table with no `MAXVALUE` at all: `INSERT ... VALUES (NULL, 1)` succeeds
///   and `PARTITION (p0)` returns the row.
/// * a value past the last bound has NO partition, which is
///   `ErrNoPartitionForGivenValue` (1526) rather than a silent drop.
///   Captured: `25` into bounds `10, 20` is rejected.
///
/// `MAXVALUE` is greater than every value, so it always terminates the
/// search; 1481 keeps it in the last position, which is why a bound BELOW it
/// is never skipped.
fn range_partition_index(
    value: &Datum,
    less_than: &[RangeBound],
    unsigned: bool,
) -> Result<usize, RoutingError> {
    let bits = match value {
        // Go `locateRangePartition` forces the lowest partition for NULL
        // alone: `if isNull { pos = 0 }` (`tables/partition.go:1571`).
        Datum::Null => return Ok(0),
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        // Every other datum still SEARCHES the bounds, with the value Go's
        // `GetInt64` yields for it. That method returns the datum's `i`
        // field verbatim (`types/datum.go:148`), and `SetMysqlBit` writes
        // only `k` and `b` (`datum.go:342`) -- so a BIT column, which this
        // tier's DDL admits as an integer partition column, reads as 0 and
        // is placed by the bounds rather than by short-circuit.
        //
        // Returning ordinal 0 here instead skipped the search: for bounds
        // `(0, 10)` Go answers p1 (0 is not > 0, 10 is) where this answered
        // p0. Only a bare column reaches this arm -- an expression whose
        // result is not an integer is refused at CREATE by 1491 -- so the
        // kinds that can arrive are the ones Go also reads as 0.
        _ => 0,
    };
    let found = less_than.partition_point(|bound| !range_bound_exceeds(*bound, bits, unsigned));
    if found == less_than.len() {
        Err(RoutingError::NoPartitionForValue(if unsigned {
            format!("{}", bits as u64)
        } else {
            format!("{bits}")
        }))
    } else {
        Ok(found)
    }
}

/// Whether a partition's exclusive upper bound admits `value`, which is Go's
/// `ranges.Compare(i, ret, unsigned) > 0`.
fn range_bound_exceeds(bound: RangeBound, value: i64, unsigned: bool) -> bool {
    match bound {
        RangeBound::MaxValue => true,
        RangeBound::Value(bound) if unsigned => (bound as u64) > (value as u64),
        RangeBound::Value(bound) => bound > value,
    }
}

/// Go `locateHashPartition`: the ordinal a hash-partitioned row lands in.
///
/// Captured from real TiDB (`partition by hash(a) partitions 4`): `0 -> p0`,
/// `1 -> p1`, `3 -> p3`, `4 -> p0`, `-1 -> p1`, `-3 -> p3`, `-7 -> p3`,
/// `NULL -> p0`. So the rule is `|v| mod n` with NULL treated as zero -- Go's
/// `ret = ret % numParts; if ret < 0 { ret = -ret }`, and its `isNull`
/// early-return of `0`.
///
/// The value is read as its 64-bit PATTERN, not as a number: Go's `EvalInt`
/// hands an unsigned column's value back as `int64`, which is why
/// `18446744073709551615` (bit pattern `-1`) lands in `p1` and
/// `9223372036854775809` (pattern `-9223372036854775807`) lands in `p3` --
/// both captured.
///
/// `-(i64::MIN)` cannot overflow here because `v % n` already lies strictly
/// between `-n` and `n`, and `n` is at most Go's 8192 partitions.
///
/// # A `BIT` column is NOT already an integer
///
/// Go's column fast path reads the datum's kind and CONVERTS anything that is
/// not `KindInt64`/`KindUint64` with `ConvertTo(TypeLonglong)` before taking
/// the modulus. `BIT(n)` is an admitted partition column and its value
/// arrives as [`Datum::Bit`], so treating a non-integer kind as zero routes
/// EVERY row of such a table into `p0` -- a silent wrong answer, since
/// `SELECT ... PARTITION (p1)` then returns nothing. CAPTURED from real TiDB
/// on `bit(8) ... partition by hash(a) partitions 3` holding `0,1,2,3`:
/// `p0` reads `0,3`, `p1` reads `1`, `p2` reads `2` -- plain `v mod 3` over
/// the bits' integer value.
///
/// # Errors
///
/// [`RoutingError::ValueOverflowsBigint`] when the conversion has no exact
/// signed reading, which is Go returning `ConvertTo`'s error from
/// `locateHashPartition` and failing the write.
pub fn locate_hash_partition(value: &Datum, num: u64) -> Result<usize, RoutingError> {
    let bits = match value {
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        // Go's `ConvertTo` returns NULL unchanged and `GetInt64` reads it as
        // 0, which is the captured `NULL -> p0`.
        Datum::Null => 0,
        other => {
            let rejected = || RoutingError::ValueOverflowsBigint(overflow_text(other));
            let converted = other
                .convert_to_in_context(
                    &tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                    &tidb_datatype::ConversionContext::strict(),
                    &tidb_datatype::SessionTimeZone::utc(),
                )
                .map_err(|_| rejected())?;
            if converted.error.is_some() {
                return Err(rejected());
            }
            match converted.value {
                Datum::Int(value) => value,
                _ => 0,
            }
        }
    };
    Ok((bits % num as i64).unsigned_abs() as usize)
}

/// The value as Go's `types.overflow` prints it inside 1690.
///
/// A `BIT` value has no signed reading to print -- the whole reason it
/// overflowed -- so it is named by the UNSIGNED integer its bits spell, which
/// is what the capture shows (`constant 18446744073709551615 overflows
/// bigint`, not `-1`).
fn overflow_text(value: &Datum) -> String {
    match value {
        Datum::Bit(literal) | Datum::BinaryLiteral(literal) => literal.to_int().value().to_string(),
        other => format!("{other:?}"),
    }
}

/// Go `tables.FindPartitionByName`: the ID of the partition named
/// `par_name`, matched with `strings.EqualFold` over both lowered names
/// (hash partitions are named p0, p1, ... automatically).
///
/// # Errors
///
/// `table.ErrUnknownPartition` when no partition has the name.
pub fn find_partition_by_name(
    meta: &tidb_model::TableInfo,
    par_name: &str,
) -> Result<i64, tidb_terror::TerrorError> {
    let par_name = tidb_hack::go_to_lower(par_name);
    // Go reads `meta.Partition.Definitions` directly.
    let found = meta.partition.as_ref().and_then(|partition| {
        partition
            .read()
            .definitions
            .snapshot()
            .iter()
            .find(|definition| definition.name.lowercase().go_equal_fold(&par_name))
            .map(|definition| definition.id)
    });
    found.ok_or_else(|| {
        crate::table_errors::ERR_UNKNOWN_PARTITION
            .gen_with_stack_by_args(&[par_name.into(), meta.name.original().to_owned().into()])
    })
}

#[cfg(test)]
mod tests {
    /// Go `tables.FindPartitionByName`: both names fold to lower case, so a
    /// partition defined as `P0` is found by `p0` and `P0`; an unknown name
    /// is `table.ErrUnknownPartition` with the lowered name.
    #[test]
    fn find_partition_by_name_folds_case_like_go() {
        let definition = |id: i64, name: &str| tidb_model::PartitionDefinition {
            id,
            name: tidb_ast::CiString::new(name),
            ..Default::default()
        };
        let mut meta = tidb_model::TableInfo::default();
        meta.name = tidb_ast::CiString::new("Tp");
        meta.partition = Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
            definitions: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(vec![
                definition(7, "P0"),
                definition(8, "p1"),
            ]),
            ..Default::default()
        }));
        for name in ["p0", "P0"] {
            assert_eq!(
                super::find_partition_by_name(&meta, name).unwrap(),
                7,
                "{name}"
            );
        }
        assert_eq!(super::find_partition_by_name(&meta, "P1").unwrap(), 8);
        let error = super::find_partition_by_name(&meta, "P9").unwrap_err();
        assert_eq!(
            error.to_string(),
            "[table:1735]Unknown partition 'p9' in table 'Tp'"
        );
    }

    /// Scalar LIST reaches routing through Go's `Column.EvalInt`, whose
    /// HYBRID arm converts a `KindMysqlBit` datum with `BinaryLiteral.ToInt`
    /// (`expression/column.go:583`). So a BIT row routes by its integer
    /// value, and falls to the DEFAULT partition like any other value that
    /// matches nothing.
    ///
    /// Refusing it outright failed even when the table HAD a default, which
    /// Go never does -- and the 1526 it raised carried a Rust `Debug`
    /// rendering where Go's message holds a decimal.
    ///
    /// RANGE does NOT convert here: its bare-column fast path uses
    /// `GetInt64`. The two methods genuinely differ, so one rule cannot serve
    /// both -- see `only_null_takes_the_lowest_partition_without_searching`.
    #[test]
    fn a_bit_value_routes_by_its_integer_in_a_scalar_list() {
        let values = [(5_i64, 0_usize), (7, 1)];
        let bit = |n: u64| Datum::Bit(tidb_datatype::BinaryLiteral::from_uint(n, None));
        assert_eq!(
            list_partition_index(&bit(5), &values, None, None, false).expect("5 is listed"),
            0
        );
        assert_eq!(
            list_partition_index(&bit(7), &values, None, None, false).expect("7 is listed"),
            1
        );
        // Unlisted, with a DEFAULT partition: the row belongs there.
        assert_eq!(
            list_partition_index(&bit(9), &values, None, Some(1), false)
                .expect("the default takes it"),
            1
        );
        // Unlisted with no default is 1526, and the value in the message is
        // the DECIMAL Go prints, not a debug rendering of the literal.
        let error = list_partition_index(&bit(9), &values, None, None, false)
            .expect_err("no partition accepts 9");
        let RoutingError::NoPartitionForValue(shown) = error else {
            panic!("expected 1526");
        };
        assert_eq!(shown, "9");
    }

    /// Go forces the lowest partition for NULL ALONE. Every other datum still
    /// searches the bounds, with the value `GetInt64` yields for it
    /// (`tables/partition.go:1548-1573`).
    ///
    /// A BIT column is the shape that reaches this: the DDL admits it as an
    /// integer partition column, and Go's `SetMysqlBit` writes only the kind
    /// and the bytes (`types/datum.go:342`), so `GetInt64` returns the
    /// untouched `i` field -- zero. Returning ordinal 0 without searching
    /// instead answered p0 for bounds `(0, 10)` where Go answers p1, because
    /// 0 is not greater than 0 and 10 is.
    #[test]
    fn only_null_takes_the_lowest_partition_without_searching() {
        let bounds = [RangeBound::Value(0), RangeBound::Value(10)];
        assert_eq!(
            range_partition_index(&Datum::Null, &bounds, false).expect("NULL routes"),
            0,
            "NULL is the one datum Go short-circuits"
        );
        assert_eq!(
            range_partition_index(
                &Datum::Bit(tidb_datatype::BinaryLiteral::from_uint(5, None)),
                &bounds,
                false
            )
            .expect("a BIT value routes"),
            1,
            "a BIT column reads as 0 and is PLACED by the bounds, not short-circuited"
        );
        // The ordinary integer path is unchanged.
        assert_eq!(
            range_partition_index(&Datum::Int(5), &bounds, false).expect("5 routes"),
            1
        );
    }
    use super::*;

    /// A column a COLUMNS partition names, for the tuple tests.
    struct Slot(&'static str, FieldType);

    impl crate::generated_column::GeneratedColumnSlot for Slot {
        fn generation(&self) -> Option<&crate::generated_column::GeneratedColumn> {
            None
        }
        fn column_type(&self) -> FieldType {
            self.1.clone()
        }
        fn column_name(&self) -> String {
            self.0.to_owned()
        }
    }

    #[test]
    fn key_routing_hashes_current_columns_in_dependency_order() {
        let field_type = FieldType::new(FieldTypeCode::VarString);
        let columns = [Slot("a", field_type.clone()), Slot("b", field_type.clone())];
        let spec = PartitionExpr {
            kind: PartitionKind::Key,
            expr: Expression::Column(tidb_expr::column::Column::new(1, field_type)),
            dependencies: vec!["b".into(), "a".into()],
        };
        let a = Datum::Bytes(b"first".to_vec());
        let b = Datum::new_collation_string_datum(
            b"Second".to_vec(),
            tidb_charset::Collation::Utf8Mb4GeneralCi,
        );
        for (row, tuple) in [
            (vec![a.clone(), b.clone()], vec![b, a.clone()]),
            (vec![a.clone()], vec![Datum::Null, a]),
        ] {
            let expected = key_partition_index_for_tuple(&tuple, 1019).unwrap();
            let routed = spec
                .locate_partition_common(1019, &row, &columns, &tidb_exprctx::NoColumns)
                .unwrap();
            assert_eq!(routed, expected);
        }
    }

    /// Go's COLUMNS partition locate converts each value to its column's
    /// type with the statement's `TypeCtx`; a value that does not convert
    /// (`ConvertTo`'s error) routes nowhere.
    #[test]
    fn a_columns_partition_value_must_convert_to_its_column() {
        let int = FieldType::new(tidb_datatype::FieldTypeCode::Long);
        let columns = [Slot("a", int.clone())];
        let names = ["a".to_owned()];
        let tuple = partition_column_tuple(
            &[Datum::new_string_datum("12")],
            &columns,
            &names,
            std::slice::from_ref(&int),
            &tidb_exprctx::NoColumns,
        )
        .expect("an integer string converts");
        assert_eq!(tuple, [Datum::Int(12)]);
        assert!(matches!(
            partition_column_tuple(
                &[Datum::new_string_datum("1x")],
                &columns,
                &names,
                std::slice::from_ref(&int),
                &tidb_exprctx::NoColumns,
            ),
            Err(RoutingError::Conversion(_))
        ));
    }

    /// Every hash routing this unit captured from real TiDB, as the rule
    /// rather than as the SQL: `|v| mod n`, NULL to the first partition.
    #[test]
    fn hash_routing_matches_the_captured_go_answers() {
        for (value, expected) in [
            (0_i64, 0_usize),
            (1, 1),
            (3, 3),
            (4, 0),
            (-1, 1),
            (-3, 3),
            (-4, 0),
            (-7, 3),
            (i64::MIN, 0),
        ] {
            assert_eq!(
                locate_hash_partition(&Datum::Int(value), 4).unwrap(),
                expected,
                "hash({value}) over 4 partitions"
            );
        }
        assert_eq!(locate_hash_partition(&Datum::Null, 4).unwrap(), 0);
        // The unsigned captures, which only agree if the value is read as a
        // 64-bit pattern: u64::MAX is -1, and 9223372036854775809 is
        // -9223372036854775807.
        assert_eq!(locate_hash_partition(&Datum::UInt(u64::MAX), 4).unwrap(), 1);
        assert_eq!(
            locate_hash_partition(&Datum::UInt(9_223_372_036_854_775_809), 4).unwrap(),
            3
        );
    }

    /// A `BIT` column's value is CONVERTED before the modulus, which is Go's
    /// `locateHashPartition` column path.
    ///
    /// CAPTURED from real TiDB on `create table tb (a bit(8), b int)
    /// partition by hash(a) partitions 3` holding `(0,0),(1,1),(2,2),(3,3)`:
    /// `select b from tb partition (p0)` reads `0,3`, `(p1)` reads `1`,
    /// `(p2)` reads `2`. Reading the datum's kind and defaulting to zero --
    /// what this did before -- puts all four in `p0` and makes `partition
    /// (p1)` return nothing.
    #[test]
    fn a_bit_column_routes_by_its_integer_value() {
        for (bits, expected) in [(0_u8, 0_usize), (1, 1), (2, 2), (3, 0)] {
            let value = Datum::Bit(tidb_datatype::BinaryLiteral::from_uint(
                u64::from(bits),
                None,
            ));
            assert_eq!(
                locate_hash_partition(&value, 3).unwrap(),
                expected,
                "hash(bit {bits}) over 3 partitions"
            );
        }
    }

    /// A `BIT(64)` value above `i64::MAX` has no signed reading, so Go's
    /// `ConvertTo` errors and the row is REJECTED.
    ///
    /// CAPTURED from real TiDB: `insert into tc values(b'1{64}', 1)` on
    /// `bit(64) ... partition by hash(a) partitions 3` answers
    /// `[types:1690]constant 18446744073709551615 overflows bigint`.
    #[test]
    fn a_bit_value_with_no_signed_reading_is_rejected() {
        let value = Datum::Bit(tidb_datatype::BinaryLiteral::from_uint(u64::MAX, None));
        match locate_hash_partition(&value, 3) {
            Err(RoutingError::ValueOverflowsBigint(text)) => {
                assert_eq!(text, "18446744073709551615");
            }
            other => panic!("expected 1690, got {other:?}"),
        }
    }

    /// Every RANGE routing this unit captured from real TiDB, as the rule.
    ///
    /// The capture is `partition by range(a) (p0 < 10, p1 < 20, pm <
    /// MAXVALUE)` over `-1, 5, 9, 10, 19, 20, 100, NULL`, read back one
    /// partition at a time with `SELECT ... PARTITION (p)`. `9` and `10`
    /// straddle the first boundary, which is the off-by-one this asserts.
    #[test]
    fn range_routing_matches_the_captured_go_answers() {
        let bounds = [
            RangeBound::Value(10),
            RangeBound::Value(20),
            RangeBound::MaxValue,
        ];
        for (value, expected) in [
            (-1_i64, 0_usize),
            (5, 0),
            (9, 0),
            (10, 1),
            (19, 1),
            (20, 2),
            (100, 2),
            (i64::MAX, 2),
        ] {
            assert_eq!(
                range_partition_index(&Datum::Int(value), &bounds, false).expect("routed"),
                expected,
                "range({value}) over 10/20/MAXVALUE"
            );
        }
        assert_eq!(
            range_partition_index(&Datum::Null, &bounds, false).expect("routed"),
            0,
            "NULL takes the lowest partition"
        );
    }

    /// Without `MAXVALUE` a value past the last bound has NO partition, and
    /// NULL still lands in the lowest one. Both captured: `INSERT (25)` is
    /// rejected while `INSERT (NULL)` succeeds and reads back from `p0`.
    #[test]
    fn a_range_table_without_maxvalue_refuses_the_value_it_cannot_place() {
        let bounds = [RangeBound::Value(10), RangeBound::Value(20)];
        assert!(matches!(
            range_partition_index(&Datum::Int(25), &bounds, false),
            Err(RoutingError::NoPartitionForValue(ref value)) if value == "25"
        ));
        assert_eq!(
            range_partition_index(&Datum::Null, &bounds, false).expect("routed"),
            0
        );
        assert_eq!(
            range_partition_index(&Datum::Int(5), &bounds, false).expect("routed"),
            0
        );
    }

    /// An unsigned partition expression compares its bounds as unsigned, so
    /// a value whose 64-bit pattern is negative is ABOVE every signed bound
    /// rather than below it.
    #[test]
    fn an_unsigned_range_compares_its_bounds_unsigned() {
        let bounds = [RangeBound::Value(10), RangeBound::MaxValue];
        assert_eq!(
            range_partition_index(&Datum::UInt(u64::MAX), &bounds, true).expect("routed"),
            1
        );
        // The same 64-bit pattern read as SIGNED is -1, which is below 10.
        assert_eq!(
            range_partition_index(&Datum::UInt(u64::MAX), &bounds, false).expect("routed"),
            0
        );
    }

    #[test]
    fn range_columns_null_is_lexicographic_not_an_unconditional_first_partition() {
        let types = vec![
            FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        ];
        let bounds = vec![
            vec![
                RangeColumnBound::Value(Datum::Int(-10)),
                RangeColumnBound::Value(Datum::Int(0)),
                RangeColumnBound::Value(Datum::Int(0)),
            ],
            vec![
                RangeColumnBound::Value(Datum::Int(10)),
                RangeColumnBound::Value(Datum::Int(0)),
                RangeColumnBound::Value(Datum::Int(0)),
            ],
        ];
        assert_eq!(
            range_columns_partition_index_for_tuple(
                &[Datum::Int(5), Datum::Null, Datum::Null],
                &bounds,
                &types,
            )
            .unwrap(),
            1,
            "the first component already places the tuple above p0"
        );
        assert_eq!(
            range_columns_partition_index_for_tuple(
                &[Datum::Int(-10), Datum::Int(0), Datum::Null],
                &bounds,
                &types,
            )
            .unwrap(),
            0,
            "NULL at the first undecided component sorts below the bound"
        );
    }

    /// A partition count that is not a power of two takes the same rule; this
    /// is the `hash(a+b) partitions 3` capture (`1+1 -> p2`, `1+2 -> p0`,
    /// `-1 + -1 -> p2`).
    #[test]
    fn hash_routing_is_not_a_power_of_two_special_case() {
        assert_eq!(locate_hash_partition(&Datum::Int(2), 3).unwrap(), 2);
        assert_eq!(locate_hash_partition(&Datum::Int(3), 3).unwrap(), 0);
        assert_eq!(locate_hash_partition(&Datum::Int(-2), 3).unwrap(), 2);
    }
}

/// Go `tables.NewPartitionExprBuildCtx`: the context a partition expression
/// and its bounds are rebuilt from stored metadata under. It is non-strict
/// and accepts every date, so constant folding can estimate a result that a
/// stored bound -- validated when its DDL ran -- would otherwise refuse
/// (Go issue 54271).
#[must_use]
pub fn partition_expr_build_ctx() -> tidb_exprstatic::EvalContext {
    use tidb_exprstatic::{with_err_level_map, with_sql_mode, with_type_flags, EvalContext};
    EvalContext::new([
        with_sql_mode(tidb_mysql::consts::ModeAllowInvalidDates),
        with_type_flags(
            tidb_datatype::STRICT_FLAGS
                .with_ignore_truncate_err(true)
                .with_ignore_zero_date_err(true)
                .with_ignore_zero_in_date_err(true)
                .with_ignore_invalid_date_err(true),
        ),
        with_err_level_map(
            tidb_errctx::LevelMap::strict()
                .with_level(tidb_errctx::ErrGroup::Truncate, tidb_errctx::Level::Ignore),
        ),
    ])
}
