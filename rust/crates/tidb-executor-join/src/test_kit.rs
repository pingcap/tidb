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

//! Fixtures the join tests share: integer sources, conditions, a drain and a
//! nested loop to compare the joins with.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
pub(crate) use tidb_exprctx::NoColumns;

use crate::joiner::JoinType;

pub(crate) const CHUNK: usize = 1024;

pub(crate) fn long() -> FieldType {
    FieldType::new(FieldTypeCode::Long)
}

pub(crate) fn schema_of(width: usize) -> Schema {
    schema_with_types(&vec![long(); width])
}

pub(crate) fn schema_with_types(types: &[FieldType]) -> Schema {
    Schema::new(types.iter().enumerate().map(|(i, field_type)| column(i, field_type.clone())).collect())
}

fn column(index: usize, field_type: FieldType) -> Column {
    let mut column = Column::new(index as i64 + 1, field_type);
    column.index = index as i64;
    column
}

/// A source that hands out prebuilt rows in `max_chunk_size` batches, so
/// the probe side really is pulled incrementally rather than in one go.
pub(crate) struct RowSource {
    meta: ExecutorMeta,
    rows: Vec<Vec<Datum>>,
    cursor: usize,
    read_rows: Arc<AtomicUsize>,
}

impl RowSource {
    pub(crate) fn new(rows: Vec<Vec<Datum>>, width: usize) -> Self {
        Self::counting(rows, width, Arc::default())
    }

    /// A source that counts the rows it handed out in `read_rows`.
    pub(crate) fn counting(rows: Vec<Vec<Datum>>, width: usize, read_rows: Arc<AtomicUsize>) -> Self {
        Self::with_types(rows, &vec![long(); width], read_rows)
    }

    pub(crate) fn with_types(rows: Vec<Vec<Datum>>, types: &[FieldType], read_rows: Arc<AtomicUsize>) -> Self {
        Self { meta: ExecutorMeta::new(schema_with_types(types), 0, CHUNK, CHUNK), rows, cursor: 0, read_rows }
    }
}

impl Executor for RowSource {
    fn open(&mut self) -> Result<(), ExecError> {
        self.cursor = 0;
        Ok(())
    }
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        let end = (self.cursor + CHUNK.min(req.required_rows())).min(self.rows.len());
        for row in &self.rows[self.cursor..end] {
            for (c, value) in row.iter().enumerate() {
                req.append_datum(c, value);
            }
        }
        self.cursor = end;
        self.read_rows.store(end, Ordering::SeqCst);
        Ok(())
    }
    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn schema(&self) -> &Schema {
        self.meta.schema()
    }
    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }
    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }
    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }
    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

/// `left.<lhs> <op> right.<rhs>`, addressed against the joined schema.
pub(crate) fn compare_on(op: &str, lhs: usize, rhs: usize, left_width: usize) -> Expression {
    compare(op, column(lhs, long()), column(left_width + rhs, long()))
}

/// `left.<lhs> = right.<rhs>`.
pub(crate) fn eq_on(lhs: usize, rhs: usize, left_width: usize) -> Expression {
    compare_on("eq", lhs, rhs, left_width)
}

/// The equality of an `IN` -- Go `IsEQCondFromIn`, the one condition whose
/// NULL `expression.EvalBool` reports as `hasNull` instead of a definite
/// non-match.
pub(crate) fn in_eq_residual(lhs: usize, rhs: usize, left_width: usize) -> Expression {
    let mut left = column(lhs, long());
    left.in_operand = true;
    compare("eq", left, column(left_width + rhs, long()))
}

fn compare(op: &str, left: Column, right: Column) -> Expression {
    let args = vec![Expression::Column(left), Expression::Column(right)];
    tidb_expr::new_function_base(&NoColumns, op, long(), args).unwrap()
}

/// `n` rows `(i % modulus, i)`, every 11th key NULL when `nulls`.
pub(crate) fn fixture(n: i64, modulus: i64, nulls: bool) -> Vec<Vec<Datum>> {
    (0..n)
        .map(|i| {
            let key = if nulls && i % 11 == 10 { Datum::Null } else { Datum::Int(i % modulus) };
            vec![key, Datum::Int(i)]
        })
        .collect()
}

/// A row as [`run`] shows it: NULL is -1, which no fixture value is.
fn int_row(row: &[Datum]) -> Vec<i64> {
    row.iter()
        .map(|value| match value {
            Datum::Int(value) => *value,
            Datum::Null => -1,
            other => panic!("unexpected datum {other:?}"),
        })
        .collect()
}

/// Opens the join, drains it and closes it.
pub(crate) fn run(join: &mut dyn Executor) -> Vec<Vec<i64>> {
    join.open().unwrap();
    let types = join.ret_field_types().to_vec();
    let mut out = Vec::new();
    let mut req = join.new_chunk();
    loop {
        join.next(&mut req).unwrap();
        if req.num_rows() == 0 {
            break;
        }
        out.extend((0..req.num_rows()).map(|row| int_row(&req.get_row(row).get_datum_row(&types))));
    }
    join.close().unwrap();
    out
}

/// The rows in no order: joins agree on rows without agreeing on their order.
pub(crate) fn as_multiset(mut rows: Vec<Vec<i64>>) -> Vec<Vec<i64>> {
    rows.sort_unstable();
    rows
}

/// What a join of `width`-column sides on `matches` answers, sorted.
pub(crate) fn nested_loop(
    join_type: JoinType,
    left: &[Vec<Datum>],
    right: &[Vec<Datum>],
    width: usize,
    matches: impl Fn(&[i64], &[i64]) -> bool,
) -> Vec<Vec<i64>> {
    let (left, right): (Vec<_>, Vec<_>) =
        (left.iter().map(|row| int_row(row)).collect(), right.iter().map(|row| int_row(row)).collect());
    let nulls = vec![-1; width];
    let mut out = Vec::new();
    let mut right_matched = vec![false; right.len()];
    for left_row in &left {
        let matched: Vec<_> = (0..right.len()).filter(|&i| matches(left_row, &right[i])).collect();
        match join_type {
            JoinType::SemiJoin if !matched.is_empty() => out.push(left_row.clone()),
            JoinType::AntiSemiJoin if matched.is_empty() => out.push(left_row.clone()),
            JoinType::SemiJoin | JoinType::AntiSemiJoin => {}
            JoinType::LeftOuter | JoinType::FullOuter if matched.is_empty() => {
                out.push([left_row.clone(), nulls.clone()].concat());
            }
            _ => out.extend(matched.iter().map(|&i| [left_row.clone(), right[i].clone()].concat())),
        }
        for i in matched {
            right_matched[i] = true;
        }
    }
    if matches!(join_type, JoinType::RightOuter | JoinType::FullOuter) {
        let missed = (0..right.len()).filter(|&i| !right_matched[i]);
        out.extend(missed.map(|i| [nulls.clone(), right[i].clone()].concat()));
    }
    as_multiset(out)
}

/// The rows' `keys` columns (left, right) are equal and not NULL.
pub(crate) fn equal_keys(keys: &[(usize, usize)]) -> impl Fn(&[i64], &[i64]) -> bool + '_ {
    |left, right| keys.iter().all(|&(l, r)| left[l] != -1 && left[l] == right[r])
}
