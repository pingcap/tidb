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

//! Go `merge_avg.go`.

use std::collections::HashMap;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::column::Column;
use tidb_datatype::{Decimal, EvalType, FieldType, MyDecimal};
use tidb_driver_error::ExecError;

use crate::exec::{Exec, Mapping, MergeWorkerData};
use crate::merge::{
    annotate, err, get_dep_column, resolve_dep_ref, resolve_field_type_by_col_id, validate_dep_ref_source,
    validate_signed_int_type, AggMerger, DepRef, DepRefSource,
};

impl Exec<'_> {
    /// Go `buildAvgMerger`.
    pub(crate) fn build_avg_merger(
        &self,
        mapping: &Mapping,
        col_id_to_computed_idx: &HashMap<i64, usize>,
        child_types: &[FieldType],
    ) -> Result<Box<dyn AggMerger>, ExecError> {
        let &[output_col_id] = mapping.col_id.as_slice() else {
            return Err(err(format!("AVG mapping expects exactly 1 output column, got {}", mapping.col_id.len())));
        };
        let &[sum_id, count_expr_id, count_star_id] = mapping.dependency_col_id.as_slice() else {
            return Err(err(format!(
                "AVG mapping expects SUM, COUNT(expr), COUNT(*) dependencies, got {}",
                mapping.dependency_col_id.len()
            )));
        };
        let ret_tp =
            resolve_field_type_by_col_id(output_col_id, child_types).map_err(|e| annotate(e, "AVG mapping output"))?;
        let ret_eval_type = ret_tp.eval_type();
        if ret_eval_type != EvalType::Decimal && ret_eval_type != EvalType::Real {
            return Err(err(format!("AVG mapping output must be decimal or real, got {ret_eval_type}")));
        }

        let resolve = |dep_id: i64| {
            let dep_ref = resolve_dep_ref(dep_id, col_id_to_computed_idx, self.delta_agg_col_count)
                .and_then(|dep_ref| validate_dep_ref_source(dep_ref, DepRefSource::FromComputed).map(|()| dep_ref))
                .map_err(|e| annotate(e, format!("AVG mapping dependency col {dep_id}")))?;
            Ok::<_, ExecError>((dep_ref, resolve_field_type_by_col_id(dep_id, child_types)?))
        };
        let (sum_ref, sum_tp) = resolve(sum_id)?;
        if sum_tp.eval_type() != ret_eval_type {
            return Err(err(format!(
                "AVG SUM dependency type {} does not match AVG output type {ret_eval_type}",
                sum_tp.eval_type()
            )));
        }
        let count = |i: usize, dep_id: i64| {
            let (dep_ref, tp) = resolve(dep_id)?;
            validate_signed_int_type(tp).map_err(|e| annotate(e, format!("AVG count dependency {i}")))?;
            Ok::<_, ExecError>(dep_ref)
        };
        Ok(Box::new(AvgMerger {
            output_cols: vec![output_col_id],
            sum_ref,
            count_expr_ref: count(1, count_expr_id)?,
            count_star_ref: count(2, count_star_id)?,
            ret_tp: ret_tp.clone(),
            div_precision_increment: self.div_precision_increment,
        }))
    }
}

/// Go `avgMerger`.
pub(crate) struct AvgMerger {
    pub(crate) output_cols: Vec<i64>,
    pub(crate) sum_ref: DepRef,
    pub(crate) count_expr_ref: DepRef,
    pub(crate) count_star_ref: DepRef,
    pub(crate) ret_tp: FieldType,
    pub(crate) div_precision_increment: u32,
}

impl AvgMerger {
    /// Go's `types.DecimalDiv` and `Round` of one row.
    fn decimal_average(&self, sum: &MyDecimal, count: i64) -> Result<MyDecimal, ExecError> {
        let (avg, error) = Decimal::from_my_decimal(sum)
            .decimal_div(&Decimal::from_int(count), self.div_precision_increment)
            .expect("the count is positive");
        if let Some(error) = error {
            return Err(error.into());
        }
        let frac = match self.ret_tp.decimal() {
            tidb_datatype::UNSPECIFIED_LENGTH => tidb_mysql::consts::MaxDecimalScale,
            frac => frac,
        };
        match avg.round(frac as i32, tidb_datatype::RoundMode::HalfUp) {
            (avg, None) => Ok(avg.to_my_decimal()),
            (_, Some(error)) => Err(error.into()),
        }
    }
}

impl AggMerger for AvgMerger {
    fn output_col_ids(&self) -> &[i64] {
        &self.output_cols
    }

    fn merge_chunk(
        &self,
        input: &Chunk,
        computed_by_order: &[Column],
        output_cols: &mut [Option<Column>],
        _: &mut MergeWorkerData,
    ) -> Result<(), ExecError> {
        // AVG is finalized from the updated SUM/COUNT state, never from the old AVG value.
        let sum_col = get_dep_column(input, computed_by_order, self.sum_ref)?;
        let count_expr_col = get_dep_column(input, computed_by_order, self.count_expr_ref)?;
        let count_star_col = get_dep_column(input, computed_by_order, self.count_star_ref)?;
        let is_real = self.ret_tp.eval_type() == EvalType::Real;
        let num_rows = input.num_rows();
        let mut result_col = Column::new_column(&self.ret_tp, num_rows);
        for row_idx in 0..num_rows {
            let count_expr = count_expr_col.get_int64(row_idx);
            let count_star = count_star_col.get_int64(row_idx);
            if count_expr > count_star {
                return Err(err(format!(
                    "AVG count invariant violated: count(expr)={count_expr} exceeds count(*)={count_star}"
                )));
            }
            if count_expr == 0 {
                result_col.append_null();
                continue;
            }
            if sum_col.is_null(row_idx) {
                return Err(err("AVG state invariant violated: positive COUNT(expr) with NULL SUM"));
            }
            if is_real {
                result_col.append_float64(sum_col.get_float64(row_idx) / count_expr as f64);
            } else {
                result_col.append_my_decimal(&self.decimal_average(&sum_col.get_my_decimal(row_idx), count_expr)?);
            }
        }
        drop((sum_col, count_expr_col, count_star_col));
        output_cols[0] = Some(result_col);
        Ok(())
    }
}
