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

//! Complete and Final FIRST_ROW over a grouped table read can reuse its partial
//! function unchanged. The split copies its args and return type and changes
//! only the mode. build_first_row ignores that distinction.

use super::{AggFuncDesc, AggFunctionMode, Expression, PhysicalPlan};

pub(super) fn eligible(
    child: Option<&PhysicalPlan>,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
) -> bool {
    matches!(child, Some(PhysicalPlan::TableReader(reader))
        if reader.store_type == tidb_kv::store_type::StoreType::TiKv)
        && !group_by.is_empty()
        && group_by.iter().all(|e| matches!(e, Expression::Column(_)))
        && !descriptors.is_empty()
        && tidb_expression_aggregation::is_all_first_row(descriptors)
        && descriptors.iter().all(|d| {
            matches!(d.mode, AggFunctionMode::Complete | AggFunctionMode::Final)
                && !d.has_distinct
                && d.order_by_items.is_empty()
                && matches!(d.base.args.as_slice(), [Expression::Column(_)])
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode, SessionTimeZone};
    use tidb_expr::column::Column;
    use tidb_exprctx::ZonedNoColumns;
    use tidb_kv::store_type::StoreType;
    use tidb_planner_core_operator_physicalop::{
        BasePhysicalPlan, PhysicalTableReader, PlanBox, physical_table_reader::ReadReqType,
    };

    #[test]
    fn grouped_first_row_requires_a_plain_column_and_a_tikv_reader() {
        let reader = |store_type| {
            PhysicalPlan::TableReader(PlanBox::new(PhysicalTableReader {
                base: BasePhysicalPlan::with_id(2, "TableReader", 0),
                table_plan: None,
                store_type,
                is_common_handle: false,
                read_req_type: ReadReqType::Cop,
                plan_part_info: None,
                table_scan_and_partition_infos: Vec::new(),
                exec_memo: Default::default(),
            }))
        };
        let tikv = reader(StoreType::TiKv);
        let ty = FieldType::new(FieldTypeCode::LongLong);
        let keys = [Expression::Column(Column::new(1, ty.clone()))];
        let ctx = ZonedNoColumns(SessionTimeZone::utc());
        let mut first = [AggFuncDesc::new(&ctx, "firstrow", keys.to_vec(), false).unwrap()];
        let sum = AggFuncDesc::new(&ctx, "sum", keys.to_vec(), false).unwrap();
        let computed =
            [
                tidb_expr::new_function_base(
                    &ctx,
                    "gt",
                    ty,
                    vec![keys[0].clone(), keys[0].clone()],
                )
                .unwrap(),
            ];
        assert!(eligible(Some(&tikv), &first, &keys));
        assert!(!eligible(Some(&reader(StoreType::TiFlash)), &first, &keys));
        assert!(!eligible(None, &first, &keys));
        assert!(!eligible(Some(&tikv), &first, &[]));
        assert!(!eligible(Some(&tikv), &first, &computed));
        assert!(!eligible(Some(&tikv), &[sum], &keys));
        first[0].mode = AggFunctionMode::Final;
        assert!(eligible(Some(&tikv), &first, &keys));
        first[0].mode = AggFunctionMode::Partial2;
        assert!(!eligible(Some(&tikv), &first, &keys));
    }
}
