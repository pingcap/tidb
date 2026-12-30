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

//! Tests of [`super`].

use super::*;

/// [`attach2_task`] in a session with Go's default settings.
fn attach(
    plan: PhysicalPlan,
    tasks: Vec<Task>,
    column_ids: Option<&ColumnIdAllocator>,
    allocator: &PlanIdAllocator,
) -> Result<Task, PlanError> {
    let evaluate = &tidb_ranger::points::evaluate_static;
    attach2_task(&AttachContext { sctx: &StmtContext::for_query(), column_ids, allocator, evaluate }, plan, tasks)
}

mod attach_tests {
    use super::*;
    use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalPlan, PhysicalSelection, PhysicalSort};
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_property::stats_info::StatsInfo;
    use tidb_expr::schema::Schema;

    // All WRITTEN: Go's Attach2Task coverage is planner-integration bound.

    fn op_with_stats(tp: &str, rows: f64) -> BasePhysicalPlan {
        let allocator = PlanIdAllocator::new();
        let mut base = BasePhysicalPlan::default();
        base.base = tidb_planner_core_base::BasePlan::new(&allocator, tp, 0);
        base.base.set_stats(Some(StatsInfo::new(rows, [])));
        base
    }

    fn root_task_over(rows: f64) -> Task {
        let mut root = RootTask::default();
        root.set_plan(PhysicalPlan::TableDual(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: op_with_stats("Dual", rows),
                row_count: 0,
            }),
        ));
        Task::Root(root)
    }

    fn mpp_task_over(rows: f64) -> Task {
        Task::Mpp(Box::new(MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: op_with_stats("Dual", rows),
                row_count: 0,
            })),
            MppPartitionType::Any,
            [],
        )))
    }

    #[test]
    fn mpp_unary_attachment_follows_tiflash_pushdown_and_root_fallback() {
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base: op_with_stats("Selection", 8.0),
            ..PhysicalSelection::default()
        }));
        let pushed = attach(
            selection,
            vec![mpp_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("an empty Selection is TiFlash-pushable");
        assert!(matches!(pushed, Task::Mpp(_)));
        assert!(matches!(pushed.plan(), Some(PhysicalPlan::Selection(_))));

        // Go `scalarExprSupportedByFlash` has no `ast.Tan`.
        let unsupported = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "tan",
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Double),
            vec![tidb_expr::expression::Expression::Column(tidb_expr::column::Column::new(
                1,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Double),
            ))],
        )
        .expect("tan builds");
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base: op_with_stats("Selection", 8.0),
            conditions: vec![unsupported].into(),
            ..PhysicalSelection::default()
        }));
        let converted = attach(
            selection,
            vec![mpp_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("an unsupported Selection converts to root");
        assert!(matches!(converted, Task::Root(_)));
        assert!(matches!(converted.plan(), Some(PhysicalPlan::Selection(_))));

        let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalProjection {
            base: op_with_stats("Projection", 8.0),
            ..tidb_planner_core_operator_physicalop::PhysicalProjection::default()
        }));
        let projected = attach(
            projection,
            vec![mpp_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("an empty Projection is TiFlash-pushable");
        assert!(matches!(projected, Task::Mpp(_)));
        assert!(matches!(
            projected.plan(),
            Some(PhysicalPlan::Projection(_))
        ));
    }

    #[test]
    fn mpp_limit_and_topn_keep_the_partial_operator_inside_the_reader() {
        let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
            base: op_with_stats("Limit", 5.0),
            offset: 2,
            count: 3,
            ..tidb_planner_core_operator_physicalop::PhysicalLimit::default()
        }));
        let limited = attach(
            limit,
            vec![mpp_task_over(20.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("MPP Limit attaches");
        let Some(PhysicalPlan::Limit(root_limit)) = limited.plan() else {
            panic!("the original Limit remains at root");
        };
        let Some(PhysicalPlan::TableReader(reader)) = root_limit.base.children().first() else {
            panic!("root Limit reads through a TableReader");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_ref() else {
            panic!("the MPP reader owns the pass-through sender");
        };
        let Some(PhysicalPlan::Limit(pushed_limit)) = sender.base.children().first() else {
            panic!("the partial Limit is below the sender");
        };
        assert_eq!(pushed_limit.offset, 0);
        assert_eq!(pushed_limit.count, 5);

        let by_item = tidb_expression_aggregation::ByItems::new(
            tidb_expr::expression::Expression::Column(tidb_expr::column::Column::new(
                1,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            )),
            false,
        );
        let mut topn_base = op_with_stats("TopN", 5.0);
        topn_base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
        let topn = PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTopN {
            base: topn_base,
            by_items: vec![by_item],
            offset: 4,
            count: 6,
            ..tidb_planner_core_operator_physicalop::PhysicalTopN::default()
        }));
        let topned = attach(
            topn,
            vec![mpp_task_over(20.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("MPP TopN attaches");
        let Some(PhysicalPlan::TopN(root_topn)) = topned.plan() else {
            panic!("the original TopN remains at root");
        };
        let Some(PhysicalPlan::TableReader(reader)) = root_topn.base.children().first() else {
            panic!("root TopN reads through a TableReader");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_ref() else {
            panic!("the MPP reader owns the pass-through sender");
        };
        let Some(PhysicalPlan::TopN(pushed_topn)) = sender.base.children().first() else {
            panic!("the partial TopN is below the sender");
        };
        assert_eq!(pushed_topn.offset, 0);
        assert_eq!(pushed_topn.count, 10);
    }

    #[test]
    fn mpp_topn_materializes_heavy_by_items_once() {
        use tidb_datatype::{Datum, FieldType, FieldTypeCode, VectorFloat32};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;

        let id = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        let score = Column::new(2, FieldType::new(FieldTypeCode::Double));
        let vector = Column::new(3, FieldType::new(FieldTypeCode::VectorFloat32));
        let child_schema = Schema::new(vec![id.clone(), score.clone(), vector.clone()]);
        let mut child_base = op_with_stats("Dual", 20.0);
        child_base.base.set_schema(Some(child_schema));
        let child = PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
            base: child_base,
            row_count: 0,
        }));
        let child_task = Task::Mpp(Box::new(MppTask::new(child, MppPartitionType::Any, [])));

        let query_vector = Constant::new(
            Datum::new_vector_float32(VectorFloat32::must_create(vec![1.0, 2.0])),
            FieldType::new(FieldTypeCode::VectorFloat32),
        );
        let heavy = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "vec_l2_distance",
            FieldType::new(FieldTypeCode::Double),
            vec![
                Expression::Column(vector),
                Expression::Constant(query_vector),
            ],
        ).unwrap();
        let topn_schema = Schema::new(vec![id.clone(), score.clone()]);
        let mut topn_base = op_with_stats("TopN", 10.0);
        topn_base.base.set_schema(Some(topn_schema));
        topn_base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
        let topn = PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTopN {
            base: topn_base,
            by_items: vec![
                tidb_expression_aggregation::ByItems::new(Expression::Column(score), false),
                tidb_expression_aggregation::ByItems::new(heavy, false),
            ],
            offset: 4,
            count: 6,
            ..tidb_planner_core_operator_physicalop::PhysicalTopN::default()
        }));
        let PhysicalPlan::TopN(topn_ref) = &topn else {
            unreachable!();
        };
        assert!(tidb_expr::infer_pushdown::can_exprs_push_down_tiflash(
            &topn_ref
                .by_items
                .iter()
                .map(|item| item.expr.clone())
                .collect::<Vec<_>>()
        ));
        assert!(contain_heavy_function(&topn_ref.by_items[1].expr));
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let attached = attach(
            topn,
            vec![child_task],
            Some(&column_ids),
            &PlanIdAllocator::new(),
        )
        .expect("heavy MPP TopN attaches");
        let Some(PhysicalPlan::TopN(global)) = attached.plan() else {
            panic!("the global TopN remains at root");
        };
        let Expression::Column(global_distance) = &global.by_items[1].expr else {
            panic!("global heavy by-item was not replaced by a distance column");
        };
        assert_eq!(global_distance.index, 2);
        let Some(PhysicalPlan::TableReader(reader)) = global.base.children().first() else {
            panic!("global TopN reads through a TableReader");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_ref() else {
            panic!("the MPP reader owns the pass-through sender");
        };
        let Some(PhysicalPlan::TopN(pushed)) = sender.base.children().first() else {
            panic!("the partial TopN is below the sender");
        };
        assert_eq!(pushed.count, 10);
        let Expression::Column(pushed_distance) = &pushed.by_items[1].expr else {
            panic!("pushed heavy by-item was not replaced by a distance column");
        };
        assert_eq!(pushed_distance.unique_id, global_distance.unique_id);
        let Some(PhysicalPlan::Projection(projection)) = pushed.base.children().first() else {
            panic!("the distance projection is below the pushed TopN");
        };
        assert_eq!(projection.exprs.len(), 3);
    }

    #[test]
    fn mpp_union_sequence_and_stream_agg_preserve_go_task_shapes() {
        let union = PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalUnionAll {
            base: op_with_stats("Union", 20.0),
            mpp: true,
        }));
        let union_task = attach(
            union,
            vec![mpp_task_over(10.0), mpp_task_over(11.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("MPP UnionAll attaches");
        assert!(matches!(union_task, Task::Mpp(_)));
        assert_eq!(union_task.plan().expect("union plan").children().len(), 2);

        let sequence = PhysicalPlan::Sequence(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSequence {
            base: op_with_stats("Sequence", 20.0),
        }));
        let sequence_task = attach(
            sequence,
            vec![mpp_task_over(10.0), mpp_task_over(11.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("MPP Sequence attaches");
        assert!(matches!(sequence_task, Task::Mpp(_)));
        assert_eq!(
            sequence_task
                .plan()
                .expect("sequence plan")
                .children()
                .len(),
            2
        );

        let stream_agg = PhysicalPlan::StreamAgg(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalStreamAgg {
            base: op_with_stats("StreamAgg", 2.0),
            ..tidb_planner_core_operator_physicalop::PhysicalStreamAgg::default()
        }));
        let stream_task = attach(
            stream_agg,
            vec![mpp_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("MPP StreamAgg converts to root");
        assert!(matches!(stream_task, Task::Root(_)));
        assert!(matches!(
            stream_task.plan(),
            Some(PhysicalPlan::StreamAgg(_))
        ));
    }

    #[test]
    fn mpp_two_phase_hash_agg_attaches_partial_exchange_and_final() {
        use tidb_planner_core_base::ColumnIdAllocator;
        use tidb_planner_core_operator_physicalop::{AggMppRunMode, PhysicalHashAgg};
        use tidb_planner_property::MppPartitionColumn;
        use tidb_expression_aggregation::{names, AggFuncDesc};
        use tidb_exprctx::ZonedNoColumns;
        use tidb_datatype::SessionTimeZone;

        let plan_allocator = PlanIdAllocator::new();
        let column_allocator = ColumnIdAllocator::new();
        let group = tidb_expr::column::Column::new(
            1,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let value = tidb_expr::column::Column::new(
            2,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let count = AggFuncDesc::new(
            &ZonedNoColumns(SessionTimeZone::utc()),
            names::COUNT,
            vec![Expression::Column(value)],
            false,
        )
        .expect("count descriptor");
        let mut base = op_with_stats("HashAgg", 4.0);
        // The planner always records the child property (Go `GetChildReqProps(0)`).
        base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
        base.base.set_schema(Some(Schema::new(vec![
            tidb_expr::column::Column::new(
                3,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
            group.clone(),
        ])));
        let hash = PhysicalPlan::HashAgg(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashAgg {
            base,
            agg_funcs: vec![count].into(),
            group_by_items: vec![Expression::Column(group.clone())].into(),
            mpp_run_mode: AggMppRunMode::Mpp2Phase,
            mpp_partition_cols: vec![MppPartitionColumn {
                col: group.clone(),
                collate_id: -1,
            }],
            ..PhysicalHashAgg::default()
        }));
        let mut child_base = op_with_stats("Dual", 12.0);
        child_base.base.set_schema(Some(Schema::new(vec![
            group.clone(),
            tidb_expr::column::Column::new(
                2,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
        ])));
        let child = Task::Mpp(Box::new(MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: child_base,
                row_count: 12,
            })),
            MppPartitionType::Any,
            [],
        )));
        let attached = attach(hash, vec![child], Some(&column_allocator), &plan_allocator)
            .expect("MPP HashAgg attaches");
        let Task::Mpp(mpp) = attached else {
            panic!("two-phase MPP HashAgg remains an MPP task");
        };
        // Go `ConvertAvgForMPP` always projects over a final aggregation.
        let Some(PhysicalPlan::Projection(projection)) = mpp.plan() else {
            panic!("the final aggregation's projection is the MPP task root");
        };
        let Some(PhysicalPlan::HashAgg(final_agg)) = projection.base.children().first() else {
            panic!("final HashAgg is under the projection");
        };
        let Some(PhysicalPlan::ExchangeReceiver(receiver)) = final_agg.base.children().first()
        else {
            panic!("hash exchange sits between partial and final aggregation");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = receiver.base.children().first() else {
            panic!("receiver owns the exchange sender");
        };
        assert_eq!(sender.hash_cols[0].col.unique_id, group.unique_id);
        assert!(matches!(
            sender.base.children().first(),
            Some(PhysicalPlan::HashAgg(partial))
                if partial.agg_funcs[0].mode == tidb_expression_aggregation::AggFunctionMode::Partial1
        ));
    }

    #[test]
    fn mpp_scalar_single_distinct_builds_three_aggregation_stages() {
        use tidb_planner_core_base::ColumnIdAllocator;
        use tidb_planner_core_operator_physicalop::{AggMppRunMode, PhysicalHashAgg};
        use tidb_expression_aggregation::{names, AggFuncDesc};
        use tidb_exprctx::ZonedNoColumns;
        use tidb_datatype::SessionTimeZone;

        let plan_allocator = PlanIdAllocator::new();
        let column_allocator = ColumnIdAllocator::new();
        let ctx = ZonedNoColumns(SessionTimeZone::utc());
        let distinct_col = tidb_expr::column::Column::new(
            1,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let ordinary_col = tidb_expr::column::Column::new(
            2,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let distinct = AggFuncDesc::new(
            &ctx,
            names::COUNT,
            vec![Expression::Column(distinct_col.clone())],
            true,
        )
        .expect("distinct count descriptor");
        let ordinary = AggFuncDesc::new(
            &ctx,
            names::COUNT,
            vec![Expression::Column(ordinary_col.clone())],
            false,
        )
        .expect("ordinary count descriptor");
        let mut base = op_with_stats("HashAgg", 4.0);
        // The planner always records the child property (Go `GetChildReqProps(0)`).
        base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
        base.base.set_schema(Some(Schema::new(vec![
            tidb_expr::column::Column::new(
                3,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
            tidb_expr::column::Column::new(
                4,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
        ])));
        let hash = PhysicalPlan::HashAgg(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashAgg {
            base,
            agg_funcs: vec![distinct, ordinary].into(),
            group_by_items: Vec::new().into(),
            mpp_run_mode: AggMppRunMode::MppScalar,
            ..PhysicalHashAgg::default()
        }));
        let mut child_base = op_with_stats("Dual", 12.0);
        child_base
            .base
            .set_schema(Some(Schema::new(vec![distinct_col, ordinary_col])));
        let child = Task::Mpp(Box::new(MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: child_base,
                row_count: 12,
            })),
            MppPartitionType::Any,
            [],
        )));
        let attached = attach(hash, vec![child], Some(&column_allocator), &plan_allocator)
            .expect("three-stage scalar MPP HashAgg attaches");
        let Task::Mpp(mpp) = attached else {
            panic!("scalar MPP HashAgg remains an MPP task");
        };
        let Some(PhysicalPlan::Projection(projection)) = mpp.plan() else {
            panic!("scalar MPP output restores the original schema");
        };
        let Some(PhysicalPlan::HashAgg(final_agg)) = projection.base.children().first() else {
            panic!("projection is above the final HashAgg");
        };
        assert_eq!(final_agg.agg_funcs[0].name(), names::SUM);
        let Some(PhysicalPlan::ExchangeReceiver(single_receiver)) =
            final_agg.base.children().first()
        else {
            panic!("final aggregation is fed by a single-partition exchange");
        };
        let Some(PhysicalPlan::ExchangeSender(single_sender)) =
            single_receiver.base.children().first()
        else {
            panic!("the single-partition receiver owns its sender");
        };
        let Some(PhysicalPlan::HashAgg(middle)) = single_sender.base.children().first() else {
            panic!("the single-partition exchange feeds the middle HashAgg");
        };
        assert_eq!(
            middle.agg_funcs[0].mode,
            tidb_expression_aggregation::AggFunctionMode::Partial1
        );
        let Some(PhysicalPlan::ExchangeReceiver(hash_receiver)) = middle.base.children().first()
        else {
            panic!("the middle aggregation is fed by a hash exchange");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = hash_receiver.base.children().first()
        else {
            panic!("the hash receiver owns its sender");
        };
        assert_eq!(sender.hash_cols.len(), 1);
        assert!(matches!(
            sender.base.children().first(),
            Some(PhysicalPlan::HashAgg(partial))
                if partial.group_by_items.len() == 1
                    && partial.agg_funcs.len() == 1
                    && partial.agg_funcs[0].name() == names::COUNT
        ));
    }

    #[test]
    fn mpp_scalar_multi_distinct_builds_expand_and_three_aggregation_stages() {
        use tidb_planner_core_base::ColumnIdAllocator;
        use tidb_planner_core_operator_physicalop::{AggMppRunMode, PhysicalHashAgg};
        use tidb_expression_aggregation::{names, AggFuncDesc};
        use tidb_exprctx::ZonedNoColumns;
        use tidb_datatype::SessionTimeZone;

        let plan_allocator = PlanIdAllocator::new();
        let column_allocator = ColumnIdAllocator::new();
        let ctx = ZonedNoColumns(SessionTimeZone::utc());
        let distinct_a = tidb_expr::column::Column::new(
            1,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let distinct_b = tidb_expr::column::Column::new(
            2,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let ordinary_c = tidb_expr::column::Column::new(
            3,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let count_distinct = |column: tidb_expr::column::Column| {
            AggFuncDesc::new(&ctx, names::COUNT, vec![Expression::Column(column)], true)
                .expect("distinct count descriptor")
        };
        let ordinary = AggFuncDesc::new(
            &ctx,
            names::COUNT,
            vec![Expression::Column(ordinary_c.clone())],
            false,
        )
        .expect("ordinary count descriptor");
        let mut base = op_with_stats("HashAgg", 4.0);
        // The planner always records the child property (Go `GetChildReqProps(0)`).
        base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
        base.base.set_schema(Some(Schema::new(vec![
            tidb_expr::column::Column::new(
                4,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
            tidb_expr::column::Column::new(
                5,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
            tidb_expr::column::Column::new(
                6,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ),
        ])));
        let hash = PhysicalPlan::HashAgg(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashAgg {
            base,
            agg_funcs: vec![
                count_distinct(distinct_a.clone()),
                count_distinct(distinct_b.clone()),
                ordinary,
            ].into(),
            group_by_items: Vec::new().into(),
            mpp_run_mode: AggMppRunMode::MppScalar,
            ..PhysicalHashAgg::default()
        }));
        let source_stats = StatsInfo::new(12.0, [(1, 3.0), (2, 5.0), (3, 7.0)])
            .with_stats_version(2)
            .with_hist_coll(tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 12, 0, [], []))
            .with_group_ndvs(vec![tidb_planner_property::stats_info::GroupNdv {
                columns: vec![1, 2],
                ndv: 8.0,
            }]);
        let mut child_base = op_with_stats("Dual", 12.0);
        child_base.base.set_stats(Some(source_stats.clone()));
        child_base.base.set_schema(Some(Schema::new(vec![
            distinct_a.clone(),
            distinct_b.clone(),
            ordinary_c,
        ])));
        let child = Task::Mpp(Box::new(MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: child_base,
                row_count: 12,
            })),
            MppPartitionType::Any,
            [],
        )));
        let evaluate = &tidb_ranger::points::evaluate_static;
        let sctx = StmtContext::for_query().with_vars(|vars| vars.enable_3_stage_multi_distinct_agg = true);
        let context =
            AttachContext { sctx: &sctx, column_ids: Some(&column_allocator), allocator: &plan_allocator, evaluate };
        let attached =
            attach2_task(&context, hash, vec![child]).expect("multi-distinct scalar MPP HashAgg attaches");
        let Task::Mpp(mpp) = attached else {
            panic!("multi-distinct scalar MPP HashAgg remains an MPP task");
        };
        let Some(PhysicalPlan::Projection(projection)) = mpp.plan() else {
            panic!("scalar MPP output restores the original schema");
        };
        let Some(PhysicalPlan::HashAgg(final_agg)) = projection.base.children().first() else {
            panic!("projection is above the final HashAgg");
        };
        let Some(PhysicalPlan::ExchangeReceiver(single_receiver)) =
            final_agg.base.children().first()
        else {
            panic!("final aggregation is fed by a single-partition exchange");
        };
        let Some(PhysicalPlan::ExchangeSender(single_sender)) =
            single_receiver.base.children().first()
        else {
            panic!("the single-partition receiver owns its sender");
        };
        let Some(PhysicalPlan::HashAgg(middle)) = single_sender.base.children().first() else {
            panic!("the single-partition exchange feeds the middle HashAgg");
        };
        assert!(middle.group_by_items.is_empty());
        let Some(PhysicalPlan::ExchangeReceiver(hash_receiver)) = middle.base.children().first()
        else {
            panic!("the middle aggregation is fed by a hash exchange");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = hash_receiver.base.children().first()
        else {
            panic!("the hash receiver owns its sender");
        };
        assert_eq!(
            sender.hash_cols.len(),
            3,
            "a, b, and grouping ID partition the middle stage"
        );
        let Some(PhysicalPlan::HashAgg(partial)) = sender.base.children().first() else {
            panic!("the hash exchange feeds the partial HashAgg");
        };
        assert_eq!(partial.group_by_items.len(), 3);
        let Some(PhysicalPlan::Projection(projection)) = partial.base.children().first() else {
            panic!("ordinary aggregates are guarded below the partial HashAgg");
        };
        assert_eq!(projection.exprs.len(), 5);
        let Some(PhysicalPlan::Expand(expand)) = projection.base.children().first() else {
            panic!("the partial projection is above the grouping-set Expand");
        };
        // Go's 3-stage Expand carries the grouping sets and the grouping-id
        // column, not level projections.
        assert!(expand.level_exprs.is_empty());
        assert_eq!(expand.grouping_sets.len(), 2);
        assert!(expand.grouping_id_col.is_some());
        assert_eq!(expand.base.base.schema().map(Schema::len), Some(4));
        // Go adjust3StagePhaseAgg replicates rows, then the projection and
        // partial aggregation derive from that same expanded profile.
        let expanded_stats = expand.base.base.stats_info().expect("Expand statistics");
        assert_eq!(expanded_stats.row_count(), 24.0);
        assert_eq!(expanded_stats.col_ndvs(), source_stats.col_ndvs());
        assert_eq!(expanded_stats.group_ndvs(), source_stats.group_ndvs());
        assert_eq!(
            expanded_stats.hist_coll().map(std::sync::Arc::as_ptr),
            source_stats.hist_coll().map(std::sync::Arc::as_ptr)
        );
        assert_eq!(expanded_stats.stats_version(), source_stats.stats_version());
        assert_eq!(projection.base.base.stats_info(), Some(expanded_stats));
        assert_eq!(partial.base.base.stats_info().unwrap().row_count(), 8.0);
        assert_eq!(
            expand.base.children()[0].stats_info(),
            Some(&source_stats),
            "expansion must not mutate its child's profile",
        );
    }

    #[test]
    fn a_selection_wraps_the_root_plan_and_keeps_its_own_stats() {
        // `attachPlan2Task`'s root arm: the old plan becomes the child, the
        // new plan becomes the task's, and Count reads the NEW top's stats.
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base: op_with_stats("Selection", 8.0),
            // A real Selection has conditions; Go drops one left with none.
            conditions: vec![Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))].into(),
            ..PhysicalSelection::default()
        }));
        let task = attach(
            selection,
            vec![root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("root attaches");
        assert!((task.count() - 8.0).abs() < f64::EPSILON);
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::Selection(_)));
        assert_eq!(plan.children().len(), 1, "the old plan became the child");
    }

    #[test]
    fn an_index_join_inner_operator_inherits_probe_stats_and_receipt() {
        let mut child = root_task_over(3.0);
        let Task::Root(root) = &mut child else {
            unreachable!("the helper builds a root task");
        };
        root.index_join_info = Some(Box::new(IndexJoinInfo {
            table_id: 42,
            ..IndexJoinInfo::default()
        }));
        let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalProjection {
            base: op_with_stats("Projection", 30_000.0),
            ..tidb_planner_core_operator_physicalop::PhysicalProjection::default()
        }));

        let task =
            attach(projection, vec![child], None, &PlanIdAllocator::new()).expect("attaches");

        assert_eq!(task.count(), 3.0, "one dynamic probe, not the full input");
        let Task::Root(root) = task else {
            panic!("the projection remains a root task");
        };
        assert_eq!(
            root.index_join_info.as_ref().map(|info| info.table_id),
            Some(42),
            "the owning index join still receives the chosen access"
        );
    }

    #[test]
    fn index_join_completion_moves_unusable_equalities_to_residual_conditions() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let column = |id| Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        let outer_keys = vec![column(1), column(2)];
        let inner_keys = vec![column(11), column(12)];
        let equality = |left: &Column, right: &Column| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "eq",
                FieldType::new(FieldTypeCode::Tiny),
                vec![
                    Expression::Column(left.clone()),
                    Expression::Column(right.clone()),
                ],
            ).unwrap().into_scalar_function().unwrap()
        };
        let child = |columns: Vec<Column>| {
            let mut base = op_with_stats("TableDual", 1.0);
            base.base.set_schema(Some(Schema::new(columns)));
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual { base, row_count: 1 }))
        };
        let outer = child(outer_keys.clone());
        let inner = child(inner_keys.clone());
        let mut join = tidb_planner_core_operator_physicalop::PhysicalIndexJoin {
            inner_child_idx: 1,
            left_join_keys: outer_keys.clone(),
            right_join_keys: inner_keys.clone(),
            outer_join_keys: outer_keys.clone(),
            inner_join_keys: inner_keys.clone(),
            is_null_eq: vec![false, false],
            equal_conditions: vec![
                equality(&outer_keys[0], &inner_keys[0]).into(),
                equality(&outer_keys[1], &inner_keys[1]).into(),
            ],
            // A plain `PhysicalIndexJoin`, not an `IndexHashJoin` -- proving
            // Go's `extractOtherEQ=true` (`task.go:158,178`) applies to both.
            ..tidb_planner_core_operator_physicalop::PhysicalIndexJoin::default()
        };

        complete_physical_index_join(
            &mut join,
            IndexJoinInfo {
                table_id: 7,
                index_id: Some(8),
                range_info: String::new(),
                ranges: tidb_ranger::types::Ranges::new(),
                idx_col_lens: vec![tidb_datatype::UNSPECIFIED_LENGTH],
                key_off2_idx_off: vec![0, -1],
                range_rebuild: None,
                compare_filters: None,
            },
            &inner,
            &outer,
        )
        .expect("completes");

        assert_eq!(
            join.outer_join_keys
                .iter()
                .map(|column| column.unique_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            join.inner_join_keys
                .iter()
                .map(|column| column.unique_id)
                .collect::<Vec<_>>(),
            vec![11]
        );
        assert_eq!(join.key_off2_idx_off, vec![0]);
        assert!(join.equal_conditions.is_empty());
        // The equality unusable as a lookup key (`outer_keys[1]` /
        // `inner_keys[1]`) is restored to `other_conditions` first, but it
        // is a bare `col <eq> col` with each side in its own child's
        // schema, so Go's unconditional `extractOtherEQ` immediately
        // promotes it back out into the hash keys instead of leaving it
        // stuck as a residual filter -- for THIS plain `IndexJoin`, not
        // only for `IndexHashJoin`.
        assert!(
            join.other_conditions.is_empty(),
            "the residual equality is a plain IndexJoin's hash key too"
        );
        assert_eq!(
            join.outer_hash_keys
                .iter()
                .map(|column| column.unique_id)
                .collect::<Vec<_>>(),
            vec![outer_keys[0].unique_id, outer_keys[1].unique_id]
        );
        assert_eq!(
            join.inner_hash_keys
                .iter()
                .map(|column| column.unique_id)
                .collect::<Vec<_>>(),
            vec![inner_keys[0].unique_id, inner_keys[1].unique_id]
        );
    }

    #[test]
    fn index_join_completion_leaves_a_non_column_residual_condition_alone() {
        // The extraction only promotes a BARE `col <eq> col`
        // (`exhaust_physical_plans.go:410-437`, `expression.IsColOpCol`): a
        // residual equality against a non-column operand (a cast, a
        // constant, ...) stays a filter for every index-join kind,
        // including the plain `IndexJoin` this fix now also extracts for.
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let column = |id| Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        let outer_keys = vec![column(1)];
        let inner_keys = vec![column(11)];
        let ty = FieldType::new(FieldTypeCode::LongLong);
        let equality_against_constant = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![
                Expression::Column(outer_keys[0].clone()),
                Expression::Constant(Constant::new(Datum::Int(5), ty)),
            ],
        ).unwrap().into_scalar_function().unwrap();
        let child = |columns: Vec<Column>| {
            let mut base = op_with_stats("TableDual", 1.0);
            base.base.set_schema(Some(Schema::new(columns)));
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual { base, row_count: 1 }))
        };
        let outer = child(outer_keys.clone());
        let inner = child(inner_keys.clone());
        let mut join = tidb_planner_core_operator_physicalop::PhysicalIndexJoin {
            inner_child_idx: 1,
            left_join_keys: outer_keys.clone(),
            right_join_keys: inner_keys.clone(),
            outer_join_keys: outer_keys.clone(),
            inner_join_keys: inner_keys.clone(),
            is_null_eq: vec![false],
            equal_conditions: vec![equality_against_constant.into()],
            ..tidb_planner_core_operator_physicalop::PhysicalIndexJoin::default()
        };

        complete_physical_index_join(
            &mut join,
            IndexJoinInfo {
                table_id: 7,
                index_id: Some(8),
                range_info: String::new(),
                ranges: tidb_ranger::types::Ranges::new(),
                idx_col_lens: vec![tidb_datatype::UNSPECIFIED_LENGTH],
                key_off2_idx_off: vec![-1],
                range_rebuild: None,
                compare_filters: None,
            },
            &inner,
            &outer,
        )
        .expect("completes");

        assert_eq!(
            join.other_conditions.len(),
            1,
            "a non-column residual equality is never a hash key"
        );
        assert!(join.outer_hash_keys.is_empty());
        assert!(join.inner_hash_keys.is_empty());
    }

    #[test]
    fn a_sort_attaches_without_conversion() {
        // `attach2Task4PhysicalSort` is copy-then-attach, nothing else.
        let sort = PhysicalPlan::Sort(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSort {
            base: op_with_stats("Sort", 10.0),
            ..PhysicalSort::default()
        }));
        let task = attach(
            sort,
            vec![root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        assert!(matches!(task.plan(), Some(PhysicalPlan::Sort(_))));
    }

    #[test]
    fn an_only_column_nominal_sort_returns_the_child_task_itself() {
        // `attach2Task4NominalSort` (`task.go:853`): `if p.OnlyColumn {
        // return tasks[0] }` — the fake operator vanishes.
        let nominal = PhysicalPlan::NominalSort(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::NominalSort {
            base: op_with_stats("Sort", 10.0),
            only_column: true,
            ..tidb_planner_core_operator_physicalop::NominalSort::default()
        }));
        let task = attach(
            nominal,
            vec![root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("passes through");
        assert!(
            matches!(task.plan(), Some(PhysicalPlan::TableDual(_))),
            "the child plan is still the task's plan"
        );
    }

    #[test]
    fn an_expression_nominal_sort_attaches_without_conversion() {
        // The non-only-column arm is copy-then-attach, exactly Sort's.
        let nominal = PhysicalPlan::NominalSort(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::NominalSort {
            base: op_with_stats("Sort", 10.0),
            only_column: false,
            ..tidb_planner_core_operator_physicalop::NominalSort::default()
        }));
        let task = attach(
            nominal,
            vec![root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::NominalSort(_)));
        assert_eq!(plan.children().len(), 1, "the old plan became the child");
    }

    #[test]
    fn a_union_all_converts_every_child_and_owns_them() {
        // `attach2Task4PhysicalUnionAll` (`task.go:1573`): each child task
        // converts to root and its plan becomes a child of the union, which
        // sits in a fresh RootTask.
        let union = PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalUnionAll {
            base: op_with_stats("Union", 20.0),
            mpp: false,
        }));
        let task = attach(
            union,
            vec![root_task_over(10.0), root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::UnionAll(_)));
        assert_eq!(plan.children().len(), 2, "both children wired in");
    }

    #[test]
    fn a_partition_union_over_an_mpp_child_is_invalid() {
        // Go: "PartitionUnion cannot pushdown to tiflash ... return
        // base.InvalidTask immediately".
        let mut base = op_with_stats("Union", 20.0);
        base.base.set_tp("PartitionUnion");
        let union = PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalUnionAll { base, mpp: false }));
        let mpp_child = Task::Mpp(Box::new(MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                base: op_with_stats("Dual", 1.0),
                ..tidb_planner_core_operator_physicalop::PhysicalTableDual::default()
            })),
            tidb_planner_property::MppPartitionType::Any,
            [],
        )));
        let task = attach(
            union,
            vec![root_task_over(10.0), mpp_child],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("invalid, not error");
        assert!(task.invalid());
    }

    #[test]
    fn an_apply_builds_the_join_schema_and_inherits_both_warning_sets() {
        // `attach2Task4PhysicalApply` (`task.go:127`): both children convert,
        // the schema is BuildPhysicalJoinSchema's, and the fresh root task's
        // warnings are the concatenation of both children's.
        use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
        use tidb_expr::column::Column;
        use tidb_expr::schema::Schema;

        let child = |rows: f64, col_id: i64, not_null: bool| {
            let mut base = op_with_stats("Dual", rows);
            let mut ft = FieldType::new(FieldTypeCode::LongLong);
            if not_null {
                ft.add_flags(FieldTypeFlags::NOT_NULL);
            }
            let mut schema = Schema::default();
            schema.columns = vec![Column::new(col_id, ft)];
            base.base.set_schema(Some(schema));
            let mut root = RootTask::default();
            root.warnings.append_warning(format!("w{col_id}"));
            root.set_plan(PhysicalPlan::TableDual(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                    base,
                    ..tidb_planner_core_operator_physicalop::PhysicalTableDual::default()
                }),
            ));
            Task::Root(root)
        };

        let apply = PhysicalPlan::Apply(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalApply {
            hash_join: tidb_planner_core_operator_physicalop::PhysicalHashJoin {
                base: op_with_stats("Apply", 5.0),
                join_type: tidb_planner_core_base::LogicalJoinType::LeftOuter,
                inner_child_idx: 1,
                store_tp: Default::default(),
                mpp_shuffle_join: false,
                ..tidb_planner_core_operator_physicalop::PhysicalHashJoin::default()
            },
            ..tidb_planner_core_operator_physicalop::PhysicalApply::default()
        }));
        let task = attach(
            apply,
            vec![child(10.0, 1, true), child(3.0, 2, true)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        let Task::Root(root) = &task else {
            panic!("a root task");
        };
        assert_eq!(root.warnings.warning_count(), 2, "both children's warnings");
        let plan = task.plan().expect("a plan");
        let schema = plan.base().base.schema().expect("the built join schema");
        assert_eq!(schema.len(), 2, "left + right merged");
        assert!(
            !schema.columns[1]
                .ret_type
                .as_deref()
                .expect("a type")
                .has_flag(FieldTypeFlags::NOT_NULL),
            "LeftOuter resets NOT NULL on the right half"
        );
        assert!(
            schema.columns[0]
                .ret_type
                .as_deref()
                .expect("a type")
                .has_flag(FieldTypeFlags::NOT_NULL),
            "the left half keeps its flag"
        );
    }

    #[test]
    fn a_root_sequence_vanishes_into_its_last_childs_task() {
        // `attach2Task4PhysicalSequence` (`task.go:2259`): any non-MPP child
        // returns tasks[len-1] UNCHANGED — the sequence plan and every
        // producer's task are discarded. Go's own body, reproduced.
        let sequence = PhysicalPlan::Sequence(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSequence {
            base: op_with_stats("Sequence", 5.0),
        }));
        let task = attach(
            sequence,
            vec![
                root_task_over(1.0),
                root_task_over(2.0),
                root_task_over(3.0),
            ],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("passes through");
        let plan = task.plan().expect("a plan");
        assert!(
            matches!(plan, PhysicalPlan::TableDual(_)),
            "the LAST child's own plan, no Sequence above it"
        );
        assert!(
            (plan.stats_info().expect("stats").row_count() - 3.0).abs() < f64::EPSILON,
            "specifically the last child"
        );
    }

    #[test]
    fn a_hash_join_concatenates_warnings_right_before_left() {
        // `attach2Task4PhysicalHashJoin` (`task.go:227`):
        // `CopyFrom(&rTask.Warnings, &lTask.Warnings)` — the RIGHT child's
        // warnings come first in the replay order.
        let child = |rows: f64, warning: &str| {
            let mut root = RootTask::default();
            root.warnings.append_warning(warning);
            root.set_plan(PhysicalPlan::TableDual(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual {
                    base: op_with_stats("Dual", rows),
                    ..tidb_planner_core_operator_physicalop::PhysicalTableDual::default()
                }),
            ));
            Task::Root(root)
        };
        let join = PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin {
            base: op_with_stats("HashJoin", 5.0),
            store_tp: Default::default(),
            mpp_shuffle_join: false,
            ..tidb_planner_core_operator_physicalop::PhysicalHashJoin::default()
        }));
        let task = attach(
            join,
            vec![child(1.0, "left"), child(2.0, "right")],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        let Task::Root(root) = &task else {
            panic!("a root task");
        };
        let warnings = root.warnings.get_warnings();
        assert_eq!(
            warnings
                .iter()
                .map(|w| w.message.as_str())
                .collect::<Vec<_>>(),
            vec!["right", "left"],
            "Go copies the right child's warnings first"
        );
        assert_eq!(task.plan().expect("plan").children().len(), 2);
    }

    #[test]
    fn a_max_one_row_converts_then_attaches() {
        // No Attach2Task override: `BasePhysicalPlan.Attach2Task`
        // (`base_physical_plan.go:202`) converts to root, then attaches.
        let mor = PhysicalPlan::MaxOneRow(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalMaxOneRow {
            base: op_with_stats("MaxOneRow", 1.0),
        }));
        let task = attach(
            mor,
            vec![root_task_over(10.0)],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        assert!(matches!(task.plan(), Some(PhysicalPlan::MaxOneRow(_))));
    }

    #[test]
    fn a_max_one_row_on_a_cop_task_propagates_the_conversion_refusal() {
        // The cop child's ConvertToRootTask builds readers
        // (`convertToRootTaskImpl`), which is refused — the default attach
        // body surfaces that refusal rather than skipping the conversion.
        let mor = PhysicalPlan::MaxOneRow(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalMaxOneRow {
            base: op_with_stats("MaxOneRow", 1.0),
        }));
        let error = attach(
            mor,
            vec![Task::Cop(Box::new(CopTask::default()))],
            None,
            &PlanIdAllocator::new(),
        )
        .expect_err("refuses");
        assert!(
            format!("{error}").contains("convertToRootTaskImpl"),
            "the refusal names its Go symbol: {error}"
        );
    }

    #[test]
    fn a_selection_over_a_cop_child_converts_and_lands_at_root() {
        // `attach2Task4PhysicalSelection` (`task.go:1598`): Go pushes NO
        // selection at attach time — the cop child converts through its
        // reader and the selection sits above it at root.
        let scan = {
            let allocator = PlanIdAllocator::new();
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::default();
            base.base = tidb_planner_core_base::BasePlan::new(&allocator, "TableScan", 0);
            base.base.set_stats(Some(StatsInfo::new(9.0, [])));
            PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                base,
                physical_table_id: 1,
                table_as_name: None,
                dynamic_partition_access: None,
                tbl_cols: std::sync::Arc::new(Vec::new()),
                store_type: tidb_kv::store_type::StoreType::TiKv,
                keep_order: false,
                desc: false,
                ranges: tidb_ranger::types::Ranges::new().into(),
                ..Default::default()
            }))
        };
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base: op_with_stats("Selection", 8.0),
            // A real Selection has conditions; Go drops one left with none.
            conditions: vec![Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))].into(),
            ..PhysicalSelection::default()
        }));
        let cop = Task::Cop(Box::new(CopTask {
            table_plan: Some(scan),
            index_plan_finished: true,
            ..CopTask::default()
        }));
        let task = attach(selection, vec![cop], None, &PlanIdAllocator::new())
            .expect("converts and attaches");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::Selection(_)));
        assert!(
            matches!(plan.children().first(), Some(PhysicalPlan::TableReader(_))),
            "the selection sits ABOVE the reader"
        );
    }

    #[test]
    fn merge_limit_attachment_respects_union_intersection_and_table_filters() {
        let allocator = PlanIdAllocator::new();
        let scan = || {
            PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                base: op_with_stats("TableScan", 20.0),
                physical_table_id: 42,
                ..Default::default()
            }))
        };
        for intersection in [false, true] {
            for filtered in [false, true] {
                for keep_order in [false, true] {
                    let mut table = scan();
                    if filtered {
                        let mut base = op_with_stats("Selection", 10.0);
                        base.set_children(vec![table]);
                        table = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
                            base,
                            ..Default::default()
                        }));
                    }
                    let cop = CopTask {
                        table_plan: Some(table),
                        index_plan_finished: filtered,
                        keep_order,
                        idx_merge_part_plans: vec![scan(), scan()],
                        idx_merge_is_intersection: intersection,
                        ..Default::default()
                    };
                    let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
                        base: op_with_stats("Limit", 3.0),
                        offset: 2,
                        count: 3,
                        ..Default::default()
                    }));
                    let task = attach(limit, vec![Task::Cop(Box::new(cop))], None, &allocator).unwrap();
                    let mut plan = task.plan().unwrap();
                    if filtered {
                        assert!(
                            matches!(plan, PhysicalPlan::Limit(_)),
                            "residual filters require a root limit"
                        );
                        plan = &plan.children()[0];
                    }
                    let PhysicalPlan::IndexMergeReader(reader) = plan else {
                        panic!("pure merge table scans must embed the root limit: {plan:?}");
                    };
                    assert_eq!(reader.pushed_limit.is_some(), !filtered);
                    if let Some(limit) = reader.pushed_limit {
                        assert_eq!((limit.offset, limit.count), (2, 3));
                    }
                    for partial in &reader.partial_plans_raw {
                        assert_eq!(
                            matches!(partial, PhysicalPlan::Limit(_)),
                            !intersection && !filtered
                        );
                        if let PhysicalPlan::Limit(limit) = partial {
                            assert_eq!((limit.offset, limit.count), (0, 5));
                        }
                    }
                    assert_eq!(
                        matches!(reader.table_plan.as_ref(), Some(PhysicalPlan::Limit(_))),
                        filtered && (intersection || !keep_order)
                    );
                }
            }
        }
    }

    #[test]
    fn merge_limit_keeps_root_filters_and_restores_column_order() {
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        let allocator = PlanIdAllocator::new();
        let ty = FieldType::new(FieldTypeCode::LongLong);
        let columns = vec![Column::new(1, ty.clone()), Column::new(2, ty.clone())];
        let scan = || {
            let mut base = op_with_stats("TableScan", 20.0);
            base.base.set_schema(Some(Schema::new(columns.clone())));
            PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                base,
                physical_table_id: 42,
                ..Default::default()
            }))
        };
        for root_filter in [false, true] {
            let mut cop = CopTask {
                table_plan: Some(scan()),
                idx_merge_part_plans: vec![scan(), scan()],
                ..Default::default()
            };
            if root_filter {
                cop.root_task_conds.push(Expression::Constant(Constant::new(
                    Datum::Int(1),
                    ty.clone(),
                )));
            }
            let mut base = op_with_stats("Limit", 3.0);
            base.base
                .set_schema(Some(Schema::new(columns.iter().rev().cloned().collect())));
            let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
                base,
                offset: 1,
                count: 3,
                ..Default::default()
            }));
            let task = attach(limit, vec![Task::Cop(Box::new(cop))], None, &allocator).unwrap();
            let plan = task.plan().unwrap();
            if root_filter {
                assert!(matches!(plan, PhysicalPlan::Limit(_)));
                assert!(matches!(&plan.children()[0], PhysicalPlan::Selection(_)));
                let PhysicalPlan::IndexMergeReader(reader) = &plan.children()[0].children()[0] else {
                    panic!("merge below root filter")
                };
                assert!(reader.pushed_limit.is_none());
                assert!(reader
                    .partial_plans_raw
                    .iter()
                    .all(|partial| !matches!(partial, PhysicalPlan::Limit(_))));
            } else {
                let PhysicalPlan::Projection(projection) = plan else {
                    panic!("reordered output needs a projection")
                };
                assert_eq!(projection.exprs.len(), 2);
                for (expr, expected) in projection.exprs.iter().zip(columns.iter().rev()) {
                    let Expression::Column(column) = expr else { panic!("column projection") };
                    assert_eq!(column.unique_id, expected.unique_id);
                }
                let PhysicalPlan::IndexMergeReader(reader) = &plan.children()[0] else {
                    panic!("merge below projection")
                };
                assert!(reader.pushed_limit.is_some());
            }
        }
    }

    #[test]
    fn an_index_merge_cop_task_converts_to_the_retained_reader_tree() {
        let scan = |id: i32, rows: f64| {
            let mut base = op_with_stats("TableScan", rows);
            base.base.set_id(id);
            PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                base,
                physical_table_id: 42,
                ..tidb_planner_core_operator_physicalop::PhysicalTableScan::default()
            }))
        };
        let task = CopTask {
            table_plan: Some(scan(3, 5.0)),
            index_plan_finished: true,
            keep_order: true,
            idx_merge_part_plans: vec![scan(1, 3.0), scan(2, 2.0)],
            idx_merge_is_intersection: true,
            ..CopTask::default()
        }
        .convert_to_root_task_impl(&PlanIdAllocator::new(), &tidb_ranger::points::evaluate_static, None)
        .expect("index merge converts to a root reader");

        let PhysicalPlan::IndexMergeReader(reader) = task.plan().expect("a retained reader") else {
            panic!("index merge reader");
        };
        assert_eq!(reader.partial_plans_raw.len(), 2);
        assert!(reader.table_plan.is_some());
        assert!(reader.is_intersection_type);
        assert!(reader.keep_order);
    }

    #[test]
    fn the_attach_copies_so_the_child_task_survives() {
        // Go's bodies `Copy()` the incoming task; the caller's task must not
        // observe the wrap.
        let original = root_task_over(10.0);
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base: op_with_stats("Selection", 8.0),
            ..PhysicalSelection::default()
        }));
        let _ = attach(
            selection,
            vec![original.copy()],
            None,
            &PlanIdAllocator::new(),
        )
        .expect("attaches");
        assert!(
            matches!(original.plan(), Some(PhysicalPlan::TableDual(_))),
            "the original task keeps its own plan"
        );
    }
}

mod task_tests {
    use super::*;
    use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_property::stats_info::StatsInfo;
    // All WRITTEN: Go's coverage of the task layer is exercised through
    // planner integration suites; `task_base.go` has no unit tests of its
    // own beside them.

    fn dual_with_rows(rows: f64) -> PhysicalPlan {
        let allocator = PlanIdAllocator::new();
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::default();
        base.base =
            tidb_planner_core_base::BasePlan::new(&allocator, tidb_planner_core_operator_logicalop::LogicalTableDual::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(rows, [])));
        base.base
            .set_schema(Some(tidb_expr::schema::Schema::new(vec![
                tidb_expr::column::Column::new(
                    1,
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                ),
            ])));
        PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual { base, row_count: 0 }))
    }

    #[test]
    fn root_conversion_uses_statement_values_for_root_filters() {
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::constant::{Constant, ParamMarker};
        let allocator = PlanIdAllocator::new();
        let ty = FieldType::new(FieldTypeCode::LongLong);
        let mut parameter = Constant::new(Datum::Null, ty.clone());
        parameter.param_marker = Some(ParamMarker { order: 0 });
        let condition =
            tidb_expr::new_function_base(
                &tidb_exprctx::PlanCacheParams(&[tidb_datatype::Datum::Int(0), tidb_datatype::Datum::Int(0)]),
                "eq",
                ty.clone(),
                vec![
                    Expression::Column(tidb_expr::column::Column::new(1, ty)),
                    Expression::Constant(parameter),
                ],
            ).unwrap();
        let histogram = std::sync::Arc::new(tidb_stats::column::Column {
            histogram: tidb_stats::Histogram {
                ndv: 10,
                buckets: vec![tidb_stats::Bucket {
                    count: 100,
                    repeat: 10,
                    ndv: 10,
                    lower_bound: Datum::Int(1),
                    upper_bound: Datum::Int(10),
                }].into(),
                ..Default::default()
            },
            top_n: None,
            cmsketch: None,
            stats_version: 2,
            ..Default::default()
        });
        let mut plan = table_scan_with_rows(100.0);
        plan.base_mut()
            .base
            .set_schema(Some(tidb_expr::schema::Schema::new(vec![
                tidb_expr::column::Column::new(1, FieldType::new(FieldTypeCode::LongLong)),
            ])));
        plan.set_stats(Some(StatsInfo::new(100.0, [(1, 10.0)]).with_hist_coll(
            tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 100, 0, [(1, std::sync::Arc::unwrap_or_clone(histogram))], []),
        )));
        let mpp = Task::Mpp(Box::new(MppTask {
            plan: Some(plan.clone()),
            root_task_conds: vec![condition.clone()],
            ..Default::default()
        }));
        let task = Task::Cop(Box::new(CopTask {
            table_plan: Some(plan),
            root_task_conds: vec![condition],
            ..Default::default()
        }));
        let evaluate = |expression: &Expression| match expression {
            Expression::Constant(value) if value.param_marker.is_some() => Ok(Datum::Int(3)),
            _ => tidb_ranger::points::evaluate_static(expression),
        };
        fn filter_rows(plan: &PhysicalPlan) -> Option<f64> {
            if let PhysicalPlan::Selection(selection) = plan {
                if selection.from_data_source {
                    return plan.stats_info().map(|stats| stats.row_count());
                }
            }
            plan.children().iter().find_map(filter_rows)
        }
        for task in [task, mpp] {
            let converted = task
                .copy()
                .into_root_task_in(&allocator, &evaluate, None)
                .unwrap();
            assert_eq!(
                converted.plan().unwrap().stats_info().unwrap().row_count(),
                10.0
            );
            assert!(matches!(converted.plan(), Some(PhysicalPlan::Selection(_))));

            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&allocator, "Selection", 0);
            base.base
                .set_stats(task.plan().and_then(PhysicalPlan::stats_info).cloned());
            let parent = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                base,
                conditions: vec![].into(),
                from_data_source: false,
            }));
            let sctx = StmtContext::for_query();
            let attacher = AttachContext { sctx: &sctx, column_ids: None, allocator: &allocator, evaluate: &evaluate };
            let attached =
                attach2_task(&attacher, parent, vec![task.copy()])
                    .unwrap();
            let attached = attached.into_root_task_in(&allocator, &evaluate, None).unwrap();
            assert_eq!(filter_rows(attached.plan().unwrap()), Some(10.0));

            let property = tidb_planner_property::PhysicalProperty {
                sort_items: vec![tidb_planner_property::SortItem::from_unique_id(1, false)],
                ..Default::default()
            };
            let enforced =
                tidb_planner_core_operator_physicalop::enforce::enforce_property(
                    &property,
                    task,
                    &allocator,
                    &evaluate,
                    None,
                    &attacher,
                    None,
                )
                    .unwrap();
            let filter = &enforced.plan().unwrap().children()[0];
            assert!(matches!(filter, PhysicalPlan::Selection(_)));
            assert_eq!(filter.stats_info().unwrap().row_count(), 10.0);
        }
    }

    fn table_scan_with_rows(rows: f64) -> PhysicalPlan {
        let allocator = PlanIdAllocator::new();
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::default();
        base.base = tidb_planner_core_base::BasePlan::new(&allocator, "TableScan", 0);
        base.base.set_stats(Some(StatsInfo::new(rows, [])));
        PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
            base,
            physical_table_id: 1,
            table_as_name: None,
            dynamic_partition_access: None,
            tbl_cols: std::sync::Arc::new(Vec::new()),
            store_type: tidb_kv::store_type::StoreType::TiKv,
            keep_order: false,
            desc: false,
            ranges: tidb_ranger::types::Ranges::new().into(),
            ..Default::default()
        }))
    }

    #[test]
    fn mpp_task_converts_to_tiflash_reader_with_passthrough_sender() {
        let task = Task::Mpp(Box::new(MppTask::new(
            table_scan_with_rows(7.0),
            MppPartitionType::Any,
            [],
        )));
        let converted = task
            .into_root_task(&PlanIdAllocator::new())
            .expect("the MPP fragment converts at the root boundary");
        let Task::Root(root) = converted else {
            panic!("MPP conversion must produce a root task");
        };
        let PhysicalPlan::TableReader(reader) = root.get_plan() else {
            panic!("MPP conversion must build a table reader");
        };
        assert_eq!(reader.store_type, StoreType::TiFlash);
        assert_eq!(reader.read_req_type, ReadReqType::Mpp);
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_ref() else {
            panic!("the table reader must own the pass-through sender");
        };
        assert_eq!(
            sender.exchange_type,
            tidb_planner_core_operator_physicalop::ExchangeType::PassThrough
        );
        assert!(sender.hash_cols.is_empty());
        assert!(matches!(
            sender.base.children(),
            [PhysicalPlan::TableScan(_)]
        ));

        let mut filtered = MppTask::new(table_scan_with_rows(7.0), MppPartitionType::Any, []);
        filtered.root_task_conds = vec![Expression::Column(column_with_id(1))];
        let Task::Root(filtered_root) = Task::Mpp(Box::new(filtered))
            .into_root_task(&PlanIdAllocator::new())
            .expect("a scan-root condition becomes a root selection")
        else {
            panic!("filtered MPP conversion must produce a root task");
        };
        assert!(matches!(
            filtered_root.get_plan(),
            PhysicalPlan::Selection(_)
        ));

        let mut misplaced = MppTask::new(
            PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual::default())),
            MppPartitionType::Any,
            [],
        );
        misplaced.root_task_conds = vec![Expression::Column(column_with_id(1))];
        let converted = Task::Mpp(Box::new(misplaced))
            .into_root_task(&PlanIdAllocator::new())
            .expect("Go returns an invalid task for misplaced root conditions");
        assert!(converted.invalid());
    }

    fn column_with_id(id: i64) -> tidb_expr::column::Column {
        let mut column = tidb_expr::column::Column::new(
            id,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        column.id = id;
        column
    }

    fn scan_with_schema(
        allocator: &PlanIdAllocator,
        tp: &str,
        schema: tidb_expr::schema::Schema,
        rows: f64,
    ) -> PhysicalPlan {
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(allocator, tp, 10);
        base.base.set_schema(Some(schema));
        base.base.set_stats(Some(StatsInfo::new(rows, [])));
        match tp {
            "TableScan" => PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                base,
                physical_table_id: 1,
                store_type: tidb_kv::store_type::StoreType::TiKv,
                ..tidb_planner_core_operator_physicalop::PhysicalTableScan::default()
            })),
            "IndexScan" => PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
                base,
                physical_table_id: 1,
                index_id: 1,
                ..tidb_planner_core_operator_physicalop::PhysicalIndexScan::default()
            })),
            _ => unreachable!("only scan operators are built by this helper"),
        }
    }

    #[test]
    fn index_lookup_pushdown_builds_and_flattens_the_go_plan_shape() {
        fn check(reader: &tidb_planner_core_operator_physicalop::PhysicalIndexLookUpReader, complex: bool) {
            assert!(reader.index_look_up_push_down);
            let table_plans = reader.table_plans();
            let (index_plans, index_plans_un_nature_orders) = reader.index_plans();
            assert!(table_plans.iter().all(|plan| {
                plan.stats_info()
                    .is_some_and(|stats| stats.row_count() == 0.0)
            }));

            let mut ids = std::collections::BTreeSet::new();
            for plan in table_plans.iter().chain(&index_plans) {
                assert!(ids.insert(plan.id()), "duplicated plan id {}", plan.id());
            }

            if complex {
                assert_eq!(
                    table_plans
                        .iter()
                        .map(|plan| plan.tp())
                        .collect::<Vec<_>>(),
                    ["TableFullScan", "Selection", "Projection"]
                );
                assert_eq!(
                    index_plans
                        .iter()
                        .map(|plan| plan.tp())
                        .collect::<Vec<_>>(),
                    [
                        "IndexFullScan",
                        "Limit",
                        "TableFullScan",
                        "LocalIndexLookUp",
                        "Selection",
                        "Projection"
                    ]
                );
                assert_eq!(
                    index_plans_un_nature_orders,
                    std::collections::BTreeMap::from([(1, 3)])
                );
            } else {
                assert_eq!(table_plans[0].tp(), "TableFullScan");
                assert_eq!(
                    index_plans
                        .iter()
                        .map(|plan| plan.tp())
                        .collect::<Vec<_>>(),
                    ["IndexFullScan", "TableFullScan", "LocalIndexLookUp"]
                );
                assert_eq!(
                    index_plans_un_nature_orders,
                    std::collections::BTreeMap::from([(0, 2)])
                );
            }

            let local = index_plans
                .iter()
                .find_map(|plan| match plan {
                    PhysicalPlan::LocalIndexLookUp(local) => Some(local),
                    _ => None,
                })
                .expect("the flattened local lookup");
            assert_eq!(local.index_handle_offsets, [1]);
            assert_eq!(local.base.base.query_block_offset(), 10);
            assert_eq!(local.base.base.schema().expect("lookup schema").len(), 3);
        }

        let allocator = PlanIdAllocator::new();
        let table_schema = tidb_expr::schema::Schema::new(vec![
            column_with_id(1),
            column_with_id(2),
            column_with_id(3),
        ]);
        let index_schema =
            tidb_expr::schema::Schema::new(vec![column_with_id(2), column_with_id(1)]);

        let simple = Task::Cop(Box::new(CopTask {
            index_plan: Some(scan_with_schema(
                &allocator,
                "IndexScan",
                index_schema.clone(),
                1_000.0,
            )),
            table_plan: Some(scan_with_schema(
                &allocator,
                "TableScan",
                table_schema.clone(),
                1_000.0,
            )),
            index_lookup_push_down_by: tidb_planner_util::path::IndexLookUpPushDownByType::Hint,
            ..CopTask::default()
        }))
        .convert_to_root_task(&allocator)
        .expect("the simple lookup converts");
        let Some(PhysicalPlan::IndexLookUpReader(reader)) = simple.plan() else {
            panic!("an index lookup reader");
        };
        check(reader, false);
        let cloned = simple.plan().expect("reader").deep_clone();
        let PhysicalPlan::IndexLookUpReader(cloned) = cloned else {
            panic!("the clone remains a reader");
        };
        check(&cloned, false);

        let common_handle = Task::Cop(Box::new(CopTask {
            index_plan: Some(scan_with_schema(
                &allocator,
                "IndexScan",
                index_schema.clone(),
                1_000.0,
            )),
            table_plan: Some(scan_with_schema(
                &allocator,
                "TableScan",
                table_schema.clone(),
                1_000.0,
            )),
            common_handle_cols: vec![column_with_id(1), column_with_id(2)],
            index_lookup_push_down_by: tidb_planner_util::path::IndexLookUpPushDownByType::Hint,
            ..CopTask::default()
        }))
        .convert_to_root_task(&allocator)
        .expect("the common-handle lookup converts");
        let Some(PhysicalPlan::IndexLookUpReader(common_handle)) = common_handle.plan() else {
            panic!("an index lookup reader");
        };
        let PhysicalPlan::LocalIndexLookUp(local) = common_handle.index_plans().0[2] else {
            panic!("the local lookup");
        };
        assert!(local.index_handle_offsets.is_empty());

        let mut table_scan = scan_with_schema(&allocator, "TableScan", table_schema, 500.0);
        let mut selection_base =
            tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&allocator, "Selection", 10);
        selection_base.base.set_schema_shared(table_scan.schema_shared().cloned());
        selection_base
            .base
            .set_stats(Some(StatsInfo::new(200.0, [])));
        selection_base.set_children(vec![table_scan]);
        let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
            base: selection_base,
            conditions: Vec::new().into(),
            from_data_source: true,
        }));
        let mut projection_base =
            tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&allocator, "Projection", 10);
        projection_base
            .base
            .set_schema(Some(tidb_expr::schema::Schema::new(vec![column_with_id(
                2,
            )])));
        projection_base
            .base
            .set_stats(Some(StatsInfo::new(200.0, [])));
        projection_base.set_children(vec![selection]);
        table_scan = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalProjection {
            base: projection_base,
            exprs: Vec::new(),
            calculate_no_delay: false,
            avoid_column_evaluator: false,
        }));

        let index_scan = scan_with_schema(&allocator, "IndexScan", index_schema, 1_000.0);
        let mut limit_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&allocator, "Limit", 10);
        limit_base.base.set_schema_shared(index_scan.schema_shared().cloned());
        limit_base.base.set_stats(Some(StatsInfo::new(1_000.0, [])));
        limit_base.set_children(vec![index_scan]);
        let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
            base: limit_base,
            ..tidb_planner_core_operator_physicalop::PhysicalLimit::default()
        }));
        let complex = Task::Cop(Box::new(CopTask {
            index_plan: Some(limit),
            table_plan: Some(table_scan),
            index_lookup_push_down_by: tidb_planner_util::path::IndexLookUpPushDownByType::Hint,
            ..CopTask::default()
        }))
        .convert_to_root_task(&allocator)
        .expect("the complex lookup converts");
        let Some(PhysicalPlan::IndexLookUpReader(reader)) = complex.plan() else {
            panic!("an index lookup reader");
        };
        check(reader, true);
    }

    #[test]
    fn a_table_only_cop_task_converts_into_a_table_reader() {
        // `convertToRootTaskImpl`'s table branch (`task_base.go:571`): the
        // pushed-down plan hangs off the reader's TablePlan field, the
        // store type is read off the bottom scan, and the task's warnings
        // ride the deferred copy onto the fresh root task.
        let allocator = PlanIdAllocator::new();
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::default();
        base.base = tidb_planner_core_base::BasePlan::new(&allocator, "TableScan", 0);
        base.base.set_stats(Some(StatsInfo::new(42.0, [])));
        let scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
            base,
            physical_table_id: 9,
            table_as_name: None,
            dynamic_partition_access: None,
            tbl_cols: std::sync::Arc::new(Vec::new()),
            store_type: tidb_kv::store_type::StoreType::TiKv,
            keep_order: false,
            desc: false,
            ranges: tidb_ranger::types::Ranges::new().into(),
            ..Default::default()
        }));
        let mut cop = CopTask {
            table_plan: Some(scan),
            index_plan_finished: true,
            ..CopTask::default()
        };
        cop.warnings.append_warning("carried");
        let task = Task::Cop(Box::new(cop))
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("converts");
        let Task::Root(root) = &task else {
            panic!("a root task");
        };
        assert_eq!(root.warnings.warning_count(), 1, "the deferred copy");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        assert_eq!(
            reader.store_type,
            tidb_kv::store_type::StoreType::TiKv
        );
        assert!(
            matches!(
                reader.table_plan.as_ref(),
                Some(PhysicalPlan::TableScan(_))
            ),
            "the pushed-down side hangs off TablePlan, not the child list"
        );
        assert!(reader.base.children().is_empty());
        assert!(
            (task
                .plan()
                .expect("plan")
                .stats_info()
                .expect("stats")
                .row_count()
                - 42.0)
                .abs()
                < f64::EPSILON,
            "the reader carries the table plan's stats"
        );
    }

    #[test]
    fn cop_pushdown_wraps_uint64_row_bounds_like_go() {
        for is_topn in [false, true] {
            let allocator = PlanIdAllocator::new();
            let child = Task::Cop(Box::new(CopTask {
                table_plan: Some(table_scan_with_rows(100.0)),
                index_plan_finished: true,
                ..CopTask::default()
            }));
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(9, "Limit", 0);
            base.set_children_req_props(vec![Some(tidb_planner_property::PhysicalProperty::default())]);
            let plan = if is_topn {
                PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTopN {
                    by_items: vec![tidb_expression_aggregation::ByItems::new(
                        Expression::Column(column_with_id(1)),
                        false,
                    )],
                    base,
                    offset: u64::MAX,
                    count: 8,
                    ..Default::default()
                }))
            } else {
                PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
                    base,
                    offset: u64::MAX,
                    count: 8,
                    ..Default::default()
                }))
            };
            let task = attach(plan, vec![child], None, &allocator).unwrap();
            let root = task.plan().unwrap();
            let bound = |plan: &PhysicalPlan| match plan {
                PhysicalPlan::Limit(p) => (p.offset, p.count),
                PhysicalPlan::TopN(p) => (p.offset, p.count),
                _ => panic!("expected row bound: {plan:?}"),
            };
            assert_eq!(bound(root), (u64::MAX, 8));
            let PhysicalPlan::TableReader(reader) = &root.children()[0] else {
                panic!("expected table reader");
            };
            assert_eq!(bound(reader.table_plan.as_ref().unwrap()), (0, 7));
        }
    }

    #[test]
    fn partial_order_topn_pushes_prefix_limit_and_keeps_root_topn() {
        for partitioned in [false, true] {
            let allocator = PlanIdAllocator::new();
            let schema = tidb_expr::schema::Schema::new(vec![column_with_id(1)]);
            let cop = Task::Cop(Box::new(CopTask {
                index_plan: Some(scan_with_schema(
                    &allocator,
                    "IndexScan",
                    schema.clone(),
                    100.0,
                )),
                table_plan: Some(scan_with_schema(
                    &allocator,
                    "TableScan",
                    schema.clone(),
                    100.0,
                )),
                partial_order_match_result: Some(
                    tidb_planner_property::PartialOrderMatchResult {
                        matched: true,
                        prefix_col: Some(column_with_id(1)),
                        prefix_len: 4,
                    },
                ),
                ..CopTask::default()
            }));
            let mut topn_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&allocator, "TopN", 0);
            topn_base.base.set_schema(Some(schema));
            topn_base.base.set_stats(Some(StatsInfo::new(5.0, [])));
            let topn = PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTopN {
                base: topn_base,
                by_items: vec![tidb_expression_aggregation::ByItems::new(
                    Expression::Column(column_with_id(1)),
                    false,
                )],
                partition_by: if partitioned {
                    vec![tidb_planner_property::SortItem::new(
                        column_with_id(1),
                        false,
                    )]
                } else {
                    vec![]
                },
                offset: 2,
                count: 3,
                ..Default::default()
            }));

            let task = attach(topn, vec![cop], None, &allocator).expect("attaches");
            let Some(PhysicalPlan::TopN(root_topn)) = task.plan() else {
                panic!("partial-order TopN stays at the root: {:?}", task.plan());
            };
            assert_eq!((root_topn.offset, root_topn.count), (2, 3));
            assert_eq!(root_topn.prefix_col, Some(1));
            assert_eq!(root_topn.prefix_len, 4);
            let Some(PhysicalPlan::IndexLookUpReader(reader)) = root_topn.base.children().first()
            else {
                panic!("the cop task converts to an index lookup reader");
            };
            let Some(PhysicalPlan::Limit(limit)) = reader.index_plan.as_ref() else {
                panic!("the prefix limit is pushed to the index plan");
            };
            assert_eq!((limit.offset, limit.count), (0, 5));
            assert_eq!(limit.prefix_col, Some(1));
            assert_eq!(limit.prefix_len, 4);
            assert!(limit.partition_by.is_empty());
            assert_eq!(!root_topn.partition_by.is_empty(), partitioned);
            assert!(matches!(
                limit.base.children().first(),
                Some(PhysicalPlan::IndexScan(_))
            ));
        }
    }

    #[test]
    fn a_limit_sinks_into_the_index_lookup_reader() {
        // `sinkIntoIndexLookUp` (`task.go:733`): a root Limit over a
        // converted double read becomes the reader's PushedLimit — no root
        // Limit operator survives — and the reader plus its bare table scan
        // adopt the limit's stats.
        let double = Task::Cop(Box::new(CopTask {
            index_plan: Some(dual_with_rows(100.0)),
            table_plan: Some(table_scan_with_rows(100.0)),
            keep_order: true,
            ..CopTask::default()
        }));
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(9, "Limit", 0);
        base.base
            .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(5.0, [])));
        let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalLimit {
            base,
            partition_by: Vec::new(),
            offset: 2,
            count: 3,
            prefix_col: None,
            prefix_len: 0,
        }));
        let task =
            attach(limit, vec![double], None, &PlanIdAllocator::new()).expect("attaches");
        let Some(PhysicalPlan::IndexLookUpReader(reader)) = task.plan() else {
            panic!(
                "the limit sinks, leaving the reader on top: {:?}",
                task.plan()
            );
        };
        let pushed = reader.pushed_limit.expect("the sunk limit");
        assert_eq!((pushed.offset, pushed.count), (2, 3));
        assert!(
            (reader.base.base.stats_info().expect("stats").row_count() - 5.0).abs() < f64::EPSILON
        );
        let Some(PhysicalPlan::TableScan(scan)) = reader.table_plan.as_ref() else {
            panic!("the bare table side");
        };
        assert!(
            (scan.base.base.stats_info().expect("stats").row_count() - 5.0).abs() < f64::EPSILON,
            "the table side adopts the smaller stats"
        );
    }

    #[test]
    fn need_extra_proj_restores_origin_before_root_conditions_for_all_readers() {
        use tidb_expr::schema::Schema;

        for kind in ["table", "lookup", "merge"] {
            let allocator = PlanIdAllocator::new();
            let origin = Schema::new(vec![column_with_id(11)]);
            let expanded = Schema::new(vec![column_with_id(11), column_with_id(12)]);
            let mut cop = CopTask {
                table_plan: Some(scan_with_schema(
                    &allocator,
                    "TableScan",
                    expanded.clone(),
                    20.0,
                )),
                need_extra_proj: true,
                origin_schema: Some(origin),
                root_task_conds: vec![Expression::Column(column_with_id(11))],
                ..Default::default()
            };
            if kind == "lookup" {
                cop.index_plan = Some(scan_with_schema(
                    &allocator,
                    "IndexScan",
                    expanded.clone(),
                    20.0,
                ));
            } else if kind == "merge" {
                cop.idx_merge_part_plans.push(scan_with_schema(
                    &allocator,
                    "IndexScan",
                    expanded,
                    20.0,
                ));
            }
            let task = cop.convert_to_root_task_impl(&allocator, &tidb_ranger::points::evaluate_static, None).expect(kind);
            let PhysicalPlan::Selection(selection) = task.plan().unwrap() else {
                panic!("root conditions must remain above the projection");
            };
            let PhysicalPlan::Projection(projection) = &selection.base.children()[0] else {
                panic!("{kind}: extra columns must be projected away");
            };
            assert_eq!(projection.base.base.schema().unwrap().len(), 1);
            let [Expression::Column(column)] = projection.exprs.as_slice() else {
                panic!("origin columns must be passed through");
            };
            assert_eq!(column.unique_id, 11);
            let reader = &projection.base.children()[0];
            assert_eq!(reader.schema().unwrap().len(), 2);
            assert_eq!(projection.base.base.stats_info().unwrap().row_count(), 20.0);
            assert_eq!(
                projection.base.base.query_block_offset(),
                reader.query_block_offset()
            );
            assert!(matches!(
                (kind, reader),
                ("table", PhysicalPlan::TableReader(_))
                    | ("lookup", PhysicalPlan::IndexLookUpReader(_))
                    | ("merge", PhysicalPlan::IndexMergeReader(_))
            ));
        }
    }

    #[test]
    fn need_extra_proj_does_not_replace_pushed_aggregate_schema() {
        use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalHashAgg, PhysicalStreamAgg};
        use tidb_expr::schema::Schema;
        for double_read in [false, true] {
            for hash in [false, true] {
                let allocator = PlanIdAllocator::new();
                let input = Schema::new(vec![column_with_id(11), column_with_id(12)]);
                let mut base = BasePhysicalPlan::new(&allocator, "Aggregation", 10);
                base.base
                    .set_schema(Some(Schema::new(vec![column_with_id(21)])));
                base.base.set_stats(Some(StatsInfo::new(5.0, [])));
                base.set_children(vec![scan_with_schema(
                    &allocator,
                    "TableScan",
                    input.clone(),
                    20.0,
                )]);
                let aggregate = if hash {
                    PhysicalPlan::HashAgg(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashAgg {
                        base,
                        ..Default::default()
                    }))
                } else {
                    PhysicalPlan::StreamAgg(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalStreamAgg {
                        base,
                        ..Default::default()
                    }))
                };
                let cop = CopTask {
                    table_plan: Some(aggregate),
                    index_plan: double_read
                        .then(|| scan_with_schema(&allocator, "IndexScan", input, 20.0)),
                    need_extra_proj: true,
                    origin_schema: Some(Schema::new(vec![column_with_id(11)])),
                    ..Default::default()
                };
                let task = cop.convert_to_root_task_impl(&allocator, &tidb_ranger::points::evaluate_static, None).unwrap();
                let plan = task.plan().unwrap();
                assert!(matches!(
                    plan,
                    PhysicalPlan::TableReader(_) | PhysicalPlan::IndexLookUpReader(_)
                ));
                assert_eq!(plan.schema().unwrap().columns[0].unique_id, 21);
            }
        }
    }

    #[test]
    fn virtual_expansion_keeps_root_conditions_above_origin_projection() {
        use tidb_expr::schema::Schema;
        let allocator = PlanIdAllocator::new();
        let mut generated = column_with_id(12);
        generated.virtual_expr = Some(Box::new(Expression::Column(column_with_id(11))));
        let cop = CopTask {
            table_plan: Some(scan_with_schema(
                &allocator,
                "TableScan",
                Schema::new(vec![generated.clone()]),
                20.0,
            )),
            root_task_conds: vec![Expression::Column(generated)],
            ..Default::default()
        };
        let task = cop.convert_to_root_task_impl(&allocator, &tidb_ranger::points::evaluate_static, None).unwrap();
        let PhysicalPlan::Selection(selection) = task.plan().unwrap() else {
            panic!("Go applies root conditions after constructing the origin projection");
        };
        let PhysicalPlan::Projection(projection) = &selection.base.children()[0] else {
            panic!("virtual dependency expansion requires a projection");
        };
        assert_eq!(projection.base.base.schema().unwrap().len(), 1);
        assert_eq!(projection.base.children()[0].schema().unwrap().len(), 2);
    }

    #[test]
    fn root_task_conds_land_as_a_selection_above_the_reader() {
        // `handleRootTaskConds` (`physicalop/task.go:47`): the unpushable
        // conditions become a FromDataSource Selection above the converted
        // reader, stats scaled by Go's own histogram-miss fallback
        // (`cost.SelectionFactor` = 0.8).
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;

        let cond = Expression::Constant(Constant::new(
            Datum::Int(1),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        let task = Task::Cop(Box::new(CopTask {
            index_plan: Some(dual_with_rows(10.0)),
            root_task_conds: vec![cond],
            ..CopTask::default()
        }));
        let converted = task
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("converts");
        let Some(PhysicalPlan::Selection(selection)) = converted.plan() else {
            panic!("a Selection above the reader, got {:?}", converted.plan());
        };
        assert!(selection.from_data_source);
        assert_eq!(selection.conditions.len(), 1);
        assert!(
            (selection.base.base.stats_info().expect("stats").row_count() - 8.0).abs()
                < f64::EPSILON,
            "10 rows * SelectionFactor 0.8"
        );
        assert!(matches!(
            selection.base.children().first(),
            Some(PhysicalPlan::IndexReader(_))
        ));
    }

    #[test]
    fn root_task_filter_preserves_go_one_row_floor() {
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_stats::histogram::{Bucket, Histogram};

        let unique_id = 1;
        let histogram = Histogram {
            id: unique_id,
            ndv: 10,
            last_update_version: 1,
            buckets: vec![Bucket {
                count: 100,
                repeat: 10,
                ndv: 10,
                lower_bound: Datum::Int(1),
                upper_bound: Datum::Int(10),
            }].into(),
            ..Histogram::default()
        };
        let hist_coll = tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 100, 0, [(unique_id, tidb_stats::column::Column {
                    histogram,
                    top_n: None,
                    cmsketch: None,
                    stats_version: 2,
                    ..Default::default()
                })], []);
        let stats = StatsInfo::new(100.0, [(unique_id, 10.0)]).with_hist_coll(hist_coll);
        let mut scan = table_scan_with_rows(100.0);
        scan.base_mut().base.set_stats(Some(stats));

        let compare = |name: &str, value| {
            let long = FieldType::new(FieldTypeCode::LongLong);
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                long.clone(),
                vec![
                    Expression::Column(column_with_id(unique_id)),
                    Expression::Constant(Constant::new(Datum::Int(value), long)),
                ],
            ).unwrap()
        };
        let task = Task::Cop(Box::new(CopTask {
            table_plan: Some(scan),
            root_task_conds: vec![compare("gt", 10), compare("lt", 1)],
            ..CopTask::default()
        }));
        let converted = task
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("root conditions convert to a selection");
        let rows = converted
            .plan()
            .and_then(PhysicalPlan::stats_info)
            .expect("selection stats")
            .row_count();
        assert_eq!(
            rows, 1.0,
            "Go Selectivity floors a recognized estimate at 1 / RealtimeCount"
        );
    }

    #[test]
    fn root_task_conversion_retains_statement_ndv_scaling() {
        for ratio in [0.0, 0.5, 1.0] {
            let stats_context = TaskStatsContext {
                scale_ndv_skew_ratio: ratio,
                ..Default::default()
            };
            let stats = StatsInfo::new(1_000.0, [(1, 10.0)]);
            let mut scan = table_scan_with_rows(1_000.0);
            scan.set_stats(Some(stats.clone()));
            let conditions = vec![Expression::Column(column_with_id(1))];
            let tasks = [
                Task::Cop(Box::new(CopTask {
                    table_plan: Some(scan.clone()),
                    root_task_conds: conditions.clone(),
                    stats_context: stats_context.clone(),
                    ..Default::default()
                })),
                Task::Cop(Box::new(CopTask {
                    index_plan: Some(scan.clone()),
                    root_task_conds: conditions.clone(),
                    stats_context: stats_context.clone(),
                    ..Default::default()
                })),
                Task::Cop(Box::new(CopTask {
                    table_plan: Some(scan.clone()),
                    idx_merge_part_plans: vec![scan.clone()],
                    root_task_conds: conditions.clone(),
                    stats_context: stats_context.clone(),
                    ..Default::default()
                })),
                Task::Cop(Box::new(CopTask {
                    table_plan: Some(scan.clone()),
                    idx_merge_part_plans: vec![scan.clone(), scan.clone()],
                    idx_merge_is_intersection: true,
                    root_task_conds: conditions.clone(),
                    stats_context: stats_context.clone(),
                    ..Default::default()
                })),
                Task::Mpp(Box::new(MppTask {
                    plan: Some(scan),
                    root_task_conds: conditions,
                    stats_context: stats_context.clone(),
                    ..Default::default()
                })),
            ];
            for task in tasks {
                let root = task.into_root_task(&PlanIdAllocator::new()).unwrap();
                let actual = root.plan().unwrap().stats_info().unwrap();
                let expected = stats.scale(tidb_planner_core_cost::SELECTION_FACTOR, ratio);
                assert_eq!(actual.row_count(), expected.row_count());
                assert_eq!(actual.col_ndv(1), expected.col_ndv(1), "ratio {ratio}");
            }
        }
    }

    #[test]
    fn root_task_filter_uses_the_task_session_estimator_options() {
        use tidb_planner_cardinality::row_count_estimator::EstimatorOptions;
        use std::sync::Arc;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_stats::histogram::{Bucket, Histogram};

        let unique_id = 1;
        let histogram = Histogram {
            id: unique_id,
            ndv: 10,
            last_update_version: 1,
            buckets: vec![Bucket {
                count: 100,
                repeat: 10,
                ndv: 10,
                lower_bound: Datum::Int(1),
                upper_bound: Datum::Int(10),
            }].into(),
            ..Histogram::default()
        };
        let hist_coll = tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 1_000, 2_000, [(unique_id, tidb_stats::column::Column {
                    histogram,
                    top_n: None,
                    cmsketch: None,
                    stats_version: 2,
                    ..Default::default()
                })], []);
        let table_stats = StatsInfo::new(1_000.0, [(unique_id, 10.0)]).with_hist_coll(hist_coll);
        let compare = |name: &str, value| {
            let long = FieldType::new(FieldTypeCode::LongLong);
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                long.clone(),
                vec![
                    Expression::Column(column_with_id(unique_id)),
                    Expression::Constant(Constant::new(Datum::Int(value), long)),
                ],
            ).unwrap()
        };
        let conditions = vec![compare("gt", 12), compare("lt", 15)];
        let estimate = |estimator_options, input_rows: f64| {
            let mut scan = table_scan_with_rows(1_000.0);
            scan.base_mut().base.set_stats(Some(
                table_stats.scale(input_rows / table_stats.row_count(), 1.0),
            ));
            let task = CopTask {
                table_plan: Some(scan),
                root_task_conds: conditions.clone(),
                stats_context: TaskStatsContext {
                    tbl_col_hists: Some(Arc::new(tidb_planner_property::stats_info::TableColHists::from(table_stats.hist_coll().unwrap().as_ref().clone()))),
                    estimator_options,
                    ..Default::default()
                },
                ..CopTask::default()
            };
            let Task::Root(root) = Task::Cop(Box::new(task))
                .into_root_task(&PlanIdAllocator::new())
                .expect("cop task converts")
            else {
                panic!("cop task must convert to a root task");
            };
            root.get_plan()
                .stats_info()
                .expect("selection stats")
                .row_count()
        };

        let baseline = estimate(EstimatorOptions::default(), 1_000.0);
        let risk_adjusted = estimate(
            EstimatorOptions {
                risk_range_skew_ratio: 0.5,
                ..EstimatorOptions::default()
            },
            1_000.0,
        );
        let determinate = estimate(
            EstimatorOptions {
                risk_range_skew_ratio: 0.5,
                allow_use_modify_count: false,
                ..EstimatorOptions::default()
            },
            1_000.0,
        );

        assert!(
            (estimate(EstimatorOptions::default(), 100.0) - baseline * 0.1).abs() < 1e-9,
            "the table histogram population must stay unchanged when the reader is scaled"
        );
        assert!(risk_adjusted > baseline);
        assert_ne!(risk_adjusted, determinate);
    }

    #[test]
    fn an_index_only_cop_task_converts_into_an_index_reader() {
        // `convertToRootTaskImpl`'s index branch (`task_base.go:563`): the
        // pushed-down index plan wraps in a PhysicalIndexReader carrying its
        // stats; the DOUBLE-READ shape (both halves) now builds
        // `BuildIndexLookUpTask`'s reader, schema and stats from the TABLE
        // side (`Init`, `physical_indexlookup_reader.go:205`).
        let task = Task::Cop(Box::new(CopTask {
            index_plan: Some(dual_with_rows(4.0)),
            ..CopTask::default()
        }));
        let converted = task
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("converts");
        let Some(PhysicalPlan::IndexReader(reader)) = converted.plan() else {
            panic!("an IndexReader, got {:?}", converted.plan());
        };
        assert!(reader.index_plan.is_some());
        assert_eq!(reader.base.base.schema().expect("reader schema").len(), 1);
        assert!(
            (converted
                .plan()
                .expect("plan")
                .stats_info()
                .expect("stats")
                .row_count()
                - 4.0)
                .abs()
                < f64::EPSILON
        );

        let double = Task::Cop(Box::new(CopTask {
            index_plan: Some(dual_with_rows(1.0)),
            table_plan: Some(dual_with_rows(3.0)),
            keep_order: true,
            ..CopTask::default()
        }));
        let converted = double
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("builds");
        let Some(PhysicalPlan::IndexLookUpReader(lookup)) = converted.plan() else {
            panic!("an IndexLookUpReader, got {:?}", converted.plan());
        };
        assert!(lookup.keep_order);
        // The reader's stats are the TABLE side's, which `FinishIndexPlan`
        // (the first thing `convertToRootTaskImpl` does) has just set to the
        // index plan's.
        assert!(
            (converted
                .plan()
                .expect("plan")
                .stats_info()
                .expect("stats")
                .row_count()
                - 1.0)
                .abs()
                < f64::EPSILON
        );
    }

    /// Go `RootTask.Copy` keeps the plan POINTER (`p: t.p`) and copies only
    /// the warnings. A copy must still behave as its own value: a write
    /// through one task cannot reach the other's plan, and a task that owns
    /// its plan alone hands it over without copying.
    #[test]
    fn a_task_copy_shares_the_plan_and_writes_do_not_cross() {
        let mut original = RootTask::default();
        original.set_plan(dual_with_rows(3.0));
        let rows = |task: &RootTask| task.get_plan().stats_info().expect("stats").row_count();

        let copied = original.copy();
        assert!((rows(&copied) - 3.0).abs() < f64::EPSILON);

        let mut written = Task::Root(copied);
        written
            .plan_mut()
            .expect("plan")
            .set_stats(Some(StatsInfo::new(9.0, [])));
        assert!(
            (rows(&original) - 3.0).abs() < f64::EPSILON,
            "the write must not reach the task it was copied from"
        );
        let Task::Root(mut written) = written else {
            panic!("root task");
        };
        assert!((rows(&written) - 9.0).abs() < f64::EPSILON);

        // The warnings are copied, not shared, exactly as Go's Copy does.
        original.warnings.append_warning("one");
        assert_eq!(written.warnings.warning_count(), 0);

        // Taking the plan out of its only owner yields the same value.
        let taken = written.take_plan().expect("plan");
        assert!((taken.stats_info().expect("stats").row_count() - 9.0).abs() < f64::EPSILON);
        assert!(written.take_plan().is_none());
    }

    #[test]
    fn an_empty_root_task_is_gos_invalid_task() {
        // `base.InvalidTask` is "core's empty RootTask".
        let task = Task::invalid_task();
        assert!(task.invalid());
        assert!(task.plan().is_none());
    }

    #[test]
    fn lookup_pushdown_is_applied_only_without_keep_order() {
        let session = tidb_sessionctx::StmtContext::default();
        let build = |keep_order| {
            Task::Cop(Box::new(CopTask {
                index_plan: Some(dual_with_rows(1.0)),
                table_plan: Some(dual_with_rows(1.0)),
                index_lookup_push_down_by: tidb_planner_util::path::IndexLookUpPushDownByType::Hint,
                keep_order,
                ..CopTask::default()
            }))
            .convert_to_root_task_in(
                &PlanIdAllocator::new(),
                &tidb_ranger::points::evaluate_static,
                Some(&session),
            )
            .expect("lookup task builds")
        };

        let unordered = build(false);
        let Some(PhysicalPlan::IndexLookUpReader(reader)) = unordered.plan() else {
            panic!("an IndexLookUpReader");
        };
        // Go's `detachRootTableScanPlan` asserts the leaf IS a TableScan
        // (`physical_indexlookup.go:155`): a Dual table plan can never be
        // pushed down, so the reader keeps the ordinary two-phase lookup and
        // the flag stays off.
        assert!(!reader.index_look_up_push_down);

        assert_eq!(session.warning_count(), 0);

        // Go tells the statement when it builds the reader, whether or not
        // the search keeps it.
        let ordered = build(true);
        let Some(PhysicalPlan::IndexLookUpReader(reader)) = ordered.plan() else {
            panic!("an IndexLookUpReader");
        };
        assert!(!reader.index_look_up_push_down);
        assert_eq!(session.warning_count(), 1);
        assert!(session
            .has_warning("hint INDEX_LOOKUP_PUSHDOWN is inapplicable, keep order is not supported."));
    }

    #[test]
    fn count_reads_whichever_half_the_cop_task_has_open() {
        // `CopTask.Count` (`task_base.go:455-461`): the index half before
        // FinishIndexPlan, the table half after.
        let mut task = CopTask {
            index_plan: Some(dual_with_rows(7.0)),
            table_plan: Some(dual_with_rows(99.0)),
            ..CopTask::default()
        };
        assert!((task.count() - 7.0).abs() < f64::EPSILON);
        task.finish_index_plan();
        // FinishIndexPlan moved the INDEX stats onto the table half: the
        // table read sees exactly the rows the index found.
        assert!((task.count() - 7.0).abs() < f64::EPSILON);
    }

    #[test]
    fn copies_never_share_a_warnings_slice() {
        // The whole point of `SimpleWarnings.Copy` per Go's comments.
        let mut original = Task::Root(RootTask::default());
        original.append_warning("first");
        let mut copied = original.copy();
        copied.append_warning("second");
        let Task::Root(original) = &original else {
            unreachable!()
        };
        let Task::Root(copied) = &copied else {
            unreachable!()
        };
        assert_eq!(original.warnings.warning_count(), 1);
        assert_eq!(copied.warnings.warning_count(), 2);
    }

    #[test]
    fn the_warning_cap_is_gos_max_uint16() {
        let mut warnings = SimpleWarnings::default();
        for i in 0..u32::from(u16::MAX) + 10 {
            warnings.append_warning(format!("w{i}"));
        }
        assert_eq!(warnings.warning_count(), usize::from(u16::MAX));
    }

    #[test]
    fn converting_a_non_root_task_refuses_by_name() {
        let cop = Task::Cop(Box::new(CopTask::default()));
        let error = cop
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect_err("refuses");
        assert!(format!("{error:?}").contains("convertToRootTaskImpl"));
        let mpp = Task::Mpp(Box::new(MppTask::default()));
        let error = mpp
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect_err("refuses");
        assert!(format!("{error:?}").contains("ConvertToRootTaskImpl"));
    }

    #[test]
    fn a_root_task_converts_by_copying() {
        let mut root = RootTask::default();
        root.set_plan(dual_with_rows(3.0));
        let task = Task::Root(root);
        let converted = task
            .convert_to_root_task(&PlanIdAllocator::new())
            .expect("root -> root");
        assert!(!converted.invalid());
        assert!((converted.count() - 3.0).abs() < f64::EPSILON);
    }
}

mod mpp_hash_key_tests {
    use super::*;
    use tidb_expr::column::Column;
    use tidb_expr::schema::Schema;
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_core_operator_physicalop::task::MppTask;
    use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalProjection, PhysicalTableScan};
    use tidb_planner_property::{MppPartitionColumn, PhysicalProperty};

    fn column(unique_id: i64, code: tidb_datatype::FieldTypeCode) -> Column {
        Column::new(unique_id, tidb_datatype::FieldType::new(code))
    }

    fn key(col: &Column, collate_id: i32) -> MppPartitionColumn {
        MppPartitionColumn { col: col.clone(), collate_id }
    }

    fn hashed_child(allocator: &PlanIdAllocator, cols: &[Column], keys: Vec<MppPartitionColumn>) -> MppTask {
        let mut base = BasePhysicalPlan::new(allocator, "TableFullScan", 0);
        base.base.set_schema(Some(Schema::new(cols.to_vec())));
        MppTask {
            plan: Some(PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan { base, ..PhysicalTableScan::default() }))),
            part_tp: MppPartitionType::Hash,
            hash_cols: keys,
            ..MppTask::default()
        }
    }

    /// Go `TestMPPProjectionPreservesHashKeys` (90606ad7e57).
    #[test]
    fn test_mpp_projection_preserves_hash_keys() {
        use tidb_datatype::FieldTypeCode::Varchar;
        let allocator = PlanIdAllocator::new();
        let (a, b, alias) = (column(1, Varchar), column(2, Varchar), column(3, Varchar));
        let keys = vec![key(&a, 46), key(&b, 63)];
        let required = PhysicalProperty {
            task_tp: tidb_planner_property::task_type::TaskType::Mpp,
            mpp_partition_tp: MppPartitionType::Hash,
            mpp_partition_cols: keys.clone(),
            ..PhysicalProperty::default()
        };
        let e = |col: &Column| Expression::Column(col.clone());
        for (name, exprs, schema, parent_key, preserves) in [
            ("reordered", vec![e(&b), e(&a)], vec![b.clone(), a.clone()], b.clone(), true),
            ("renamed", vec![e(&a), e(&b)], vec![a.clone(), alias.clone()], alias.clone(), false),
            ("pruned", vec![e(&a)], vec![a.clone()], b.clone(), false),
            ("replaced", vec![e(&a), e(&a)], vec![a.clone(), b.clone()], b.clone(), false),
        ] {
            let mut logical = tidb_planner_core_operator_logicalop::LogicalProjection {
                exprs: exprs.clone(),
                ..Default::default()
            };
            logical.base.base.set_schema(Some(Schema::new(schema.clone())));
            let mut parent_prop = required.clone_essential_fields();
            parent_prop.mpp_partition_cols = vec![keys[0].clone(), key(&parent_key, keys[1].collate_id)];
            assert_eq!(logical.try_to_get_child_prop(&parent_prop).is_some(), preserves, "{name}");

            let project = |prop: PhysicalProperty| {
                let mut base = BasePhysicalPlan::new(&allocator, "Projection", 0);
                base.base.set_schema(Some(Schema::new(schema.clone())));
                base.set_children_req_props(vec![Some(prop)]);
                let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
                    base,
                    exprs: exprs.clone(),
                    calculate_no_delay: false,
                    avoid_column_evaluator: false,
                }));
                attach(projection, vec![Task::Mpp(Box::new(hashed_child(&allocator, &[a.clone(), b.clone()], keys.clone())))], None, &allocator)
                    .unwrap()
            };
            let Task::Mpp(mpp) = project(PhysicalProperty {
                task_tp: tidb_planner_property::task_type::TaskType::Mpp,
                ..PhysicalProperty::default()
            }) else {
                panic!("{name}: an MPP task");
            };
            if preserves {
                assert_eq!(mpp.part_tp, MppPartitionType::Hash, "{name}");
                assert!(mpp.hash_cols.iter().zip(&keys).all(|(got, want)| got.equal(want)), "{name}");
            } else {
                assert_eq!(mpp.part_tp, MppPartitionType::Any, "{name}");
                assert!(mpp.hash_cols.is_empty(), "{name}");
                assert!(project(required.clone()).invalid(), "{name}");
            }
        }
    }

    /// Go `TestMPPExpandPreservesHashKeys` (90606ad7e57).
    #[test]
    fn test_mpp_expand_preserves_hash_keys() {
        use tidb_datatype::FieldTypeCode::Long;
        let allocator = PlanIdAllocator::new();
        let (a, b) = (column(1, Long), column(2, Long));
        let keys = vec![key(&a, 0), key(&b, 0)];
        let expand_with = |second_level_b: Expression| {
            let mut base = BasePhysicalPlan::new(&allocator, "Expand", 0);
            base.base.set_schema(Some(Schema::new(vec![a.clone(), b.clone()])));
            let expand = PhysicalPlan::Expand(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::expand::PhysicalExpand {
                base,
                level_exprs: vec![
                    vec![Expression::Column(a.clone()), Expression::Column(b.clone())],
                    vec![Expression::Column(a.clone()), second_level_b],
                ],
                ..Default::default()
            }));
            let Task::Mpp(mpp) = attach(
                expand,
                vec![Task::Mpp(Box::new(hashed_child(&allocator, &[a.clone(), b.clone()], keys.clone())))],
                None,
                &allocator,
            )
            .unwrap() else {
                panic!("an MPP task");
            };
            mpp
        };
        let preserved = expand_with(Expression::Column(b.clone()));
        assert_eq!(preserved.part_tp, MppPartitionType::Hash);
        assert!(preserved.hash_cols.iter().zip(&keys).all(|(got, want)| got.equal(want)));
        // Go `NewNullWithFieldType(tp)`.
        let nulled = expand_with(Expression::Constant(tidb_expr::constant::Constant::new(
            tidb_datatype::Datum::Null,
            tidb_datatype::FieldType::new(Long),
        )));
        assert_eq!(nulled.part_tp, MppPartitionType::Any);
        assert!(nulled.hash_cols.is_empty());
    }
}
