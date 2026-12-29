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

//! Go `LogicalPlan.ExtractFD`: the operators' `extract_fd` methods derive a
//! plan's functional dependencies bottom-up; what they share is here.

use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{column_refs, extract_cor_columns};
use tidb_funcdep::FdSet;
use tidb_intset::FastIntSet;
use tidb_planner_core_base::ColumnIdAllocator;
use tidb_planner_util::funcdep_misc::{extract_constant_cols, extract_equivalence_cols, extract_not_null_from_conds};

use crate::{BaseLogicalPlan, LogicalPlan};

/// What Go's `ExtractFD` methods reach through `p.SCtx()`.
pub(crate) struct FdExtractionContext<'a> {
    /// Go `p.SCtx()`, which the null-reject proofs evaluate under.
    pub(crate) eval: &'a dyn tidb_exprctx::Columns,
    /// Go `SessionVars.AllocPlanColumnID()`, which names an expression the
    /// dependencies speak of.
    pub(crate) column_ids: &'a ColumnIdAllocator,
    /// Go `SessionVars.MapHashCode2UniqueID4ExtendedCol`.
    pub(crate) projected_expression_ids: hashbrown::HashMap<Vec<u8>, i64>,
}

impl FdExtractionContext<'_> {
    fn collect_projected_expressions(&mut self, plan: &LogicalPlan) {
        for child in plan.children() {
            self.collect_projected_expressions(child);
        }
        let LogicalPlan::Projection(projection) = plan else {
            return;
        };
        if !projection.fd_expression_ids_registered {
            return;
        }
        for (expression, output) in projection.exprs.iter().zip(plan.schema().into_iter().flat_map(|schema| &schema.columns)) {
            let mut expression = expression.clone();
            self.projected_expression_ids.insert(expression.hash_code().to_vec(), output.unique_id);
        }
    }
}

/// The unique ids of a schema's columns.
pub(crate) fn schema_columns(schema: Option<&Schema>) -> FastIntSet {
    FastIntSet::new(schema.into_iter().flat_map(|schema| &schema.columns).map(|column| column.unique_id))
}

/// Applies to `fds` what `conditions` prove, in the order the operators do:
/// the NOT NULL columns, the constants, then the equivalences.
pub(crate) fn add_condition_facts(ctx: &FdExtractionContext<'_>, fds: &mut FdSet, conditions: &[Expression]) {
    let not_null = extract_not_null_from_conds(conditions, ctx.eval);
    let constants = extract_constant_cols(conditions, ctx.column_ids, fds);
    let equivalences = extract_equivalence_cols(conditions, ctx.column_ids, fds);
    fds.make_not_null(not_null);
    fds.add_constants(constants);
    for [left, right] in equivalences {
        fds.add_equivalence(left, right);
    }
}

/// The columns, correlated ones included, that determine an expression.
pub(crate) fn expression_determinants(expression: &Expression) -> FastIntSet {
    let columns = column_refs(expression).into_iter().map(|column| column.unique_id);
    let correlated = extract_cor_columns(expression).into_iter().map(|column| column.column.unique_id);
    FastIntSet::new(columns.chain(correlated))
}

/// Go `util.IsNullRejected(p.SCtx(), p.Schema(), x)`.
pub(crate) fn is_null_rejected_by_schema(ctx: &FdExtractionContext<'_>, expression: &Expression, schema: Option<&Schema>) -> bool {
    schema.is_some_and(|schema| {
        let columns = schema.columns.iter().map(|column| column.unique_id).collect::<Vec<_>>();
        tidb_planner_util::null_misc::is_null_rejected_by(ctx.eval, expression, &columns)
    })
}

impl BaseLogicalPlan {
    /// Go `BaseLogicalPlan.ExtractFD` (`base_logical_plan.go`): the
    /// children's dependencies together.
    pub(crate) fn extract_fd(&self, ctx: &mut FdExtractionContext<'_>) -> FdSet {
        let mut fds = FdSet::new();
        for child in self.children() {
            fds.add_from(&child.extract_fd_with_context(ctx));
        }
        fds
    }
}

impl LogicalPlan {
    /// Go `LogicalPlan.ExtractFD`: derive the dependency set bottom-up from
    /// the concrete logical operator rather than an exchange-local shortcut.
    #[must_use]
    pub fn extract_fd(&self, eval: &dyn tidb_exprctx::Columns, column_ids: &ColumnIdAllocator) -> FdSet {
        let mut context =
            FdExtractionContext { eval, column_ids, projected_expression_ids: hashbrown::HashMap::new() };
        context.collect_projected_expressions(self);
        self.extract_fd_with_context(&mut context)
    }

    /// Go's interface call `p.ExtractFD()`.
    pub(crate) fn extract_fd_with_context(&self, ctx: &mut FdExtractionContext<'_>) -> FdSet {
        match self {
            Self::DataSource(source) => source.extract_fd(ctx),
            Self::Selection(selection) => selection.extract_fd(ctx),
            Self::Projection(projection) => projection.extract_fd(ctx),
            Self::Join(join) => join.extract_fd(ctx),
            Self::Apply(apply) => apply.extract_fd(ctx),
            Self::Aggregation(aggregation) => aggregation.extract_fd(ctx),
            Self::UnionAll(union_all) => union_all.extract_fd(ctx),
            Self::PartitionUnionAll(partition_union) => partition_union.union_all.extract_fd(ctx),
            _ => self.base().extract_fd(ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use tidb_model::TableInfoHolder;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expression_aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
    use tidb_expr::column::{Column, CorrelatedColumn};
    use tidb_expr::constant::Constant;
    use tidb_expr::scalar_function::ScalarFunction;

    /// Column ids above those the test plans name.
    fn column_ids() -> ColumnIdAllocator {
        let column_ids = ColumnIdAllocator::new();
        column_ids.store(1000);
        column_ids
    }

    use super::*;
    use tidb_planner_core_base::LogicalJoinType;
    use crate::aggregation::LogicalAggregation;
    use crate::apply::LogicalApply;
    use crate::data_source::{DataSource};
    use crate::join::LogicalJoin;
    use crate::projection::LogicalProjection;
    use crate::selection::LogicalSelection;
    use crate::union_all::LogicalUnionAll;
    use crate::BaseLogicalPlan;

    fn column(id: i64) -> Column {
        Column::new(id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn flagged_column(id: i64, flags: u32) -> Column {
        let mut field_type = FieldType::new(FieldTypeCode::LongLong);
        field_type.add_flags(flags);
        Column::new(id, field_type)
    }

    fn schema(ids: &[i64]) -> Schema {
        Schema::new(ids.iter().copied().map(column).collect())
    }

    fn scalar(name: &str, args: Vec<Expression>) -> ScalarFunction {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            name,
            FieldType::new(FieldTypeCode::LongLong),
            args,
        ).unwrap().into_scalar_function().unwrap()
    }

    fn aggregate(name: &str, args: Vec<Expression>) -> AggFuncDesc {
        AggFuncDesc {
            base: BaseFuncDesc {
                name: name.into(),
                args: args.into(),
                ret_type: FieldType::new(FieldTypeCode::LongLong),
            },
            mode: AggFunctionMode::Complete,
            has_distinct: false,
            order_by_items: Vec::new(),
            grouping_id: 0,
        }
    }

    fn data_source(ids: &[i64], primary: usize) -> LogicalPlan {
        let mut source = DataSource::new(BaseLogicalPlan::default(), 1, "t");
        source.table_columns = std::sync::Arc::new(
            ids.iter()
                .enumerate()
                .map(|(index, &id)| match index == primary {
                    true => flagged_column(id, tidb_datatype::FieldTypeFlags::PRI_KEY | tidb_datatype::FieldTypeFlags::NOT_NULL),
                    false => column(id),
                })
                .collect(),
        );
        source.set_pk_is_handle(true);
        source.base.base.set_schema(Some(schema(ids)));
        LogicalPlan::DataSource(Box::new(source))
    }

    fn keyless_data_source(ids: &[i64]) -> LogicalPlan {
        let mut source = DataSource::new(BaseLogicalPlan::default(), 1, "t");
        source.table_columns = std::sync::Arc::new(ids.iter().copied().map(column).collect());
        source.columns = ids.iter().map(|_| tidb_model::GoShared::new(tidb_model::ColumnInfo::default())).collect();
        source.base.base.set_schema(Some(schema(ids)));
        LogicalPlan::DataSource(Box::new(source))
    }

    fn nullable_unique_source(with_not_null_filter: bool) -> LogicalPlan {
        let mut source = DataSource::new(BaseLogicalPlan::default(), 1, "t");
        let b = flagged_column(2, tidb_datatype::FieldTypeFlags::NOT_NULL);
        source.table_columns = std::sync::Arc::new(vec![column(1), b, column(3)]);
        source.columns = vec![
            tidb_model::GoShared::new({
                    let info = tidb_model::ColumnInfo {
                        id: 1,
                        name: tidb_ast::CiString::new("a"),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info
                }),
            tidb_model::GoShared::new({
                    let mut info = tidb_model::ColumnInfo {
                        id: 2,
                        name: tidb_ast::CiString::new("b"),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL));
                    info
                }),
            tidb_model::GoShared::new({
                    let info = tidb_model::ColumnInfo {
                        id: 3,
                        name: tidb_ast::CiString::new("c"),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info
                }),
        ].into();
        source.set_table_indices(vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 1,
            name: tidb_ast::CiString::new("bc"),
            columns: vec![
                tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("b"),
                    offset: 1,
                    length: -1,
                    ..tidb_model::IndexColumn::default()
                },
                tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("c"),
                    offset: 2,
                    length: -1,
                    ..tidb_model::IndexColumn::default()
                },
            ].into(),
            unique: true,
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::IndexInfo::default()
        })]);
        if with_not_null_filter {
            source.all_conds.push(Expression::ScalarFunction(scalar(
                "eq",
                vec![
                    Expression::Column(column(3)),
                    Expression::Constant(Constant::new_one()),
                ],
            ).into()));
        }
        source.base.base.set_schema(Some(schema(&[1, 2, 3])));
        LogicalPlan::DataSource(Box::new(source))
    }

    #[test]
    fn inner_join_extract_fd_feeds_equivalent_partition_keys() {
        let left = data_source(&[1, 2], 0);
        let right = data_source(&[10, 11], 0);
        let mut join = LogicalJoin::new(BaseLogicalPlan::default(), LogicalJoinType::Inner);
        join.base.set_children(vec![left, right]);
        join.base.base.set_schema(Some(schema(&[1, 2, 10, 11])));
        join.equal_conditions.push(tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![
                Expression::Column(column(1)),
                Expression::Column(column(10)),
            ],
        ).unwrap().into_scalar_function().unwrap().into());

        let fd = LogicalPlan::Join(Box::new(join)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.closure_of_equivalence(&FastIntSet::new([1])).has(10));
        assert!(fd.in_closure(&FastIntSet::new([10]), &FastIntSet::new([2])));
    }

    #[test]
    fn semi_join_keeps_only_go_source_facts() {
        let left = data_source(&[1, 2], 0);
        let right = data_source(&[10, 11], 0);
        let mut join = LogicalJoin::new(BaseLogicalPlan::default(), LogicalJoinType::Semi);
        join.base.set_children(vec![left, right]);
        join.base.base.set_schema(Some(schema(&[1, 2])));
        join.equal_conditions.push(scalar(
            "eq",
            vec![
                Expression::Column(column(1)),
                Expression::Column(column(10)),
            ],
        ).into());
        join.left_conditions.push(Expression::ScalarFunction(scalar(
            "eq",
            vec![
                Expression::Column(column(2)),
                Expression::Constant(Constant::new_one()),
            ],
        ).into()));

        let fd = LogicalPlan::Join(Box::new(join)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(!fd.closure_of_equivalence(&FastIntSet::new([1])).has(10));
        assert!(fd.constant_cols().has(2));
    }

    #[test]
    fn projection_derives_scalar_and_constant_dependencies() {
        let child = data_source(&[1, 2], 0);
        let mut projection = LogicalProjection::new(
            BaseLogicalPlan::default(),
            vec![
                Expression::Column(column(1)),
                Expression::ScalarFunction(scalar(
                    "plus",
                    vec![
                        Expression::Column(column(2)),
                        Expression::Constant(Constant::new_one()),
                    ],
                ).into()),
                Expression::Constant(Constant::new_one()),
            ],
        );
        projection.base.set_children(vec![child]);
        projection.base.base.set_schema(Some(schema(&[1, 5, 6])));

        let fd = LogicalPlan::Projection(Box::new(projection)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.in_closure(&FastIntSet::new([2]), &FastIntSet::new([5])));
        assert!(fd.in_closure(&FastIntSet::new([1]), &FastIntSet::new([5])));
        assert!(fd.constant_cols().has(6));
    }

    #[test]
    fn scalar_null_rejection_uses_the_whole_go_operator_schema() {
        let expression = Expression::ScalarFunction(scalar(
            "coalesce",
            vec![Expression::Column(column(1)), Expression::Column(column(2))],
        ).into());
        let schema = schema(&[1, 2]);

        let context = FdExtractionContext {
            eval: &tidb_exprctx::NoColumns,
            column_ids: &column_ids(),
            projected_expression_ids: hashbrown::HashMap::new(),
        };
        assert!(is_null_rejected_by_schema(&context, &expression, Some(&schema)));
        assert!(!tidb_planner_util::null_misc::is_null_rejected(&tidb_exprctx::NoColumns, &expression, 1));
        assert!(!tidb_planner_util::null_misc::is_null_rejected(&tidb_exprctx::NoColumns, &expression, 2));
    }

    #[test]
    fn scalar_projection_keeps_correlated_column_as_a_determinant() {
        let child = data_source(&[1, 2], 0);
        let correlated = Expression::CorrelatedColumn(CorrelatedColumn {
            column: column(10),
            data: None,
        });
        let mut projection = LogicalProjection::new(
            BaseLogicalPlan::default(),
            vec![Expression::ScalarFunction(scalar(
                "plus",
                vec![Expression::Column(column(2)), correlated],
            ).into())],
        );
        projection.base.set_children(vec![child]);
        projection.base.base.set_schema(Some(schema(&[5])));

        let fd = LogicalPlan::Projection(Box::new(projection)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.in_closure(&FastIntSet::new([2, 10]), &FastIntSet::new([5])));
        assert!(!fd.in_closure(&FastIntSet::new([2]), &FastIntSet::new([5])));
    }

    /// Column pruning shortens `columns` only; the flags stay with the
    /// table's own columns.
    #[test]
    fn datasource_facts_survive_column_pruning() {
        let mut plan = data_source(&[1, 2, 3], 0);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!("helper returns a data source")
        };
        let pruned = tidb_model::GoShared::new(tidb_model::ColumnInfo::default());
        pruned.write().add_flag(u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL));
        source.columns = vec![pruned].into();
        source.base.base.set_schema(Some(schema(&[3])));
        let fds = plan.extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fds.in_closure(&FastIntSet::new([1]), &FastIntSet::new([2, 3])));

        let mut plan = data_source(&[1, 2, 3], 2);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!("helper returns a data source")
        };
        source.columns.truncate(1);
        let fds = plan.extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fds.not_null_cols().has(3) && !fds.not_null_cols().has(1));
    }

    /// Go walks `ds.TableInfo.Indices` over `ds.TblCols`, so a key outlives
    /// the pruning of one of its columns.
    #[test]
    fn a_unique_key_survives_the_pruning_of_its_column() {
        let mut plan = nullable_unique_source(false);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!("helper returns a data source")
        };
        let kept = source.columns[2].clone();
        source.columns = vec![kept].into();
        source.base.base.set_schema(Some(schema(&[3])));
        let fds = plan.extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fds.closure_of_lax(&FastIntSet::new([2, 3])).has(1));
    }

    #[test]
    fn datasource_filter_promotes_a_nullable_unique_key() {
        let lax = nullable_unique_source(false).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(lax.closure_of_lax(&FastIntSet::new([2, 3])).has(1));
        assert!(!lax.closure_of_strict(&FastIntSet::new([2, 3])).has(1));

        let strict = nullable_unique_source(true).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(strict.closure_of_strict(&FastIntSet::new([2, 3])).has(1));
        assert!(strict.constant_cols().has(3));

        let mut latest_dropped = nullable_unique_source(false);
        let LogicalPlan::DataSource(source) = &mut latest_dropped else {
            unreachable!("helper returns a data source")
        };
        source.fd_latest_public_index_ids = Some(std::collections::BTreeSet::new());
        let latest_dropped = latest_dropped.extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(!latest_dropped.closure_of_lax(&FastIntSet::new([2, 3])).has(1));

        let mut lookup_failed = nullable_unique_source(true);
        let LogicalPlan::DataSource(source) = &mut lookup_failed else {
            unreachable!("helper returns a data source")
        };
        source.set_pk_is_handle(true);
        std::sync::Arc::make_mut(&mut source.table_columns)[0] =
            flagged_column(1, tidb_datatype::FieldTypeFlags::PRI_KEY | tidb_datatype::FieldTypeFlags::NOT_NULL);
        source.fd_latest_index_lookup_failed = true;
        let lookup_failed = lookup_failed.extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(lookup_failed.in_closure(&FastIntSet::new([1]), &FastIntSet::new([2, 3])));
        assert!(!lookup_failed.closure_of_lax(&FastIntSet::new([2, 3])).has(1));
        assert!(!lookup_failed.constant_cols().has(3));
    }

    #[test]
    fn condition_facts_use_the_complete_go_extractors() {
        let mut fds = FdSet::new();
        let one = Expression::Constant(Constant::new_one());
        let conditions = vec![
            Expression::ScalarFunction(scalar(
                "nulleq",
                vec![
                    Expression::Column(column(1)),
                    Expression::CorrelatedColumn(CorrelatedColumn {
                        column: column(10),
                        data: None,
                    }),
                ],
            ).into()),
            Expression::ScalarFunction(scalar(
                "in",
                vec![Expression::Column(column(2)), one.clone(), one],
            ).into()),
            Expression::ScalarFunction(scalar(
                "in",
                vec![Expression::Column(column(3)), Expression::Column(column(4))],
            ).into()),
        ];

        let context = FdExtractionContext {
            eval: &tidb_exprctx::NoColumns,
            column_ids: &column_ids(),
            projected_expression_ids: hashbrown::HashMap::new(),
        };
        add_condition_facts(&context, &mut fds, &conditions);

        assert!(fds.constant_cols().has(1));
        assert!(fds.constant_cols().has(2));
        assert!(fds.closure_of_equivalence(&FastIntSet::new([3])).has(4));

        let mut constant_filter = FdSet::new();
        add_condition_facts(
            &context,
            &mut constant_filter,
            &[Expression::Constant(Constant::new_zero())],
        );
        assert!(constant_filter.not_null_cols().is_empty());
    }

    #[test]
    fn aggregation_adds_only_real_aggregate_outputs() {
        let child = data_source(&[1, 2], 0);
        let mut aggregation = LogicalAggregation::new(
            BaseLogicalPlan::default(),
            vec![
                aggregate("sum", vec![Expression::Column(column(1))]),
                aggregate("firstrow", vec![Expression::Column(column(2))]),
            ],
            vec![Expression::Column(column(2))],
        );
        aggregation.base.set_children(vec![child]);
        aggregation.base.base.set_schema(Some(schema(&[5, 2])));

        let fd = LogicalPlan::Aggregation(Box::new(aggregation)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert_eq!(fd.group_by_cols().to_string(), "(2)");
        assert!(fd.in_closure(&FastIntSet::new([2]), &FastIntSet::new([5])));
        assert!(fd.has_agg_built());
    }

    #[test]
    fn scalar_group_by_keeps_correlated_column_as_a_determinant() {
        let child = data_source(&[1, 2], 0);
        let group_by = Expression::ScalarFunction(scalar(
            "plus",
            vec![
                Expression::Column(column(2)),
                Expression::CorrelatedColumn(CorrelatedColumn {
                    column: column(10),
                    data: None,
                }),
            ],
        ).into());
        let mut aggregation = LogicalAggregation::new(
            BaseLogicalPlan::default(),
            vec![aggregate("sum", vec![Expression::Column(column(1))])],
            vec![group_by],
        );
        aggregation.base.set_children(vec![child]);
        aggregation.base.base.set_schema(Some(schema(&[5])));

        let fd = LogicalPlan::Aggregation(Box::new(aggregation)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        let (extended, present) = fd.group_by_cols().next(0);
        assert!(present, "scalar group-by extended column");
        assert!(fd.in_closure(&FastIntSet::new([2, 10]), &FastIntSet::new([extended])));
        assert!(!fd.in_closure(&FastIntSet::new([2]), &FastIntSet::new([extended])));
    }

    #[test]
    fn scalar_group_by_reuses_the_upper_projection_column_id() {
        let child = data_source(&[1, 2, 3], 0);
        let scalar_group_by = Expression::ScalarFunction(scalar(
            "plus",
            vec![Expression::Column(column(2)), Expression::Column(column(3))],
        ).into());
        let mut aggregation = LogicalAggregation::new(
            BaseLogicalPlan::default(),
            vec![aggregate("sum", vec![Expression::Column(column(1))])],
            vec![scalar_group_by.clone()],
        );
        aggregation.base.set_children(vec![child]);
        aggregation.base.base.set_schema(Some(schema(&[5])));

        let mut projection =
            LogicalProjection::new(BaseLogicalPlan::default(), vec![scalar_group_by]);
        projection.fd_expression_ids_registered = true;
        projection
            .base
            .set_children(vec![LogicalPlan::Aggregation(Box::new(aggregation))]);
        projection.base.base.set_schema(Some(schema(&[6])));

        let fd = LogicalPlan::Projection(Box::new(projection)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.group_by_cols().has(6));
        assert!(fd.in_closure(&FastIntSet::new([2, 3]), &FastIntSet::new([6])));
    }

    #[test]
    fn scalar_group_by_allocates_a_separate_id_when_the_go_flag_is_off() {
        let child = data_source(&[1, 2, 3], 0);
        let scalar_group_by = Expression::ScalarFunction(scalar(
            "plus",
            vec![Expression::Column(column(2)), Expression::Column(column(3))],
        ).into());
        let mut aggregation = LogicalAggregation::new(
            BaseLogicalPlan::default(),
            vec![aggregate("sum", vec![Expression::Column(column(1))])],
            vec![scalar_group_by.clone()],
        );
        aggregation.base.set_children(vec![child]);
        aggregation.base.base.set_schema(Some(schema(&[5])));

        let mut projection =
            LogicalProjection::new(BaseLogicalPlan::default(), vec![scalar_group_by]);
        projection
            .base
            .set_children(vec![LogicalPlan::Aggregation(Box::new(aggregation))]);
        projection.base.base.set_schema(Some(schema(&[6])));

        let fd = LogicalPlan::Projection(Box::new(projection)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(!fd.group_by_cols().has(6));
        assert!(fd.in_closure(fd.group_by_cols(), &FastIntSet::new([6])));
    }

    #[test]
    fn selection_and_union_preserve_the_source_equivalence_class() {
        let selected = || {
            let child = data_source(&[1, 2], 0);
            let mut selection = LogicalSelection::new(
                BaseLogicalPlan::default(),
                vec![Expression::ScalarFunction(scalar(
                    "eq",
                    vec![Expression::Column(column(1)), Expression::Column(column(2))],
                ).into())],
            );
            selection.base.set_children(vec![child]);
            selection.base.base.set_schema(Some(schema(&[1, 2])));
            LogicalPlan::Selection(Box::new(selection))
        };
        let mut union = LogicalUnionAll::default();
        union.base.set_children(vec![selected(), selected()]);
        union.base.base.set_schema(Some(schema(&[1, 2])));

        let fd = LogicalPlan::UnionAll(Box::new(union)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert_eq!(
            fd.closure_of_equivalence(&FastIntSet::new([1])).to_string(),
            "(1,2)"
        );
        assert!(fd.not_null_cols().has(1));
        assert!(fd.not_null_cols().has(2));
    }

    #[test]
    fn outer_join_keeps_inner_key_and_builds_the_combined_key() {
        let left = data_source(&[1, 2], 0);
        let right = data_source(&[10, 11], 0);
        let mut join = LogicalJoin::new(BaseLogicalPlan::default(), LogicalJoinType::LeftOuter);
        join.base.set_children(vec![left, right]);
        join.base.base.set_schema(Some(schema(&[1, 2, 10, 11])));

        let fd = LogicalPlan::Join(Box::new(join)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.in_closure(&FastIntSet::new([10]), &FastIntSet::new([11])));
        assert!(fd.in_closure(&FastIntSet::new([1, 10]), &FastIntSet::new([2, 11])));
        assert!(!fd.not_null_cols().has(10));
    }

    #[test]
    fn outer_join_rule_331_uses_original_equality_pairs() {
        let left = keyless_data_source(&[1, 2]);
        let right = keyless_data_source(&[10, 11]);
        let mut join = LogicalJoin::new(BaseLogicalPlan::default(), LogicalJoinType::LeftOuter);
        join.base.set_children(vec![left, right]);
        join.base.base.set_schema(Some(schema(&[1, 2, 10, 11])));
        join.equal_conditions.push(scalar(
            "eq",
            vec![
                Expression::Column(column(2)),
                Expression::Column(column(10)),
            ],
        ).into());
        join.left_conditions.push(Expression::ScalarFunction(scalar(
            "eq",
            vec![Expression::Column(column(1)), Expression::Column(column(2))],
        ).into()));

        let fd = LogicalPlan::Join(Box::new(join)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(!fd.in_closure(&FastIntSet::new([1, 2]), &FastIntSet::new([10])));
    }

    #[test]
    fn apply_connects_reprojected_correlated_columns() {
        let left = data_source(&[1, 2], 0);
        let mut right = data_source(&[10, 11], 0);
        let mut right_schema = right.schema().expect("schema").clone();
        right_schema.columns[0].correlated_col_unique_id = 1;
        right.base_mut().base.set_schema(Some(right_schema));
        let mut apply = LogicalApply::new(BaseLogicalPlan::default(), LogicalJoinType::Inner);
        apply.join.base.set_children(vec![left, right]);
        apply
            .join
            .base
            .base
            .set_schema(Some(schema(&[1, 2, 10, 11])));

        let fd = LogicalPlan::Apply(Box::new(apply)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(fd.closure_of_equivalence(&FastIntSet::new([1])).has(10));
    }

    #[test]
    fn outer_apply_hides_correlation_until_the_inner_side_is_null_rejected() {
        let left = data_source(&[1, 2], 0);
        let mut right = data_source(&[10, 11], 0);
        let mut right_schema = right.schema().expect("schema").clone();
        right_schema.columns[0].correlated_col_unique_id = 1;
        right.base_mut().base.set_schema(Some(right_schema));
        let mut apply = LogicalApply::new(BaseLogicalPlan::default(), LogicalJoinType::LeftOuter);
        apply.join.base.set_children(vec![left, right]);
        apply
            .join
            .base
            .base
            .set_schema(Some(schema(&[1, 2, 10, 11])));

        let mut fd = LogicalPlan::Apply(Box::new(apply)).extract_fd(&tidb_exprctx::NoColumns, &column_ids());
        assert!(!fd.closure_of_equivalence(&FastIntSet::new([1])).has(10));
        fd.make_not_null(FastIntSet::new([10]));
        assert!(fd.closure_of_equivalence(&FastIntSet::new([1])).has(10));
    }

    /// Go `TestOuterSemiApplyExtractFD` (7ebd126223): a scalarized IN's
    /// boolean depends on the outer row; an uncorrelated EXISTS's is one
    /// value for the statement.
    #[test]
    fn outer_semi_apply_is_constant_only_without_conditions() {
        for join_type in [LogicalJoinType::LeftOuterSemi, LogicalJoinType::AntiLeftOuterSemi] {
            let fd = |condition: Option<ScalarFunction>| {
                let mut apply = LogicalApply::new(BaseLogicalPlan::default(), join_type);
                apply.join.base.set_children(vec![data_source(&[1, 2], 0), data_source(&[10, 11], 0)]);
                apply.join.base.base.set_schema(Some(schema(&[1, 2, 20])));
                apply.join.equal_conditions.extend(condition.map(Into::into));
                LogicalPlan::Apply(Box::new(apply)).extract_fd(&tidb_exprctx::NoColumns, &column_ids())
            };
            let in_condition = scalar("eq", vec![Expression::Column(column(1)), Expression::Column(column(10))]);
            assert!(!fd(Some(in_condition)).constant_cols().has(20));
            let exists = fd(None);
            assert!(exists.constant_cols().has(20));
            assert!(exists.in_closure(&FastIntSet::new([1]), &FastIntSet::new([2])));
        }
    }
}
