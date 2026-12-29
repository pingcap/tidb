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

//! Go `preparePossibleProperties`: the stack-explicit post-order driver that
//! fills each logical operator's order inventory before physical enumeration.

use tidb_expr::column::Column;

use tidb_planner_core_base::PossiblePropertiesInfo;

use super::fold::{fold_owned, Descend, OwnedRewrite};
use super::LogicalPlan;

/// Go `DataSource.PreparePossibleProperties`' `Orders`: an int-handle path
/// orders by the handle, any other by its `IdxCols` -- the clustered key
/// `fillIndexPath` appends included -- and by what follows each equality
/// prefix of them.
fn data_source_orders(source: &super::DataSource) -> Vec<Vec<Column>> {
    let mut orders = Vec::with_capacity(source.all_possible_access_paths.len());
    for path in &source.all_possible_access_paths {
        if path.is_int_handle_path {
            let handle = source.base.base.schema().and_then(|schema| source.get_pk_is_handle_col(schema));
            orders.extend(handle.map(|column| vec![column.clone()]));
            continue;
        }
        let columns = &path.idx_cols;
        let prefixes = path.eq_cond_count.min(columns.len().saturating_sub(1));
        orders.extend(
            (0..=prefixes)
                .filter(|_| !columns.is_empty())
                .map(|first| columns[first..].iter().map(|(column, _)| column.clone()).collect()),
        );
    }
    orders
}

/// Go `preparePossibleProperties`' session reads: whether
/// `IsolationReadEngines` holds TiFlash, and `IsMPPAllowed()`.
struct Prepare {
    tiflash_in_isolation_read: bool,
    mpp_allowed: bool,
}

impl OwnedRewrite for Prepare {
    type Down = ();
    type Up = PossiblePropertiesInfo;

    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        (): Self::Down,
    ) -> Descend<Self::Down, Self::Up> {
        if let LogicalPlan::DataSource(source) = node {
            let orders = data_source_orders(source);
            return Descend::Stop(source.prepare_possible_properties(
                orders,
                self.tiflash_in_isolation_read,
                self.mpp_allowed,
            ));
        }
        // Go `preparePossibleProperties` (15c040c615d): only these
        // consumers can use a narrower ordinary index reader; pass-through
        // and positional consumers keep the full child schema.
        if matches!(
            node,
            LogicalPlan::Projection(_)
                | LogicalPlan::Aggregation(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::TopN(_)
                | LogicalPlan::Limit(_)
        ) {
            let parent_schema = node.schema_shared().cloned();
            for child in node.base_mut().children_mut() {
                if let LogicalPlan::DataSource(source) = child {
                    source.partial_index_parent_schema.clone_from(&parent_schema);
                }
            }
        }
        Descend::Children(crate::fold::Downs::from_elem((), node.children().len()))
    }

    fn ascend(
        &mut self,
        mut node: LogicalPlan,
        children: crate::fold::Ups<Self::Up>,
    ) -> (LogicalPlan, Self::Up) {
        let first = children.first();
        let info = match &mut node {
            LogicalPlan::Selection(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::Projection(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::Aggregation(operator) => operator.prepare_possible_properties(first),
            // Go `LogicalApply` embeds `LogicalJoin` and its `PreparePossibleProperties`.
            LogicalPlan::Join(_) | LogicalPlan::Apply(_) => {
                let join = match &mut node {
                    LogicalPlan::Join(join) => &mut **join,
                    LogicalPlan::Apply(apply) => &mut apply.join,
                    _ => unreachable!("the arm admits only the two joins"),
                };
                match (children.first(), children.get(1)) {
                    (Some(left), Some(right)) => join.prepare_possible_properties(left, right),
                    _ => PossiblePropertiesInfo::default(),
                }
            }
            LogicalPlan::DataSource(operator) => {
                let orders = data_source_orders(operator);
                operator.prepare_possible_properties(orders, self.tiflash_in_isolation_read, self.mpp_allowed)
            }
            LogicalPlan::Sort(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::TopN(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::UnionAll(operator) => operator.prepare_possible_properties(
                &children.iter().cloned().map(Some).collect::<Vec<_>>(),
            ),
            LogicalPlan::PartitionUnionAll(operator) => {
                operator.union_all.prepare_possible_properties(
                    &children.iter().cloned().map(Some).collect::<Vec<_>>(),
                )
            }
            LogicalPlan::Window(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::UnionScan(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::TiKVSingleGather(operator) => operator.prepare_possible_properties(first),
            LogicalPlan::Sequence(operator) => operator.prepare_possible_properties(
                &children.iter().cloned().map(Some).collect::<Vec<_>>(),
            ),
            // Go `LogicalCTE.PreparePossibleProperties`: its children's
            // TiFlash capability, else its seed plan's (`GetHasTiFlash`).
            LogicalPlan::CTE(operator) => {
                let seed_has_tiflash = operator.cte.as_ref().is_some_and(|class| {
                    crate::cte::get_has_tiflash(class.read().unwrap().seed_part_logical_plan.as_deref())
                });
                operator.prepare_possible_properties(
                    &children.iter().cloned().map(Some).collect::<Vec<_>>(),
                    seed_has_tiflash,
                )
            }
            _ => {
                let schema = node.schema().cloned().unwrap_or_default();
                node.prepare_possible_properties(
                    &schema,
                    &children.into_iter().map(Some).collect::<Vec<_>>(),
                )
            }
        };
        (node, info)
    }
}

/// Runs Go's `preparePossibleProperties` over `plan`, returning the updated
/// tree and its root property inventory.
#[must_use]
pub fn prepare_possible_properties(
    plan: LogicalPlan,
    tiflash_in_isolation_read: bool,
    mpp_allowed: bool,
) -> (LogicalPlan, PossiblePropertiesInfo) {
    fold_owned(
        &mut Prepare {
            tiflash_in_isolation_read,
            mpp_allowed,
        },
        plan,
        (),
    )
}
