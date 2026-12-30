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

//! Go `pkg/planner/core/rule/rule_partition_processor.go`.

use tidb_model::TableInfoHolder;
pub mod prune;
pub mod pruners;

use tidb_planner_core_operator_logicalop::{
    BaseLogicalPlan, DataSource, LogicalPartitionUnionAll, LogicalPlan, LogicalTableDual,
    LogicalUnionScan,
};
use tidb_planner_core_base::PlanError;

use tidb_planner_core_operator_logicalop::plan_context::{conds_2_table_dual, LogicalOptRule, RuleContext};
use crate::rule_predicate_simplification::apply_predicate_simplification;

// Go `resolveOptimizeHint` keeps a hint for a partition when one of its
// partitions satisfies `p.String() == partitionName.String()`: the names as
// written, byte for byte, although `checkHintsApplicable` reports unknown
// partitions by `.L`. `PARTITION(P1)` therefore raises no warning for a
// partition named `p1`, yet does not apply to it.

fn resolve_index_merge_hints_for_partition(source: &mut DataSource, partition_name: &str) {
    source.index_merge_hints.retain(|hint| {
        hint.partitions.is_empty()
            || hint
                .partitions
                .iter()
                .any(|partition| partition == partition_name)
    });
}

/// The read-from-storage half of Go `resolveOptimizeHint`: a storage
/// preference scoped to partitions survives only on a named partition, and a
/// partition left preferring both stores warns.
fn resolve_storage_hints_for_partition(
    ctx: &RuleContext<'_>,
    source: &mut DataSource,
    partition_name: &str,
) {
    use tidb_planner_core_operator_logicalop::data_source::{PREFER_TIFLASH, PREFER_TIKV};
    for store in [PREFER_TIKV, PREFER_TIFLASH] {
        if source.prefer_store_type & store == 0 {
            continue;
        }
        let Some(partitions) = source.prefer_partitions.get(&store) else {
            continue;
        };
        if partitions.is_empty() {
            continue;
        }
        source.prefer_store_type ^= store;
        if partitions
            .iter()
            .any(|partition| partition == partition_name)
        {
            source.prefer_store_type |= store;
        }
    }
    if source.prefer_store_type & PREFER_TIFLASH != 0 && source.prefer_store_type & PREFER_TIKV != 0
    {
        if let Some(sink) = ctx.hint_warning_sink {
            // Go `AppendWarning(errors.NewNoStackError(...))`: ErrUnknown.
            sink.set_hint_warning_from_error(
                1105,
                &format!(
                    "hint `read_from_storage` has conflict storage type for the partition {}",
                    tidb_mysql::to_lowercase(partition_name)
                ),
            );
        }
    }
}

/// Go `resolveOptimizeHint`'s index-hint half for one partition: the
/// partition-scoped comment hints and the table-syntax hints, resolved
/// through core's access-path hint resolution.
///
/// # Errors
///
/// Go's hint errors.
pub fn resolve_index_hints_for_partition(
    ctx: &RuleContext<'_>,
    source: &mut DataSource,
    partition_name: &str,
) -> Result<(), PlanError> {
    source.index_hints.retain(|hint| {
        hint.partitions.is_empty()
            || hint
                .partitions
                .iter()
                .any(|partition| partition == partition_name)
    });
    let table = tidb_infoschema::table_source::SourceTable {
        // Go re-reads `ds.TableInfo` itself.
        table_info: source.table_info.clone(),
        ..Default::default()
    };
    // Go `resolveOptimizeHint` re-runs `getPossibleAccessPaths` with the
    // per-partition-filtered comment hints AND `ds.AstIndexHints`, the
    // table-syntax `USE/FORCE/IGNORE INDEX` list, which has no partition
    // scope. The two lists are disjoint (`index_hints` holds only comment
    // hints), exactly as at the top-level resolution. Dropping the AST list
    // put the table path back on every partition of `t USE INDEX (ia)`.
    // The statement-level resolution already reported this table's hint
    // warnings; a partition's rerun does not repeat them.
    let mut paths = ctx.access_path_resolver.apply_table_index_hints(
        &table,
        &source.public_enumerated_paths,
        &source.ast_index_hints,
        &source.index_hints,
        true,
        source.force_no_index_lookup_push_down,
        ctx.index_lookup_push_down_session,
        ctx.isolation_read_engines
            .split(',')
            .any(|engine| engine.trim().eq_ignore_ascii_case("tikv")),
        ctx.isolation_read_engines,
        &mut |_, _| {},
    )?;
    // Go `resolveAccessPaths`: `FilterPathByIsolationRead` over the hinted
    // paths, which still hold the TiKV table path the hints resolve against.
    ctx.access_path_resolver.filter_path_by_isolation_read(
        &mut paths,
        &source.table_info.as_ref().map_or_else(String::new, |info| info.read().name.original().to_owned()),
        &source.db_name,
        ctx.isolation_read_engines,
        ctx.tiflash_engine_removed_due_to_strict_sql_mode,
    )?;
    source.possible_access_paths = None;
    source.all_possible_access_paths = paths;
    if !source.skip_scan_hint.is_empty() && !source.mark_skip_scan_hint_path() {
        source.skip_scan_hint.clear();
    }
    Ok(())
}

fn warn_for_unknown_index_merge_partitions(
    ctx: &RuleContext<'_>,
    source: &DataSource,
    used_partition_names: &std::collections::BTreeSet<String>,
) {
    let Some(sink) = ctx.hint_warning_sink else {
        return;
    };
    for hint in &source.index_merge_hints {
        let unknown = unknown_hint_partitions(&hint.partitions, used_partition_names);
        append_warn_for_unknown_partitions(sink, &hint.restored, &unknown);
    }
}

fn warn_for_unknown_index_partitions(
    ctx: &RuleContext<'_>,
    source: &DataSource,
    used_partition_names: &std::collections::BTreeSet<String>,
) {
    let Some(sink) = ctx.hint_warning_sink else {
        return;
    };
    for hint in &source.index_hints {
        let unknown = unknown_hint_partitions(&hint.partitions, used_partition_names);
        append_warn_for_unknown_partitions(sink, &hint.restored, &unknown);
    }
}

/// Go `checkHintsApplicable`'s read-from-storage check: the unknown
/// partitions of both store preferences, in one warning.
fn warn_for_unknown_storage_partitions(
    ctx: &RuleContext<'_>,
    source: &DataSource,
    used_partition_names: &std::collections::BTreeSet<String>,
) {
    use tidb_planner_core_operator_logicalop::data_source::{PREFER_TIFLASH, PREFER_TIKV};
    let Some(sink) = ctx.hint_warning_sink else {
        return;
    };
    let mut unknown = Vec::new();
    for store in [PREFER_TIKV, PREFER_TIFLASH] {
        if let Some(partitions) = source.prefer_partitions.get(&store) {
            unknown.extend(unknown_hint_partitions(partitions, used_partition_names));
        }
    }
    append_warn_for_unknown_partitions(sink, "read_from_storage", &unknown);
}

/// Go `appendWarnForUnknownPartitions`: `SetHintWarningFromError` of a
/// `fmt.Errorf`, so the warning is ErrUnknown (1105).
fn append_warn_for_unknown_partitions(
    sink: &dyn tidb_planner_core_operator_logicalop::plan_context::HintWarningSink,
    hint_name: &str,
    unknown_partitions: &[String],
) {
    if unknown_partitions.is_empty() {
        return;
    }
    sink.set_hint_warning_from_error(
        1105,
        &format!(
            "unknown partitions ({}) in optimizer hint {}",
            unknown_partitions.join(","),
            hint_name
        ),
    );
}

fn unknown_hint_partitions(
    partitions: &[String],
    used_partition_names: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    partitions
        .iter()
        .map(|partition| tidb_mysql::to_lowercase(partition))
        .filter(|partition| !used_partition_names.contains(partition))
        .collect()
}


fn make_children(
    ctx: &RuleContext<'_>,
    mut source: DataSource,
    indices: Vec<usize>,
) -> Result<LogicalPlan, PlanError> {
    let schema = source.base.base.schema().cloned();
    let query_block_offset = source.base.base.query_block_offset();
    let mut children = Vec::with_capacity(indices.len());
    let mut used_partition_names = std::collections::BTreeSet::new();
    let mut skip_scan_hint_unavailable = false;
    for index in indices {
        let Some(physical_id) = source.partition_definition_ids().get(index).copied() else {
            continue;
        };
        // Go builds each copy with `NewBaseLogicalPlan`, which draws a plan id,
        // and then `SetID(ds.ID())` puts the original back: the id is spent
        // all the same.
        let _ = tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
            ctx.allocator,
            "TableScan",
            query_block_offset,
        );
        let mut child = source.clone_shallow();
        child.possible_access_paths = None;
        child.partition_def_idx = Some(index);
        child.physical_table_id = physical_id;
        if let Some(partition_name) = source.partition_definition_names().get(index) {
            resolve_index_hints_for_partition(ctx, &mut child, partition_name)?;
            resolve_index_merge_hints_for_partition(&mut child, partition_name);
            resolve_storage_hints_for_partition(ctx, &mut child, partition_name);
            used_partition_names.insert(tidb_mysql::to_lowercase(partition_name));
        }
        skip_scan_hint_unavailable |= child.skip_scan_hint != source.skip_scan_hint;
        children.push(LogicalPlan::DataSource(Box::new(child)));
    }
    // Report once per table reference after each child has resolved its own paths.
    if skip_scan_hint_unavailable {
        let warning = source.warn_unavailable_skip_scan_hint();
        if let Some(sink) = ctx.hint_warning_sink {
            sink.set_hint_warning(&warning);
        }
    }
    warn_for_unknown_index_partitions(ctx, &source, &used_partition_names);
    warn_for_unknown_index_merge_partitions(ctx, &source, &used_partition_names);
    warn_for_unknown_storage_partitions(ctx, &source, &used_partition_names);
    Ok(match children.len() {
        0 => {
            let mut dual = LogicalTableDual::new(
                tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
                    ctx.allocator,
                    LogicalTableDual::TYPE,
                    query_block_offset,
                ),
                0,
            );
            dual.base.base.set_schema(schema);
            LogicalPlan::TableDual(Box::new(dual))
        }
        1 => children.pop().expect("one partition child"),
        _ => {
            let mut union = LogicalPartitionUnionAll::new(tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
                ctx.allocator,
                LogicalPartitionUnionAll::TYPE,
                query_block_offset,
            ));
            union.union_all.base.base.set_schema(schema);
            union.union_all.base.set_children(children);
            LogicalPlan::PartitionUnionAll(Box::new(union))
        }
    })
}

fn prune_data_source(
    ctx: &RuleContext<'_>,
    source: Box<DataSource>,
) -> Result<LogicalPlan, PlanError> {
    if source.partition_definition_ids().is_empty() {
        return Ok(LogicalPlan::DataSource(source));
    }
    let mut source = *source;
    source.possible_access_paths = None;
    source.pushed_down_conds =
        apply_predicate_simplification(ctx, source.pushed_down_conds.into(), false, None).into();
    source.all_conds = apply_predicate_simplification(ctx, source.all_conds.into(), false, None).into();
    if let Some(dual) = conds_2_table_dual(
        ctx,
        &source.all_conds,
        source.base.base.schema(),
        source.base.base.query_block_offset(),
    ) {
        return Ok(dual);
    }
    prune::spend_partition_expression_plan_id(ctx, &source);
    let indices = prune::partition_indices(ctx, &source)?.indices;
    if let Some(marker) = ctx.plan_cache_marker {
        marker.set_skip_plan_cache("Static partition pruning mode");
    }
    make_children(ctx, source, indices)
}

fn rewrite(ctx: &RuleContext<'_>, mut plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
    if let LogicalPlan::DataSource(source) = plan {
        return prune_data_source(ctx, source);
    }
    if let LogicalPlan::UnionScan(mut union_scan) = plan {
        let children = union_scan.base.take_children();
        if children.len() != 1 {
            let children = children
                .into_iter()
                .map(|child| rewrite(ctx, child))
                .collect::<Result<Vec<_>, _>>()?;
            union_scan.base.set_children(children);
            return Ok(LogicalPlan::UnionScan(union_scan));
        }
        let child = children.into_iter().next().expect("one UnionScan child");
        let LogicalPlan::DataSource(source) = child else {
            union_scan.base.set_children(vec![rewrite(ctx, child)?]);
            return Ok(LogicalPlan::UnionScan(union_scan));
        };
        let pruned = prune_data_source(ctx, source)?;
        if let LogicalPlan::PartitionUnionAll(mut partition_union) = pruned {
            let children = partition_union.union_all.base.take_children();
            let children = children
                .into_iter()
                .map(|child| {
                    let mut branch = LogicalUnionScan::new(
                        BaseLogicalPlan::new(
                            ctx.allocator,
                            LogicalUnionScan::TYPE,
                            partition_union.union_all.base.base.query_block_offset(),
                        ),
                        union_scan.handle_cols.clone(),
                    );
                    branch.conditions.clone_from(&union_scan.conditions);
                    branch.base.set_children(vec![child]);
                    LogicalPlan::UnionScan(Box::new(branch))
                })
                .collect();
            partition_union.union_all.base.set_children(children);
            return Ok(LogicalPlan::PartitionUnionAll(partition_union));
        }
        union_scan.base.set_children(vec![pruned]);
        return Ok(LogicalPlan::UnionScan(union_scan));
    }
    // Go deliberately does not enter a CTE definition here.
    if matches!(plan, LogicalPlan::CTE(_)) {
        return Ok(plan);
    }
    let children = plan.base_mut().take_children();
    let children = children
        .into_iter()
        .map(|child| rewrite(ctx, child))
        .collect::<Result<Vec<_>, _>>()?;
    plan.set_children(children);
    Ok(plan)
}

/// Go `PartitionProcessor` at logical rule position 17.
#[derive(Debug)]
pub struct PartitionProcessor;

impl LogicalOptRule for PartitionProcessor {
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        match rewrite(ctx, plan.clone()) {
            Ok(rewritten) => Ok((rewritten, false)),
            Err(error) => Err((plan, error)),
        }
    }

    fn name(&self) -> &'static str {
        "partition_processor"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_core_operator_logicalop::data_source::DataSourceIndexMergeHint;

    #[test]
    fn index_merge_hints_are_resolved_per_static_partition() {
        let global = DataSourceIndexMergeHint {
            index_names: vec!["idx_global".to_owned()],
            restored: "USE_INDEX_MERGE(`t`, `idx_global`)".to_owned(),
            ..Default::default()
        };
        let p0 = DataSourceIndexMergeHint {
            index_names: vec!["idx_p0".to_owned()],
            partitions: vec!["p0".to_owned()],
            restored: "USE_INDEX_MERGE(`t` PARTITION(`p0`), `idx_p0`)".to_owned(),
        };
        let p1 = DataSourceIndexMergeHint {
            index_names: vec!["idx_p1".to_owned()],
            partitions: vec!["P1".to_owned()],
            restored: "USE_INDEX_MERGE(`t` PARTITION(`P1`), `idx_p1`)".to_owned(),
        };
        let source = DataSource {
            index_merge_hints: vec![global.clone(), p0, p1.clone()],
            ..DataSource::default()
        };

        // Go `resolveOptimizeHint` compares `p.String() ==
        // partitionName.String()`: the written names, byte for byte.
        let mut exact = source.clone_shallow();
        resolve_index_merge_hints_for_partition(&mut exact, "P1");
        assert_eq!(exact.index_merge_hints, vec![global.clone(), p1]);
        let mut folded = source.clone_shallow();
        resolve_index_merge_hints_for_partition(&mut folded, "p1");
        assert_eq!(folded.index_merge_hints, vec![global]);
        assert_eq!(
            unknown_hint_partitions(
                &["p0".to_owned(), "P1".to_owned()],
                &std::collections::BTreeSet::from(["p1".to_owned()]),
            ),
            vec!["p0"],
            "Go warns in written order and judges unknown partitions by `.L`"
        );
    }

    /// Go `resolveOptimizeHint`'s read-from-storage half: a store preference
    /// scoped to partitions stays only on a partition written exactly as
    /// named; an unscoped one stays everywhere.
    #[test]
    fn storage_hints_are_resolved_per_static_partition() {
        use tidb_planner_core_operator_logicalop::data_source::{PREFER_TIFLASH, PREFER_TIKV};
        let allocator = tidb_planner_core_base::PlanIdAllocator::new();
        let ctx = crate::test_support::test_context(&allocator);
        let source = DataSource {
            prefer_store_type: PREFER_TIKV,
            prefer_partitions: std::collections::BTreeMap::from([(
                PREFER_TIKV,
                vec!["PÉ".to_owned()],
            )]),
            ..DataSource::default()
        };
        for (partition, kept) in [("PÉ", PREFER_TIKV), ("pé", 0), ("p1", 0)] {
            let mut child = source.clone_shallow();
            resolve_storage_hints_for_partition(&ctx, &mut child, partition);
            assert_eq!(child.prefer_store_type, kept, "{partition}");
        }
        let unscoped = DataSource {
            prefer_store_type: PREFER_TIFLASH,
            prefer_partitions: std::collections::BTreeMap::from([(PREFER_TIFLASH, Vec::new())]),
            ..DataSource::default()
        };
        let mut child = unscoped.clone_shallow();
        resolve_storage_hints_for_partition(&ctx, &mut child, "p1");
        assert_eq!(child.prefer_store_type, PREFER_TIFLASH);
    }

}
