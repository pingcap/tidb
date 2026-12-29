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

//! Go's `Clone` of each physical operator (`plan_clone_generated.go`), without the
//! children: [`PhysicalPlan::clone_shallow`]'s arms.

use super::*;

impl BasePhysicalPlan {
    /// The node's own fields, without its children.
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone(),
            children: Vec::new(),
            children_req_props: self.children_req_props.clone(),
            plan_cost_ver2: self.plan_cost_ver2.clone(),
            probe_parents: self.probe_parents.clone(),
            tiflash_fine_grained_shuffle_stream_count: self
                .tiflash_fine_grained_shuffle_stream_count,
        }
    }
}

impl PhysicalSelection {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            conditions: self.conditions.clone(),
            from_data_source: self.from_data_source,
        }
    }
}

impl PhysicalProjection {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            exprs: self.exprs.clone(),
            calculate_no_delay: self.calculate_no_delay,
            avoid_column_evaluator: self.avoid_column_evaluator,
        }
    }
}

impl PhysicalHashJoin {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            concurrency: self.concurrency,
            join_type: self.join_type,
            inner_child_idx: self.inner_child_idx,
            use_outer_to_build: self.use_outer_to_build,
            left_join_keys: self.left_join_keys.clone(),
            right_join_keys: self.right_join_keys.clone(),
            is_null_eq: self.is_null_eq.clone(),
            equal_conditions: self.equal_conditions.clone(),
            na_equal_conditions: self.na_equal_conditions.clone(),
            left_conditions: self.left_conditions.clone(),
            right_conditions: self.right_conditions.clone(),
            other_conditions: self.other_conditions.clone(),
            default_values: self.default_values.clone(),
            store_tp: self.store_tp,
            mpp_shuffle_join: self.mpp_shuffle_join,
            runtime_filter_list: self.runtime_filter_list.clone(),
        }
    }
}

impl PhysicalMergeJoin {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            join_type: self.join_type,
            left_join_keys: self.left_join_keys.clone(),
            right_join_keys: self.right_join_keys.clone(),
            is_null_eq: self.is_null_eq.clone(),
            left_conditions: self.left_conditions.clone(),
            right_conditions: self.right_conditions.clone(),
            other_conditions: self.other_conditions.clone(),
            default_values: self.default_values.clone(),
            desc: self.desc,
            compare_funcs: self.compare_funcs.clone(),
        }
    }
}

impl PhysicalIndexHashJoin {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            physical_index_join: self.physical_index_join.clone_shallow(),
            keep_outer_order: self.keep_outer_order,
        }
    }
}

impl PhysicalSort {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            by_items: self.by_items.clone(),
            is_partial_sort: self.is_partial_sort,
        }
    }
}

impl PhysicalLimit {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            partition_by: self.partition_by.clone(),
            offset: self.offset,
            count: self.count,
            prefix_col: self.prefix_col,
            prefix_len: self.prefix_len,
        }
    }
}

impl PhysicalTableScan {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            table: self.table.clone(),
            columns: self.columns.clone(),
            handle_idx: self.handle_idx.clone(),
            is_mpp_or_batch_cop: self.is_mpp_or_batch_cop,
            group_by_col_idxs: self.group_by_col_idxs.clone(),
            grouped_ranges: self.grouped_ranges.clone(),
            by_items: self.by_items.clone(),
            base: self.base.clone_shallow(),
            keep_order: self.keep_order,
            desc: self.desc,
            skip_scan: self.skip_scan,
            skip_scan_prefix_column_count: self.skip_scan_prefix_column_count,
            skip_scan_hinted: self.skip_scan_hinted,
            physical_table_id: self.physical_table_id,
            is_partition: self.is_partition,
            tbl_col_hists: self.tbl_col_hists.clone(),
            table_as_name: self.table_as_name.clone(),
            dynamic_partition_access: self.dynamic_partition_access.clone(),
            tbl_cols: self.tbl_cols.clone(),
            store_type: self.store_type,
            ranges: self.ranges.clone(),
            access_condition: self.access_condition.clone(),
            range_info: self.range_info.clone(),
            plan_part_info: self.plan_part_info.clone(),
            filter_condition: self.filter_condition.clone(),
            late_materialization_filter_condition: self
                .late_materialization_filter_condition
                .clone(),
            late_materialization_selectivity: self.late_materialization_selectivity,
            used_columnar_indexes: self.used_columnar_indexes.clone(),
            runtime_filter_list: self.runtime_filter_list.clone(),
            // Go `plan-cache-clone:"shallow"`.
            used_stats_info: self.used_stats_info.clone(),
            db_name: self.db_name.clone(),
            table_name: self.table_name.clone(),
            handle_cols: self.handle_cols.clone(),
            prop: self.prop.clone(),
            is_temporary: self.is_temporary,
        }
    }
}

impl PhysicalTableSample {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            table_sample_info: self.table_sample_info.clone(),
            table_info: self.table_info.clone(),
            physical_table_id: self.physical_table_id,
            desc: self.desc,
        }
    }
}

impl PhysicalMemTable {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            db_name: self.db_name.clone(),
            table: self.table.clone(),
            columns: self.columns.clone(),
            query_time_range: self.query_time_range.clone(),
            extractor: self.extractor.clone(),
        }
    }
}

impl PhysicalTableDual {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            row_count: self.row_count,
        }
    }
}

impl PhysicalMaxOneRow {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
        }
    }
}

impl NominalSort {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            by_items: self.by_items.clone(),
            only_column: self.only_column,
        }
    }
}

impl PhysicalCTE {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            seed_plan: self.seed_plan.deep_clone(),
            recur_plan: self.recur_plan.as_ref().map(PhysicalPlan::deep_clone),
            cte: self.cte.clone(),
            cte_as_name: self.cte_as_name.clone(),
            cte_name: self.cte_name.clone(),
        }
    }
}

impl PhysicalCTEStorage {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            cte: self.cte.clone(),
            cte_as_name: self.cte_as_name.clone(),
            cte_name: self.cte_name.clone(),
        }
    }
}

impl PhysicalCTESink {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            id_for_storage: self.id_for_storage,
            // Go's `Clone` leaves the tasks to fragment generation.
            target_tasks: Vec::new(),
            tasks: Vec::new(),
            compression_mode: self.compression_mode,
        }
    }
}

impl PhysicalCTESource {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            id_for_storage: self.id_for_storage,
        }
    }
}

impl PhysicalCTETable {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            id_for_storage: self.id_for_storage,
        }
    }
}

impl PhysicalShow {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            contents: self.contents.clone(),
            extractor: self.extractor.clone(),
        }
    }
}

impl PhysicalShowDDLJobs {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            job_number: self.job_number,
        }
    }
}

impl PhysicalLock {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            lock: self.lock.clone(),
            tbl_id2_handle: self.tbl_id2_handle.clone(),
            tbl_id2_phys_tbl_id_col: self.tbl_id2_phys_tbl_id_col.clone(),
        }
    }
}

impl PhysicalUnionAll {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            mpp: self.mpp,
        }
    }
}

impl PhysicalSequence {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
        }
    }
}

impl physical_calc_found_rows::PhysicalCalcFoundRows {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
        }
    }
}

impl PhysicalApply {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            hash_join: PhysicalHashJoin {
                store_tp: Default::default(),
                mpp_shuffle_join: false,
                runtime_filter_list: Vec::new(),
                ..self.hash_join.clone_shallow()
            },
            can_use_cache: self.can_use_cache,
            concurrency: self.concurrency,
            keep_order: self.keep_order,
            outer_schema: self.outer_schema.clone(),
            no_decorrelate: self.no_decorrelate,
        }
    }
}

impl PhysicalTableReader {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            table_plan: self.table_plan.clone(),
            store_type: self.store_type,
            is_common_handle: self.is_common_handle,
            read_req_type: self.read_req_type,
            plan_part_info: self.plan_part_info.clone(),
            table_scan_and_partition_infos: self.table_scan_and_partition_infos.clone(),
            exec_memo: Default::default(),
        }
    }
}

impl PhysicalExchangeSender {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            exchange_type: self.exchange_type,
            hash_cols: self.hash_cols.clone(),
            compression_mode: self.compression_mode,
            // Go's `Clone` leaves `TargetTasks` (and the receiver's
            // `Tasks`) to fragment generation.
            target_tasks: Vec::new(),
            tasks: Vec::new(),
        }
    }
}

impl PhysicalExchangeReceiver {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            tasks: Vec::new(),
        }
    }
}

impl PhysicalIndexScan {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            // Go `plan-cache-clone:"shallow"`.
            used_stats_info: self.used_stats_info.clone(),
            columns: self.columns.clone(),
            need_common_handle: self.need_common_handle,
            table: self.table.clone(),
            index: self.index.clone(),
            group_by_col_idxs: self.group_by_col_idxs.clone(),
            nulls_high_col_idxs: self.nulls_high_col_idxs.clone(),
            grouped_ranges: self.grouped_ranges.clone(),
            by_items: self.by_items.clone(),
            data_source_schema: self.data_source_schema.clone(),
            base: self.base.clone_shallow(),
            physical_table_id: self.physical_table_id,
            is_partition: self.is_partition,
            tbl_col_hists: self.tbl_col_hists.clone(),
            table_as_name: self.table_as_name.clone(),
            dynamic_partition_access: self.dynamic_partition_access.clone(),
            index_id: self.index_id,
            index_name: self.index_name.clone(),
            keep_order: self.keep_order,
            desc: self.desc,
            skip_scan: self.skip_scan,
            skip_scan_prefix_column_count: self.skip_scan_prefix_column_count,
            skip_scan_hinted: self.skip_scan_hinted,
            ranges: self.ranges.clone(),
            access_condition: self.access_condition.clone(),
            range_info: self.range_info.clone(),
            idx_cols: self.idx_cols.clone(),
            idx_col_lens: self.idx_col_lens.clone(),
            db_name: self.db_name.clone(),
            prop: self.prop.clone(),
            pk_is_handle_col: self.pk_is_handle_col.clone(),
            is_temporary: self.is_temporary,
        }
    }
}

impl PhysicalIndexReader {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            output_columns: self.output_columns.clone(),
            base: self.base.clone_shallow(),
            index_plan: self.index_plan.clone(),
            plan_part_info: self.plan_part_info.clone(),
        }
    }
}

impl PhysicalIndexLookUpReader {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            index_plan: self.index_plan.clone(),
            table_plan: self.table_plan.clone(),
            extra_handle_col: self.extra_handle_col.clone(),
            common_handle_cols: self.common_handle_cols.clone(),
            index_look_up_push_down: self.index_look_up_push_down,
            keep_order: self.keep_order,
            expected_cnt: self.expected_cnt,
            paging: self.paging,
            pushed_limit: self.pushed_limit,
            plan_part_info: self.plan_part_info.clone(),
        }
    }
}

impl PhysicalLocalIndexLookUp {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            index_handle_offsets: self.index_handle_offsets.clone(),
        }
    }
}

impl PointGetPlan {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            table_id: self.table_id,
            tbl_info: self.tbl_info.clone(),
            partition: self.partition.clone(),
            index_id: self.index_id,
            access_cols: self.access_cols.clone(),
            ranges: self.ranges.clone(),
            range_rebuild: self.range_rebuild.clone(),
            lock: self.lock,
            select_lock: self.select_lock,
            masking_exprs: self.masking_exprs.clone(),
            exec_memo: self.exec_memo.clone(),
        }
    }
}

impl BatchPointGetPlan {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            table_id: self.table_id,
            index_id: self.index_id,
            access_cols: self.access_cols.clone(),
            ranges: self.ranges.clone(),
            partition_ids: self.partition_ids.clone(),
            partition_names: self.partition_names.clone(),
            unsigned_handle: self.unsigned_handle,
            range_rebuild: self.range_rebuild.clone(),
            keep_order: self.keep_order,
            desc: self.desc,
            lock: self.lock,
            select_lock: self.select_lock,
            masking_exprs: self.masking_exprs.clone(),
            exec_memo: self.exec_memo.clone(),
        }
    }
}

impl PhysicalIndexMergeReader {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            partial_plans_raw: self.partial_plans_raw.clone(),
            table_plan: self.table_plan.clone(),
            is_intersection_type: self.is_intersection_type,
            access_mv_index: self.access_mv_index,
            pushed_limit: self.pushed_limit,
            by_items: self.by_items.clone(),
            keep_order: self.keep_order,
            plan_part_info: self.plan_part_info.clone(),
            handle_cols: self.handle_cols.clone(),
        }
    }
}

impl PhysicalDmlRoot {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            go_operator: self.go_operator.clone(),
            explain_info: self.explain_info.clone(),
            select_plan: self.select_plan.clone(),
            full_update_inner: self.full_update_inner.clone(),
            update_expressions: self.update_expressions.clone(),
            fk_triggers: self.fk_triggers.clone(),
            tbl_col_pos_infos: self.tbl_col_pos_infos.clone(),
            fast_update_list: self.fast_update_list,
            update_assigns: self.update_assigns.clone(),
            is_multi_table: self.is_multi_table,
            insert_select: self.insert_select.clone(),
            insert_expressions: self.insert_expressions.clone(),
            plan_id: self.plan_id,
            exec_memo: ExecMemo::default(),
        }
    }
}

impl PhysicalTopN {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            by_items: self.by_items.clone(),
            partition_by: self.partition_by.clone(),
            offset: self.offset,
            count: self.count,
            prefix_col: self.prefix_col,
            prefix_len: self.prefix_len,
        }
    }
}

impl PhysicalHashAgg {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            agg_funcs: self.agg_funcs.clone(),
            group_by_items: self.group_by_items.clone(),
            mpp_run_mode: self.mpp_run_mode,
            mpp_partition_cols: self.mpp_partition_cols.clone(),
            tiflash_pre_agg_mode: self.tiflash_pre_agg_mode.clone(),
        }
    }
}

impl PhysicalStreamAgg {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            agg_funcs: self.agg_funcs.clone(),
            group_by_items: self.group_by_items.clone(),
        }
    }
}

impl PhysicalShuffleReceiverStub {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            data_source: self.data_source.clone(),
            receiver: tidb_goruntime::sync::Mutex::new(self.receiver.lock().unwrap().clone()),
        }
    }
}

impl PhysicalShuffle {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            concurrency: self.concurrency,
            tails: self.tails.clone(),
            data_sources: self.data_sources.clone(),
            splitter_type: self.splitter_type,
            by_item_arrays: self.by_item_arrays.clone(),
        }
    }
}

impl PhysicalUnionScan {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            conditions: self.conditions.clone(),
            handle_cols: self.handle_cols.clone(),
        }
    }
}

impl PhysicalWindow {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            window_func_descs: self.window_func_descs.clone(),
            partition_by: self.partition_by.clone(),
            order_by: self.order_by.clone(),
            frame: self.frame.clone(),
            store_tp: self.store_tp,
        }
    }
}

impl expand::PhysicalExpand {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            grouping_id_col: self.grouping_id_col.clone(),
            grouping_sets: self.grouping_sets.clone(),
            level_exprs: self.level_exprs.clone(),
            extra_grouping_col_names: self.extra_grouping_col_names.clone(),
        }
    }
}

impl PhysicalIndexJoin {
    pub(super) fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.clone_shallow(),
            join_type: self.join_type,
            inner_child_idx: self.inner_child_idx,
            inner_access_table_id: self.inner_access_table_id,
            from_decorrelated_apply: self.from_decorrelated_apply,
            inner_access_index_id: self.inner_access_index_id,
            left_join_keys: self.left_join_keys.clone(),
            right_join_keys: self.right_join_keys.clone(),
            outer_join_keys: self.outer_join_keys.clone(),
            inner_join_keys: self.inner_join_keys.clone(),
            is_null_eq: self.is_null_eq.clone(),
            left_conditions: self.left_conditions.clone(),
            right_conditions: self.right_conditions.clone(),
            other_conditions: self.other_conditions.clone(),
            default_values: self.default_values.clone(),
            outer_hash_keys: self.outer_hash_keys.clone(),
            inner_hash_keys: self.inner_hash_keys.clone(),
            equal_conditions: self.equal_conditions.clone(),
            ranges: self.ranges.clone(),
            key_off2_idx_off: self.key_off2_idx_off.clone(),
            idx_col_lens: self.idx_col_lens.clone(),
            compare_filters: self.compare_filters.clone(),
            range_rebuild: self.range_rebuild.clone(),
        }
    }
}
