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

//! Go `pkg/ddl/backfill_metrics.go`: which table a backfill's speed and
//! progress metrics are kept under, and by which name.

use tidb_model::{ActionType, Job};
use tidb_metrics::ddl::{
    get_backfill_total_by_table_id, LBL_ADD_IDX_RATE, LBL_ADD_INDEX, LBL_ADD_INDEX_MERGE, LBL_CLEANUP_IDX_RATE,
    LBL_MERGE_TMP_IDX_RATE, LBL_MODIFY_COLUMN, LBL_REORG_PARTITION, LBL_REORG_PARTITION_RATE, LBL_UPDATE_COL_RATE,
};

use crate::cluster_ddl::add_index::{AddIndexReorg, PartitionReorgPhase};

/// What a backfill's metrics and log lines read of its job.
#[derive(Clone, Debug)]
pub struct JobMetricInfo {
    /// Go `job.Type`.
    pub job_type: ActionType,
    /// Go `job.TableID`.
    pub table_id: i64,
    /// The indexes' or the changed column's name in the job's arguments,
    /// empty for any other job.
    pub col_or_idx_name: String,
    /// Go `job.String()`.
    pub job: String,
    /// Go `job.ReorgMeta.IsFastReorg`.
    pub is_fast_reorg: bool,
}

impl JobMetricInfo {
    /// Reads `job`, as Go `updateBackfillProgress` and `newBackfillCtx` do.
    pub fn of(job: &Job) -> Self {
        let log = |message, error: serde_json::Error| {
            tidb_ddl_logutil::ddl_logger().error(message, &[tidb_logutil::zap_error(error)]);
            String::new()
        };
        let col_or_idx_name = match job.type_ {
            ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY => {
                match tidb_model::get_modify_index_args(&mut job.clone()) {
                    Ok(args) => args.map_or_else(String::new, |args| get_idx_names_from_args(&args.read())),
                    Err(error) => log("Fail to get ModifyIndexArgs", error),
                }
            }
            ActionType::ACTION_MODIFY_COLUMN => match tidb_model::get_modify_column_args(&mut job.clone()) {
                Ok(args) => args.map_or_else(String::new, |args| args.read().old_column_name.original().to_owned()),
                Err(error) => log("Fail to get ModifyColumnArgs", error),
            },
            _ => String::new(),
        };
        Self {
            job_type: job.type_,
            table_id: job.table_id,
            col_or_idx_name,
            job: job.to_string(),
            is_fast_reorg: job.reorg_meta.as_ref().is_some_and(|meta| meta.read().is_fast_reorg),
        }
    }

    /// Go `backfillMetricsTableID`: a partition reorganization's metrics,
    /// and those of the global index entries a DROP or TRUNCATE PARTITION
    /// cleans up, are kept under the logical table, whose ID outlives the
    /// old partitions'; any other under the physical table.
    pub(crate) fn backfill_metrics_table_id(&self, physical_table_id: i64, label: &str) -> i64 {
        let logical = if is_partition_reorg_ddl(self.job_type) {
            is_partition_reorg_backfill_metric_label(label)
        } else {
            label == LBL_CLEANUP_IDX_RATE && is_partition_drop_or_truncate_ddl(self.job_type)
        };
        if logical { self.table_id } else { physical_table_id }
    }
}

/// Go `backfillCtx`'s `metricCounter` and `conflictCounter`: the entries the
/// workers of one physical table write, and the conflicts they retry.
pub(crate) struct BackfillCounters {
    pub metric: prometheus::Counter,
    pub conflict: prometheus::Counter,
}

impl BackfillCounters {
    /// The counters Go `newBackfillCtx` gives a worker of `reorg`.
    pub(crate) fn new(reorg: &AddIndexReorg, physical_table_id: i64) -> Self {
        let label = if reorg.merging {
            LBL_MERGE_TMP_IDX_RATE
        } else if reorg.clean_up_global_index {
            LBL_CLEANUP_IDX_RATE
        } else if reorg.column.is_some() {
            LBL_UPDATE_COL_RATE
        } else if reorg.partition_phase == Some(PartitionReorgPhase::CopyRows) {
            LBL_REORG_PARTITION_RATE
        } else {
            LBL_ADD_IDX_RATE
        };
        // A MODIFY COLUMN names its column only while it rewrites the rows.
        let named = reorg.column.is_some() || reorg.metric.job_type != ActionType::ACTION_MODIFY_COLUMN;
        let col_or_idx_name = if named { reorg.metric.col_or_idx_name.as_str() } else { "" };
        Self::with_names(
            reorg,
            reorg.metric.backfill_metrics_table_id(physical_table_id, label),
            label,
            col_or_idx_name,
        )
    }

    /// The counters of a distributed merge of one temporary index (Go
    /// `mergeTempIndexExecutor.initializeByMeta`).
    pub(crate) fn of_merge_subtask(reorg: &AddIndexReorg, physical_table_id: i64, index_name: &str) -> Self {
        Self::with_names(reorg, physical_table_id, LBL_MERGE_TMP_IDX_RATE, index_name)
    }

    fn with_names(reorg: &AddIndexReorg, table_id: i64, label: &str, col_or_idx_name: &str) -> Self {
        let (schema, table) = (reorg.schema_name.to_utf8_lossy_go(), reorg.table.name.original());
        let counter = |label: &str| get_backfill_total_by_table_id(table_id, label, &schema, table, col_or_idx_name);
        Self { metric: counter(label), conflict: counter(&format!("{label}-conflict")) }
    }
}

/// The counter of an ingest backfill (Go `localRowCntCollector.counter`,
/// `distTaskRowCntCollector.counter`), named by the indexes it builds.
pub(crate) fn ingest_counter(reorg: &AddIndexReorg, physical_table_id: i64) -> prometheus::Counter {
    let names: Vec<_> = reorg
        .index_ids
        .iter()
        .filter_map(|id| reorg.table.indices.iter_deref().find(|index| index.read().id == *id))
        .map(|index| index.read().name.original().to_owned())
        .collect();
    get_backfill_total_by_table_id(
        physical_table_id,
        LBL_ADD_IDX_RATE,
        &reorg.schema_name.to_utf8_lossy_go(),
        reorg.table.name.original(),
        &names.join("+"),
    )
}

/// Go `getIdxNamesFromArgs`.
fn get_idx_names_from_args(args: &tidb_model::ModifyIndexArgs) -> String {
    let names: Vec<_> = args.index_args.iter_deref().map(|arg| arg.read().index_name.original().to_owned()).collect();
    names.join("+")
}

/// Go `backfillProgressLabel`.
pub(crate) fn backfill_progress_label(job_type: ActionType, merging_tmp_idx: bool) -> &'static str {
    match job_type {
        ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY if merging_tmp_idx => LBL_ADD_INDEX_MERGE,
        ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY => LBL_ADD_INDEX,
        ActionType::ACTION_MODIFY_COLUMN => LBL_MODIFY_COLUMN,
        _ if is_partition_reorg_ddl(job_type) => LBL_REORG_PARTITION,
        _ => "",
    }
}

fn is_partition_reorg_ddl(tp: ActionType) -> bool {
    matches!(
        tp,
        ActionType::ACTION_REORGANIZE_PARTITION | ActionType::ACTION_ALTER_TABLE_PARTITIONING | ActionType::ACTION_REMOVE_PARTITIONING
    )
}

fn is_partition_drop_or_truncate_ddl(tp: ActionType) -> bool {
    matches!(tp, ActionType::ACTION_DROP_TABLE_PARTITION | ActionType::ACTION_TRUNCATE_TABLE_PARTITION)
}

fn is_partition_reorg_backfill_metric_label(label: &str) -> bool {
    label == LBL_REORG_PARTITION || label.starts_with(LBL_REORG_PARTITION_RATE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_metrics::ddl as m;

    /// Go `collectTypeLabelsFromMetricVec` over both families.
    fn series(type_label: &str) -> bool {
        use prometheus::core::Collector as _;
        let families = [m::BACKFILL_PROGRESS_GAUGE.collect(), m::BACKFILL_TOTAL_COUNTER.collect()];
        families
            .iter()
            .flatten()
            .flat_map(|family| family.get_metric())
            .any(|metric| metric.get_label().iter().any(|label| label.value() == type_label))
    }

    fn registered(table_id: i64) -> Vec<String> {
        let labels: Vec<_> = m::get_backfill_labels_for_test(table_id).into_iter().collect();
        assert!(labels.iter().all(|label| series(label)), "{labels:?}");
        labels
    }

    /// Go `TestBackfillMetricsCleanupByTableID`.
    #[test]
    fn test_backfill_metrics_cleanup_by_table_id() {
        const ID: i64 = 12345;
        m::get_backfill_progress_by_table_id(ID, m::LBL_ADD_INDEX, "test_db_1", "test_table_1", "idx1").set(50.0);
        m::get_backfill_total_by_table_id(ID, m::LBL_ADD_IDX_RATE, "test_db_1", "test_table_1", "idx1").inc_by(100.0);
        let conflict = format!("{}-conflict", m::LBL_ADD_IDX_RATE);
        m::get_backfill_total_by_table_id(ID, &conflict, "test_db_1", "test_table_1", "idx1").inc_by(1.0);
        let mut labels = registered(ID);
        labels.sort();
        assert_eq!(
            labels,
            [
                "add_idx_rate-conflict-test_db_1-test_table_1-idx1",
                "add_idx_rate-test_db_1-test_table_1-idx1",
                "add_index-test_db_1-test_table_1-idx1",
            ]
        );
        m::ddl_clear_backfill_metrics(ID);
        assert!(registered(ID).is_empty());
        assert!(!labels.iter().any(|label| series(label)));
    }

    /// Go `TestBackfillMetricsCleanupPartitionedTable`.
    #[test]
    fn test_backfill_metrics_cleanup_partitioned_table() {
        let partitions = [101, 102, 103];
        for id in partitions {
            m::get_backfill_progress_by_table_id(id, m::LBL_ADD_INDEX, "test_db_2", "test_table_2", "idx1").set(10.0);
            m::get_backfill_total_by_table_id(id, m::LBL_ADD_IDX_RATE, "test_db_2", "test_table_2", "idx1").inc_by(50.0);
        }
        let labels = registered(101);
        assert_eq!(labels.len(), 2);
        for id in partitions {
            m::ddl_clear_backfill_metrics(id);
            assert!(registered(id).is_empty());
        }
        assert!(registered(100).is_empty());
        assert!(!labels.iter().any(|label| series(label)));
    }

    /// Go's subtest "partition-reorg-rate-uses-logical-table-id".
    #[test]
    fn a_partition_reorganization_counts_under_its_logical_table() {
        let job = JobMetricInfo {
            job_type: ActionType::ACTION_REORGANIZE_PARTITION,
            table_id: 200,
            col_or_idx_name: String::new(),
            job: String::new(),
            is_fast_reorg: false,
        };
        let id = job.backfill_metrics_table_id(201, m::LBL_REORG_PARTITION_RATE);
        m::get_backfill_total_by_table_id(id, m::LBL_REORG_PARTITION_RATE, "test_db_reorg", "test_table_reorg", "").inc_by(1.0);
        let labels = registered(200);
        assert_eq!(labels, ["reorg_partition_rate-test_db_reorg-test_table_reorg"]);
        assert!(registered(201).is_empty());
        m::ddl_clear_backfill_metrics(200);
        assert!(!series(&labels[0]));
    }

    /// Go's subtest "metric-table-id-selection-audit".
    #[test]
    fn metric_table_id_selection_audit() {
        const LOGICAL: i64 = 300;
        const PHYSICAL: i64 = 301;
        let conflict = format!("{}-conflict", m::LBL_REORG_PARTITION_RATE);
        for (job_type, label, expected) in [
            (ActionType::ACTION_REORGANIZE_PARTITION, m::LBL_REORG_PARTITION, LOGICAL),
            (ActionType::ACTION_REORGANIZE_PARTITION, m::LBL_REORG_PARTITION_RATE, LOGICAL),
            (ActionType::ACTION_REORGANIZE_PARTITION, &conflict, LOGICAL),
            (ActionType::ACTION_ALTER_TABLE_PARTITIONING, m::LBL_REORG_PARTITION_RATE, LOGICAL),
            (ActionType::ACTION_REMOVE_PARTITIONING, m::LBL_REORG_PARTITION, LOGICAL),
            (ActionType::ACTION_ADD_INDEX, m::LBL_ADD_IDX_RATE, PHYSICAL),
            (ActionType::ACTION_ADD_INDEX, m::LBL_ADD_INDEX, PHYSICAL),
            (ActionType::ACTION_ADD_INDEX, m::LBL_MERGE_TMP_IDX_RATE, PHYSICAL),
            (ActionType::ACTION_ADD_INDEX, m::LBL_CLEANUP_IDX_RATE, PHYSICAL),
            (ActionType::ACTION_DROP_TABLE_PARTITION, m::LBL_CLEANUP_IDX_RATE, LOGICAL),
            (ActionType::ACTION_TRUNCATE_TABLE_PARTITION, m::LBL_CLEANUP_IDX_RATE, LOGICAL),
            (ActionType::ACTION_MODIFY_COLUMN, m::LBL_UPDATE_COL_RATE, PHYSICAL),
        ] {
            let job = JobMetricInfo {
                job_type,
                table_id: LOGICAL,
                col_or_idx_name: String::new(),
                job: String::new(),
                is_fast_reorg: false,
            };
            assert_eq!(job.backfill_metrics_table_id(PHYSICAL, label), expected, "{job_type:?} {label}");
        }
    }

    /// Go `TestBackfillMetricsIdempotentCleanup`.
    #[test]
    fn test_backfill_metrics_idempotent_cleanup() {
        const ID: i64 = 99999;
        m::ddl_clear_backfill_metrics(ID);
        m::get_backfill_progress_by_table_id(ID, m::LBL_MODIFY_COLUMN, "test_db_3", "test_table_3", "col_a").set(75.0);
        assert_eq!(registered(ID), ["modify_column-test_db_3-test_table_3-col_a"]);
        m::ddl_clear_backfill_metrics(ID);
        m::ddl_clear_backfill_metrics(ID);
        assert!(registered(ID).is_empty());
        assert!(!series("modify_column-test_db_3-test_table_3-col_a"));
    }
}
