// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/dxf/importinto/metrics.go`: the metrics of each IMPORT INTO task,
//! which carry its `task_id` label and reach the import through the context.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_goruntime::sync::Mutex;
use tidb_lightning_metric::Common;
use tidb_metrics::import::{get_registered_import_metrics, unregister_import_metrics};

/// Go `taskMetrics`.
struct TaskMetrics {
    metrics: Arc<Common>,
    counter: usize,
}

/// Go `taskMetricManager`: the scheduler and the executor of a task share its
/// metrics, which stay registered until the last of them is done.
#[derive(Default)]
pub(crate) struct TaskMetricManager {
    metrics_map: Mutex<HashMap<i64, TaskMetrics>>,
}

/// Go `metricsManager`.
pub(crate) static METRICS_MANAGER: std::sync::LazyLock<TaskMetricManager> =
    std::sync::LazyLock::new(TaskMetricManager::default);

impl TaskMetricManager {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<i64, TaskMetrics>> {
        self.metrics_map.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `getOrCreateMetrics`: the task's metrics, counting one more user.
    pub(crate) fn get_or_create_metrics(&self, task_id: i64) -> Arc<Common> {
        let mut metrics_map = self.lock();
        let task = metrics_map.entry(task_id).or_insert_with(|| TaskMetrics {
            metrics: get_registered_import_metrics(
                tidb_promutil::new_default_factory().as_ref(),
                HashMap::from([(tidb_dxf::TASK_ID_LABEL_NAME.to_owned(), task_id.to_string())]),
            ),
            counter: 0,
        });
        task.counter += 1;
        Arc::clone(&task.metrics)
    }

    /// Go `unregister`: one user less; the last one unregisters the metrics.
    pub(crate) fn unregister(&self, task_id: i64) {
        let mut metrics_map = self.lock();
        let Some(task) = metrics_map.get_mut(&task_id) else { return };
        task.counter -= 1;
        if task.counter == 0 {
            unregister_import_metrics(&task.metrics);
            metrics_map.remove(&task_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(task_id: i64) -> bool {
        let id = task_id.to_string();
        prometheus::gather().iter().any(|family| {
            family.name().starts_with("tidb_import_")
                && family.get_metric().iter().any(|metric| {
                    metric.get_label().iter().any(|label| label.name() == "task_id" && label.value() == id)
                })
        })
    }

    /// Go `TestMetricManager`.
    #[test]
    fn test_metric_manager() {
        let manager = TaskMetricManager::default();
        let (first, second) = (9_100_001, 9_100_002);
        let metrics = manager.get_or_create_metrics(first);
        metrics.bytes_counter.with_label_values(&["merged"]).inc_by(1.0);
        assert!(registered(first));
        assert!(!registered(second));
        assert!(Arc::ptr_eq(&metrics, &manager.get_or_create_metrics(first)));
        assert_eq!(manager.lock()[&first].counter, 2);
        manager.get_or_create_metrics(second);
        assert_eq!(manager.lock().len(), 2);

        manager.unregister(first);
        assert_eq!(manager.lock()[&first].counter, 1);
        assert!(registered(first));
        manager.unregister(first);
        assert!(!registered(first));
        assert_eq!(manager.lock().len(), 1);
        // An unknown task is ignored.
        manager.unregister(first);
        manager.unregister(second);
        assert!(manager.lock().is_empty());
    }
}
