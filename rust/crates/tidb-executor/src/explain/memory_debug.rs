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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `memoryDebugModeHandler` (`pkg/executor/explain.go`): while an
//! `EXPLAIN ANALYZE` runs under `tidb_memory_debug_mode_min_heap_inuse` and
//! `tidb_memory_debug_mode_alarm_ratio`, the heap is compared with what the
//! statement's trackers hold.

use std::sync::Arc;
use std::time::Duration;

use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_memory::{format_bytes, Tracker};

/// The running handler; dropping it stops the handler and waits for it.
pub(crate) struct MemoryDebugMode {
    cancel: Option<tidb_goruntime::chan::Sender<()>>,
    handler: Option<tidb_goruntime::goroutine::GoHandle<()>>,
}

impl MemoryDebugMode {
    /// Starts the handler when both settings ask for it.
    pub(crate) fn start(ctx: &crate::StmtContext) -> Option<Self> {
        let (min_heap_in_use, alarm_ratio) = ctx.memory_debug_mode();
        if min_heap_in_use == 0 || alarm_ratio == 0 {
            return None;
        }
        let handler = Handler {
            min_heap_in_use: min_heap_in_use.wrapping_abs(),
            alarm_ratio,
            auto_gc: min_heap_in_use > 0,
            mem_tracker: Arc::clone(ctx.statement_memory().session_tracker()),
        };
        let (cancel, cancelled) = tidb_goruntime::chan::bounded(1);
        Some(Self {
            cancel: Some(cancel),
            handler: Some(tidb_goruntime::goroutine::spawn(move || handler.run(&cancelled))),
        })
    }
}

impl Drop for MemoryDebugMode {
    fn drop(&mut self) {
        self.cancel.take();
        if let Some(handler) = self.handler.take() {
            let _ = handler.join();
        }
    }
}

struct Handler {
    min_heap_in_use: i64,
    alarm_ratio: i64,
    /// Go collects before it reads the heap. Here a freed value has already
    /// left the heap, so the setting only selects what a warning logs.
    auto_gc: bool,
    mem_tracker: Arc<Tracker>,
}

impl Handler {
    /// Go `fetchCurrentMemoryUsage`: the heap in use and the tracked memory.
    fn fetch_current_memory_usage(&self) -> (i64, i64) {
        (tidb_memory::force_read_mem_stats().heap_inuse, self.mem_tracker.bytes_consumed())
    }

    /// Go `getTrackerTreeMemUseLogs`.
    fn get_tracker_tree_mem_use_logs(&self) -> Vec<Field> {
        let mut uses: Vec<_> = self.mem_tracker.count_all_children_mem_use().into_iter().collect();
        uses.sort_unstable();
        uses.into_iter().map(|(name, bytes)| formatted_bytes(format!("TrackerTree {name}"), bytes)).collect()
    }

    /// Go `memoryDebugModeHandler.run`.
    fn run(&self, cancelled: &tidb_goruntime::chan::Receiver<()>) {
        let error = self.watch(cancelled).err();
        let (heap_in_use, tracked) = self.fetch_current_memory_usage();
        let error = if error.is_none() {
            let (fields, error) = gen_info("finished", true, heap_in_use, tracked);
            bg_logger().info("Memory Debug Mode", &fields);
            error
        } else {
            bg_logger().error("Memory Debug Mode", &gen_info("debug_mode_error", false, heap_in_use, tracked).0);
            error
        };
        if let Some(error) = error {
            bg_logger().error("Memory Debug Mode Exit", &[zap_error(error.to_string())]);
        }
    }

    fn watch(&self, cancelled: &tidb_goruntime::chan::Receiver<()>) -> std::io::Result<()> {
        bg_logger().info(
            "Memory Debug Mode",
            &[
                Field::new("sql", Value::Str("started".into())),
                Field::new("autoGC", Value::Bool(self.auto_gc)),
                formatted_bytes("minHeapInUse", self.min_heap_in_use),
                Field::new("alarmRatio", Value::I64(self.alarm_ratio)),
            ],
        );
        let (mut trigger_interval, mut print_mod) = (Duration::from_secs(5), 6);
        for round in 1_u64.. {
            if !matches!(cancelled.recv_timeout(trigger_interval), Err(tidb_goruntime::chan::RecvTimeoutError::Timeout)) {
                break;
            }
            let (heap_in_use, tracked) = self.fetch_current_memory_usage();
            if round % print_mod == 0 {
                bg_logger().info("Memory Debug Mode", &gen_info("running", false, heap_in_use, tracked).0);
            }
            (trigger_interval, print_mod) = update_trigger_interval_by_heap_in_use(heap_in_use);
            if heap_in_use <= self.min_heap_in_use
                || (tracked / 100).wrapping_mul(self.alarm_ratio.wrapping_add(100)) >= heap_in_use
            {
                continue;
            }
            let (fields, error) = gen_info("warning", true, heap_in_use, tracked);
            bg_logger().warn("Memory Debug Mode", &fields);
            if let Some(error) = error {
                return Err(error);
            }
            if self.auto_gc {
                let executors: Vec<_> = self
                    .mem_tracker
                    .search_tracker_consumed_more_than_n_bytes(self.min_heap_in_use / 5)
                    .iter()
                    .map(|tracker| formatted_bytes(format!("Executor_{}", tracker.label()), tracker.bytes_consumed()))
                    .collect();
                bg_logger().warn(
                    "Memory Debug Mode, Log all executors that consumes more than threshold * 20%",
                    &executors,
                );
                bg_logger().warn("Memory Debug Mode, Log the tracker tree", &self.get_tracker_tree_mem_use_logs());
            }
        }
        Ok(())
    }
}

fn formatted_bytes(name: impl Into<String>, bytes: i64) -> Field {
    Field::new(name, Value::Str(format_bytes(bytes)))
}

/// Go `genInfo`: a record's fields, and why its heap profile was not written.
fn gen_info(status: &str, need_profile: bool, heap_in_use: i64, tracked: i64) -> (Vec<Field>, Option<std::io::Error>) {
    let mut fields = vec![
        Field::new("sql", Value::Str(status.into())),
        formatted_bytes("heap in use", heap_in_use),
        formatted_bytes("tracked memory", tracked),
    ];
    if !need_profile {
        return (fields, None);
    }
    let (file_name, error) = match get_heap_profile() {
        Ok(file_name) => (file_name, None),
        Err(error) => (String::new(), Some(error)),
    };
    fields.push(Field::new("heap profile", Value::Str(file_name)));
    (fields, error)
}

/// Go `updateTriggerIntervalByHeapInUse`: how often to look, and how many
/// looks make a record.
fn update_trigger_interval_by_heap_in_use(heap_in_use: i64) -> (Duration, u64) {
    const GB: i64 = tidb_size::GB as i64;
    if heap_in_use < 30 * GB {
        (Duration::from_secs(5), 6)
    } else if heap_in_use < 40 * GB {
        (Duration::from_secs(15), 2)
    } else {
        (Duration::from_secs(30), 1)
    }
}

/// Go `getHeapProfile`.
fn get_heap_profile() -> std::io::Result<String> {
    let name = format!("heapGC{}", chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    let path =
        std::path::Path::new(&tidb_config::config_tree::config::get_global_config().temp_storage_path).join("record").join(name);
    std::fs::File::create(&path)?;
    tidb_allocator_stats::dump(&path)?;
    Ok(path.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_interval_grows_with_the_heap() {
        const GB: i64 = tidb_size::GB as i64;
        let seconds = |heap| {
            let (interval, print_mod) = update_trigger_interval_by_heap_in_use(heap);
            (interval.as_secs(), print_mod)
        };
        assert_eq!([30 * GB - 1, 30 * GB, 40 * GB - 1, 40 * GB].map(seconds), [(5, 6), (15, 2), (15, 2), (30, 1)]);
    }
}
