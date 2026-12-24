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

//! Go `pkg/ddl/ingest/collector.go`: the operations on temporary indexes, by
//! table. The counters are kept by connection until the connection's
//! transaction commits, and forgotten once the table's indexes are all public.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use prometheus::core::{Collector as PrometheusCollector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{GaugeVec, Opts};

const NAME: &str = "tidb_ddl_temp_index_op_count";
const HELP: &str = "Gauge of temp index operation count";

/// Go `tableCollector`.
#[derive(Default)]
struct TableCollector {
    single_write_cnt: u64,
    double_write_cnt: u64,
    total_single_write_cnt: u64,
    total_double_write_cnt: u64,
}

/// Go `mergeAndScan`.
#[derive(Default)]
struct MergeAndScan {
    merge: u64,
    scan: u64,
}

#[derive(Default)]
struct Counts {
    /// By connection, then table.
    write: HashMap<u64, HashMap<i64, TableCollector>>,
    /// By table.
    read: HashMap<i64, MergeAndScan>,
}

/// Go `collector`.
struct Collector {
    /// Whether anything was counted: every transaction's end and every loaded
    /// table asks, and almost none has a temporary index to answer for.
    used: AtomicBool,
    counts: Mutex<Counts>,
    desc: Desc,
}

impl Collector {
    fn new() -> Self {
        Self {
            used: AtomicBool::new(false),
            counts: Mutex::default(),
            desc: Desc::new(NAME.into(), HELP.into(), vec!["type".into(), "table_id".into()], HashMap::new())
                .expect("valid metric definition"),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn for_update(&self) -> MutexGuard<'_, Counts> {
        self.used.store(true, Ordering::Relaxed);
        self.lock()
    }

    fn if_used(&self) -> Option<MutexGuard<'_, Counts>> {
        self.used.load(Ordering::Relaxed).then(|| self.lock())
    }

    fn commit(&self, conn_id: u64) {
        let Some(mut counts) = self.if_used() else { return };
        for table in counts.write.get_mut(&conn_id).into_iter().flat_map(HashMap::values_mut) {
            table.total_single_write_cnt += std::mem::take(&mut table.single_write_cnt);
            table.total_double_write_cnt += std::mem::take(&mut table.double_write_cnt);
        }
    }

    fn add_one(&self, conn_id: u64, table_id: i64, double_write: bool) {
        let mut counts = self.for_update();
        let table = counts.write.entry(conn_id).or_default().entry(table_id).or_default();
        if double_write {
            table.double_write_cnt += 1;
        } else {
            table.single_write_cnt += 1;
        }
    }

    fn rollback(&self, conn_id: u64) {
        let Some(mut counts) = self.if_used() else { return };
        for table in counts.write.get_mut(&conn_id).into_iter().flat_map(HashMap::values_mut) {
            table.single_write_cnt = 0;
            table.double_write_cnt = 0;
        }
    }

    fn reset(&self, table_id: i64) {
        let Some(mut counts) = self.if_used() else { return };
        for tables in counts.write.values_mut() {
            tables.remove(&table_id);
        }
        counts.read.remove(&table_id);
    }

    fn clear(&self, conn_id: u64) {
        if let Some(mut counts) = self.if_used() {
            counts.write.remove(&conn_id);
        }
    }

    fn set_scan_and_merge(&self, table_id: i64, scan_cnt: u64, merge_cnt: u64) {
        let mut counts = self.for_update();
        let table = counts.read.entry(table_id).or_default();
        table.scan += scan_cnt;
        table.merge += merge_cnt;
    }
}

impl PrometheusCollector for &'static Collector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let gauge = GaugeVec::new(Opts::new(NAME, HELP), &["type", "table_id"]).expect("valid metric definition");
        let add = |label: &str, table_id: i64, count: u64| {
            gauge.with_label_values(&[label, &table_id.to_string()]).add(count as f64);
        };
        let counts = self.lock();
        for (&table_id, table) in counts.write.values().flatten() {
            add("single_write", table_id, table.total_single_write_cnt);
            add("double_write", table_id, table.total_double_write_cnt);
        }
        for (&table_id, table) in &counts.read {
            add("merge", table_id, table.merge);
            add("scan", table_id, table.scan);
        }
        let families = gauge.collect();
        families.into_iter().filter(|family| !family.get_metric().is_empty()).collect()
    }
}

static COLL: LazyLock<&'static Collector> = LazyLock::new(|| {
    let collector: &'static Collector = Box::leak(Box::new(Collector::new()));
    prometheus::default_registry().register(Box::new(collector)).expect("metric registered once");
    collector
});

/// Go `DDLCommitTempIndexWrite`: the connection's transaction committed.
pub fn ddl_commit_temp_index_write(conn_id: u64) {
    COLL.commit(conn_id);
}

/// Go `DDLAddOneTempIndexWrite`: a statement wrote a temporary index, alone
/// or beside the index itself.
pub fn ddl_add_one_temp_index_write(conn_id: u64, table_id: i64, double_write: bool) {
    COLL.add_one(conn_id, table_id, double_write);
}

/// Go `DDLRollbackTempIndexWrite`: the connection's transaction rolled back.
pub fn ddl_rollback_temp_index_write(conn_id: u64) {
    COLL.rollback(conn_id);
}

/// Go `DDLResetTempIndexWrite`: the table's indexes are all public.
pub fn ddl_reset_temp_index_write(table_id: i64) {
    COLL.reset(table_id);
}

/// Go `DDLClearTempIndexWrite`: the connection closed.
pub fn ddl_clear_temp_index_write(conn_id: u64) {
    COLL.clear(conn_id);
}

/// Go `DDLSetTempIndexScanAndMerge`: one batch of a temporary index's merge.
pub fn ddl_set_temp_index_scan_and_merge(table_id: i64, scan_cnt: u64, merge_cnt: u64) {
    COLL.set_scan_and_merge(table_id, scan_cnt, merge_cnt);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn series(collector: &'static Collector) -> Vec<(String, String, f64)> {
        let mut series: Vec<_> = collector
            .collect()
            .iter()
            .flat_map(|family| family.get_metric().iter())
            .map(|metric| {
                let label = |name: &str| {
                    metric.get_label().iter().find(|pair| pair.name() == name).expect("label").value().to_owned()
                };
                (label("table_id"), label("type"), metric.get_gauge().get_value())
            })
            .collect();
        series.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        series
    }

    fn row(table: &str, label: &str, count: f64) -> (String, String, f64) {
        (table.to_owned(), label.to_owned(), count)
    }

    #[test]
    fn writes_count_once_their_transaction_commits() {
        let coll: &'static Collector = Box::leak(Box::new(Collector::new()));
        coll.commit(1);
        assert!(coll.collect().is_empty());
        coll.add_one(1, 7, false);
        coll.add_one(1, 7, true);
        coll.add_one(2, 7, true);
        assert_eq!(series(coll), [row("7", "double_write", 0.0), row("7", "single_write", 0.0)]);
        coll.commit(1);
        coll.rollback(2);
        coll.commit(2);
        assert_eq!(series(coll), [row("7", "double_write", 1.0), row("7", "single_write", 1.0)]);
        coll.add_one(2, 7, true);
        coll.commit(2);
        assert_eq!(series(coll)[0], row("7", "double_write", 2.0));
        // A closed connection takes its counts along.
        coll.clear(1);
        assert_eq!(series(coll), [row("7", "double_write", 1.0), row("7", "single_write", 0.0)]);
        coll.set_scan_and_merge(7, 5, 3);
        coll.set_scan_and_merge(8, 1, 1);
        coll.reset(7);
        assert_eq!(series(coll), [row("8", "merge", 1.0), row("8", "scan", 1.0)]);
    }
}
