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

//! Go clientConn.addQueryMetrics command counters.
use prometheus::Opts;
use tikv_client::metrics::{ShardedCounter, ShardedCounterVec};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::LazyLock;

tidb_goruntime::goroutine_local! {
    static COMMAND_FAILED: Cell<bool> = const { Cell::new(false) };
    static GROUPS: RefCell<HashMap<String, Rc<GroupMetrics>, foldhash::fast::FixedState>> = RefCell::default();
    /// The resource group the CURRENT connection last ran a command in, on
    /// the worker serving that connection. Go `clientConn` moves
    /// `ConnGauge` between groups when a statement switches groups
    /// (`conn.go:461-470`); the same worker-local value decides which label
    /// the connection's end decrements.
    static CONNECTION_RESOURCE_GROUP: RefCell<String> = RefCell::new(String::from("default"));
}

/// Sharded per thread: every connection counts every command, and one
/// shared counter's line moved between all their CPUs.
static QUERIES: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    let metric = ShardedCounterVec::new(
        Opts::new("tidb_server_query_total", "Counter of queries."),
        &["type", "result", "resource_group"],
    )
    .expect("valid query counter");
    prometheus::default_registry()
        .register(Box::new(metric.clone()))
        .expect("query counter registered once");
    metric
});

struct GroupMetrics {
    name: String,
    fast_counters: RefCell<[Option<(ShardedCounter, ShardedCounter)>; 32]>,
    counters: RefCell<HashMap<u8, (ShardedCounter, ShardedCounter), foldhash::fast::FixedState>>,
    durations: RefCell<Vec<(&'static str, tikv_client::metrics::ShardedHistogram)>>,
}

fn group_metrics(name: &str) -> Rc<GroupMetrics> {
    GROUPS.with(|groups| {
        let mut groups = groups.borrow_mut();
        if let Some(group) = groups.get(name) {
            return Rc::clone(group);
        }
        // Bound worker-local cache memory independently of registry cardinality.
        if groups.len() >= 64 {
            groups.clear();
        }
        let group = Rc::new(GroupMetrics {
            name: name.to_owned(),
            fast_counters: RefCell::new(std::array::from_fn(|_| None)),
            counters: RefCell::default(),
            durations: RefCell::new(Vec::new()),
        });
        groups.insert(name.to_owned(), Rc::clone(&group));
        group
    })
}

pub(crate) fn record_error() {
    COMMAND_FAILED.set(true);
}

/// Go `server.go:303`: every accepted connection enters `ConnGauge` under
/// the default group label before any session exists.
pub(crate) fn note_connection_start() {
    CONNECTION_RESOURCE_GROUP.with(|group| *group.borrow_mut() = "default".to_owned());
    tidb_metrics::server::CONN_GAUGE
        .with_label_values(&["default"])
        .inc();
}

/// Go `conn.go:435-439`: the connection's end decrements the gauge under
/// the group its session last belonged to (the default label when no
/// session opened).
pub(crate) fn note_connection_end() {
    let group = CONNECTION_RESOURCE_GROUP.with(|group| group.borrow().clone());
    tidb_metrics::server::CONN_GAUGE
        .with_label_values(&[&group])
        .dec();
}

/// The resource group label Go reads from the session vars at the dispatch
/// error site (`conn.go:1302`).
pub(crate) fn current_connection_resource_group() -> String {
    CONNECTION_RESOURCE_GROUP.with(|group| group.borrow().clone())
}

/// Go `conn.go:461-470` `moveResourceGroupCounter`: a group switch moves
/// the connection gauge between labels exactly once.
#[cold]
#[inline(never)]
fn note_resource_group_move(previous: &str, current: &str) {
    let previous = if previous.is_empty() {
        "default"
    } else {
        previous
    };
    if previous != current {
        tidb_metrics::server::CONN_GAUGE
            .with_label_values(&[previous])
            .dec();
        tidb_metrics::server::CONN_GAUGE
            .with_label_values(&[current])
            .inc();
        CONNECTION_RESOURCE_GROUP.with(|group| {
            let mut g = group.borrow_mut();
            g.clear();
            g.push_str(current);
        });
    }
}

/// Each connection dispatch runs synchronously on one worker. A scope guard
/// includes early returns and rejected commands without counting idle time.
pub(crate) struct CommandMetrics {
    pub(crate) skip: bool,
    pub(crate) sql_type: &'static str,
    /// Go `SessionVars.InMultiStmts` of a COM_QUERY: the duration covers the
    /// whole command, so it is labeled `MultiStmt` rather than by its last
    /// statement. Other commands never carry it.
    pub(crate) multi_statement: bool,
    group: Rc<GroupMetrics>,
    duration_group: Rc<GroupMetrics>,
    code: u8,
    started: tidb_goruntime::time::Instant,
}

impl CommandMetrics {
    pub(crate) fn start(code: u8, resource_group: &str) -> Self {
        let started = tidb_goruntime::time::Instant::now();
        COMMAND_FAILED.set(false);
        let group = group_metrics(resource_group);
        let build_pair = || {
            let label = match code {
                0 => "Sleep".to_owned(),
                1 => "Quit".to_owned(),
                2 => "InitDB".to_owned(),
                3 => "Query".to_owned(),
                4 => "FieldList".to_owned(),
                14 => "Ping".to_owned(),
                22 => "StmtPrepare".to_owned(),
                23 => "StmtExecute".to_owned(),
                24 => "StmtSendLongData".to_owned(),
                25 => "StmtClose".to_owned(),
                26 => "StmtReset".to_owned(),
                27 => "SetOption".to_owned(),
                28 => "StmtFetch".to_owned(),
                _ => code.to_string(),
            };
            (
                QUERIES.with_label_values(&[&label, "OK", resource_group]),
                QUERIES.with_label_values(&[&label, "Error", resource_group]),
            )
        };
        // Resolved into the group's cache here and counted from it when the
        // command ends (Go `QueryTotalCounter.WithLabelValues(...).Inc()`):
        // the command holds no counter handles of its own, whose clone and
        // drop wrote reference counts every connection shares.
        if (code as usize) < 32 {
            group.fast_counters.borrow_mut()[code as usize].get_or_insert_with(build_pair);
        } else {
            group.counters.borrow_mut().entry(code).or_insert_with(build_pair);
        }
        Self {
            skip: false,
            sql_type: "general",
            multi_statement: false,
            duration_group: Rc::clone(&group),
            group,
            code,
            started,
        }
    }
}

impl CommandMetrics {
    pub(crate) fn set_resource_groups(&mut self, current: &str, statement: &str) {
        note_resource_group_move(&self.group.name, current);
        if self.group.name != current {
            // Rebind without changing the command's start or error state.
            let failed = COMMAND_FAILED.get();
            let mut rebound = Self::start(self.code, current);
            COMMAND_FAILED.set(failed);
            self.group = Rc::clone(&rebound.group);
            rebound.skip = true;
        }
        if self.duration_group.name != statement {
            self.duration_group = group_metrics(statement);
        }
    }
}

impl Drop for CommandMetrics {
    fn drop(&mut self) {
        if !self.skip {
            // Go `addQueryMetrics`: `CommandDurationHistogram`, labeled
            // `MultiStmt` for a multi-statement COM_QUERY. Go GetDBNames
            // returns the empty label by default: Status.RecordDBLabel is
            // disabled in the server configuration.
            let sql_type = if self.code == 3 && self.multi_statement { "MultiStmt" } else { self.sql_type };
            let elapsed = self.started.elapsed().as_secs_f64();
            let mut durations = self.duration_group.durations.borrow_mut();
            if let Some((_, hist)) = durations
                .iter()
                .find(|(ty, _)| std::ptr::eq(*ty, sql_type) || *ty == sql_type)
            {
                hist.observe(elapsed);
            } else {
                let hist = tidb_metrics::server::COMMAND_DURATION_HISTOGRAM
                    .with_label_values(&[sql_type, "", &self.duration_group.name]);
                hist.observe(elapsed);
                durations.push((sql_type, hist));
            }
            let failed = COMMAND_FAILED.get();
            let count = |(ok, error): &(ShardedCounter, ShardedCounter)| {
                if failed { error.inc() } else { ok.inc() }
            };
            if (self.code as usize) < 32 {
                if let Some(pair) = &self.group.fast_counters.borrow()[self.code as usize] {
                    count(pair);
                }
            } else if let Some(pair) = self.group.counters.borrow().get(&self.code) {
                count(pair);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_scope_counts_errors_once_and_resets_for_next_command() {
        let group = group_metrics("scope-test");
        {
            let _guard = CommandMetrics::start(3, "scope-test");
            record_error();
            record_error();
        }
        drop(CommandMetrics::start(3, "scope-test"));
        {
            let mut ddl = CommandMetrics::start(3, "scope-test");
            ddl.skip = true;
        }
        let fast = group.fast_counters.borrow();
        let (ok, error) = fast[3].as_ref().unwrap();
        assert_eq!(ok.get(), 1.0);
        assert_eq!(error.get(), 1.0);
        assert_eq!(
            group
                .durations
                .borrow()
                .iter()
                .find(|(k, _)| *k == "general")
                .unwrap()
                .1
                .get_sample_count(),
            2
        );
    }

    /// Go `TestStatementDurationMetrics`, "command label boundaries": a
    /// multi-statement COM_QUERY is one `MultiStmt` command, never labeled
    /// by its last statement; other commands never carry the flag.
    #[test]
    fn test_statement_duration_metrics_command_label_boundaries() {
        let count = |sql_type: &str| {
            tidb_metrics::server::COMMAND_DURATION_HISTOGRAM
                .with_label_values(&[sql_type, "", "label-boundaries"])
                .get_sample_count()
        };
        for (code, multi_statement, label) in [
            (3, true, "MultiStmt"),
            (3, false, "Select"),
            (14, true, "Select"),
            (23, true, "Select"),
        ] {
            let (multi_before, select_before) = (count("MultiStmt"), count("Select"));
            {
                let mut metrics = CommandMetrics::start(code, "label-boundaries");
                metrics.sql_type = "Select";
                metrics.multi_statement = multi_statement;
            }
            let (multi, select) = (count("MultiStmt") - multi_before, count("Select") - select_before);
            assert_eq!((multi, select), if label == "MultiStmt" { (1, 0) } else { (0, 1) }, "{code} {multi_statement}");
        }
    }

    #[test]
    fn worker_metric_handles_are_reused_and_cache_is_bounded() {
        let first = group_metrics("cache-test");
        assert!(Rc::ptr_eq(&first, &group_metrics("cache-test")));
        for _ in 0..2 {
            let mut guard = CommandMetrics::start(23, "cache-test");
            guard.sql_type = "Select";
        }
        assert_eq!(
            first.fast_counters.borrow().iter().filter(|e| e.is_some()).count()
                + first.counters.borrow().len(),
            1
        );
        assert_eq!(first.durations.borrow().len(), 1);
        for index in 0..128 {
            group_metrics(&format!("cache-{index}"));
        }
        GROUPS.with(|groups| assert!(groups.borrow().len() <= 64));
        // Cache eviction must not remove registered collectors or invalidate handles.
        assert_eq!(first.fast_counters.borrow()[23].as_ref().unwrap().0.get(), 2.0);
    }
}
