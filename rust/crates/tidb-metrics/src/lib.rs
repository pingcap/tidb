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

//! Go `pkg/metrics`: the Prometheus families every layer bumps, one module
//! per Go file (`executor.go`, `session.go`, ...), each with the
//! `init*Metrics` registration of its file.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod bindinfo;
pub mod client_go_metrics;
pub mod ddl;
pub mod ddl_ingest_collector;
pub mod distsql;
#[doc(hidden)]
pub use prometheus::{Counter, Histogram};
/// The per-thread sharded counters for series every worker writes per statement.
pub use tikv_client::metrics::ShardedCounter;
pub mod domain;
pub mod executor;
pub mod external_workload;
pub mod gc_worker;
pub mod globalsort;
pub mod import;
pub mod local_series;
pub mod log_backup;
pub mod materialized_view;
pub mod memory;
pub mod metricsutil;
pub mod meta;
pub mod owner;
pub mod panic;
pub mod server;
pub mod session;
pub mod stats;
pub mod stmtsummary;
pub mod summary;
pub mod telemetry;
/// Go `pkg/timer/metrics`.
pub mod timer;
pub mod topsql;
/// Go `pkg/metrics/ttl.go`.
pub mod ttl;
pub mod ru_v2;

/// Go `prometheus.MustRegister` of a new collector on the default registry.
///
/// Go registers at start-up and panics when a name is taken. These collectors
/// register on first use, in a serving node, so a taken name is reported and
/// the collector stays usable; the family that came first keeps being exported.
///
/// # Panics
/// The definition is invalid.
pub fn register<C: prometheus::core::Collector + Clone + 'static>(collector: prometheus::Result<C>) -> C {
    let collector = collector.expect("valid metric definition");
    if let Err(error) = prometheus::default_registry().register(Box::new(collector.clone())) {
        let names: Vec<_> = collector.desc().iter().map(|desc| desc.fq_name.clone()).collect();
        eprintln!("[[metric skipped as already registered: {error:?} for {names:?}]]");
    }
    collector
}

/// Go `RetLabel`: `ok` when there is no error, `err` when there is one.
pub fn ret_label<T, E>(result: &Result<T, E>) -> &'static str {
    if result.is_ok() { "ok" } else { "err" }
}

/// client_golang's `MetricVec.DeletePartialMatch(labels)`: removes every
/// series of the vector whose labels include all of `labels`, and returns
/// how many it removed.
pub fn delete_partial_match<M: prometheus::core::Metric + Clone, B: prometheus::core::MetricVecBuilder<M = M>>(
    vec: &prometheus::core::MetricVec<B>,
    labels: &[(&str, &str)],
) -> usize {
    use prometheus::core::Collector as _;
    let mut removed = 0;
    for family in vec.collect() {
        for metric in family.get_metric() {
            let pairs = metric.get_label();
            let matches = labels.iter().all(|(name, value)| {
                pairs.iter().any(|pair| pair.name() == *name && pair.value() == *value)
            });
            if !matches {
                continue;
            }
            // A collected series lists its labels by name, not in the
            // vector's declaration order, so it is removed by name.
            let series: std::collections::HashMap<&str, &str> =
                pairs.iter().map(|pair| (pair.name(), pair.value())).collect();
            if vec.remove(&series).is_ok() {
                removed += 1;
            }
        }
    }
    removed
}

#[cfg(test)]
mod delete_partial_match_tests {
    use prometheus::{CounterVec, Opts};

    /// client_golang's `DeletePartialMatch` contract: only the series
    /// carrying the given label values go.
    #[test]
    fn delete_partial_match_removes_only_matching_series() {
        let vec = CounterVec::new(Opts::new("dpm_test", "test"), &["task_id", "event"]).unwrap();
        vec.with_label_values(&["1", "retry"]).inc();
        vec.with_label_values(&["1", "cleanup-failed"]).inc();
        vec.with_label_values(&["2", "retry"]).inc();
        assert_eq!(super::delete_partial_match(&vec, &[("task_id", "1")]), 2);
        let remaining: Vec<String> = prometheus::core::Collector::collect(&vec)[0]
            .get_metric()
            .iter()
            .map(|metric| metric.get_label().iter().map(|pair| pair.value().to_owned()).collect::<Vec<_>>().join("/"))
            .collect();
        // Collected labels are listed by name: event, then task_id.
        assert_eq!(remaining, ["retry/2"]);
    }
}

#[cfg(test)]
mod register_tests {
    use prometheus::{CounterVec, Opts};

    #[test]
    fn duplicate_family_registration_warns_instead_of_panicking() {
        // Two collectors declaring the SAME family name: the first register
        // wins the registry slot, the second must be skipped with a warning
        // (never panic) while remaining usable for child-materialization.
        let first = crate::register(CounterVec::new(
            Opts::new("tidb_register_probe", "register probe."),
            &["kind"],
        ));
        let second = crate::register(CounterVec::new(
            Opts::new("tidb_register_probe", "register probe."),
            &["kind"],
        ));
        first.with_label_values(&["a"]).inc();
        // The skipped collector still materializes children for its own
        // gather snapshot, without corrupting the registered family.
        second.with_label_values(&["a"]).inc();
        first.with_label_values(&["a"]).inc();
        assert_eq!(first.with_label_values(&["a"]).get(), 2.0);
        assert_eq!(second.with_label_values(&["a"]).get(), 1.0);
    }
}
