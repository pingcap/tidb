// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The goroutine scheduler's CPU by tenant (not in Go, whose process serves
//! one keyspace): read from `tidb_goruntime::tenant` at every scrape.
//!
//! - `tidb_server_tenant_cpu_seconds_total{keyspace}`: CPU the keyspace's
//!   goroutines used on the workers (`keyspace=""`: untagged work, which is
//!   all of it on a single-keyspace node);
//! - `tidb_server_tenant_sql_cpu_ru_total{keyspace}`: the request units its
//!   resource-group controller reported for that CPU (reported only:
//!   charged to no resource group);
//! - `tidb_server_goroutine_unattributed_cpu_seconds_total`: worker CPU no
//!   goroutine's poll covered (the scheduler, its idle spinning, and the
//!   transport tasks and socket polls the workers run for every tenant);
//! - `tidb_server_shared_thread_cpu_seconds_total{thread}`: threads every
//!   tenant shares (`tidb-background`), charged to no tenant.

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{Counter, CounterVec, Opts};

const NANOS_PER_SECOND: f64 = 1e9;

fn tenant_cpu() -> CounterVec {
    CounterVec::new(
        Opts::new("tidb_server_tenant_cpu_seconds_total", "CPU the goroutines of each keyspace used on the goroutine workers."),
        &["keyspace"],
    )
    .expect("valid tenant metric")
}

fn tenant_ru() -> CounterVec {
    CounterVec::new(
        Opts::new(
            "tidb_server_tenant_sql_cpu_ru_total",
            "Request units of SQL CPU each keyspace's resource-group controller reported.",
        ),
        &["keyspace"],
    )
    .expect("valid tenant metric")
}

fn unattributed() -> Counter {
    Counter::with_opts(Opts::new(
        "tidb_server_goroutine_unattributed_cpu_seconds_total",
        "CPU of the goroutine workers that no goroutine's poll covered.",
    ))
    .expect("valid tenant metric")
}

fn shared_threads() -> CounterVec {
    CounterVec::new(
        Opts::new(
            "tidb_server_shared_thread_cpu_seconds_total",
            "CPU of the threads every keyspace shares (the background runtime), charged to no keyspace.",
        ),
        &["thread"],
    )
    .expect("valid tenant metric")
}

/// Builds the families afresh at each scrape from the scheduler's counters.
struct TenantCpuCollector {
    descs: Vec<Desc>,
}

impl Collector for TenantCpuCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let cpu = tenant_cpu();
        let ru = tenant_ru();
        for tenant in tidb_goruntime::tenant::snapshot() {
            cpu.with_label_values(&[tenant.name.as_ref()]).inc_by(tenant.cpu_ns as f64 / NANOS_PER_SECOND);
            if tenant.reported_milli_ru != 0 {
                ru.with_label_values(&[tenant.name.as_ref()]).inc_by(tenant.reported_milli_ru as f64 / 1000.0);
            }
        }
        let unattributed_cpu = unattributed();
        unattributed_cpu.inc_by(tidb_goruntime::tenant::unattributed_cpu_ns() as f64 / NANOS_PER_SECOND);
        let shared = shared_threads();
        for (name, nanos) in tidb_goruntime::tenant::shared_thread_cpu() {
            shared.with_label_values(&[name.as_ref()]).inc_by(nanos as f64 / NANOS_PER_SECOND);
        }
        let mut families = cpu.collect();
        families.extend(ru.collect());
        families.extend(unattributed_cpu.collect());
        families.extend(shared.collect());
        families
    }
}

/// Registers the families with the default registry (once).
pub(crate) fn register() {
    static REGISTERED: std::sync::Once = std::sync::Once::new();
    REGISTERED.call_once(|| {
        let descs = [
            tenant_cpu().desc().into_iter().cloned().collect::<Vec<_>>(),
            tenant_ru().desc().into_iter().cloned().collect(),
            unattributed().desc().into_iter().cloned().collect(),
            shared_threads().desc().into_iter().cloned().collect(),
        ]
        .concat();
        if let Err(error) = prometheus::default_registry().register(Box::new(TenantCpuCollector { descs })) {
            eprintln!("[[tenant CPU metrics skipped: {error:?}]]");
        }
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn tenant_cpu_families_are_exported() {
        super::register();
        let slot = tidb_goruntime::tenant::register("metrics-ks", Some(77));
        tidb_goruntime::tenant::add_reported_ru(slot, 1.5);
        let body = prometheus::TextEncoder::new().encode_to_string(&prometheus::gather()).unwrap();
        assert!(body.contains("tidb_server_tenant_cpu_seconds_total{keyspace=\"metrics-ks\"}"), "{body}");
        assert!(body.contains("tidb_server_tenant_sql_cpu_ru_total{keyspace=\"metrics-ks\"} 1.5"), "{body}");
        assert!(body.contains("tidb_server_goroutine_unattributed_cpu_seconds_total"), "{body}");
    }
}
