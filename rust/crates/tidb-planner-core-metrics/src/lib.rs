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

//! Go `pkg/planner/core/metrics`: the plan cache's prometheus surfaces,
//! bound from `pkg/metrics` families (`tidb_metrics::server`, `stats`).
//!
//! Go binds fifteen children from five `pkg/metrics` families in
//! `InitMetricsVars` and hands them out through typed accessors. Families,
//! labels (including Go's own leading spaces), help strings, and the
//! 1ms→1.5d exponential lookup buckets are copied verbatim.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::LazyLock;

use prometheus::{
    exponential_buckets, Counter, CounterVec, Gauge, GaugeVec, Histogram, HistogramOpts,
    HistogramVec, Opts,
};

const LBL_TYPE: &str = "type";
const LBL_PREPARED: &str = "prepared";
const LBL_NON_PREPARED: &str = "non-prepared";
const LBL_UNSUPPORTED: &str = "non-prepared-unsupported";
const LBL_SESSION: &str = " session-plan-cache";
const LBL_INSTANCE: &str = " instance-plan-cache";
const LBL_LAST_EVICT: &str = " instance-plan-cache-last-evict";
const LBL_SESSION_LOOKUP: &str = " session-plan-cache-lookup";
const LBL_INSTANCE_LOOKUP: &str = " instance-plan-cache-lookup";
const LBL_CLONE: &str = " instance-plan-cache-clone";

struct Children {
    pseudo_nodata: Counter,
    pseudo_outdate: Counter,
    prepared_hit: Counter,
    non_prepared_hit: Counter,
    prepared_miss: Counter,
    non_prepared_miss: Counter,
    non_prepared_unsupported: Counter,
    session_plan_num: Gauge,
    session_memory: Gauge,
    instance_plan_num: Gauge,
    instance_memory: Gauge,
    instance_evict: Gauge,
    session_lookup: Histogram,
    instance_lookup: Histogram,
    instance_clone: Histogram,
}

static CHILDREN: LazyLock<Children> = LazyLock::new(|| Children {
    pseudo_nodata: tidb_metrics::stats::PSEUDO_ESTIMATION.with_label_values(&["nodata"]),
    pseudo_outdate: tidb_metrics::stats::PSEUDO_ESTIMATION.with_label_values(&["outdate"]),
    prepared_hit: tidb_metrics::server::PLAN_CACHE_COUNTER.with_label_values(&[LBL_PREPARED]),
    non_prepared_hit: tidb_metrics::server::PLAN_CACHE_COUNTER
        .with_label_values(&[LBL_NON_PREPARED]),
    prepared_miss: tidb_metrics::server::PLAN_CACHE_MISS_COUNTER.with_label_values(&[LBL_PREPARED]),
    non_prepared_miss: tidb_metrics::server::PLAN_CACHE_MISS_COUNTER
        .with_label_values(&[LBL_NON_PREPARED]),
    non_prepared_unsupported: tidb_metrics::server::PLAN_CACHE_MISS_COUNTER
        .with_label_values(&[LBL_UNSUPPORTED]),
    session_plan_num: tidb_metrics::server::PLAN_CACHE_INSTANCE_PLAN_NUM_COUNTER
        .with_label_values(&[LBL_SESSION]),
    session_memory: tidb_metrics::server::PLAN_CACHE_INSTANCE_MEMORY_USAGE
        .with_label_values(&[LBL_SESSION]),
    instance_plan_num: tidb_metrics::server::PLAN_CACHE_INSTANCE_PLAN_NUM_COUNTER
        .with_label_values(&[LBL_INSTANCE]),
    instance_memory: tidb_metrics::server::PLAN_CACHE_INSTANCE_MEMORY_USAGE
        .with_label_values(&[LBL_INSTANCE]),
    instance_evict: tidb_metrics::server::PLAN_CACHE_INSTANCE_PLAN_NUM_COUNTER
        .with_label_values(&[LBL_LAST_EVICT]),
    session_lookup: tidb_metrics::server::PLAN_CACHE_PROCESS_DURATION
        .with_label_values(&[LBL_SESSION_LOOKUP]),
    instance_lookup: tidb_metrics::server::PLAN_CACHE_PROCESS_DURATION
        .with_label_values(&[LBL_INSTANCE_LOOKUP]),
    instance_clone: tidb_metrics::server::PLAN_CACHE_PROCESS_DURATION
        .with_label_values(&[LBL_CLONE]),
});

/// Go `PseudoEstimationNotAvailable`.
pub fn pseudo_estimation_not_available() -> &'static Counter {
    &CHILDREN.pseudo_nodata
}

/// Go `PseudoEstimationOutdate`.
pub fn pseudo_estimation_outdate() -> &'static Counter {
    &CHILDREN.pseudo_outdate
}

/// Go `GetPlanFromPlanCache`'s hit count (`plan_cache.go`): the resettable
/// `prepare` counter under `ResettablePlanCacheCounterFortTest`, else
/// [`get_plan_cache_hit_counter`].
pub fn inc_plan_cache_hit(is_non_prepared: bool) {
    if tidb_metrics::server::RESETTABLE_PLAN_CACHE_COUNTER_FORT_TEST
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        tidb_metrics::server::PLAN_CACHE_COUNTER
            .with_label_values(&["prepare"])
            .inc();
    } else {
        get_plan_cache_hit_counter(is_non_prepared).inc();
    }
}

/// Go `GetPlanCacheHitCounter`.
pub fn get_plan_cache_hit_counter(is_non_prepared: bool) -> &'static Counter {
    if is_non_prepared {
        &CHILDREN.non_prepared_hit
    } else {
        &CHILDREN.prepared_hit
    }
}

/// Go `GetPlanCacheMissCounter`.
pub fn plan_cache_miss_counter(is_non_prepared: bool) -> &'static Counter {
    if is_non_prepared {
        &CHILDREN.non_prepared_miss
    } else {
        &CHILDREN.prepared_miss
    }
}

/// Go `GetNonPrepPlanCacheUnsupportedCounter`.
pub fn get_non_prep_plan_cache_unsupported_counter() -> &'static Counter {
    &CHILDREN.non_prepared_unsupported
}

/// Go `GetPlanCacheInstanceNumCounter`.
pub fn get_plan_cache_instance_num_counter(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &CHILDREN.instance_plan_num
    } else {
        &CHILDREN.session_plan_num
    }
}

/// Go `GetPlanCacheInstanceMemoryUsage`.
pub fn plan_cache_instance_memory_usage(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &CHILDREN.instance_memory
    } else {
        &CHILDREN.session_memory
    }
}

/// Go `GetPlanCacheInstanceEvict`.
pub fn get_plan_cache_instance_evict() -> &'static Gauge {
    &CHILDREN.instance_evict
}

/// Go `GetPlanCacheLookupDuration`.
pub fn get_plan_cache_lookup_duration(instance_plan_cache: bool) -> &'static Histogram {
    if instance_plan_cache {
        &CHILDREN.instance_lookup
    } else {
        &CHILDREN.session_lookup
    }
}

/// Go `GetPlanCacheCloneDuration`.
pub fn get_plan_cache_clone_duration() -> &'static Histogram {
    &CHILDREN.instance_clone
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `InitMetricsVars` binds distinct children per kind and the
    /// accessors route prepared vs non-prepared callers to different
    /// counters/gauges for the same family.
    #[test]
    fn accessors_route_prepared_and_non_prepared_to_distinct_children() {
        assert!(
            std::ptr::eq(
                get_plan_cache_hit_counter(false),
                get_plan_cache_hit_counter(false)
            ),
            "the same child is handed out per kind"
        );
        assert!(!std::ptr::eq(
            get_plan_cache_hit_counter(false),
            get_plan_cache_hit_counter(true)
        ));
        assert!(!std::ptr::eq(
            plan_cache_miss_counter(false),
            plan_cache_miss_counter(true)
        ));
        assert!(!std::ptr::eq(
            get_plan_cache_instance_num_counter(false),
            get_plan_cache_instance_num_counter(true)
        ));
        assert!(!std::ptr::eq(
            plan_cache_instance_memory_usage(false),
            plan_cache_instance_memory_usage(true)
        ));
        assert!(!std::ptr::eq(
            get_plan_cache_lookup_duration(false),
            get_plan_cache_lookup_duration(true)
        ));
        // The unsupported counter is single and the clone/evict faces have
        // their own children.
        assert!(!std::ptr::eq(
            get_non_prep_plan_cache_unsupported_counter(),
            plan_cache_miss_counter(true)
        ));
        assert!(!std::ptr::eq(
            get_plan_cache_instance_evict(),
            get_plan_cache_instance_num_counter(true)
        ));
        assert!(!std::ptr::eq(
            pseudo_estimation_not_available(),
            pseudo_estimation_outdate()
        ));
    }
}

/// Go `InitMetricsVars`: binds the child handles at startup so the
/// dashboard families (pseudo estimation, plan cache) are materialized
/// with their Go label combinations before any session runs.
pub fn init_dashboard_series() {
    LazyLock::force(&CHILDREN);
}
