// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! PD's two metric packages (d5c1ba0823cb). Definitions and prebound
//! observers are generated from the pinned Go packages. The collectors are
//! built once, without constant labels, and never replaced; the first
//! `init_and_register_metrics` registers them under its constant labels.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, MetricFamily};
use prometheus::Registry;

#[path = "metrics/pd_definitions.rs"]
mod pd_definitions;
#[path = "metrics/resource_group_definitions.rs"]
mod resource_group_definitions;

pub use pd_definitions::Metrics;

/// Go `RegisterConsumer`'s initializer: called at once with the collectors,
/// which registration never replaces.
pub type Consumer = Box<dyn Fn(&Metrics) + Send + Sync>;

/// Go `prometheus.WrapRegistererWith(constLabels, reg)` for one collector:
/// the constant labels join its descriptors and every sample it collects.
struct WrappedCollector {
    inner: Box<dyn Collector>,
    labels: Vec<LabelPair>,
    descs: Vec<Desc>,
}

impl WrappedCollector {
    fn new(
        inner: Box<dyn Collector>,
        labels: &HashMap<String, String>,
    ) -> prometheus::Result<Self> {
        let descs = inner
            .desc()
            .into_iter()
            .map(|desc| {
                let mut const_labels: HashMap<String, String> = desc
                    .const_label_pairs
                    .iter()
                    .map(|pair| (pair.get_name().to_owned(), pair.get_value().to_owned()))
                    .collect();
                const_labels.extend(labels.clone());
                Desc::new(
                    desc.fq_name.clone(),
                    desc.help.clone(),
                    desc.variable_labels.clone(),
                    const_labels,
                )
            })
            .collect::<prometheus::Result<Vec<_>>>()?;
        let labels = labels
            .iter()
            .map(|(name, value)| {
                let mut pair = LabelPair::default();
                pair.set_name(name.clone());
                pair.set_value(value.clone());
                pair
            })
            .collect();
        Ok(Self {
            inner,
            labels,
            descs,
        })
    }
}

impl Collector for WrappedCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut families = self.inner.collect();
        for family in &mut families {
            for metric in family.mut_metric() {
                let mut pairs = metric.take_label();
                pairs.extend(self.labels.iter().cloned());
                pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
                metric.set_label(pairs);
            }
        }
        families
    }
}

/// Go `InitAndRegisterMetrics`' registration: `"le"` is refused, and
/// constant labels wrap the registerer (`maps.Clone(constLabels)`).
fn register_collectors(
    registry: &Registry,
    labels: &HashMap<String, String>,
    collectors: Vec<Box<dyn Collector>>,
) -> prometheus::Result<()> {
    if labels.contains_key("le") {
        panic!("\"le\" is not allowed as label name in histograms");
    }
    for collector in collectors {
        if labels.is_empty() {
            registry.register(collector)?;
        } else {
            registry.register(Box::new(WrappedCollector::new(collector, labels)?))?;
        }
    }
    Ok(())
}

/// Go `sync.Once`: a first call that panics still counts as done, and
/// concurrent callers wait for it.
#[derive(Default)]
struct GoOnce(Mutex<bool>);

impl GoOnce {
    fn call_once(&self, f: impl FnOnce()) {
        let mut done = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if *done {
            return;
        }
        *done = true;
        f();
    }
}

struct MetricsOwner {
    /// Go `registerOnce`.
    register_once: GoOnce,
    metrics: Arc<Metrics>,
    resource_group: Arc<ResourceGroupOwner>,
}

impl MetricsOwner {
    /// Go `init`: `initMetrics(nil)` and `initLabelValues()`.
    fn new(resource_group: Arc<ResourceGroupOwner>) -> Self {
        Self {
            register_once: GoOnce::default(),
            metrics: Arc::new(Metrics::new(HashMap::new()).unwrap()),
            resource_group,
        }
    }

    fn snapshot(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// Go `RegisterConsumer`: calls the initializer at once.
    fn register_consumer(&self, consumer: Consumer) {
        consumer(&self.metrics);
    }

    /// Go `InitAndRegisterMetrics`: the first call registers the PD client
    /// and resource-group collectors under its constant labels.
    fn init_and_register(&self, labels: HashMap<String, String>, registry: &Registry) {
        self.register_once.call_once(|| {
            register_collectors(registry, &labels, self.metrics.registered_collectors())
                .expect("PD metric registration failed");
            self.resource_group.init_and_register(labels, registry);
        });
    }
}

struct ResourceGroupOwner {
    /// Go `registerOnce` of the resource-group package.
    register_once: GoOnce,
    metrics: Arc<resource_group_definitions::Metrics>,
}

impl ResourceGroupOwner {
    fn new() -> Self {
        Self {
            register_once: GoOnce::default(),
            metrics: Arc::new(resource_group_definitions::Metrics::new(HashMap::new()).unwrap()),
        }
    }

    fn snapshot(&self) -> Arc<resource_group_definitions::Metrics> {
        self.metrics.clone()
    }

    /// Go `InitAndRegisterMetrics` of the resource-group package.
    fn init_and_register(&self, labels: HashMap<String, String>, registry: &Registry) {
        self.register_once.call_once(|| {
            register_collectors(registry, &labels, self.metrics.registered_collectors())
                .expect("resource-group metric registration failed");
        });
    }
}

lazy_static::lazy_static! {
    static ref RESOURCE_GROUP: Arc<ResourceGroupOwner> = Arc::new(ResourceGroupOwner::new());
    static ref OWNER: MetricsOwner = MetricsOwner::new(RESOURCE_GROUP.clone());
}

/// Snapshot of PD's current collectors and prebound observers.
pub fn global_metrics() -> Arc<Metrics> {
    OWNER.snapshot()
}

/// PD `metrics.RegisterConsumer`.
pub fn register_consumer(consumer: Consumer) {
    OWNER.register_consumer(consumer);
}

/// PD `metrics.InitAndRegisterMetrics`: registers both packages once in the
/// default registry; the first caller chooses the constant labels.
pub fn init_and_register_metrics(labels: HashMap<String, String>) {
    OWNER.init_and_register(labels, prometheus::default_registry());
}

/// Go's `resource_group/controller/metrics` package.
pub mod resource_group {
    pub use super::resource_group_definitions::Metrics;
    use super::*;

    /// Snapshot of the resource-group collectors and prebound observers.
    pub fn global_metrics() -> Arc<Metrics> {
        RESOURCE_GROUP.snapshot()
    }

    /// Go `InitAndRegisterMetrics` of the resource-group package: once.
    pub fn init_and_register_metrics(labels: HashMap<String, String>) {
        RESOURCE_GROUP.init_and_register(labels, prometheus::default_registry());
    }
}

#[cfg(test)]
#[path = "metrics/tests.rs"]
mod tests;
