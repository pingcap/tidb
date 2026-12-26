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

//! Go `pkg/metrics/import.go`: the metrics of one import task, registered
//! while the task runs.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_lightning_metric::Common;

/// Go `importMetricSubsystem`.
const IMPORT_METRIC_SUBSYSTEM: &str = "import";

/// Go `GetRegisteredImportMetrics`.
#[must_use]
pub fn get_registered_import_metrics(
    factory: &dyn tidb_promutil::Factory,
    const_labels: HashMap<String, String>,
) -> Arc<Common> {
    let metrics = Common::new(factory, "tidb", IMPORT_METRIC_SUBSYSTEM, const_labels);
    metrics.register_to(prometheus::default_registry());
    Arc::new(metrics)
}

/// Go `UnregisterImportMetrics`.
pub fn unregister_import_metrics(metrics: &Common) {
    metrics.unregister_from(prometheus::default_registry());
}

/// Import metrics that stay registered while this lives.
pub struct RegisteredImportMetrics(Arc<Common>);

impl RegisteredImportMetrics {
    /// Registers new metrics ([`get_registered_import_metrics`]).
    #[must_use]
    pub fn new(factory: &dyn tidb_promutil::Factory, const_labels: HashMap<String, String>) -> Self {
        Self(get_registered_import_metrics(factory, const_labels))
    }

    /// The metrics, as a context carries them.
    #[must_use]
    pub fn common(&self) -> Arc<Common> {
        Arc::clone(&self.0)
    }
}

impl Drop for RegisteredImportMetrics {
    fn drop(&mut self) {
        unregister_import_metrics(&self.0);
    }
}
