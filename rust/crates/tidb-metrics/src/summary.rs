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

//! Go `metricscommon.NewSummaryVec` of a summary without quantiles: each
//! series is a count and a sum. The `prometheus` crate has no summary.

use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType, Summary};
use std::sync::Arc;
use tikv_client::metrics::ShardedHistogram;

/// A summary family over a fixed set of series.
#[derive(Clone)]
pub struct SummaryVec<const N: usize> {
    desc: Arc<Desc>,
    label_values: Arc<[Vec<String>; N]>,
    /// One bucket each: the count and the sum are what a summary keeps.
    series: Arc<[ShardedHistogram; N]>,
}

impl<const N: usize> SummaryVec<N> {
    /// The family `name`, one series per `label_values` entry.
    ///
    /// # Errors
    /// The definition is invalid.
    pub fn new(name: &str, help: &str, labels: &[&str], label_values: [Vec<String>; N]) -> prometheus::Result<Self> {
        let desc = Desc::new(
            name.to_owned(),
            help.to_owned(),
            labels.iter().map(|label| (*label).to_owned()).collect(),
            std::collections::HashMap::new(),
        )?;
        let one = || ShardedHistogram::with_opts(prometheus::HistogramOpts::new(name, help).buckets(vec![1.0]));
        one()?;
        Ok(Self {
            desc: Arc::new(desc),
            label_values: Arc::new(label_values),
            series: Arc::new(std::array::from_fn(|_| one().expect("the definition is valid"))),
        })
    }

    /// The series of the `index`th label values.
    #[must_use]
    pub fn at(&self, index: usize) -> &ShardedHistogram {
        &self.series[index]
    }
}

impl<const N: usize> Collector for SummaryVec<N> {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        for (values, series) in self.label_values.iter().zip(self.series.iter()) {
            let mut pairs: Vec<LabelPair> = self
                .desc
                .variable_labels
                .iter()
                .zip(values)
                .map(|(name, value)| {
                    let mut pair = LabelPair::default();
                    pair.set_name(name.clone());
                    pair.set_value(value.clone());
                    pair
                })
                .collect();
            pairs.sort();
            let mut summary = Summary::default();
            summary.set_sample_count(series.get_sample_count());
            summary.set_sample_sum(series.get_sample_sum());
            let mut metric = Metric::default();
            metric.set_label(pairs.into());
            metric.set_summary(summary);
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}
