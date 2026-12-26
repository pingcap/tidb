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

//! Go `pkg/util/metricsutil`: the database labels of SQL metrics
//! (`db_labels.go`) and the keyspace labels of every metric (`common.go`).

/// Go `GetDBNames`: the database labels for SQL metrics, honoring
/// `Status.RecordDBLabel` (`record_db_label`, read by the caller): the
/// distinct databases of the statement's tables (Go `StmtCtx.Tables`), else
/// the lowercased current database; one empty label when the record is off.
/// The labels are borrowed from the statement: one label, the common case,
/// allocates nothing.
#[must_use]
pub fn get_db_names<'a>(
    record_db_label: bool,
    table_dbs: impl IntoIterator<Item = &'a str>,
    current_db: &'a str,
) -> DbNames<'a> {
    if !record_db_label {
        return DbNames::One(Some(Cow::Borrowed("")));
    }
    let mut first: Option<&'a str> = None;
    let mut more: Vec<&'a str> = Vec::new();
    for db in table_dbs {
        match first {
            None => first = Some(db),
            Some(first) if first == db || more.contains(&db) => {}
            Some(_) => more.push(db),
        }
    }
    match first {
        None if current_db.chars().any(char::is_uppercase) => DbNames::One(Some(Cow::Owned(current_db.to_lowercase()))),
        None => DbNames::One(Some(Cow::Borrowed(current_db))),
        Some(first) if more.is_empty() => DbNames::One(Some(Cow::Borrowed(first))),
        Some(first) => {
            more.insert(0, first);
            DbNames::Many(more.into_iter())
        }
    }
}

/// The labels [`get_db_names`] answers.
#[derive(Debug)]
pub enum DbNames<'a> {
    /// One label.
    One(Option<Cow<'a, str>>),
    /// Several distinct databases, in the order the statement names them.
    Many(std::vec::IntoIter<&'a str>),
}

impl<'a> Iterator for DbNames<'a> {
    type Item = Cow<'a, str>;

    fn next(&mut self) -> Option<Cow<'a, str>> {
        match self {
            Self::One(label) => label.take(),
            Self::Many(names) => names.next().map(Cow::Borrowed),
        }
    }
}

use std::borrow::Cow;

const KEYSPACE_ID_LABEL: &str = "keyspace_id";

/// Go `metricscommon.constLabels`. Go's collectors carry the labels their
/// constructor read here; these collectors exist before the configuration is
/// known, so [`gather`] adds the labels to what they report.
static CONST_LABELS: OnceLock<BTreeMap<String, String>> = OnceLock::new();

/// Go `keyspaceGatherer.keyspaceID` of a Starter node: unset until its
/// storage is initialized. Another deployment has no such gatherer.
static KEYSPACE_GATHERER: OnceLock<OnceLock<String>> = OnceLock::new();

/// The TiDB metrics Go makes without its constant labels: with
/// `prometheus.New*` directly, or before the labels are set.
const WITHOUT_CONST_LABELS: [&str; 4] = [
    "tidb_br_s3_api_call_total",
    "tidb_ddl_temp_index_op_count",
    "tidb_rawkv_rawkv_batch_put_batch_size",
    "tidb_rawkv_rawkv_batch_put_duration_seconds",
];

/// Go `metricsutil.RegisterMetrics`: the labels every metric of this node
/// carries, from the configuration of an activated node.
pub fn register_metrics() {
    let config = tidb_config::config_tree::config::get_global_config();
    CONST_LABELS.get_or_init(|| const_labels(tidb_config_kerneltype::is_next_gen(), &config));
    init_metrics_gatherer();
}

/// The labels Go's `RegisterMetrics` and `registerMetrics` set.
fn const_labels(next_gen: bool, config: &tidb_config::config_tree::config::Config) -> BTreeMap<String, String> {
    let keyspace_name = next_gen.then(|| ("keyspace_name".to_owned(), config.keyspace_name.clone()));
    let configured = config.get_keyspace_observability_metric_labels().iter();
    // Go `SetConstLabels` lowers the names.
    keyspace_name.into_iter().chain(configured.map(|(name, value)| (name.to_lowercase(), value.clone()))).collect()
}

/// Go `initMetricsGatherer`.
fn init_metrics_gatherer() -> Option<&'static OnceLock<String>> {
    tidb_config_deploymode::is_starter().then(|| KEYSPACE_GATHERER.get_or_init(OnceLock::new))
}

/// Go `SetKeyspaceID`: labels Starter metrics after the server initializes
/// its storage.
pub fn set_keyspace_id(keyspace_id: u32) {
    if let Some(gatherer) = init_metrics_gatherer() {
        gatherer.get_or_init(|| keyspace_id.to_string());
    }
}

/// Go `prometheus.DefaultGatherer.Gather()` of a TiDB server, for scraping
/// and pushing.
#[must_use]
pub fn gather() -> Vec<MetricFamily> {
    let mut families = prometheus::gather();
    let keyspace_id = KEYSPACE_GATHERER.get().map(|id| id.get().map_or("", String::as_str));
    add_labels(&mut families, CONST_LABELS.get().unwrap_or(&BTreeMap::new()), keyspace_id);
    families
}

/// Go's constant labels on the metrics that carry them, and Go
/// `keyspaceGatherer.Gather`'s ID on all.
fn add_labels(families: &mut [MetricFamily], const_labels: &BTreeMap<String, String>, keyspace_id: Option<&str>) {
    for family in families {
        let name = family.name();
        let labeled = (name.starts_with("tidb_") || name.starts_with("pd_client_")) && !WITHOUT_CONST_LABELS.contains(&name);
        let const_labels = const_labels.iter().filter(|_| labeled).map(|(name, value)| (name.as_str(), value.as_str()));
        let added: Vec<_> = const_labels.chain(keyspace_id.map(|id| (KEYSPACE_ID_LABEL, id))).collect();
        if added.is_empty() {
            continue;
        }
        for metric in family.mut_metric() {
            let mut labels = metric.take_label();
            for (name, value) in &added {
                if let Err(index) = labels.binary_search_by(|pair| pair.name().cmp(name)) {
                    let mut pair = LabelPair::default();
                    pair.set_name((*name).to_owned());
                    pair.set_value((*value).to_owned());
                    labels.insert(index, pair);
                }
            }
            metric.set_label(labels);
        }
    }
}

use prometheus::proto::{LabelPair, MetricFamily};
use std::collections::BTreeMap;
use std::sync::OnceLock;

#[cfg(test)]
mod tests {
    use super::{add_labels, const_labels, get_db_names};
    use prometheus::{CounterVec, Gauge, Histogram, HistogramOpts, Opts, Registry};
    use std::collections::{BTreeMap, HashMap};

    /// Go `TestRegisterMetricsWithKeyspaceObservabilityValues`.
    #[test]
    fn test_register_metrics_with_keyspace_observability_values() {
        let mut config = tidb_config::config_tree::config::Config::default();
        config.keyspace_name = "ks".to_owned();
        config.keyspace_observability_values.metric_labels = HashMap::from([("Label_A".to_owned(), "value_a".to_owned())]);
        let pairs = |labels: &[(&str, &str)]| -> BTreeMap<String, String> {
            labels.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect()
        };
        assert_eq!(const_labels(false, &config), pairs(&[("label_a", "value_a")]));
        assert_eq!(const_labels(true, &config), pairs(&[("keyspace_name", "ks"), ("label_a", "value_a")]));
        // A configured label wins.
        config.keyspace_observability_values.metric_labels = HashMap::from([("keyspace_name".to_owned(), "own".to_owned())]);
        assert_eq!(const_labels(true, &config), pairs(&[("keyspace_name", "own")]));
    }

    /// Go `TestRegisterMetricsKeyspaceID`: the ID is on every series, in
    /// order, unless the series names a keyspace; the constant labels are on
    /// TiDB's own.
    #[test]
    fn test_register_metrics_keyspace_id() {
        let registry = Registry::new();
        let process = Gauge::new("process_cpu", "h").unwrap();
        let raw = Gauge::new("tidb_ddl_temp_index_op_count", "h").unwrap();
        let counter = CounterVec::new(Opts::new("tidb_c_total", "h"), &["a", "z"]).unwrap();
        counter.with_label_values(&["first", "last"]).inc_by(3.0);
        let histogram = Histogram::with_opts(HistogramOpts::new("pd_client_h", "h").buckets(vec![1.0])).unwrap();
        histogram.observe(2.0);
        let other = Gauge::with_opts(Opts::new("other_keyspace", "h").const_label("keyspace_id", "43")).unwrap();
        registry.register(Box::new(process)).unwrap();
        registry.register(Box::new(raw)).unwrap();
        registry.register(Box::new(counter)).unwrap();
        registry.register(Box::new(histogram)).unwrap();
        registry.register(Box::new(other)).unwrap();
        let text = |labels: &BTreeMap<String, String>, id| {
            let mut families = registry.gather();
            add_labels(&mut families, labels, id);
            let text = prometheus::TextEncoder::new().encode_to_string(&families).unwrap();
            text.lines().filter(|line| !line.starts_with('#')).map(str::to_owned).collect::<Vec<_>>()
        };
        let labels = BTreeMap::from([("keyspace_name".to_owned(), "ks".to_owned())]);
        for id in ["", "0", "42"] {
            assert_eq!(
                text(&labels, Some(id)),
                [
                    r#"other_keyspace{keyspace_id="43"} 0"#.to_owned(),
                    format!(r#"pd_client_h_bucket{{keyspace_id="{id}",keyspace_name="ks",le="1"}} 0"#),
                    format!(r#"pd_client_h_bucket{{keyspace_id="{id}",keyspace_name="ks",le="+Inf"}} 1"#),
                    format!(r#"pd_client_h_sum{{keyspace_id="{id}",keyspace_name="ks"}} 2"#),
                    format!(r#"pd_client_h_count{{keyspace_id="{id}",keyspace_name="ks"}} 1"#),
                    format!(r#"process_cpu{{keyspace_id="{id}"}} 0"#),
                    format!(r#"tidb_c_total{{a="first",keyspace_id="{id}",keyspace_name="ks",z="last"}} 3"#),
                    format!(r#"tidb_ddl_temp_index_op_count{{keyspace_id="{id}"}} 0"#),
                ]
            );
        }
        // Go `TestRegisterMetricsNonStarter`: no ID label at all.
        let plain = text(&BTreeMap::new(), None);
        assert!(plain.contains(&r#"tidb_c_total{a="first",z="last"} 3"#.to_owned()), "{plain:?}");
        assert!(plain.contains(&"process_cpu 0".to_owned()), "{plain:?}");
    }

    /// Go `TestGetDBNamesLabels`.
    #[test]
    fn test_get_db_names_labels() {
        let sorted = |names: super::DbNames<'_>| {
            let mut names: Vec<String> = names.map(std::borrow::Cow::into_owned).collect();
            names.sort();
            names
        };
        for (name, record_db_label, tables, current_db, want) in [
            ("record DB label disabled", false, vec!["databaseb"], "DatabaseA", vec![""]),
            ("empty tables", true, vec![], "DatabaseA", vec!["databasea"]),
            ("empty current DB", true, vec![], "", vec![""]),
            (
                "cross DB deduplication",
                true,
                vec!["databasea", "databaseb", "databasea"],
                "UnusedDB",
                vec!["databasea", "databaseb"],
            ),
        ] {
            assert_eq!(sorted(get_db_names(record_db_label, tables, current_db)), want, "{name}");
        }
    }
}
