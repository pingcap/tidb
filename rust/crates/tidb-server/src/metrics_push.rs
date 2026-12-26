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

//! Go `cmd/tidb-server` `pushMetric`: pushes metrics to a Prometheus
//! Pushgateway in the background.

use std::time::Duration;

use tidb_log::Field;

/// Go `pushMetric`, off without a gateway or an interval.
pub(crate) fn push_metric(addr: String, interval: Duration) {
    if interval.is_zero() || addr.is_empty() {
        tidb_log::l().info("disable Prometheus push client", &[]);
        return;
    }
    let pusher = Pusher::new(&addr, "tidb", &[("instance", &instance_name())]);
    tidb_log::l().info(
        "start prometheus push client",
        &[
            Field::string("server addr", pusher.redacted()),
            Field::string("interval", tidb_execdetails::exec_details::format_go_duration(interval)),
        ],
    );
    tidb_goruntime::goroutine::spawn(move || prometheus_push_client(&pusher, interval));
}

/// Go `prometheusPushClient`.
fn prometheus_push_client(pusher: &Pusher, interval: Duration) {
    loop {
        if let Err(error) = pusher.push(&tidb_metrics::metricsutil::gather()) {
            tidb_log::l().error("could not push metrics to prometheus pushgateway", &[Field::string("err", error)]);
        }
        tidb_goruntime::proc::sleep(interval);
    }
}

/// Go `instanceName`: "TiDB do not have uniq name, so we use host+port to
/// compose a name".
fn instance_name() -> String {
    match tidb_sem::operating_system_hostname() {
        Some(hostname) => format!("{hostname}_{}", tidb_config::config_tree::config::get_global_config().port),
        None => "unknown".to_owned(),
    }
}

/// client_golang `push.Pusher` of one gatherer.
struct Pusher {
    url: String,
    grouping: Vec<(String, String)>,
}

impl Pusher {
    /// Go `push.New(url, job).Grouping(..)`; `job` is one of the grouping
    /// labels.
    fn new(url: &str, job: &str, grouping: &[(&str, &str)]) -> Self {
        let url = if url.contains("://") { url.to_owned() } else { format!("http://{url}") };
        let mut full = url.strip_suffix('/').unwrap_or(&url).to_owned();
        full.push_str("/metrics");
        let grouping: Vec<_> = std::iter::once(&("job", job)).chain(grouping).map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect();
        for (name, value) in &grouping {
            full.push('/');
            full.push_str(&encode_component(name, value));
        }
        Self { url: full, grouping }
    }

    /// The URL without the credentials it may hold.
    fn redacted(&self) -> String {
        tidb_go_url::parse(&self.url).map_or_else(|_| "invalid URL".to_owned(), |url| url.redacted())
    }

    /// Go `Pusher.Push`: replaces what this job and instance pushed before.
    /// Go sends the delimited protobuf encoding; the gateway takes the text
    /// encoding too, the one this build has.
    fn push(&self, families: &[prometheus::proto::MetricFamily]) -> Result<(), String> {
        for family in families {
            for label in family.get_metric().iter().flat_map(|metric| metric.get_label()) {
                if self.grouping.iter().any(|(name, _)| name == label.name()) {
                    let kind = if label.name() == "job" { "a job label".to_owned() } else { format!("grouping label {}", label.name()) };
                    return Err(format!("pushed metric {} already contains {kind}", family.name()));
                }
            }
        }
        let body = prometheus::TextEncoder::new().encode_to_string(families).map_err(|error| error.to_string())?;
        let response = tidb_go_http::ClientBuilder::new()
            .proxy_from_environment()?
            .build()?
            .put(&self.url)
            .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
            .body(body)
            .send()
            .map_err(|error| error.to_string())?;
        let status = response.status().as_u16();
        // Depending on version and configuration of the gateway, 200 or 202.
        if status != 200 && status != 202 {
            let body = response.text().unwrap_or_default();
            return Err(format!("unexpected status code {status} while pushing to {}: {body}", self.redacted()));
        }
        Ok(())
    }
}

/// Go `encodeComponent` with its label name: base64 of a value with a `/`,
/// `=` for an empty one, else the query escape.
fn encode_component(name: &str, value: &str) -> String {
    use base64::Engine as _;
    if value.is_empty() {
        format!("{name}@base64/=")
    } else if value.contains('/') {
        format!("{name}@base64/{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value))
    } else {
        format!("{name}/{}", tidb_go_url::query_escape_string(value))
    }
}

#[cfg(test)]
mod tests {
    use super::Pusher;
    use std::io::{Read as _, Write as _};

    #[test]
    fn a_pusher_names_its_job_and_instance_in_the_url() {
        let url = |addr, instance| Pusher::new(addr, "tidb", &[("instance", instance)]).url;
        assert_eq!(url("host:9091", "h_4000"), "http://host:9091/metrics/job/tidb/instance/h_4000");
        assert_eq!(url("https://host/base/", "a b"), "https://host/base/metrics/job/tidb/instance/a+b");
        assert_eq!(url("host", "a/b"), "http://host/metrics/job/tidb/instance@base64/YS9i");
        assert_eq!(url("host", ""), "http://host/metrics/job/tidb/instance@base64/=");
        assert_eq!(
            Pusher::new("http://u:secret@host", "tidb", &[]).redacted(),
            "http://u:xxxxx@host/metrics/job/tidb"
        );
    }

    /// Go `TestRegisterMetricsKeyspaceID`'s push server: the node's metrics
    /// arrive in one PUT.
    #[test]
    fn a_push_replaces_the_metrics_of_its_group() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            ["202 Accepted", "400 Bad Request"].map(|status| {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let read = socket.read(&mut chunk).unwrap();
                    request.extend_from_slice(&chunk[..read]);
                    let text = String::from_utf8_lossy(&request).into_owned();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                    let length = head.to_lowercase().split("content-length: ").nth(1).unwrap().lines().next().unwrap().parse::<usize>().unwrap();
                    if body.len() >= length {
                        write!(socket, "HTTP/1.1 {status}\r\ncontent-length: 4\r\nconnection: close\r\n\r\nnope").unwrap();
                        return text;
                    }
                }
            })
        });
        let registry = prometheus::Registry::new();
        let gauge = prometheus::Gauge::new("pushed", "h").unwrap();
        gauge.set(7.0);
        registry.register(Box::new(gauge)).unwrap();
        let pusher = Pusher::new(&addr, "tidb", &[("instance", "h_4000")]);
        pusher.push(&registry.gather()).unwrap();
        assert_eq!(
            pusher.push(&registry.gather()).unwrap_err(),
            format!("unexpected status code 400 while pushing to http://{addr}/metrics/job/tidb/instance/h_4000: nope")
        );
        let [request, _] = server.join().unwrap();
        assert!(request.starts_with("PUT /metrics/job/tidb/instance/h_4000 HTTP/1.1\r\n"), "{request}");
        assert!(request.ends_with("pushed 7\n"), "{request}");

        let labeled = prometheus::Gauge::with_opts(prometheus::Opts::new("own", "h").const_label("instance", "x")).unwrap();
        registry.register(Box::new(labeled)).unwrap();
        assert_eq!(pusher.push(&registry.gather()).unwrap_err(), "pushed metric own already contains grouping label instance");
    }
}
