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

//! TiCDC changefeed compatibility checks from `pkg/util/cdcutil`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::fmt::Write as _;

use serde::Deserialize;

use tidb_pd_client::EtcdClient;


/// Prefix of TiCDC information in etcd.
pub const CDC_PREFIX: &str = "/tidb/cdc/";
/// Path component of changefeed information in etcd.
pub const CHANGEFEED_PATH: &str = "/changefeed/info/";
/// Legacy TiCDC changefeed-information prefix.
pub const CDC_PREFIX_V61: &str = "/tidb/cdc/changefeed/info/";

const INVALID_TS: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum KeyVersion {
    Legacy,
    Namespaced,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Changefeed {
    id: String,
    cluster: String,
    namespace: String,
    key_version: KeyVersion,
}

impl std::fmt::Display for Changefeed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let version = match self.key_version {
            KeyVersion::Legacy => 1,
            KeyVersion::Namespaced => 2,
        };
        write!(
            formatter,
            "{{{} {} {} {version}}}",
            self.id, self.cluster, self.namespace
        )
    }
}

impl Changefeed {
    fn info_key(&self) -> String {
        match self.key_version {
            KeyVersion::Legacy => format!("{CDC_PREFIX_V61}{}", self.id),
            KeyVersion::Namespaced => format!(
                "{CDC_PREFIX}{}/{}/changefeed/info/{}",
                self.cluster, self.namespace, self.id
            ),
        }
    }

    fn status_key(&self) -> String {
        match self.key_version {
            KeyVersion::Legacy => format!("{CDC_PREFIX}changefeed/status/{}", self.id),
            KeyVersion::Namespaced => format!(
                "{CDC_PREFIX}{}/{}/changefeed/status/{}",
                self.cluster, self.namespace, self.id
            ),
        }
    }
}

#[derive(Deserialize)]
struct ChangefeedInfoView {
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    state: String,
    #[serde(rename = "start-ts", default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    start: u64,
}

#[derive(Deserialize)]
struct ChangefeedStatusView {
    #[serde(rename = "checkpoint-ts", default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    checkpoint: u64,
}

/// TiCDC changefeeds grouped by `cluster/namespace`.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct CDCNameSet {
    changefeeds: HashMap<String, Vec<String>>,
    /// Go `incompatibilities`: the timestamp comparisons for restore checks;
    /// `get_running_changefeeds` keeps the generic listing.
    incompatibilities: Vec<String>,
}

impl CDCNameSet {
    fn save(&mut self, changefeed: &Changefeed) {
        let key = match changefeed.key_version {
            KeyVersion::Legacy => "<nil>".to_owned(),
            KeyVersion::Namespaced => format!("{}/{}", changefeed.cluster, changefeed.namespace),
        };
        self.changefeeds
            .entry(key)
            .or_default()
            .push(changefeed.id.clone());
    }

    /// Returns true when no changefeed is stored.
    pub fn is_empty(&self) -> bool {
        self.changefeeds.is_empty()
    }

    /// Converts the set to TiDB's user-facing message.
    pub fn message_to_user(&self) -> String {
        if !self.incompatibilities.is_empty() {
            return format!(
                "found incompatible TiCDC changefeed(s) with effective checkpointTS < restoreTS: {}. ",
                self.incompatibilities.join("; ")
            );
        }
        let mut output = "found CDC changefeed(s): ".to_owned();
        for (cluster_namespace, changefeeds) in &self.changefeeds {
            write!(
                output,
                "cluster/namespace: {cluster_namespace} changefeed(s): [{}], ",
                changefeeds.join(" ")
            )
            .expect("writing to String cannot fail");
        }
        output
    }

    #[cfg(test)]
    fn changefeed_names(&self) -> Vec<String> {
        self.changefeeds
            .iter()
            .flat_map(|(namespace, changefeeds)| {
                changefeeds
                    .iter()
                    .map(move |changefeed| format!("{namespace}/{changefeed}"))
            })
            .collect()
    }
}

fn valid_cluster_name(cluster: &str) -> bool {
    !cluster.is_empty()
        && cluster
            .split('-')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

fn load_changefeeds(etcd: &EtcdClient) -> Result<Vec<Changefeed>, String> {
    let mut output = Vec::new();
    for (key, _) in etcd.get_prefix(CDC_PREFIX.as_bytes())? {
        let key = String::from_utf8_lossy(&key);
        let Some(relative) = key.strip_prefix(CDC_PREFIX.trim_end_matches('/')) else {
            continue;
        };
        let Some((cluster_and_namespace, id)) = relative.split_once(CHANGEFEED_PATH) else {
            continue;
        };
        if cluster_and_namespace.is_empty() {
            output.push(Changefeed {
                id: id.to_owned(),
                cluster: String::new(),
                namespace: String::new(),
                key_version: KeyVersion::Legacy,
            });
            continue;
        }
        let Some((cluster, namespace)) = cluster_and_namespace
            .strip_prefix('/')
            .and_then(|value| value.split_once('/'))
        else {
            continue;
        };
        if !valid_cluster_name(cluster) {
            continue;
        }
        output.push(Changefeed {
            id: id.to_owned(),
            cluster: cluster.to_owned(),
            namespace: namespace.to_owned(),
            key_version: KeyVersion::Namespaced,
        });
    }
    Ok(output)
}

fn checkpoint_ts_for(etcd: &EtcdClient, changefeed: &Changefeed) -> Result<u64, String> {
    let Some(info) = etcd.get(changefeed.info_key().as_bytes())? else {
        return Ok(INVALID_TS);
    };
    let info: ChangefeedInfoView =
        serde_json::from_slice(&info).map_err(|error| error.to_string())?;
    match info.state.as_str() {
        "finished" => Ok(INVALID_TS),
        "failed" | "running" | "warning" | "normal" | "stopped" | "error" => {
            let checkpoint = match etcd.get(changefeed.status_key().as_bytes())? {
                None => 0,
                Some(status) if status.is_empty() => 0,
                Some(status) => {
                    serde_json::from_slice::<ChangefeedStatusView>(&status)
                        .map_err(|error| error.to_string())?
                        .checkpoint
                }
            };
            Ok(checkpoint.max(info.start))
        }
        _ => {
            tracing::warn!(changefeed = %changefeed, state = info.state, "Ignoring invalid changefeed.");
            Ok(INVALID_TS)
        }
    }
}

/// Restrict the cluster-wide TiCDC listing to the tenant before fetching
/// any info or status, including when the caller is a SYSTEM executor.
pub fn scoped_changefeeds(etcd: &EtcdClient, safe_ts: u64, keyspace: Option<&str>) -> Result<CDCNameSet, String> {
    let mut names = CDCNameSet::default();
    if keyspace == Some("") {
        return Err("changefeed check requires a keyspace".into());
    }
    for changefeed in load_changefeeds(etcd)? {
        if keyspace.is_some_and(|name| changefeed.namespace != name) {
            continue;
        }
        let checkpoint = checkpoint_ts_for(etcd, &changefeed)
            .map_err(|error| format!("failed to check changefeed {changefeed}: {error}"))?;
        if checkpoint < safe_ts {
            tracing::info!(changefeed = %changefeed, checkpoint_ts = checkpoint, safe_ts, "Found incompatible changefeed.");
            names.save(&changefeed);
            if safe_ts != INVALID_TS {
                // Go `path.Join(namespace, cf.ID)`, with `path.Join(cf.Cluster,
                // cf.Namespace)` or `<nil>` for a legacy key.
                let namespace = match changefeed.key_version {
                    KeyVersion::Legacy => "<nil>".to_owned(),
                    KeyVersion::Namespaced => [changefeed.cluster.as_str(), changefeed.namespace.as_str()]
                        .into_iter()
                        .filter(|part| !part.is_empty())
                        .collect::<Vec<_>>()
                        .join("/"),
                };
                let name = [namespace.as_str(), changefeed.id.as_str()]
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("/");
                names
                    .incompatibilities
                    .push(format!("{name}: effective checkpointTS={checkpoint} < restoreTS={safe_ts}"));
            }
        }
    }
    Ok(names)
}

/// Running changefeeds from a cluster's unprefixed client, in one keyspace.
pub fn running_in_keyspace(etcd: &EtcdClient, keyspace: &str) -> Result<CDCNameSet, String> {
    scoped_changefeeds(etcd, INVALID_TS, Some(keyspace))
}

/// Gets all running TiCDC changefeeds.
pub fn get_running_changefeeds(etcd: &EtcdClient) -> Result<CDCNameSet, String> {
    scoped_changefeeds(etcd, INVALID_TS, None)
}

/// Gets TiCDC changefeeds whose checkpoint is older than `safe_ts`.
pub fn get_incompatible_changefeeds_with_safe_ts(
    etcd: &EtcdClient,
    safe_ts: u64,
) -> Result<CDCNameSet, String> {
    scoped_changefeeds(etcd, safe_ts, None)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tidb_etcd_integration::ClusterV3;

    use super::*;

    /// An etcd member and a client of it.
    struct Etcd {
        client: Arc<EtcdClient>,
        _cluster: ClusterV3,
    }

    impl Etcd {
        fn new() -> Self {
            let cluster = ClusterV3::new();
            Self { client: cluster.client(), _cluster: cluster }
        }

        fn put_value(&self, key: &str, value: &str) {
            self.client.put(key.as_bytes(), value.as_bytes()).unwrap();
        }

        fn clear(&self) {
            self.client.delete_prefix(b"/", Duration::from_secs(60)).unwrap();
        }
    }

    fn sorted(mut values: Vec<String>) -> Vec<String> {
        values.sort();
        values
    }

    /// A tenant checks only its own changefeeds, even if another tenant
    /// has malformed metadata or a checkpoint that would block this restore.
    #[test]
    fn a_keyspace_sees_its_own_changefeeds_only() {
        let cluster = Etcd::new();
        let running = |name: &str| scoped_changefeeds(&cluster.client, INVALID_TS, Some(name));
        for (keyspace, id, checkpoint) in [("ks_a", "of-a", 43), ("ks_b", "of-b", 41)] {
            cluster.put_value(
                &format!("/tidb/cdc/default/{keyspace}/changefeed/info/{id}"),
                r#"{"state":"normal","start-ts":1}"#,
            );
            cluster.put_value(
                &format!("/tidb/cdc/default/{keyspace}/changefeed/status/{id}"),
                &format!(r#"{{"checkpoint-ts":{checkpoint}}}"#),
            );
        }
        // Neither a keyspace named like a part of another's nor a changefeed
        // named after a keyspace is this one's.
        cluster.put_value("/tidb/cdc/ks-c/ks_a1/changefeed/info/ks_c", r#"{"state":"normal"}"#);
        cluster.put_value("/tidb/cdc/changefeed/info/legacy", "not a tenant entry");

        assert_eq!(running("ks_a").unwrap().changefeed_names(), ["default/ks_a/of-a"]);
        assert_eq!(running("ks_b").unwrap().changefeed_names(), ["default/ks_b/of-b"]);
        assert!(running("ks_c").unwrap().is_empty());
        assert!(scoped_changefeeds(&cluster.client, 42, Some("ks_a")).unwrap().is_empty());
        let blocked = scoped_changefeeds(&cluster.client, 42, Some("ks_b")).unwrap().message_to_user();
        assert!(blocked.contains("default/ks_b/of-b") && !blocked.contains("ks_a"), "{blocked}");
        cluster.put_value("/tidb/cdc/default/ks_b/changefeed/info/bad", "malformed");
        assert!(running("ks_b").is_err());
        assert_eq!(running("ks_a").unwrap().changefeed_names(), ["default/ks_a/of-a"]);
        assert!(running("").is_err());
    }

    /// Go's JSON reads a missing or null field as its zero value: a changefeed
    /// without a state is noise, and one without timestamps starts at 0.
    #[test]
    fn a_changefeed_without_a_state_is_ignored() {
        let etcd = Etcd::new();
        for (name, info) in
            [("none", r#"{"start-ts":1}"#), ("null", r#"{"state":null}"#), ("null-ts", r#"{"state":"normal","start-ts":null}"#)]
        {
            etcd.put_value(&format!("/tidb/cdc/default/default/changefeed/info/{name}"), info);
            etcd.put_value(&format!("/tidb/cdc/default/default/changefeed/status/{name}"), r#"{"checkpoint-ts":null}"#);
        }
        assert_eq!(get_running_changefeeds(&etcd.client).unwrap().changefeed_names(), ["default/default/null-ts"]);
        assert_eq!(
            get_incompatible_changefeeds_with_safe_ts(&etcd.client, 42).unwrap().changefeed_names(),
            ["default/default/null-ts"]
        );
    }

    #[test]
    fn test_cdc_check_with_embed_etcd() {
        let etcd = Etcd::new();
        assert!(get_running_changefeeds(&etcd.client).unwrap().is_empty());

        etcd.put_value(
            "/tidb/cdc/default/default/changefeed/info/test",
            r#"{"state":"normal"}"#,
        );
        etcd.put_value(
            "/tidb/cdc/default/default/changefeed/info/test-1",
            r#"{"state":"finished"}"#,
        );
        etcd.put_value("/tidb/cdc/default/default/changefeed/status/test-1", "");
        assert_eq!(
            get_running_changefeeds(&etcd.client).unwrap().changefeed_names(),
            ["default/default/test"]
        );

        etcd.clear();
        etcd.put_value("/tidb/cdc/changefeed/info/test", r#"{"state":"stopped"}"#);
        assert_eq!(
            get_running_changefeeds(&etcd.client).unwrap().changefeed_names(),
            ["<nil>/test"]
        );
        let incompatible = get_incompatible_changefeeds_with_safe_ts(&etcd.client, 42).unwrap();
        assert!(
            incompatible.message_to_user().contains("<nil>/test: effective checkpointTS=0 < restoreTS=42"),
            "{}",
            incompatible.message_to_user()
        );

        etcd.clear();
        etcd.put_value(
            "/tidb/cdc/__backup__/changefeed/info/test",
            r#"{"state":"normal"}"#,
        );
        etcd.put_value(
            "/tidb/cdc/5402613591834624000/changefeed/info/test",
            r#"{"state":"normal"}"#,
        );
        assert!(get_running_changefeeds(&etcd.client).unwrap().is_empty());

        etcd.clear();
        for (name, state, start, checkpoint) in [
            ("st-ok", "normal", 1, Some(43)),
            ("st-fail", "normal", 1, Some(41)),
            ("skipped", "finished", 1, None),
            ("not-skipped", "failed", 1, Some(41)),
            ("nost-ok", "normal", 43, None),
            ("nost-fail", "normal", 41, None),
            ("equal", "normal", 1, Some(42)),
            ("start-ahead", "normal", 43, Some(1)),
            ("paused", "stopped", 1, Some(41)),
        ] {
            etcd.put_value(
                &format!("/tidb/cdc/default/default/changefeed/info/{name}"),
                &format!(r#"{{"state":"{state}","start-ts":{start}}}"#),
            );
            if let Some(checkpoint) = checkpoint {
                etcd.put_value(
                    &format!("/tidb/cdc/default/default/changefeed/status/{name}"),
                    &format!(r#"{{"checkpoint-ts":{checkpoint}}}"#),
                );
            }
        }
        assert_eq!(
            sorted(
                get_incompatible_changefeeds_with_safe_ts(&etcd.client, 42)
                    .unwrap()
                    .changefeed_names()
            ),
            [
                "default/default/nost-fail",
                "default/default/not-skipped",
                "default/default/paused",
                "default/default/st-fail"
            ]
        );
        let message = get_incompatible_changefeeds_with_safe_ts(&etcd.client, 42).unwrap().message_to_user();
        assert!(message.contains("effective checkpointTS < restoreTS"), "{message}");
        for name in ["not-skipped", "nost-fail", "st-fail", "paused"] {
            assert!(
                message.contains(&format!("default/default/{name}: effective checkpointTS=41 < restoreTS=42")),
                "{message}"
            );
        }
        for name in ["equal", "start-ahead", "skipped", "st-ok", "nost-ok"] {
            assert!(!message.contains(&format!("default/default/{name}:")), "{message}");
        }
        let running = get_running_changefeeds(&etcd.client).unwrap().message_to_user();
        assert!(running.contains("found CDC changefeed(s): "), "{running}");
        assert!(!running.contains("restoreTS"), "{running}");
        assert!(get_incompatible_changefeeds_with_safe_ts(&etcd.client, 40)
            .unwrap()
            .is_empty());
        assert_eq!(
            sorted(
                get_incompatible_changefeeds_with_safe_ts(&etcd.client, 48)
                    .unwrap()
                    .changefeed_names()
            ),
            [
                "default/default/equal",
                "default/default/nost-fail",
                "default/default/nost-ok",
                "default/default/not-skipped",
                "default/default/paused",
                "default/default/st-fail",
                "default/default/st-ok",
                "default/default/start-ahead"
            ]
        );
        assert!(get_incompatible_changefeeds_with_safe_ts(&etcd.client, 48)
            .unwrap()
            .message_to_user()
            .contains("default/default/start-ahead: effective checkpointTS=43 < restoreTS=48"));
    }
}
