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

//! Go `pkg/domain/serverinfo/status_endpoint_claim.go`.
//!
//! A serving TiDB advertises one status endpoint. The claim is a leased etcd
//! key, so two server-info records with the same advertised endpoint produce a
//! warning without blocking registration. Reattaching a same-ID claim is
//! guarded by the observed value and modification revision; an old session can
//! therefore never overwrite or remove a newer lease.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

use tidb_log::Field;
use tidb_logutil::{bg_logger, zap_error};
use tidb_pd_client::EtcdClient;
use tidb_util::etcd::format_lease_id;

use crate::serverinfo::ServerInfo;

/// Go `serverStatusAddressPath`.
pub const SERVER_STATUS_ADDRESS_PATH: &str = "/tidb/server/status_addr";

/// Go's production default for a zero status port.
pub const DEFAULT_STATUS_PORT: usize = 10_080;

/// Result states of one status-endpoint claim attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatusEndpointClaimState {
    /// Claiming is disabled, not applicable, or no etcd client is present.
    Skipped,
    /// This server owns the claim under the supplied lease.
    Acquired,
    /// Another server-info ID currently owns the endpoint.
    Conflict,
    /// etcd could not establish a safe claim result.
    CheckFailed,
}

/// The observed owner and MVCC revision of an existing claim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedStatusEndpointClaim {
    /// Server-info ID stored in the claim value.
    pub id: String,
    /// Lease attached to the claim key.
    pub lease: i64,
    /// Last modification revision of the key.
    pub mod_revision: i64,
}

/// Result of an atomic create-if-absent operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatusEndpointClaimCreate {
    /// The key was created under the caller's lease.
    Created,
    /// The key already existed and was read in the same operation boundary.
    Existing(ObservedStatusEndpointClaim),
}

/// Diagnostic result for one claim attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatusEndpointClaimResult {
    /// State reached by the attempt.
    pub state: StatusEndpointClaimState,
    /// Normalized endpoint (`host:port`) or empty when skipped.
    pub endpoint: String,
    /// Base64url claim key or empty when skipped.
    pub claim_key: String,
    /// Local server-info ID.
    pub local_id: String,
    /// Existing owner ID for a conflict, if any.
    pub existing_id: String,
    /// Existing owner lease for a conflict, if any.
    pub existing_lease: i64,
    /// Error explaining a check failure, if any.
    pub error: Option<String>,
}

/// One server's advertised status endpoint claim.
#[derive(Clone, Debug)]
pub struct StatusEndpointClaim {
    endpoint: String,
    key: String,
    local_id: String,
    keyspace: String,
}

impl StatusEndpointClaim {
    /// Builds the normalized endpoint and claim key for `info`.
    #[must_use]
    pub fn new(info: &ServerInfo, claim_enabled: bool) -> Self {
        let (endpoint, key) = build_status_endpoint_claim(info, claim_enabled);
        Self {
            endpoint,
            key,
            local_id: info.static_info.id.clone(),
            keyspace: info.static_info.keyspace.clone(),
        }
    }

    /// Normalized advertised endpoint, or empty when this claim is skipped.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Leased etcd claim key, or empty when this claim is skipped.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Tries to acquire or safely reattach this claim.
    pub fn acquire(
        &self,
        etcd: &EtcdClient,
        lease: i64,
    ) -> StatusEndpointClaimResult {
        let mut result = StatusEndpointClaimResult {
            state: StatusEndpointClaimState::Skipped,
            endpoint: self.endpoint.clone(),
            claim_key: self.key.clone(),
            local_id: self.local_id.clone(),
            existing_id: String::new(),
            existing_lease: 0,
            error: None,
        };
        if self.key.is_empty() {
            return result;
        }

        let first = match self.try_create(etcd, lease) {
            Ok(outcome) => outcome,
            Err(error) => {
                result.state = StatusEndpointClaimState::CheckFailed;
                result.error = Some(error);
                return result;
            }
        };
        if self.apply_create_result(&mut result, &first) {
            return result;
        }

        let observed = match first {
            StatusEndpointClaimCreate::Existing(observed) => observed,
            StatusEndpointClaimCreate::Created => unreachable!("created result returned above"),
        };
        match etcd.compare_and_put_with_lease(self.key.as_bytes(), observed.mod_revision, observed.id.as_bytes(), lease) {
            Ok(true) => {
                result.state = StatusEndpointClaimState::Acquired;
                return result;
            }
            Ok(false) => {}
            Err(error) => {
                result.state = StatusEndpointClaimState::CheckFailed;
                result.error = Some(error.to_string());
                return result;
            }
        }

        match self.try_create(etcd, lease) {
            Ok(StatusEndpointClaimCreate::Created) => {
                result.state = StatusEndpointClaimState::Acquired;
            }
            Ok(StatusEndpointClaimCreate::Existing(current)) if current.id != self.local_id => {
                result.state = StatusEndpointClaimState::Conflict;
                result.existing_id = current.id;
                result.existing_lease = current.lease;
            }
            Ok(StatusEndpointClaimCreate::Existing(_)) => {
                result.state = StatusEndpointClaimState::CheckFailed;
                result.error = Some(
                    "advertised status endpoint claim changed while reattaching the same server info ID"
                        .to_owned(),
                );
            }
            Err(error) => {
                result.state = StatusEndpointClaimState::CheckFailed;
                result.error = Some(error);
            }
        }
        result
    }

    /// Emits Go's warning-only diagnostics for duplicate or unreadable
    /// claims. Claim outcomes never block server-info registration.
    pub fn report(&self, result: &StatusEndpointClaimResult) {
        let mut fields = vec![
            tidb_log::Field::string("advertised-status-endpoint", &result.endpoint),
            tidb_log::Field::string("claim-key", &result.claim_key),
            tidb_log::Field::string("local-server-info-id", &result.local_id),
        ];
        if !self.keyspace.is_empty() {
            fields.push(tidb_log::Field::string("keyspace", &self.keyspace));
        }
        match result.state {
            StatusEndpointClaimState::Conflict => {
                fields.extend([
                    tidb_log::Field::string("existing-server-info-id", &result.existing_id),
                    tidb_log::Field::string("existing-lease-id", &format_lease_id(result.existing_lease)),
                    tidb_log::Field::string("action", "check for duplicate advertise-address and status-port settings, copied startup configuration, or a TiDB instance outside the intended topology"),
                ]);
                bg_logger().warn("advertised status endpoint already has an active claim", &fields);
            }
            StatusEndpointClaimState::CheckFailed => {
                fields.push(tidb_log::Field::string("action", "check etcd connectivity and whether the advertised status endpoint claim can be read or updated"));
                fields.extend(result.error.as_ref().map(zap_error));
                bg_logger().warn("failed to check advertised status endpoint claim", &fields);
            }
            StatusEndpointClaimState::Skipped | StatusEndpointClaimState::Acquired => {}
        }
    }

    /// Go `cleanupFields`.
    pub(crate) fn cleanup_fields(&self, lease: i64) -> Vec<Field> {
        vec![
            tidb_log::Field::string("advertised-status-endpoint", &self.endpoint),
            tidb_log::Field::string("claim-key", &self.key),
            tidb_log::Field::string("local-server-info-id", &self.local_id),
            tidb_log::Field::string("lease-id", &format_lease_id(lease)),
        ]
    }

    fn apply_create_result(
        &self,
        result: &mut StatusEndpointClaimResult,
        outcome: &StatusEndpointClaimCreate,
    ) -> bool {
        match outcome {
            StatusEndpointClaimCreate::Created => {
                result.state = StatusEndpointClaimState::Acquired;
                true
            }
            StatusEndpointClaimCreate::Existing(observed) => {
                result.existing_id = observed.id.clone();
                result.existing_lease = observed.lease;
                if observed.id != self.local_id {
                    result.state = StatusEndpointClaimState::Conflict;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Removes this claim only when both owner ID and lease still match.
    pub fn remove(
        &self,
        etcd: &EtcdClient,
        lease: i64,
    ) -> Result<(), String> {
        if self.key.is_empty() {
            return Ok(());
        }
        match etcd.get_key_value(self.key.as_bytes())? {
            Some(claim) if claim.value == self.local_id.as_bytes() && claim.lease == lease => {
                // Another owner's claim, should the key have changed since.
                Ok(etcd.delete_if_mod_revision(self.key.as_bytes(), claim.mod_revision).map(drop)?)
            }
            _ => Ok(()),
        }
    }

    /// Creates the claim under `lease`, or reads the one that is there.
    fn try_create(&self, etcd: &EtcdClient, lease: i64) -> Result<StatusEndpointClaimCreate, String> {
        let outcome = etcd.create_or_get_with_lease(self.key.as_bytes(), self.local_id.as_bytes(), lease)?;
        if outcome.created {
            return Ok(StatusEndpointClaimCreate::Created);
        }
        let entry = outcome
            .existing
            .ok_or("advertised status endpoint claim disappeared while reading its owner")?;
        Ok(StatusEndpointClaimCreate::Existing(ObservedStatusEndpointClaim {
            id: String::from_utf8_lossy(&entry.value).into_owned(),
            lease: entry.lease,
            mod_revision: entry.mod_revision,
        }))
    }
}

/// Go `buildStatusEndpointClaim`: normalize host and encode the endpoint key.
#[must_use]
pub fn build_status_endpoint_claim(info: &ServerInfo, claim_enabled: bool) -> (String, String) {
    if !claim_enabled || !info.static_info.assumed_keyspace.is_empty() {
        return (String::new(), String::new());
    }
    let mut host = info.static_info.ip.trim().to_owned();
    if host.is_empty() {
        return (String::new(), String::new());
    }
    if let Ok(address) = host.parse::<std::net::IpAddr>() {
        host = address.to_string();
    } else {
        host = host.trim_end_matches('.').to_ascii_lowercase();
    }
    if host.is_empty() {
        return (String::new(), String::new());
    }
    let port = if info.static_info.status_port == 0 {
        DEFAULT_STATUS_PORT
    } else {
        info.static_info.status_port
    };
    let endpoint = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let encoded = URL_SAFE_NO_PAD.encode(endpoint.as_bytes());
    (endpoint, format!("{SERVER_STATUS_ADDRESS_PATH}/{encoded}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serverinfo::StaticInfo;
    use tidb_etcd_integration::ClusterV3;

    fn info(host: &str, port: usize, assumed_keyspace: &str) -> ServerInfo {
        ServerInfo {
            static_info: StaticInfo {
                id: "server".to_owned(),
                ip: host.to_owned(),
                status_port: port,
                assumed_keyspace: assumed_keyspace.to_owned(),
                ..StaticInfo::default()
            },
            ..ServerInfo::default()
        }
    }

    #[test]
    fn build_claim_normalizes_hosts_and_skips_disabled_or_assumed_servers() {
        let cases = [
            (" 127.0.0.1 ", 10_080, "127.0.0.1:10080"),
            (
                "2001:0db8:0000:0000:0000:0000:0000:0001",
                10_080,
                "[2001:db8::1]:10080",
            ),
            ("DB.Example.COM.", 10_080, "db.example.com:10080"),
            ("db.example.com", 0, "db.example.com:10080"),
        ];
        for (host, port, endpoint) in cases {
            let (actual_endpoint, key) = build_status_endpoint_claim(&info(host, port, ""), true);
            assert_eq!(actual_endpoint, endpoint);
            assert_eq!(
                key,
                format!(
                    "{SERVER_STATUS_ADDRESS_PATH}/{}",
                    URL_SAFE_NO_PAD.encode(endpoint)
                )
            );
        }
        assert_eq!(
            build_status_endpoint_claim(&info("127.0.0.1", 10080, ""), false),
            (String::new(), String::new())
        );
        assert_eq!(
            build_status_endpoint_claim(&info("127.0.0.1", 10080, "ks1"), true),
            (String::new(), String::new())
        );
        assert_eq!(
            build_status_endpoint_claim(&info("", 10080, ""), true),
            (String::new(), String::new())
        );
    }

    #[test]
    fn claim_conflicts_reattaches_and_removes_only_the_matching_lease() {
        let cluster = ClusterV3::new();
        let etcd = cluster.client();
        let lease = || etcd.lease_grant(60).unwrap().0;
        let first = lease();
        let claim = StatusEndpointClaim::new(&info("127.0.0.1", 10080, ""), true);
        assert_eq!(
            claim.acquire(&etcd, first).state,
            StatusEndpointClaimState::Acquired
        );

        let restarted = claim.acquire(&etcd, lease());
        assert_eq!(restarted.state, StatusEndpointClaimState::Acquired);
        claim.remove(&etcd, first).unwrap();
        assert_eq!(
            claim.acquire(&etcd, lease()).state,
            StatusEndpointClaimState::Acquired
        );

        let other_info = ServerInfo {
            static_info: StaticInfo {
                id: "other".to_owned(),
                ..info("127.0.0.1", 10080, "").static_info
            },
            ..ServerInfo::default()
        };
        let other = StatusEndpointClaim::new(&other_info, true);
        let others = lease();
        let conflict = other.acquire(&etcd, others);
        assert_eq!(conflict.state, StatusEndpointClaimState::Conflict);
        assert_eq!(conflict.existing_id, "server");
        other.remove(&etcd, others).unwrap();
        assert_eq!(
            claim.acquire(&etcd, lease()).state,
            StatusEndpointClaimState::Acquired
        );
    }

    #[test]
    fn a_conflict_warns_but_does_not_block_server_registration() {
        use crate::serverinfo_syncer::Syncer;

        let cluster = ClusterV3::new();
        let etcd = cluster.client();
        let first = Syncer::new(info("127.0.0.1", 10080, ""), Some(etcd.clone()));
        first.new_session_and_store_server_info().unwrap();
        assert_eq!(
            first.last_endpoint_claim().unwrap().state,
            StatusEndpointClaimState::Acquired
        );

        let mut second_info = info("127.0.0.1", 10080, "");
        second_info.static_info.id = "other".to_owned();
        let second = Syncer::new(second_info, Some(etcd.clone()));
        second.new_session_and_store_server_info().unwrap();
        let conflict = second.last_endpoint_claim().unwrap();
        assert_eq!(conflict.state, StatusEndpointClaimState::Conflict);
        assert_eq!(conflict.existing_id, "server");

        let disabled =
            Syncer::new_with_status_endpoint_claim(info("127.0.0.2", 10080, ""), Some(etcd), false);
        disabled.new_session_and_store_server_info().unwrap();
        assert_eq!(
            disabled.last_endpoint_claim().unwrap().state,
            StatusEndpointClaimState::Skipped
        );
    }
}
