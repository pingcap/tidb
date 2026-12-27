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

//! The changefeeds of one keyspace
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md` §6.10).
//!
//! TiCDC keeps every keyspace's changefeeds in the cluster's etcd without a
//! keyspace prefix: `/tidb/cdc/<cluster>/<keyspace>/changefeed/info/<id>`.
//! A tenant's own client reads under its prefix and finds none, and the
//! cluster's client finds every tenant's.

use std::sync::Arc;

use tidb_domain_serverinfo::serverinfo_syncer::EtcdOps;

use crate::CDC_PREFIX;

/// The etcd client of a tenant's statement: TiCDC's keys are read from the
/// cluster's etcd, those of the statement's keyspace alone; every other call
/// is `own`'s.
pub struct KeyspaceEtcd {
    own: Arc<dyn EtcdOps>,
    cluster: Arc<dyn EtcdOps>,
    keyspace: String,
}

impl KeyspaceEtcd {
    /// `keyspace`'s view: `cluster` is the client without a keyspace prefix.
    pub fn new(own: Arc<dyn EtcdOps>, cluster: Arc<dyn EtcdOps>, keyspace: &str) -> Self {
        Self { own, cluster, keyspace: keyspace.to_owned() }
    }

    /// Whether TiCDC keeps `key` for this keyspace.
    fn is_own(&self, key: &str) -> bool {
        key.strip_prefix(CDC_PREFIX)
            .and_then(|rest| rest.split_once('/'))
            .and_then(|(_cluster, rest)| rest.split_once('/'))
            .is_some_and(|(keyspace, _)| keyspace == self.keyspace)
    }
}

impl tidb_domain_serverinfo::serverinfo_syncer::LeaseClient for KeyspaceEtcd {
    fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
        self.own.lease_keep_alive_ttl(lease)
    }

    fn lease_grant(&self, ttl_seconds: i64) -> Result<i64, String> {
        self.own.lease_grant(ttl_seconds)
    }

    fn lease_keep_alive_once(&self, lease: i64) -> Result<(), String> {
        self.own.lease_keep_alive_once(lease)
    }

    fn lease_revoke(&self, lease: i64) -> Result<(), String> {
        self.own.lease_revoke(lease)
    }
}

impl EtcdOps for KeyspaceEtcd {
    fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
        if !prefix.starts_with(CDC_PREFIX) {
            return self.own.get_prefix(prefix);
        }
        let mut pairs = self.cluster.get_prefix(prefix)?;
        pairs.retain(|(key, _)| self.is_own(key));
        Ok(pairs)
    }

    fn create_if_absent_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<bool, String> {
        self.own.create_if_absent_with_lease(key, value, lease)
    }

    fn put_with_lease(&self, key: &str, value: &[u8], lease: i64) -> Result<(), String> {
        self.own.put_with_lease(key, value, lease)
    }

    fn scan(&self, from: &[u8], to: &[u8], limit: usize) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool), String> {
        self.own.scan(from, to, limit)
    }

    fn get_key_lease(&self, key: &str) -> Result<Option<i64>, String> {
        self.own.get_key_lease(key)
    }

    fn delete(&self, key: &str, timeout: std::time::Duration) -> Result<(), String> {
        self.own.delete(key, timeout)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.own.put(key, value)
    }

    fn delete_prefix(&self, prefix: &str, timeout: std::time::Duration) -> Result<(), String> {
        self.own.delete_prefix(prefix, timeout)
    }
}
