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

//! What a tenant may see and name of PD's regions on a server that serves
//! several keyspaces (`rust/docs/design/2026-11-24-multi-keyspace-server.md`,
//! §6.8): PD keeps one region tree and one list of balance-range jobs for the
//! cluster. Every other server uses them as Go does.

use tidb_domain_infosync::info_syncer;
use tidb_store_helper::RegionCodec;
use tikv_client::pd_http;

use crate::DriverError;

fn unknown(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::unknown(message.into()))
}

/// The regions a statement may show: its keyspace's on a multi-keyspace
/// node, every region elsewhere.
pub struct KeyspaceRegions {
    /// The keyspace's range as PD prints region keys, in upper-case hex.
    range: Option<(String, String)>,
}

impl KeyspaceRegions {
    /// The regions of the store of `codec`.
    ///
    /// # Errors
    /// The node serves several keyspaces and the store names none.
    pub fn of(codec: &RegionCodec) -> Result<Self, DriverError> {
        Self::on(tidb_keyspace::is_multi_keyspace_mode(), codec)
    }

    fn on(multi_keyspace_node: bool, codec: &RegionCodec) -> Result<Self, DriverError> {
        if !multi_keyspace_node {
            return Ok(Self { range: None });
        }
        if !codec.has_keyspace() {
            return Err(unknown("the store of a multi-keyspace node has no keyspace"));
        }
        Ok(Self { range: Some(codec.printed_region_range(&[], &[])) })
    }

    /// Drops the regions of other keyspaces, and cuts one that reaches into
    /// another keyspace at the keyspace's own bounds.
    pub fn keep(&self, regions: &mut Vec<pd_http::RegionInfo>) {
        let Some((start, end)) = &self.range else { return };
        regions.retain_mut(|region| {
            // An empty end key is the end of the key space.
            if region.start_key >= *end || (!region.end_key.is_empty() && region.end_key <= *start) {
                return false;
            }
            if region.start_key < *start {
                region.start_key.clone_from(start);
            }
            if region.end_key.is_empty() || region.end_key > *end {
                region.end_key.clone_from(end);
            }
            true
        });
    }
}

/// How a statement names its ranges and its jobs to PD's balance-range
/// scheduler.
pub struct SchedulerScope {
    keyspace: Option<(u32, RegionCodec)>,
}

impl SchedulerScope {
    /// The running statement's keyspace on a multi-keyspace node.
    ///
    /// # Errors
    /// The node serves several keyspaces and the statement runs in none.
    pub fn current() -> Result<Self, DriverError> {
        if !tidb_keyspace::is_multi_keyspace_mode() {
            return Ok(Self { keyspace: None });
        }
        let id = info_syncer::get().codec().map(|codec| codec.keyspace_id());
        let id = id.ok_or_else(|| unknown("the statement runs in no keyspace of this multi-keyspace node"))?;
        Ok(Self { keyspace: Some((id, RegionCodec::of_keyspace(id).map_err(unknown)?)) })
    }

    /// The region range of the raw keys `[start, end)`.
    #[must_use]
    pub fn region_range(&self, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
        match &self.keyspace {
            Some((_, codec)) => codec.encode_region_range(start, end),
            None => RegionCodec::default().encode_region_range(start, end),
        }
    }

    /// The alias PD keeps for a job: PD refuses a second unfinished job of an
    /// alias, so it names the keyspace.
    #[must_use]
    pub fn alias(&self, alias: String) -> String {
        match &self.keyspace {
            Some((id, _)) => format!("keyspace-{id}-{alias}"),
            None => alias,
        }
    }

    /// The alias a statement gave the job PD keeps as `alias`; `None` for a
    /// job of another keyspace or of no keyspace.
    #[must_use]
    pub fn own_alias<'a>(&self, alias: &'a str) -> Option<&'a str> {
        match &self.keyspace {
            Some((id, _)) => alias.strip_prefix(&format!("keyspace-{id}-")),
            None => Some(alias),
        }
    }

    /// The statement's jobs among `jobs`, under the aliases it gave them.
    pub fn keep_jobs(&self, jobs: &mut Vec<serde_json::Value>) {
        if self.keyspace.is_none() {
            return;
        }
        jobs.retain_mut(|job| {
            let alias = job.get("alias").and_then(serde_json::Value::as_str);
            let Some(alias) = alias.and_then(|alias| self.own_alias(alias)).map(str::to_owned) else {
                return false;
            };
            job["alias"] = alias.into();
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn region(id: i64, start: &[u8], end: &[u8]) -> pd_http::RegionInfo {
        pd_http::RegionInfo {
            id,
            start_key: hex::encode_upper(start),
            end_key: hex::encode_upper(end),
            ..pd_http::RegionInfo::default()
        }
    }

    #[test]
    fn a_keyspace_shows_only_its_own_regions() {
        let (a, b) = (RegionCodec::of_keyspace(1).unwrap(), RegionCodec::of_keyspace(2).unwrap());
        let (table_a, table_b) = (a.encode_region_range(b"t1", b"t2"), b.encode_region_range(b"t1", b"t2"));
        let (whole_a, whole_b) = (a.encode_region_range(&[], &[]), b.encode_region_range(&[], &[]));
        let all = vec![
            region(1, b"", &whole_a.0),
            region(2, &table_a.0, &table_a.1),
            // Reaches from one keyspace into the next.
            region(3, &table_a.1, &table_b.0),
            region(4, &table_b.0, &table_b.1),
            region(5, &table_b.1, b""),
        ];
        let kept = |multi_keyspace_node, codec: &RegionCodec| {
            let mut regions = all.clone();
            KeyspaceRegions::on(multi_keyspace_node, codec).unwrap().keep(&mut regions);
            regions
        };
        assert_eq!(kept(false, &a), all, "a node of one keyspace shows what PD answers");
        assert_eq!(kept(true, &a), [region(2, &table_a.0, &table_a.1), region(3, &table_a.1, &whole_a.1)]);
        assert_eq!(
            kept(true, &b),
            [region(3, &whole_b.0, &table_b.0), region(4, &table_b.0, &table_b.1), region(5, &table_b.1, &whole_b.1)]
        );
        assert!(KeyspaceRegions::on(true, &RegionCodec::default()).is_err());
    }

    /// A tenant's database may be named like another keyspace's prefix.
    #[test]
    fn a_keyspace_shows_only_its_own_jobs() {
        let scope = |id| SchedulerScope { keyspace: Some((id, RegionCodec::of_keyspace(id).unwrap())) };
        let (one, eleven) = (scope(1), scope(11));
        let alias = |alias: &str| serde_json::json!({ "alias": alias });
        let jobs = [
            alias(&one.alias("d.t.".to_owned())),
            alias(&eleven.alias("keyspace-1-d.t.".to_owned())),
            alias("d.t."),
        ];
        let kept = |scope: &SchedulerScope| {
            let mut jobs = jobs.to_vec();
            scope.keep_jobs(&mut jobs);
            jobs
        };
        assert_eq!(kept(&one), [alias("d.t.")]);
        assert_eq!(kept(&eleven), [alias("keyspace-1-d.t.")]);
        assert_eq!(kept(&SchedulerScope { keyspace: None }), jobs);
    }
}
