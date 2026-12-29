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

//! Go `pkg/domain/affinity` (`interface.go`, `manager.go`, `manager_test.go`):
//! the package-level affinity group manager the DDL job workers ask to create
//! and delete PD affinity groups, and `SHOW AFFINITY` reads.
//!
//! The PD HTTP client is the [`PdAffinityClient`] seam, the subset of Go's
//! `pdhttp.Client` this package calls. With none (Go `InitManager(nil)`, a
//! store without PD such as unistore) the manager is the in-memory mock.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::{Mutex, RwLock};
use std::time::Duration;

/// Go `maxRetryTimes`: the retries for affinity group operations.
const MAX_RETRY_TIMES: usize = 3;
/// Go `retryInterval`: the sleep before the next retry.
const RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Go `maxAffinityGroupIDsQueryLen`: the URI budget for an `ids` query
/// (proxies and gateways limit request lines).
const MAX_AFFINITY_GROUP_IDS_QUERY_LEN: usize = 4096;
/// Go `maxAffinityGroupIDsCount`.
const MAX_AFFINITY_GROUP_IDS_COUNT: usize = 100;

/// Go `pdhttp.AffinityGroupKeyRange`.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AffinityGroupKeyRange {
    /// Go `StartKey`, JSON-encoded as base64 like every Go `[]byte`.
    #[serde(with = "tidb_goruntime::go_json::bytes")]
    pub start_key: Vec<u8>,
    /// Go `EndKey`.
    #[serde(with = "tidb_goruntime::go_json::bytes")]
    pub end_key: Vec<u8>,
}

/// Go `pdhttp.AffinityGroup`.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AffinityGroup {
    /// Go `ID`.
    #[serde(default)]
    pub id: String,
    /// Go `CreateTimestamp`.
    #[serde(default)]
    pub create_timestamp: u64,
    /// Go `LeaderStoreID` (`omitempty`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub leader_store_id: u64,
    /// Go `VoterStoreIDs` (`omitempty`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub voter_store_ids: Vec<u64>,
    /// Go `BalancePolicy` (`omitempty`, PD client b76d9768bf02).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub balance_policy: String,
}

/// Go `pdhttp.AffinityGroupState`: the group and its runtime state.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AffinityGroupState {
    /// Go's embedded `AffinityGroup`.
    #[serde(flatten)]
    pub group: AffinityGroup,
    /// Go `Phase`: `pending`, `preparing` or `stable`.
    #[serde(default)]
    pub phase: String,
    /// Go `RangeCount`.
    #[serde(default)]
    pub range_count: i64,
    /// Go `RegionCount`.
    #[serde(default)]
    pub region_count: i64,
    /// Go `AffinityRegionCount`.
    #[serde(default)]
    pub affinity_region_count: i64,
}

impl AffinityGroupState {
    /// Go `IsPending`: still determining the store ids.
    #[must_use]
    pub fn is_pending(&self) -> bool {
        self.phase == "pending"
    }

    /// Go `IsPreparing`: scheduling regions onto the required peers.
    #[must_use]
    pub fn is_preparing(&self) -> bool {
        self.phase == "preparing"
    }

    /// Go `IsStable`: the scheduling is done.
    #[must_use]
    pub fn is_stable(&self) -> bool {
        self.phase == "stable"
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Affinity groups keyed by id, Go's `map[string][]AffinityGroupKeyRange`.
pub type AffinityGroups = BTreeMap<String, Vec<AffinityGroupKeyRange>>;
/// Group states keyed by id, Go's `map[string]*AffinityGroupState`.
pub type AffinityGroupStates = HashMap<String, AffinityGroupState>;
/// Group ID to its key ranges in PD (Go's `map[string][]AffinityGroupKeyRange`
/// of `GetGroupRanges`). A group without ranges has no entry, and one whose
/// ranges cannot be parsed has `None`, Go's nil slice.
pub type AffinityGroupRanges = HashMap<String, Option<Vec<AffinityGroupKeyRange>>>;

/// What Go's affinity manager reads of a `pdhttp.LabelRule`.
#[derive(Clone, Debug, PartialEq)]
pub struct RegionLabelRule {
    /// Go `ID`.
    pub id: String,
    /// Go `Data`, an `any` decoded from JSON.
    pub data: serde_json::Value,
}

/// An error from the PD HTTP client, as Go's error values carry it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PdHttpError {
    /// A plain error whose text is all Go's checks read, such as the PD
    /// client's `request pd http api failed with status: '...', body: '...'`.
    Message(String),
    /// A TiDB `*errors.Error` with its errno -- TiDB's injected PD response
    /// handler returns `ErrHTTPServiceError` without the HTTP status.
    Coded {
        /// The errno.
        code: u16,
        /// The message.
        message: String,
    },
    /// Go infosync `pdHTTPStatusError` (727915525b9): the info syncer's
    /// error with the HTTP status of PD's answer.
    Status {
        /// Go `HTTPStatusCode()`.
        status_code: u16,
        /// The wrapped error (Go `Unwrap` / `Cause`).
        error: Box<PdHttpError>,
    },
    /// Go `errors.Annotate(ErrGroupNotFound, pdErr.Error())`: PD has no
    /// affinity group with a requested ID.
    GroupNotFound(Box<PdHttpError>),
    /// Go `errors.Annotate(ErrPolicyNotSupported, pdErr.Error())`: PD has no
    /// API to set the balance policy of affinity groups.
    PolicyNotSupported(Box<PdHttpError>),
    /// Go `errors.Annotate(ErrAPINotSupported, err.Error())`: PD has no API
    /// to read affinity groups.
    ApiNotSupported(Box<PdHttpError>),
}

/// Go `ErrGroupNotFound`'s text.
pub const ERR_GROUP_NOT_FOUND: &str = "affinity group not found in PD";
/// Go `ErrPolicyNotSupported`'s text.
pub const ERR_POLICY_NOT_SUPPORTED: &str = "PD does not support the balance policy of affinity groups";
/// Go `ErrAPINotSupported`'s text.
pub const ERR_API_NOT_SUPPORTED: &str = "PD does not support the affinity group API";

impl PdHttpError {
    /// Go `errors.Is(err, target)` through the wrappers.
    #[must_use]
    pub fn is(&self, target: &Self) -> bool {
        self == target
            || match self {
                Self::Status { error, .. } => error.is(target),
                Self::Message(_)
                | Self::Coded { .. }
                | Self::GroupNotFound(_)
                | Self::PolicyNotSupported(_)
                | Self::ApiNotSupported(_) => false,
            }
    }
}

impl std::fmt::Display for PdHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(message) | Self::Coded { message, .. } => f.write_str(message),
            Self::Status { error, .. } => error.fmt(f),
            // Go `errors.Annotate(cause, message)`: "message: cause".
            Self::GroupNotFound(error) => write!(f, "{error}: {ERR_GROUP_NOT_FOUND}"),
            Self::PolicyNotSupported(error) => write!(f, "{error}: {ERR_POLICY_NOT_SUPPORTED}"),
            Self::ApiNotSupported(error) => write!(f, "{error}: {ERR_API_NOT_SUPPORTED}"),
        }
    }
}

impl std::error::Error for PdHttpError {}

/// The subset of Go's `pdhttp.Client` this package calls.
pub trait PdAffinityClient: Send + Sync {
    /// Go `CreateAffinityGroups(ctx, groups, opts...)`: `skip_exist_check`
    /// is `pdhttp.WithSkipExistCheck()`, a non-empty `inherit_policy_from`
    /// `pdhttp.WithInheritPolicyFrom`.
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        skip_exist_check: bool,
        inherit_policy_from: &BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetAffinityGroups(ctx, ids)`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetAffinityGroupsByPrefix(ctx, prefix)`.
    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `UpdateAffinityGroupPolicies(ctx, ids, policy)`.
    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `BatchDeleteAffinityGroups(ctx, ids, force)`.
    fn batch_delete_affinity_groups(&self, ids: &[String], force: bool) -> Result<(), PdHttpError>;
    /// Go `GetRegionLabelRulesByIDs(ctx, ruleIDs)`.
    fn get_region_label_rules_by_ids(&self, rule_ids: &[String]) -> Result<Vec<RegionLabelRule>, PdHttpError>;
}

/// Go `Manager`: affinity groups held by PD.
pub trait Manager: Send + Sync {
    /// Go `CreateAffinityGroupsIfNotExists`.
    fn create_affinity_groups_if_not_exists(&self, groups: &AffinityGroups) -> Result<(), PdHttpError> {
        self.create_replacement_affinity_groups_if_not_exists(groups, &BTreeMap::new())
    }
    /// Go `CreateReplacementAffinityGroupsIfNotExists`: a new group takes the
    /// balance policy of the group that `inherit_policy_from` maps its ID to.
    fn create_replacement_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
        inherit_policy_from: &BTreeMap<String, String>,
    ) -> Result<(), PdHttpError>;
    /// Go `DeleteAffinityGroups`.
    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError>;
    /// Go `GetAffinityGroups`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetAffinityGroupsByPrefix`.
    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetExistingGroups`'s `mgr.(*pdManager)` switch: the PD manager
    /// reads strictly (`getAffinityGroups(ctx, ids, true)`), any other
    /// manager as [`Manager::get_affinity_groups`].
    fn get_existing_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups(ids)
    }
    /// Go `GetExistingGroupsByPrefix`'s `mgr.(*pdManager)` switch.
    fn get_existing_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups_by_prefix(prefix)
    }
    /// Go `GetAffinityGroupRanges`: the key ranges of the affinity groups.
    fn get_affinity_group_ranges(&self, ids: &[String]) -> Result<AffinityGroupRanges, PdHttpError>;
    /// Go `UpdateAffinityGroupPolicies`: `GroupNotFound` if a group does not
    /// exist, `PolicyNotSupported` if PD has no API to set balance policies.
    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<(), PdHttpError>;
}

/// Go `pdGroupNotFoundCode`: in the body of PD's 404 for a missing group; a
/// 404 without it means that PD does not have the API.
const PD_GROUP_NOT_FOUND_CODE: &str = "PD:affinity:ErrAffinityGroupNotFound";
/// Go `labelRuleIDPrefix`: the prefix of the IDs of the region label rules in
/// which PD keeps the key ranges of affinity groups.
const LABEL_RULE_ID_PREFIX: &str = "affinity_group/";

/// Go `pdManager`: the manager over PD's HTTP API.
pub struct PdManager {
    client: Arc<dyn PdAffinityClient>,
}

impl PdManager {
    /// Go `NewPDManager`.
    #[must_use]
    pub fn new(client: Arc<dyn PdAffinityClient>) -> Self {
        Self { client }
    }

    /// Go `pdManager.getAffinityGroups`: the unique ids in batches, each
    /// under `MAX_AFFINITY_GROUP_IDS_COUNT` ids and the URI budget; a PD
    /// without the affinity endpoint has no more states to return, or, if
    /// `strict`, answers `ApiNotSupported`.
    fn get_affinity_groups_strict(&self, ids: &[String], strict: bool) -> Result<AffinityGroupStates, PdHttpError> {
        if ids.is_empty() {
            return Ok(AffinityGroupStates::new());
        }
        let mut unique_ids: Vec<String> = Vec::with_capacity(ids.len());
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for id in ids {
            if !seen.insert(id.as_str()) {
                continue;
            }
            if affinity_group_ids_escaped_query_len(std::slice::from_ref(id)) > MAX_AFFINITY_GROUP_IDS_QUERY_LEN {
                return Err(PdHttpError::Message(format!(
                    "affinity group ID exceeds the PD query length budget: {}",
                    tidb_go_strconv::quote_bytes(id.as_bytes())
                )));
            }
            unique_ids.push(id.clone());
        }
        let mut result = AffinityGroupStates::with_capacity(unique_ids.len());
        let mut start = 0;
        while start < unique_ids.len() {
            let (mut end, mut query_len) = (start, 0);
            while end < unique_ids.len() && end - start < MAX_AFFINITY_GROUP_IDS_COUNT {
                let mut id_query_len = affinity_group_ids_escaped_query_len(&unique_ids[end..end + 1]);
                if end > start {
                    // The separator between ids parameters.
                    id_query_len += 1;
                }
                if query_len + id_query_len > MAX_AFFINITY_GROUP_IDS_QUERY_LEN {
                    break;
                }
                query_len += id_query_len;
                end += 1;
            }
            let batch = &unique_ids[start..end];
            let groups = match self.client.get_affinity_groups(batch) {
                Err(error) if is_unsupported_error(&error) => {
                    if strict {
                        return Err(PdHttpError::ApiNotSupported(Box::new(error)));
                    }
                    // A PD without the affinity endpoint has no more states to return.
                    return Ok(result);
                }
                result => result?,
            };
            for id in batch {
                if let Some(group) = groups.get(id) {
                    result.insert(id.clone(), group.clone());
                }
            }
            start = end;
        }
        Ok(result)
    }

    /// Go `pdManager.getAffinityGroupsByPrefix`: none from a PD without the
    /// API, or, if `strict`, `ApiNotSupported`.
    fn get_affinity_groups_by_prefix_strict(
        &self,
        prefix: &str,
        strict: bool,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        match self.client.get_affinity_groups_by_prefix(prefix) {
            Err(error) if is_unsupported_error(&error) => {
                if strict {
                    return Err(PdHttpError::ApiNotSupported(Box::new(error)));
                }
                Ok(AffinityGroupStates::new())
            }
            result => result,
        }
    }
}

impl Manager for PdManager {
    /// Go: PD skips existing groups (`skip_exist_check`); the returned state
    /// must have key ranges for every group; an older PD ignores the
    /// inherited policies.
    fn create_replacement_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
        inherit_policy_from: &BTreeMap<String, String>,
    ) -> Result<(), PdHttpError> {
        if groups.is_empty() {
            return Ok(());
        }
        let states = self.client.create_affinity_groups(groups, true, inherit_policy_from)?;
        validate_created_affinity_groups(groups, &states)
    }

    /// Go: force-deletes in bounded batches. It succeeds if the groups are
    /// already absent or the PD version lacks the affinity endpoint.
    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError> {
        for batch in ids.chunks(MAX_AFFINITY_GROUP_IDS_COUNT) {
            match self.client.batch_delete_affinity_groups(batch, true) {
                // PD ignores missing group IDs for a forced batch delete. Older
                // PD versions without the affinity endpoint return unsupported
                // status codes.
                Err(error) if is_unsupported_error(&error) => return Ok(()),
                Err(error) if !is_pd_group_not_found(&error) => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    /// Go `pdManager.GetAffinityGroups`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups_strict(ids, false)
    }

    /// Go `pdManager.GetAffinityGroupsByPrefix`.
    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups_by_prefix_strict(prefix, false)
    }

    fn get_existing_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups_strict(ids, true)
    }

    fn get_existing_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.get_affinity_groups_by_prefix_strict(prefix, true)
    }

    /// Go `pdManager.GetAffinityGroupRanges`: from the groups' region label
    /// rules, as an affinity group state only has the range count.
    fn get_affinity_group_ranges(&self, ids: &[String]) -> Result<AffinityGroupRanges, PdHttpError> {
        let mut result = AffinityGroupRanges::with_capacity(ids.len());
        for batch in ids.chunks(MAX_AFFINITY_GROUP_IDS_COUNT) {
            let rule_ids: Vec<String> = batch.iter().map(|id| format!("{LABEL_RULE_ID_PREFIX}{id}")).collect();
            for rule in self.client.get_region_label_rules_by_ids(&rule_ids)? {
                if let Some(id) = rule.id.strip_prefix(LABEL_RULE_ID_PREFIX) {
                    result.insert(id.to_owned(), parse_label_rule_ranges(&rule.data));
                }
            }
        }
        Ok(result)
    }

    /// Go `pdManager.UpdateAffinityGroupPolicies`: PD checks all groups
    /// before splitting the writes into transactions.
    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<(), PdHttpError> {
        if ids.is_empty() {
            return Ok(());
        }
        match self.client.update_affinity_group_policies(ids, policy) {
            Ok(_) => Ok(()),
            Err(error) if is_pd_group_not_found(&error) => Err(PdHttpError::GroupNotFound(Box::new(error))),
            Err(error) if is_pd_route_not_found(&error) => Err(PdHttpError::PolicyNotSupported(Box::new(error))),
            Err(error) => Err(error),
        }
    }
}

/// Go `isPDGroupNotFound`.
fn is_pd_group_not_found(error: &PdHttpError) -> bool {
    is_pd_http_status_error(error, 404) && error.to_string().contains(PD_GROUP_NOT_FOUND_CODE)
}

/// Go `isPDRouteNotFound`: PD answered that it has no such API.
fn is_pd_route_not_found(error: &PdHttpError) -> bool {
    (is_pd_http_status_error(error, 404) && !error.to_string().contains(PD_GROUP_NOT_FOUND_CODE))
        || is_pd_http_status_error(error, 405)
}

/// Go `affinityGroupIDsEscapedQueryLen`: the length of `ids=a&ids=b...`.
fn affinity_group_ids_escaped_query_len(ids: &[String]) -> usize {
    ids.iter()
        .enumerate()
        .map(|(position, id)| {
            let separator = if position == 0 { "ids=" } else { "&ids=" };
            separator.len() + query_escape(id).len()
        })
        .sum()
}

pub use tidb_go_url::query_escape_string as query_escape;

/// Go `isValidAffinityGroupState`.
fn is_valid_affinity_group_state(id: &str, state: Option<&AffinityGroupState>) -> bool {
    state.is_some_and(|state| state.group.id == id && state.range_count > 0)
}

/// Go `validateCreatedAffinityGroups`.
fn validate_created_affinity_groups(groups: &AffinityGroups, states: &AffinityGroupStates) -> Result<(), PdHttpError> {
    match groups.keys().find(|id| !is_valid_affinity_group_state(id, states.get(*id))) {
        Some(id) => Err(PdHttpError::Message(format!(
            "PD returned no valid affinity group state for group {} after creation",
            tidb_go_strconv::quote_bytes(id.as_bytes())
        ))),
        None => Ok(()),
    }
}

/// Go `isPDHTTPStatusError`.
fn is_pd_http_status_error(error: &PdHttpError, status_code: u16) -> bool {
    extract_pd_http_status_code(error) == Some(status_code)
}

/// Go `extractPDHTTPStatusCode`: the status of an error that carries one
/// (Go `HTTPStatusCode()` through `errors.As`), else the digits after the PD
/// client's `request pd http api failed with status: '` that the error's
/// cause starts with.
fn extract_pd_http_status_code(error: &PdHttpError) -> Option<u16> {
    const STATUS_PREFIX: &str = "request pd http api failed with status: '";
    match error {
        PdHttpError::Status { status_code, .. } => Some(*status_code),
        PdHttpError::GroupNotFound(error) | PdHttpError::PolicyNotSupported(error) => extract_pd_http_status_code(error),
        // A `*errors.Error`'s text starts with its `[class:code]`; Go
        // annotates `ErrAPINotSupported` with PD's error text only, so no
        // status reaches it.
        PdHttpError::Coded { .. } | PdHttpError::ApiNotSupported(_) => None,
        PdHttpError::Message(message) => {
            let status = message.strip_prefix(STATUS_PREFIX)?;
            let end = status.bytes().take_while(u8::is_ascii_digit).count();
            status[..end].parse().ok()
        }
    }
}

/// Go `isUnsupportedError`: a PD response status showing that PD does not
/// support the affinity group HTTP API (404/405/501 on an older PD). An error
/// without a response status (network, timeout, proxy CONNECT failures) is
/// not: PD may not have received the request. Neither is a transient 5xx.
fn is_unsupported_error(error: &PdHttpError) -> bool {
    if is_pd_group_not_found(error) {
        return false;
    }
    matches!(extract_pd_http_status_code(error), Some(404 | 405 | 501))
}

/// Go `parseLabelRuleRanges`: `None` if `data` is not a list of hex key
/// ranges.
fn parse_label_rule_ranges(data: &serde_json::Value) -> Option<Vec<AffinityGroupKeyRange>> {
    data.as_array()?
        .iter()
        .map(|item| {
            let key = |name| tidb_goruntime::go_hex::decode_string(item.get(name)?.as_str()?).ok();
            Some(AffinityGroupKeyRange {
                start_key: key("start_key")?,
                end_key: key("end_key")?,
            })
        })
        .collect()
}

/// Go `mockManager`: groups held in memory, for a store without PD.
#[derive(Default)]
pub struct MockManager {
    groups: RwLock<AffinityGroupStates>,
    /// Go `ranges`; written while `groups` is held.
    ranges: RwLock<AffinityGroups>,
}

impl MockManager {
    /// Go `NewMockManager`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Manager for MockManager {
    /// Go: idempotent, only the groups not already held are created; as in
    /// PD, a new group takes the policy its source group had before this
    /// request.
    fn create_replacement_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
        inherit_policy_from: &BTreeMap<String, String>,
    ) -> Result<(), PdHttpError> {
        if groups.is_empty() {
            return Ok(());
        }
        let mut held = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        let mut created = AffinityGroupStates::with_capacity(groups.len());
        for (id, ranges) in groups {
            if held.contains_key(id) {
                continue;
            }
            let mut state = AffinityGroupState {
                group: AffinityGroup {
                    id: id.clone(),
                    ..AffinityGroup::default()
                },
                range_count: ranges.len() as i64,
                ..AffinityGroupState::default()
            };
            if let Some(source) = inherit_policy_from.get(id).and_then(|source| held.get(source)) {
                state.group.balance_policy = source.group.balance_policy.clone();
            }
            created.insert(id.clone(), state);
            self.ranges
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id.clone(), ranges.clone());
        }
        held.extend(created);
        Ok(())
    }

    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<(), PdHttpError> {
        let mut held = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(id) = ids.iter().find(|id| !held.contains_key(*id)) {
            return Err(PdHttpError::GroupNotFound(Box::new(PdHttpError::Message(format!(
                "affinity group {id} not found"
            )))));
        }
        for id in ids {
            if let Some(state) = held.get_mut(id) {
                state.group.balance_policy = policy.to_owned();
            }
        }
        Ok(())
    }

    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut held = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        let mut ranges = self.ranges.write().unwrap_or_else(PoisonError::into_inner);
        for id in ids {
            held.remove(id);
            ranges.remove(id);
        }
        Ok(())
    }

    fn get_affinity_group_ranges(&self, ids: &[String]) -> Result<AffinityGroupRanges, PdHttpError> {
        let ranges = self.ranges.read().unwrap_or_else(PoisonError::into_inner);
        Ok(ids
            .iter()
            .filter_map(|id| ranges.get(id).map(|ranges| (id.clone(), Some(ranges.clone()))))
            .collect())
    }

    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        let held = self.groups.read().unwrap_or_else(PoisonError::into_inner);
        Ok(ids
            .iter()
            .filter_map(|id| held.get(id).map(|state| (id.clone(), state.clone())))
            .collect())
    }

    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        let held = self.groups.read().unwrap_or_else(PoisonError::into_inner);
        Ok(held
            .iter()
            .filter(|(id, _)| id.starts_with(prefix))
            .map(|(id, state)| (id.clone(), state.clone()))
            .collect())
    }
}

/// Go's package-level `manager` and `pdClient`.
struct PackageState {
    manager: Arc<dyn Manager>,
    pd_client: Option<Arc<dyn PdAffinityClient>>,
}

static STATE: Mutex<Option<PackageState>> = Mutex::new(None);

fn manager() -> Arc<dyn Manager> {
    let mut state = STATE.lock().unwrap_or_else(PoisonError::into_inner);
    // Go reads a package variable that `infosync` always initializes; a
    // process that never called `init_manager` behaves as Go's nil client.
    Arc::clone(
        &state
            .get_or_insert_with(|| PackageState {
                manager: Arc::new(MockManager::new()),
                pd_client: None,
            })
            .manager,
    )
}

/// Go `InitManager`: the PD manager over `pd_client`, or the mock manager
/// when there is none. Called by the node's info syncer at startup.
pub fn init_manager(pd_client: Option<Arc<dyn PdAffinityClient>>) {
    let manager: Arc<dyn Manager> = match &pd_client {
        Some(client) => Arc::new(PdManager::new(Arc::clone(client))),
        None => Arc::new(MockManager::new()),
    };
    *STATE.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(PackageState { manager, pd_client });
}

/// Go `CreateGroupsIfNotExists`: idempotent, which keeps a DDL job retry
/// (after an owner switch or a network failure) safe.
pub fn create_groups_if_not_exists(groups: &AffinityGroups) -> Result<(), PdHttpError> {
    if groups.is_empty() {
        return Ok(());
    }
    retry_transient_error(
        || manager().create_affinity_groups_if_not_exists(groups),
        is_retryable_error,
    )
}

/// Go `CreateReplacementGroupsIfNotExists`: `create_groups_if_not_exists`
/// for groups that replace others (TRUNCATE's new tables and partitions). A
/// new group takes the balance policy of the group `inherit_policy_from`
/// maps its ID to; an existing group keeps its policy, so a retried DDL job
/// does not reset it; a PD without balance policies ignores the mapping.
pub fn create_replacement_groups_if_not_exists(
    groups: &AffinityGroups,
    inherit_policy_from: &BTreeMap<String, String>,
) -> Result<(), PdHttpError> {
    if groups.is_empty() {
        return Ok(());
    }
    retry_transient_error(
        || manager().create_replacement_affinity_groups_if_not_exists(groups, inherit_policy_from),
        is_retryable_error,
    )
}

/// Go `UpdateGroupPoliciesWithRetry`: retries an error that may pass (an
/// unavailable PD), returns `GroupNotFound` / `PolicyNotSupported` without a
/// retry. After a failure some groups may have the policy already; setting
/// it again finishes the change, as PD does not write a group that has it.
pub fn update_group_policies_with_retry(ids: &[String], policy: &str) -> Result<(), PdHttpError> {
    if ids.is_empty() {
        return Ok(());
    }
    retry_transient_error(|| manager().update_affinity_group_policies(ids, policy), is_retryable_policy_error)
}

/// Go `retryTransientError`: retries an idempotent PD request on a
/// retryable error; `MAX_RETRY_TIMES` counts retries after the first
/// request. Go's context checks have no counterpart: these PD calls take
/// none.
fn retry_transient_error(
    mut operation: impl FnMut() -> Result<(), PdHttpError>,
    is_retryable: impl Fn(&PdHttpError) -> bool,
) -> Result<(), PdHttpError> {
    let mut attempt = 0;
    loop {
        match operation() {
            Ok(()) => return Ok(()),
            Err(error) if !is_retryable(&error) || attempt == MAX_RETRY_TIMES => return Err(error),
            Err(_) => {
                tidb_goruntime::proc::sleep(RETRY_INTERVAL);
                attempt += 1;
            }
        }
    }
}

/// Go `isRetryableError`: an error without an HTTP status, or a 5xx.
fn is_retryable_error(error: &PdHttpError) -> bool {
    extract_pd_http_status_code(error).is_none_or(|code| code >= 500)
}

/// Go `IsRetryablePolicyError`: an error of a policy request that may pass
/// -- one without an HTTP status, such as a network error, or a 5xx; never
/// `GroupNotFound` / `PolicyNotSupported`.
#[must_use]
pub fn is_retryable_policy_error(error: &PdHttpError) -> bool {
    match error {
        PdHttpError::GroupNotFound(_) | PdHttpError::PolicyNotSupported(_) => false,
        error => is_retryable_error(error),
    }
}

/// Go `DeleteGroups`: removes the groups with `force=true`. It succeeds if
/// the groups are already absent or PD does not support affinity groups.
pub fn delete_groups(ids: &[String]) -> Result<(), PdHttpError> {
    if ids.is_empty() {
        return Ok(());
    }
    manager().delete_affinity_groups(ids)
}

/// Go `DeleteGroupsWithRetry`: best-effort cleanup, logged on the final
/// failure.
pub fn delete_groups_with_retry(ids: &[String]) -> Result<(), PdHttpError> {
    if ids.is_empty() {
        return Ok(());
    }
    let mut attempt = 0;
    loop {
        match delete_groups(ids) {
            Ok(()) => return Ok(()),
            Err(error) if attempt == MAX_RETRY_TIMES => {
                tracing::error!(
                    error = %error,
                    group_ids = ?ids,
                    "Failed to delete affinity groups after retries"
                );
                return Err(error);
            }
            Err(_) => {
                tidb_goruntime::proc::sleep(RETRY_INTERVAL);
                attempt += 1;
            }
        }
    }
}

/// Go `GetGroups`.
pub fn get_groups(ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
    if ids.is_empty() {
        return Ok(AffinityGroupStates::new());
    }
    manager().get_affinity_groups(ids)
}

/// Go `GetGroupsByPrefix`: the groups in PD whose IDs start with `prefix`.
/// A PD without prefix filtering returns all groups, so callers must still
/// filter the result.
pub fn get_groups_by_prefix(prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
    manager().get_affinity_groups_by_prefix(prefix)
}

/// Go `IsRetryableGroupError`: whether an error of a request that reads or
/// writes affinity groups may pass. PD's answers that it rejects the request,
/// or that it has no such API, are not retryable.
#[must_use]
pub fn is_retryable_group_error(error: &PdHttpError) -> bool {
    !matches!(error, PdHttpError::ApiNotSupported(_)) && is_retryable_error(error)
}

/// Go's `manager == nil` check: the manager `init_manager` installed, none
/// before it ran.
fn initialized_manager() -> Result<Arc<dyn Manager>, PdHttpError> {
    STATE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .map(|state| Arc::clone(&state.manager))
        .ok_or_else(|| PdHttpError::Message("affinity manager is not initialized".to_owned()))
}

/// Go `GetExistingGroups`: [`get_groups`], except that it retries transient
/// PD errors, fails if the affinity manager is uninitialized, and returns
/// `ApiNotSupported` rather than an empty result if PD does not support the
/// affinity group API, so the caller can tell an absent group from one that
/// cannot be read.
pub fn get_existing_groups(ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
    if ids.is_empty() {
        return Ok(AffinityGroupStates::new());
    }
    let manager = initialized_manager()?;
    let mut groups = AffinityGroupStates::new();
    retry_transient_error(
        || {
            groups = manager.get_existing_affinity_groups(ids)?;
            Ok(())
        },
        is_retryable_group_error,
    )?;
    Ok(groups)
}

/// Go `GetGroupRanges`: the key ranges that PD holds for affinity groups. It
/// retries transient PD errors.
pub fn get_group_ranges(ids: &[String]) -> Result<AffinityGroupRanges, PdHttpError> {
    let manager = initialized_manager()?;
    let mut ranges = AffinityGroupRanges::new();
    retry_transient_error(
        || {
            ranges = manager.get_affinity_group_ranges(ids)?;
            Ok(())
        },
        is_retryable_group_error,
    )?;
    Ok(ranges)
}

/// Go `GetExistingGroupsByPrefix`: [`get_groups_by_prefix`], except that it
/// retries transient PD errors, fails if the affinity manager is
/// uninitialized, and returns `ApiNotSupported` rather than an empty result
/// if PD does not support the affinity group API.
pub fn get_existing_groups_by_prefix(prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
    let manager = initialized_manager()?;
    let mut groups = AffinityGroupStates::new();
    retry_transient_error(
        || {
            groups = manager.get_existing_affinity_groups_by_prefix(prefix)?;
            Ok(())
        },
        is_retryable_group_error,
    )?;
    Ok(groups)
}

/// Go `GetGroupStates`: the requested groups' states from PD for SHOW
/// AFFINITY; none without a PD client.
pub fn get_group_states(ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
    let client = STATE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|state| state.pd_client.clone());
    match client {
        Some(client) if !ids.is_empty() => PdManager::new(client).get_affinity_groups(ids),
        _ => Ok(AffinityGroupStates::new()),
    }
}

/// Go `SetPDClientForTest`: installs `client` for `GetGroupStates` and
/// returns the restore.
pub fn set_pd_client_for_test(client: Option<Arc<dyn PdAffinityClient>>) -> impl FnOnce() {
    let original = {
        let mut state = STATE.lock().unwrap_or_else(PoisonError::into_inner);
        let state = state.get_or_insert_with(|| PackageState {
            manager: Arc::new(MockManager::new()),
            pd_client: None,
        });
        std::mem::replace(&mut state.pd_client, client)
    };
    move || {
        if let Some(state) = STATE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            state.pd_client = original;
        }
    }
}

#[cfg(test)]
mod tests {
    //! Go `manager_test.go` and `interface_test.go`. Go's context
    //! cancellation cases (`TestAffinityRetryCancelledContext`, the
    //! cancelled-context halves of the retry tests) have no counterpart:
    //! these PD calls take no context.

    use super::*;
    use std::collections::VecDeque;

    type CreateCall = (AffinityGroups, bool, BTreeMap<String, String>, Result<AffinityGroupStates, PdHttpError>);

    /// Go `mockPDClient` and `policyPDClient`: each call pops the next
    /// scripted answer for its method and checks its arguments.
    #[derive(Default)]
    struct MockPdClient {
        create: Mutex<VecDeque<CreateCall>>,
        get: Mutex<VecDeque<(Vec<String>, Result<AffinityGroupStates, PdHttpError>)>>,
        by_prefix: Mutex<VecDeque<(String, Result<AffinityGroupStates, PdHttpError>)>>,
        delete: Mutex<VecDeque<(Vec<String>, Result<(), PdHttpError>)>>,
        label_rules: Mutex<VecDeque<(Vec<String>, Result<Vec<RegionLabelRule>, PdHttpError>)>>,
        policy_errs: Mutex<VecDeque<PdHttpError>>,
        policy_calls: Mutex<Vec<Vec<String>>>,
    }

    impl MockPdClient {
        fn expect_create(&self, groups: AffinityGroups, answer: Result<AffinityGroupStates, PdHttpError>) {
            self.create.lock().unwrap().push_back((groups, true, BTreeMap::new(), answer));
        }

        fn expect_get(&self, ids: &[&str], answer: Result<AffinityGroupStates, PdHttpError>) {
            self.get.lock().unwrap().push_back((ids.iter().map(|id| (*id).to_owned()).collect(), answer));
        }

        fn expect_by_prefix(&self, prefix: &str, answer: Result<AffinityGroupStates, PdHttpError>) {
            self.by_prefix.lock().unwrap().push_back((prefix.to_owned(), answer));
        }

        fn expect_delete(&self, ids: &[String], answer: Result<(), PdHttpError>) {
            self.delete.lock().unwrap().push_back((ids.to_vec(), answer));
        }

        fn expect_label_rules(&self, rule_ids: &[String], answer: Result<Vec<RegionLabelRule>, PdHttpError>) {
            self.label_rules.lock().unwrap().push_back((rule_ids.to_vec(), answer));
        }

        /// Go `AssertExpectations`: every scripted call happened.
        fn assert_expectations(&self) {
            assert!(self.create.lock().unwrap().is_empty(), "CreateAffinityGroups");
            assert!(self.get.lock().unwrap().is_empty(), "GetAffinityGroups");
            assert!(self.by_prefix.lock().unwrap().is_empty(), "GetAffinityGroupsByPrefix");
            assert!(self.delete.lock().unwrap().is_empty(), "BatchDeleteAffinityGroups");
            assert!(self.label_rules.lock().unwrap().is_empty(), "GetRegionLabelRulesByIDs");
        }
    }

    impl PdAffinityClient for MockPdClient {
        fn create_affinity_groups(
            &self,
            groups: &AffinityGroups,
            skip_exist_check: bool,
            inherit_policy_from: &BTreeMap<String, String>,
        ) -> Result<AffinityGroupStates, PdHttpError> {
            let (expected, expected_skip, expected_inherit, answer) =
                self.create.lock().unwrap().pop_front().expect("unexpected CreateAffinityGroups call");
            assert_eq!(groups, &expected);
            assert_eq!(skip_exist_check, expected_skip);
            assert_eq!(inherit_policy_from, &expected_inherit);
            answer
        }

        fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
            let (expected, answer) = self.get.lock().unwrap().pop_front().expect("unexpected GetAffinityGroups call");
            assert_eq!(ids, expected.as_slice());
            answer
        }

        fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
            let (expected, answer) =
                self.by_prefix.lock().unwrap().pop_front().expect("unexpected GetAffinityGroupsByPrefix call");
            assert_eq!(prefix, expected);
            answer
        }

        fn update_affinity_group_policies(&self, ids: &[String], _: &str) -> Result<AffinityGroupStates, PdHttpError> {
            self.policy_calls.lock().unwrap().push(ids.to_vec());
            match self.policy_errs.lock().unwrap().pop_front() {
                Some(error) => Err(error),
                None => Ok(AffinityGroupStates::new()),
            }
        }

        fn batch_delete_affinity_groups(&self, ids: &[String], force: bool) -> Result<(), PdHttpError> {
            let (expected, answer) =
                self.delete.lock().unwrap().pop_front().expect("unexpected BatchDeleteAffinityGroups call");
            assert_eq!(ids, expected.as_slice());
            assert!(force);
            answer
        }

        fn get_region_label_rules_by_ids(&self, rule_ids: &[String]) -> Result<Vec<RegionLabelRule>, PdHttpError> {
            let (expected, answer) =
                self.label_rules.lock().unwrap().pop_front().expect("unexpected GetRegionLabelRulesByIDs call");
            assert_eq!(rule_ids, expected.as_slice());
            answer
        }
    }

    fn range(start: &str, end: &str) -> AffinityGroupKeyRange {
        AffinityGroupKeyRange {
            start_key: start.as_bytes().to_vec(),
            end_key: end.as_bytes().to_vec(),
        }
    }

    fn groups(entries: &[(&str, AffinityGroupKeyRange)]) -> AffinityGroups {
        entries
            .iter()
            .map(|(id, range)| ((*id).to_owned(), vec![range.clone()]))
            .collect()
    }

    /// Go `affinityGroupState`.
    fn affinity_group_state(id: &str) -> AffinityGroupState {
        AffinityGroupState {
            group: AffinityGroup {
                id: id.to_owned(),
                ..AffinityGroup::default()
            },
            range_count: 1,
            ..AffinityGroupState::default()
        }
    }

    fn states(ids: &[&str]) -> AffinityGroupStates {
        ids.iter().map(|id| ((*id).to_owned(), affinity_group_state(id))).collect()
    }

    /// Go `pdStatusErr`.
    fn pd_status_err(status_code: u16, text: &str) -> PdHttpError {
        pd_status_err_with_body(status_code, text, "test")
    }

    /// Go `pdStatusErrWithBody`.
    fn pd_status_err_with_body(status_code: u16, text: &str, body: &str) -> PdHttpError {
        PdHttpError::Message(format!("request pd http api failed with status: '{status_code} {text}', body: '{body}'"))
    }

    /// Go `pdGroupNotFoundBody`.
    const PD_GROUP_NOT_FOUND_BODY: &str = r#""[PD:affinity:ErrAffinityGroupNotFound]affinity group g2 not found""#;

    /// Go `pdHTTPServiceErr`.
    fn pd_http_service_err(message: &str) -> PdHttpError {
        PdHttpError::Coded {
            code: tidb_errno::errcode::ErrHTTPServiceError,
            message: format!("[domain:8243]HTTP request failed with status {message}"),
        }
    }

    fn manager_over(client: &Arc<MockPdClient>) -> PdManager {
        PdManager::new(Arc::clone(client) as Arc<dyn PdAffinityClient>)
    }

    /// Serializes the tests that install the package-level manager.
    static PACKAGE_MANAGER: Mutex<()> = Mutex::new(());

    fn install(manager: Arc<dyn Manager>) {
        *STATE.lock().unwrap() = Some(PackageState { manager, pd_client: None });
    }

    /// Go `TestDeleteAffinityGroups`.
    #[test]
    fn test_delete_affinity_groups() {
        let ids = vec!["g1".to_owned()];
        for (name, error, want_err) in [
            ("already absent", None, false),
            ("group not found", Some(pd_status_err_with_body(404, "Not Found", PD_GROUP_NOT_FOUND_BODY)), false),
            ("unsupported 404", Some(pd_status_err(404, "Not Found")), false),
            ("unsupported 405", Some(pd_status_err(405, "Method Not Allowed")), false),
            ("unsupported 501", Some(pd_status_err(501, "Not Implemented")), false),
            ("service unavailable", Some(pd_status_err(503, "Service Unavailable")), true),
        ] {
            let client = Arc::new(MockPdClient::default());
            client.expect_delete(&ids, error.clone().map_or(Ok(()), Err));
            let result = manager_over(&client).delete_affinity_groups(&ids);
            if want_err {
                assert_eq!(result, Err(error.unwrap()), "{name}");
            } else {
                assert_eq!(result, Ok(()), "{name}");
            }
            client.assert_expectations();
        }

        // Batches over 100 groups and continues past a group not found.
        let client = Arc::new(MockPdClient::default());
        let ids: Vec<String> = (0..125).map(|i| format!("g{i:03}")).collect();
        client.expect_delete(&ids[..100], Err(pd_status_err_with_body(404, "Not Found", PD_GROUP_NOT_FOUND_BODY)));
        client.expect_delete(&ids[100..], Ok(()));
        manager_over(&client).delete_affinity_groups(&ids).unwrap();
        client.assert_expectations();
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsUseSkipExistCheck`.
    #[test]
    fn test_create_affinity_groups_if_not_exists_use_skip_exist_check() {
        let client = Arc::new(MockPdClient::default());
        let groups = groups(&[("g1", range("a", "b"))]);
        client.expect_create(groups.clone(), Ok(states(&["g1"])));
        manager_over(&client).create_affinity_groups_if_not_exists(&groups).unwrap();
        // No GetAffinityGroups: the mock panics on an unscripted call.
        client.assert_expectations();
    }

    /// Go `TestCreateGroupsIfNotExistsReturnsConflictWithoutRetry`: PD skips
    /// existing groups, so a conflict from this request is returned as is.
    #[test]
    fn test_create_groups_if_not_exists_returns_conflict_without_retry() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let client = Arc::new(MockPdClient::default());
        init_manager(Some(Arc::clone(&client) as Arc<dyn PdAffinityClient>));
        let conflict = pd_status_err(409, "Conflict");
        let groups = groups(&[("g1", range("a", "b"))]);
        client.expect_create(groups.clone(), Err(conflict.clone()));
        let result = create_groups_if_not_exists(&groups);
        init_manager(None);
        assert_eq!(result, Err(conflict));
        client.assert_expectations();
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsReturnsPDRequestErrors`.
    #[test]
    fn test_create_affinity_groups_if_not_exists_returns_pd_request_errors() {
        for (name, test_err) in [
            ("range conflict", pd_status_err(400, "Bad Request")),
            ("no HTTP status", PdHttpError::Message("mock service error".to_owned())),
            ("group conflict", pd_status_err(409, "Conflict")),
            ("internal server error", pd_status_err(500, "Internal Server Error")),
        ] {
            let client = Arc::new(MockPdClient::default());
            let groups = groups(&[("g1", range("a", "b"))]);
            client.expect_create(groups.clone(), Err(test_err.clone()));
            assert_eq!(manager_over(&client).create_affinity_groups_if_not_exists(&groups), Err(test_err), "{name}");
            client.assert_expectations();
        }
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsRejectsIncompleteResponse`.
    #[test]
    fn test_create_affinity_groups_if_not_exists_rejects_incomplete_response() {
        let groups = groups(&[("g1", range("a", "b")), ("g2", range("c", "d"))]);
        let no_ranges = AffinityGroupState {
            group: AffinityGroup { id: "g2".to_owned(), ..AffinityGroup::default() },
            ..AffinityGroupState::default()
        };
        for (name, state) in [
            ("missing", None),
            ("zero value", Some(AffinityGroupState::default())),
            ("wrong ID", Some(affinity_group_state("other"))),
            ("no ranges", Some(no_ranges)),
        ] {
            let client = Arc::new(MockPdClient::default());
            let mut response = states(&["g1"]);
            if let Some(state) = state {
                response.insert("g2".to_owned(), state);
            }
            client.expect_create(groups.clone(), Ok(response));
            let error = manager_over(&client).create_affinity_groups_if_not_exists(&groups).unwrap_err();
            assert!(error.to_string().contains("g2"), "{name}: {error}");
            client.assert_expectations();
        }
    }

    /// Go `TestGetAffinityGroupsFilterDirectResponse`.
    #[test]
    fn test_get_affinity_groups_filter_direct_response() {
        let client = Arc::new(MockPdClient::default());
        client.expect_get(&["g1", "g2"], Ok(states(&["g1", "g2", "g3"])));
        let result = manager_over(&client).get_affinity_groups(&["g1".to_owned(), "g2".to_owned()]).unwrap();
        assert_eq!(result, states(&["g1", "g2"]));
        client.assert_expectations();
    }

    /// Go `TestGetAffinityGroupsBatches`.
    #[test]
    fn test_get_affinity_groups_batches() {
        for (name, count, suffix, batch_sizes) in [
            ("ID count and duplicates", 250, String::new(), vec![100, 100, 50]),
            ("escaped query bytes", 30, "/".repeat(200), vec![6, 6, 6, 6, 6]),
        ] {
            let client = Arc::new(MockPdClient::default());
            let mut ids: Vec<String> = (0..count).map(|i| format!("g{i:03}{suffix}")).collect();
            let all: Vec<&str> = ids.iter().map(String::as_str).collect();
            let expected = states(&all);
            let mut start = 0;
            for size in &batch_sizes {
                let batch = &ids[start..start + size];
                assert!(batch.len() <= MAX_AFFINITY_GROUP_IDS_COUNT, "{name}");
                assert!(affinity_group_ids_escaped_query_len(batch) <= MAX_AFFINITY_GROUP_IDS_QUERY_LEN, "{name}");
                let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
                client.expect_get(&batch, Ok(states(&batch)));
                start += size;
            }
            ids.push(ids[0].clone());
            ids.push(ids[count - 1].clone());
            let original = ids.clone();
            assert_eq!(manager_over(&client).get_affinity_groups(&ids).unwrap(), expected, "{name}");
            assert_eq!(ids, original, "{name}");
            client.assert_expectations();
        }

        // An unsupported endpoint stops after the first batch.
        let client = Arc::new(MockPdClient::default());
        let many: Vec<String> = (0..=MAX_AFFINITY_GROUP_IDS_COUNT).map(|i| format!("g{i:03}")).collect();
        let first: Vec<&str> = many[..MAX_AFFINITY_GROUP_IDS_COUNT].iter().map(String::as_str).collect();
        client.expect_get(&first, Err(pd_status_err(404, "Not Found")));
        assert!(manager_over(&client).get_affinity_groups(&many).unwrap().is_empty());
        client.assert_expectations();
    }

    /// Go `TestAffinityGroupIDsEscapedQueryLenBoundary`.
    #[test]
    fn test_affinity_group_ids_escaped_query_len_boundary() {
        assert_eq!(affinity_group_ids_escaped_query_len(&["/".repeat(1364)]), MAX_AFFINITY_GROUP_IDS_QUERY_LEN);
        assert_eq!(affinity_group_ids_escaped_query_len(&["/".repeat(1365)]), MAX_AFFINITY_GROUP_IDS_QUERY_LEN + 3);
    }

    /// Go `TestGetAffinityGroupsBatchQueryBoundary`.
    #[test]
    fn test_get_affinity_groups_batch_query_boundary() {
        let client = Arc::new(MockPdClient::default());
        let ids = ["/".repeat(1364), "other".to_owned()];
        for id in &ids {
            client.expect_get(&[id.as_str()], Ok(states(&[id.as_str()])));
        }
        let result = manager_over(&client).get_affinity_groups(&ids).unwrap();
        assert_eq!(result, states(&[ids[0].as_str(), ids[1].as_str()]));
        client.assert_expectations();
    }

    /// Go master: an ID above the query budget is an error, no lookup.
    #[test]
    fn test_get_affinity_groups_rejects_overlong_id() {
        let client = Arc::new(MockPdClient::default());
        let error = manager_over(&client).get_affinity_groups(&["short".to_owned(), "/".repeat(1365)]).unwrap_err();
        assert!(error.to_string().starts_with("affinity group ID exceeds the PD query length budget: "), "{error}");
        client.assert_expectations();
    }

    /// Go `TestIsPDHTTPStatusErrorMatchByCodeOnly`.
    #[test]
    fn test_is_pd_http_status_error_match_by_code_only() {
        let error = pd_status_err(400, "UnknownText");
        assert!(is_pd_http_status_error(&error, 400));
        assert!(!is_pd_http_status_error(&error, 409));
    }

    /// Go `TestUpdateAffinityGroupPolicies`.
    #[test]
    fn test_update_affinity_group_policies() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        manager.update_affinity_group_policies(&[], "fixed").unwrap();
        assert!(client.policy_calls.lock().unwrap().is_empty());
        // PD receives all the IDs, even above the old client batch limit.
        let ids: Vec<String> = (0..1025).map(|i| format!("_tidb_pt_1_p{}", i + 2)).collect();
        manager.update_affinity_group_policies(&ids, "fixed").unwrap();
        assert_eq!(*client.policy_calls.lock().unwrap(), [ids.clone()]);

        // A server failure is returned as is and remains retryable.
        let server_err = pd_status_err(500, "Internal Server Error");
        client.policy_errs.lock().unwrap().push_back(server_err.clone());
        let error = manager.update_affinity_group_policies(&ids, "fixed").unwrap_err();
        assert_eq!(error, server_err);
        assert!(is_retryable_policy_error(&error));

        // A missing group is reported by its error code.
        client.policy_errs.lock().unwrap().push_back(pd_status_err_with_body(404, "Not Found", PD_GROUP_NOT_FOUND_BODY));
        let error = manager.update_affinity_group_policies(&["g1".to_owned(), "g2".to_owned()], "auto").unwrap_err();
        assert!(matches!(error, PdHttpError::GroupNotFound(_)), "{error}");
        assert!(error.to_string().contains("affinity group g2 not found"), "{error}");
        assert!(!is_retryable_policy_error(&error));
    }

    /// Go `TestUpdateAffinityGroupPoliciesWithoutBatchAPI`.
    #[test]
    fn test_update_affinity_group_policies_without_batch_api() {
        for error in [pd_status_err_with_body(404, "Not Found", "404 page not found"), pd_status_err(405, "Method Not Allowed")] {
            let client = Arc::new(MockPdClient::default());
            client.policy_errs.lock().unwrap().push_back(error);
            let error = manager_over(&client).update_affinity_group_policies(&["g1".to_owned(), "g2".to_owned()], "fixed").unwrap_err();
            assert!(matches!(error, PdHttpError::PolicyNotSupported(_)), "{error}");
            assert!(!is_retryable_policy_error(&error));
            assert_eq!(client.policy_calls.lock().unwrap().len(), 1);
        }
    }

    /// Go `TestUpdateGroupPoliciesWithRetry`.
    #[test]
    fn test_update_group_policies_with_retry() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let client = Arc::new(MockPdClient::default());
        install(Arc::new(manager_over(&client)));
        let ids = ["g1".to_owned()];
        // An error without an HTTP status or with a 5xx status is retried.
        client.policy_errs.lock().unwrap().extend([
            PdHttpError::Message("connection refused".to_owned()),
            pd_status_err(503, "Service Unavailable"),
            PdHttpError::Message("context deadline exceeded".to_owned()),
        ]);
        update_group_policies_with_retry(&ids, "fixed").unwrap();
        assert_eq!(client.policy_calls.lock().unwrap().len(), 4);

        client.policy_calls.lock().unwrap().clear();
        client.policy_errs.lock().unwrap().push_back(pd_status_err(400, "Bad Request"));
        update_group_policies_with_retry(&ids, "fixed").unwrap_err();
        assert_eq!(client.policy_calls.lock().unwrap().len(), 1);

        client.policy_calls.lock().unwrap().clear();
        client.policy_errs.lock().unwrap().extend(vec![pd_status_err(500, "Internal Server Error"); 4]);
        update_group_policies_with_retry(&ids, "fixed").unwrap_err();
        assert_eq!(client.policy_calls.lock().unwrap().len(), MAX_RETRY_TIMES + 1);
        init_manager(None);
    }

    /// Go `TestCreateReplacementAffinityGroups`: the mock manager copies the
    /// policy of an existing source group.
    #[test]
    fn test_create_replacement_affinity_groups() {
        let manager = MockManager::new();
        manager.create_affinity_groups_if_not_exists(&[("g1".to_owned(), Vec::new())].into_iter().collect()).unwrap();
        manager.update_affinity_group_policies(&["g1".to_owned()], "fixed").unwrap();
        manager
            .create_replacement_affinity_groups_if_not_exists(
                &[("g2".to_owned(), Vec::new()), ("g3".to_owned(), Vec::new())].into_iter().collect(),
                &[("g2".to_owned(), "g1".to_owned()), ("g3".to_owned(), "missing".to_owned())].into_iter().collect(),
            )
            .unwrap();
        let held = manager.get_affinity_groups(&["g2".to_owned(), "g3".to_owned()]).unwrap();
        assert_eq!(held["g2"].group.balance_policy, "fixed");
        assert!(held["g3"].group.balance_policy.is_empty());
        let error = manager.update_affinity_group_policies(&["g1".to_owned(), "missing".to_owned()], "auto").unwrap_err();
        assert!(matches!(error, PdHttpError::GroupNotFound(_)), "{error}");
    }

    /// Go `TestCreateReplacementAffinityGroupsWirePayload`'s manager half:
    /// the mapping reaches the PD client (the client-rust test pins the
    /// wire bytes).
    #[test]
    fn test_create_replacement_affinity_groups_forwards_sources() {
        let client = Arc::new(MockPdClient::default());
        let groups = groups(&[("g2", range("a", "b")), ("g3", range("b", "c")), ("g4", range("c", "d"))]);
        let sources: BTreeMap<String, String> =
            [("g2".to_owned(), "g1".to_owned()), ("g3".to_owned(), "g0".to_owned())].into_iter().collect();
        client.create.lock().unwrap().push_back((groups.clone(), true, sources.clone(), Ok(states(&["g2", "g3", "g4"]))));
        manager_over(&client).create_replacement_affinity_groups_if_not_exists(&groups, &sources).unwrap();
        client.assert_expectations();
    }

    /// Go `TestGetAffinityGroupsByPrefixPDManager`.
    #[test]
    fn test_get_affinity_groups_by_prefix_pd_manager() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_by_prefix("_tidb_", Ok(states(&["g1", "g2"])));
        assert_eq!(manager.get_affinity_groups_by_prefix("_tidb_").unwrap(), states(&["g1", "g2"]));
        for (code, text) in [(404, "Not Found"), (405, "Method Not Allowed"), (501, "Not Implemented")] {
            client.expect_by_prefix("_tidb_", Err(pd_status_err(code, text)));
            assert!(manager.get_affinity_groups_by_prefix("_tidb_").unwrap().is_empty());
        }
        let transient = pd_status_err(503, "Service Unavailable");
        client.expect_by_prefix("_tidb_", Err(transient.clone()));
        assert_eq!(manager.get_affinity_groups_by_prefix("_tidb_"), Err(transient));
        client.assert_expectations();
    }

    /// Go `TestGetAffinityGroupsByPrefixMockManager`.
    #[test]
    fn test_get_affinity_groups_by_prefix_mock_manager() {
        let manager = MockManager::new();
        manager
            .create_affinity_groups_if_not_exists(&groups(&[("g1", range("a", "b")), ("g2", range("c", "d")), ("other", range("e", "f"))]))
            .unwrap();
        let mut got = manager.get_affinity_groups_by_prefix("g").unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got["g1"].range_count, 1);
        // Mutating the returned map must not mutate the mock's state.
        got.get_mut("g1").unwrap().range_count = 99;
        got.remove("g2");
        let again = manager.get_affinity_groups_by_prefix("g").unwrap();
        assert_eq!(again.len(), 2);
        assert_eq!(again["g1"].range_count, 1);
        assert!(again.contains_key("g2"));
    }

    #[test]
    fn query_escape_matches_go() {
        assert_eq!(query_escape("a b/c~d_e.f-g"), "a+b%2Fc~d_e.f-g");
    }

    /// Go `interface_test.go`'s `retryAffinityManager`: every create and
    /// delete answers the next scripted error, then success.
    struct RetryAffinityManager {
        errs: Vec<PdHttpError>,
        calls: Mutex<usize>,
    }

    impl RetryAffinityManager {
        fn operation(&self) -> Result<(), PdHttpError> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            match self.errs.get(*calls - 1) {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }
    }

    impl Manager for RetryAffinityManager {
        fn create_replacement_affinity_groups_if_not_exists(
            &self,
            _: &AffinityGroups,
            _: &BTreeMap<String, String>,
        ) -> Result<(), PdHttpError> {
            self.operation()
        }
        fn delete_affinity_groups(&self, _: &[String]) -> Result<(), PdHttpError> {
            self.operation()
        }
        fn get_affinity_groups(&self, _: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
            Ok(AffinityGroupStates::new())
        }
        fn get_affinity_groups_by_prefix(&self, _: &str) -> Result<AffinityGroupStates, PdHttpError> {
            Ok(AffinityGroupStates::new())
        }
        fn get_affinity_group_ranges(&self, _: &[String]) -> Result<AffinityGroupRanges, PdHttpError> {
            Ok(AffinityGroupRanges::new())
        }
        fn update_affinity_group_policies(&self, _: &[String], _: &str) -> Result<(), PdHttpError> {
            Ok(())
        }
    }

    /// Go `TestAffinityRetryNilContext`.
    #[test]
    fn test_affinity_retry_nil_context() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        init_manager(None);
        create_groups_if_not_exists(&groups(&[("g1", range("a", "b"))])).unwrap();
        delete_groups_with_retry(&["g1".to_owned()]).unwrap();
    }

    /// Go `TestAffinityCreateRetry`.
    #[test]
    fn test_affinity_create_retry() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let first = groups(&[("g1", range("a", "b"))]);
        for (name, errs, expected_calls) in [
            ("503_then_success", vec![pd_status_err(503, "Service Unavailable")], 2),
            ("network_then_success", vec![PdHttpError::Message("connection reset".to_owned())], 2),
            ("client_error", vec![pd_status_err(400, "Bad Request")], 1),
            ("unsupported_pd", vec![pd_status_err(404, "Not Found")], 1),
            ("retry_limit", vec![pd_status_err(503, "Service Unavailable"); 4], MAX_RETRY_TIMES + 1),
        ] {
            let manager = Arc::new(RetryAffinityManager { errs: errs.clone(), calls: Mutex::new(0) });
            install(Arc::clone(&manager) as Arc<dyn Manager>);
            let result = create_groups_if_not_exists(&first);
            init_manager(None);
            let calls = *manager.calls.lock().unwrap();
            if expected_calls > errs.len() {
                assert!(result.is_ok(), "{name}: {result:?}");
            } else {
                assert_eq!(result, Err(errs[expected_calls - 1].clone()), "{name}");
            }
            assert_eq!(calls, expected_calls, "{name}");
        }
    }

    /// Go `TestAffinityReplacementRetry`.
    #[test]
    fn test_affinity_replacement_retry() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let manager = Arc::new(RetryAffinityManager { errs: vec![pd_status_err(503, "Service Unavailable")], calls: Mutex::new(0) });
        install(Arc::clone(&manager) as Arc<dyn Manager>);
        let result = create_replacement_groups_if_not_exists(
            &[("g2".to_owned(), Vec::new())].into_iter().collect(),
            &[("g2".to_owned(), "g1".to_owned())].into_iter().collect(),
        );
        init_manager(None);
        result.unwrap();
        assert_eq!(*manager.calls.lock().unwrap(), 2);
    }

    /// Go `TestIsUnsupportedError`.
    #[test]
    fn test_is_unsupported_error() {
        for (code, text) in [(404, "Not Found"), (405, "Method Not Allowed"), (501, "Not Implemented")] {
            assert!(is_unsupported_error(&pd_status_err(code, text)));
            let status = PdHttpError::Status { status_code: code, error: Box::new(PdHttpError::Message("test".to_owned())) };
            assert!(is_unsupported_error(&status));
        }
        for code in [500, 503] {
            let status =
                PdHttpError::Status { status_code: code, error: Box::new(PdHttpError::Message("Not Implemented".to_owned())) };
            assert!(!is_unsupported_error(&status));
        }
        assert!(!is_unsupported_error(&pd_status_err_with_body(404, "Not Found", PD_GROUP_NOT_FOUND_BODY)));
        // Without a PD response status the error may come from the transport,
        // so PD may still support the API.
        for message in [
            r#"Post "https://pd:2379/pd/api/v2/affinity-groups": Method Not Allowed"#,
            "proxyconnect tcp: 405 Method Not Allowed",
            "proxyconnect tcp: 501 Not Implemented",
            "404 page not found",
            "request pd http api failed with status: '500 Internal Server Error', body: 'unsupported internal state'",
            "request pd http api failed with status: '503 Service Unavailable', body: 'unsupported temporarily'",
            "unsupported codec error",
            "context deadline exceeded",
            "dial tcp 127.0.0.1:2379: connect: connection refused",
        ] {
            assert!(!is_unsupported_error(&PdHttpError::Message(message.to_owned())), "{message}");
        }
        for message in ["404 page not found", "affinity api unsupported", "mock service error"] {
            assert!(!is_unsupported_error(&pd_http_service_err(message)), "{message}");
        }
        for (code, text) in [(500, "Internal Server Error"), (503, "Service Unavailable"), (400, "Bad Request")] {
            assert!(!is_unsupported_error(&pd_status_err(code, text)));
        }
    }

    /// Go `TestGetGroupRanges`.
    #[test]
    fn test_get_group_ranges() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = STATE.lock().unwrap().take();
        let not_initialized = get_group_ranges(&["g".to_owned()]).unwrap_err().to_string();
        assert!(not_initialized.contains("not initialized"), "{not_initialized}");

        let client = Arc::new(MockPdClient::default());
        install(Arc::new(manager_over(&client)));
        let hex_range = serde_json::json!({"start_key": "61", "end_key": "62"});
        let rule = |id: &str, data| RegionLabelRule { id: format!("affinity_group/{id}"), data };
        let ids = ["ok", "absent", "empty", "bad_type", "bad_hex", "no_end"].map(str::to_owned);
        let rule_ids = ids.clone().map(|id| format!("affinity_group/{id}"));
        // Transient errors are retried.
        client.expect_label_rules(&rule_ids, Err(pd_status_err(503, "Service Unavailable")));
        client.expect_label_rules(
            &rule_ids,
            Ok(vec![
                rule("ok", serde_json::json!([hex_range])),
                rule("empty", serde_json::json!([])),
                rule("bad_type", serde_json::json!("x")),
                rule("bad_hex", serde_json::json!([{"start_key": "zz", "end_key": "62"}])),
                rule("no_end", serde_json::json!([hex_range, {"start_key": "61"}])),
            ]),
        );
        let expected: AffinityGroupRanges = [
            ("ok", Some(vec![range("a", "b")])),
            ("empty", Some(Vec::new())),
            ("bad_type", None),
            ("bad_hex", None),
            ("no_end", None),
        ]
        .map(|(id, ranges)| (id.to_owned(), ranges))
        .into();
        assert_eq!(get_group_ranges(&ids), Ok(expected));

        // A rejected request is not retried.
        client.expect_label_rules(&["affinity_group/g".to_owned()], Err(pd_status_err(400, "Bad Request")));
        let error = get_group_ranges(&["g".to_owned()]).unwrap_err();
        assert!(!is_retryable_group_error(&error), "{error}");
        assert!(!is_retryable_group_error(&PdHttpError::ApiNotSupported(Box::new(PdHttpError::Message("x".to_owned())))));

        client.assert_expectations();
        *STATE.lock().unwrap() = previous;
    }

    /// Go `TestStrictGetAffinityGroupsReportUnsupported` (8430b212fe5). Go's
    /// cancelled-context case has no counterpart: these PD calls take no
    /// context.
    #[test]
    fn test_strict_get_affinity_groups_report_unsupported() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = STATE.lock().unwrap().take();

        // Uninitialized package state fails closed for strict reads.
        assert_eq!(get_existing_groups(&[]), Ok(AffinityGroupStates::new()));
        let not_initialized = get_existing_groups(&["g1".to_owned()]).unwrap_err().to_string();
        assert!(not_initialized.contains("not initialized"), "{not_initialized}");
        let not_initialized = get_existing_groups_by_prefix("g").unwrap_err().to_string();
        assert!(not_initialized.contains("not initialized"), "{not_initialized}");

        // Strict reads route through the manager even without a PD client,
        // fail fast on 404/405/501 without retrying, and tell PD's
        // group-not-found from an unsupported endpoint.
        let client = Arc::new(MockPdClient::default());
        install(Arc::new(manager_over(&client)));
        let g1 = vec!["g1".to_owned()];
        for (code, text) in [(404, "Not Found"), (405, "Method Not Allowed"), (501, "Not Implemented")] {
            client.expect_get(&["g1"], Err(pd_status_err(code, text)));
            client.expect_get(&["g1"], Err(pd_status_err(code, text)));
            assert_eq!(get_groups(&g1), Ok(AffinityGroupStates::new()));
            assert!(matches!(get_existing_groups(&g1), Err(PdHttpError::ApiNotSupported(_))));

            client.expect_by_prefix("g", Err(pd_status_err(code, text)));
            client.expect_by_prefix("g", Err(pd_status_err(code, text)));
            assert_eq!(get_groups_by_prefix("g"), Ok(AffinityGroupStates::new()));
            assert!(matches!(get_existing_groups_by_prefix("g"), Err(PdHttpError::ApiNotSupported(_))));
        }

        client.expect_get(&["g1"], Err(pd_status_err_with_body(404, "Not Found", PD_GROUP_NOT_FOUND_BODY)));
        let error = get_existing_groups(&g1).unwrap_err();
        assert!(!matches!(error, PdHttpError::ApiNotSupported(_)), "{error}");

        // Transient 5xx / network errors retry and recover.
        let expected = states(&["g1"]);
        init_manager(Some(Arc::clone(&client) as Arc<dyn PdAffinityClient>));
        client.expect_get(&["g1"], Err(pd_status_err(503, "Service Unavailable")));
        client.expect_get(&["g1"], Err(PdHttpError::Message("connection reset".to_owned())));
        client.expect_get(&["g1"], Ok(expected.clone()));
        assert_eq!(get_existing_groups(&g1), Ok(expected.clone()));

        client.expect_by_prefix("g", Err(pd_status_err(503, "Service Unavailable")));
        client.expect_by_prefix("g", Err(PdHttpError::Message("connection reset".to_owned())));
        client.expect_by_prefix("g", Ok(expected.clone()));
        assert_eq!(get_existing_groups_by_prefix("g"), Ok(expected.clone()));

        // Exhausting MAX_RETRY_TIMES fails closed on persistent 503s.
        for _ in 0..=MAX_RETRY_TIMES {
            client.expect_get(&["g_exhaust"], Err(pd_status_err(503, "Service Unavailable")));
        }
        let error = get_existing_groups(&["g_exhaust".to_owned()]).unwrap_err().to_string();
        assert!(error.contains("503"), "{error}");
        for _ in 0..=MAX_RETRY_TIMES {
            client.expect_by_prefix("g_exhaust", Err(pd_status_err(503, "Service Unavailable")));
        }
        let error = get_existing_groups_by_prefix("g_exhaust").unwrap_err().to_string();
        assert!(error.contains("503"), "{error}");

        // Multi-batch strict reads still fail fast with ApiNotSupported when
        // a later batch hits an unsupported endpoint.
        let many_ids: Vec<String> = (0..=MAX_AFFINITY_GROUP_IDS_COUNT).map(|i| format!("g{i:03}")).collect();
        let first: Vec<&str> = many_ids[..MAX_AFFINITY_GROUP_IDS_COUNT].iter().map(String::as_str).collect();
        let rest: Vec<&str> = many_ids[MAX_AFFINITY_GROUP_IDS_COUNT..].iter().map(String::as_str).collect();
        client.expect_get(&first, Ok(states(&[first[0]])));
        client.expect_get(&rest, Err(pd_status_err(501, "Not Implemented")));
        assert!(matches!(get_existing_groups(&many_ids), Err(PdHttpError::ApiNotSupported(_))));

        client.assert_expectations();
        *STATE.lock().unwrap() = previous;
    }
}
