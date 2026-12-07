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
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

/// Go `maxRetryTimes`: the retries for affinity group operations.
const MAX_RETRY_TIMES: usize = 3;
/// Go `retryInterval`: the sleep before the next retry.
const RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Go `maxAffinityGroupIDsQueryLen`: the URI budget for an `ids` query
/// before falling back to full-scan filtering.
const MAX_AFFINITY_GROUP_IDS_QUERY_LEN: usize = 4096;
/// Go `maxAffinityGroupIDsCount`.
const MAX_AFFINITY_GROUP_IDS_COUNT: usize = 100;

/// Go `pdhttp.AffinityGroupKeyRange`.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AffinityGroupKeyRange {
    /// Go `StartKey`, JSON-encoded as base64 like every Go `[]byte`.
    #[serde(with = "base64_bytes")]
    pub start_key: Vec<u8>,
    /// Go `EndKey`.
    #[serde(with = "base64_bytes")]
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

mod base64_bytes {
    use base64::Engine as _;

    pub(super) fn serialize<S: serde::Serializer>(
        bytes: &[u8],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let text: Option<String> = serde::Deserialize::deserialize(deserializer)?;
        text.map_or(Ok(Vec::new()), |text| {
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(serde::de::Error::custom)
        })
    }
}

/// Affinity groups keyed by id, Go's `map[string][]AffinityGroupKeyRange`.
pub type AffinityGroups = BTreeMap<String, Vec<AffinityGroupKeyRange>>;
/// Group states keyed by id, Go's `map[string]*AffinityGroupState`.
pub type AffinityGroupStates = HashMap<String, AffinityGroupState>;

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
    /// Go `affinityGroupCreateConflict`: the fallback POST's conflict, which
    /// the retry treats as retryable.
    CreateConflict(Box<PdHttpError>),
}

impl PdHttpError {
    /// Go `errors.Is(err, target)` through the wrappers.
    #[must_use]
    pub fn is(&self, target: &Self) -> bool {
        self == target
            || match self {
                Self::Status { error, .. } | Self::CreateConflict(error) => error.is(target),
                Self::Message(_) | Self::Coded { .. } => false,
            }
    }
}

impl std::fmt::Display for PdHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(message) | Self::Coded { message, .. } => f.write_str(message),
            Self::Status { error, .. } | Self::CreateConflict(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for PdHttpError {}

/// The subset of Go's `pdhttp.Client` this package calls.
pub trait PdAffinityClient: Send + Sync {
    /// Go `CreateAffinityGroups(ctx, groups, opts...)`; `skip_exist_check` is
    /// `pdhttp.WithSkipExistCheck()`.
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        skip_exist_check: bool,
    ) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetAffinityGroups(ctx, ids)`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `GetAllAffinityGroups(ctx)`.
    fn get_all_affinity_groups(&self) -> Result<AffinityGroupStates, PdHttpError>;
    /// Go `BatchDeleteAffinityGroups(ctx, ids, force)`.
    fn batch_delete_affinity_groups(&self, ids: &[String], force: bool) -> Result<(), PdHttpError>;
}

/// Go `Manager`: affinity groups held by PD.
pub trait Manager: Send + Sync {
    /// Go `CreateAffinityGroupsIfNotExists`.
    fn create_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
    ) -> Result<(), PdHttpError>;
    /// Go `DeleteAffinityGroups`.
    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError>;
    /// Go `GetAffinityGroups`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError>;
}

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

    /// Go `createAffinityGroupsIfNotExistsByFiltering`: creates the groups PD
    /// has no valid state for; a conflict rechecks them, and a group still
    /// invalid is a retryable `affinityGroupCreateConflict`.
    fn create_affinity_groups_if_not_exists_by_filtering(
        &self,
        groups: &AffinityGroups,
    ) -> Result<(), PdHttpError> {
        // The map is ordered, so the ids are already Go's `sort.Strings`.
        let group_ids: Vec<String> = groups.keys().cloned().collect();
        let existing = self.get_affinity_groups(&group_ids)?;
        let to_create: AffinityGroups = groups
            .iter()
            .filter(|(id, _)| !is_valid_affinity_group_state(id, existing.get(*id)))
            .map(|(id, ranges)| (id.clone(), ranges.clone()))
            .collect();
        if to_create.is_empty() {
            return Ok(());
        }
        match self.client.create_affinity_groups(&to_create, false) {
            Err(error) if is_pd_http_status_error(&error, 409) => {
                // Another caller may have created the missing groups since
                // the lookup. Recheck even on the last attempt. If the
                // scheduling service's view still lags, the caller retries
                // within the existing budget.
                let existing = self.get_affinity_groups(&group_ids)?;
                if group_ids.iter().any(|id| !is_valid_affinity_group_state(id, existing.get(id))) {
                    return Err(PdHttpError::CreateConflict(Box::new(error)));
                }
                Ok(())
            }
            Err(error) => Err(error),
            Ok(states) => validate_created_affinity_groups(&to_create, &states),
        }
    }

    /// Go `getAffinityGroupsByScanningAll`: an older PD that serves no
    /// affinity GETs (404) keeps the states fetched so far, so SHOW AFFINITY
    /// can still report them.
    fn get_affinity_groups_by_scanning_all(
        &self,
        ids: &[String],
        partial: Option<&AffinityGroupStates>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        match self.client.get_all_affinity_groups() {
            Ok(all) => Ok(filter_affinity_groups(&all, ids)),
            Err(error) if is_pd_http_status_error(&error, 404) => Ok(partial.cloned().unwrap_or_default()),
            Err(error) => Err(error),
        }
    }
}

impl Manager for PdManager {
    /// Go: `skip_exist_check` first, validating the returned state of every
    /// group; on a conflict, looks up the existing groups and accepts them
    /// only if they have key ranges.
    fn create_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
    ) -> Result<(), PdHttpError> {
        if groups.is_empty() {
            return Ok(());
        }
        match self.client.create_affinity_groups(groups, true) {
            Ok(states) => validate_created_affinity_groups(groups, &states),
            Err(error) if is_pd_http_status_error(&error, 409) => {
                self.create_affinity_groups_if_not_exists_by_filtering(groups)
            }
            Err(error) => Err(error),
        }
    }

    /// Go: force-deletes the groups. It succeeds if the groups are already
    /// absent (PD ignores missing ids for a forced batch delete) or the PD
    /// version lacks the affinity endpoint (404).
    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError> {
        if ids.is_empty() {
            return Ok(());
        }
        match self.client.batch_delete_affinity_groups(ids, true) {
            Err(error) if is_pd_http_status_error(&error, 404) => Ok(()),
            result => result,
        }
    }

    /// Go `pdManager.GetAffinityGroups`: the unique ids in batches, each
    /// under `MAX_AFFINITY_GROUP_IDS_COUNT` ids and the URI budget; an id
    /// that alone exceeds the budget, or a PD that rejects the `ids` query,
    /// falls back to scanning all groups.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        if ids.is_empty() {
            return Ok(AffinityGroupStates::new());
        }
        let mut unique_ids: Vec<String> = Vec::with_capacity(ids.len());
        let mut id_indexes: HashMap<&str, usize> = HashMap::with_capacity(ids.len());
        for id in ids {
            if id_indexes.contains_key(id.as_str()) {
                continue;
            }
            if affinity_group_ids_escaped_query_len(std::slice::from_ref(id)) > MAX_AFFINITY_GROUP_IDS_QUERY_LEN {
                return self.get_affinity_groups_by_scanning_all(ids, None);
            }
            id_indexes.insert(id.as_str(), unique_ids.len());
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
            let groups = match self.client.get_affinity_groups(&unique_ids[start..end]) {
                Ok(groups) => groups,
                Err(error) if should_fallback_get_affinity_groups(&error) => {
                    return self.get_affinity_groups_by_scanning_all(&unique_ids, Some(&result));
                }
                Err(error) => return Err(error),
            };
            for (id, group) in &groups {
                match id_indexes.get(id.as_str()) {
                    Some(&index) if (start..end).contains(&index) => {
                        result.insert(id.clone(), group.clone());
                    }
                    // Older PD versions ignore ids and return all groups:
                    // reuse that response for the whole lookup.
                    _ => return Ok(filter_affinity_groups(&groups, &unique_ids)),
                }
            }
            start = end;
        }
        Ok(result)
    }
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

/// Go `shouldFallbackGetAffinityGroups`.
fn should_fallback_get_affinity_groups(error: &PdHttpError) -> bool {
    is_pd_http_status_error(error, 400)
        || is_pd_http_status_error(error, 404)
        || is_pd_http_status_error(error, 414)
        || is_pd_http_service_error_without_status(error)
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
        PdHttpError::CreateConflict(error) => extract_pd_http_status_code(error),
        // A `*errors.Error`'s text starts with its `[class:code]`.
        PdHttpError::Coded { .. } => None,
        PdHttpError::Message(message) => {
            let status = message.strip_prefix(STATUS_PREFIX)?;
            let end = status.bytes().take_while(u8::is_ascii_digit).count();
            status[..end].parse().ok()
        }
    }
}

/// Go `isPDHTTPServiceErrorWithoutStatus`: TiDB's injected PD response
/// handler answers `ErrHTTPServiceError` without the HTTP status, so it is
/// treated as the compatibility case.
fn is_pd_http_service_error_without_status(error: &PdHttpError) -> bool {
    if extract_pd_http_status_code(error).is_some() {
        return false;
    }
    matches!(
        error,
        PdHttpError::Coded { code, .. }
            if *code == tidb_errno::errcode::ErrHTTPServiceError
    )
}

/// Go `filterAffinityGroups`: the requested ids PD answered, each once.
fn filter_affinity_groups(groups: &AffinityGroupStates, ids: &[String]) -> AffinityGroupStates {
    let mut result = AffinityGroupStates::with_capacity(ids.len());
    let mut seen = BTreeSet::new();
    for id in ids {
        if !seen.insert(id) {
            continue;
        }
        if let Some(group) = groups.get(id) {
            result.insert(id.clone(), group.clone());
        }
    }
    result
}

/// Go `mockManager`: groups held in memory, for a store without PD.
#[derive(Default)]
pub struct MockManager {
    groups: RwLock<AffinityGroupStates>,
}

impl MockManager {
    /// Go `NewMockManager`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Manager for MockManager {
    /// Go: idempotent, only the groups not already held are created.
    fn create_affinity_groups_if_not_exists(
        &self,
        groups: &AffinityGroups,
    ) -> Result<(), PdHttpError> {
        if groups.is_empty() {
            return Ok(());
        }
        let mut held = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        for (id, ranges) in groups {
            held.entry(id.clone())
                .or_insert_with(|| AffinityGroupState {
                    group: AffinityGroup {
                        id: id.clone(),
                        ..AffinityGroup::default()
                    },
                    range_count: ranges.len() as i64,
                    ..AffinityGroupState::default()
                });
        }
        Ok(())
    }

    fn delete_affinity_groups(&self, ids: &[String]) -> Result<(), PdHttpError> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut held = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        for id in ids {
            held.remove(id);
        }
        Ok(())
    }

    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        let held = self.groups.read().unwrap_or_else(PoisonError::into_inner);
        Ok(ids
            .iter()
            .filter_map(|id| held.get(id).map(|state| (id.clone(), state.clone())))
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
                std::thread::sleep(RETRY_INTERVAL);
                attempt += 1;
            }
        }
    }
}

/// Go `isRetryableError`: the fallback POST's conflict, an error without
/// an HTTP status, or a 5xx.
fn is_retryable_error(error: &PdHttpError) -> bool {
    matches!(error, PdHttpError::CreateConflict(_)) || extract_pd_http_status_code(error).is_none_or(|code| code >= 500)
}

/// Go `DeleteGroups`: removes the groups with `force=true`.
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
                std::thread::sleep(RETRY_INTERVAL);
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

/// Go `GetGroupStates`: the requested groups' states from PD for SHOW
/// AFFINITY, with the DDL lookups' compatibility fallbacks; none without a
/// PD client.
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
    //! Go `manager_test.go`.

    use super::*;
    use std::collections::VecDeque;

    /// Go `mockPDClient`: each call pops the next scripted answer for its
    /// method and records its arguments.
    #[derive(Default)]
    struct MockPdClient {
        create: Mutex<VecDeque<(AffinityGroups, bool, Result<AffinityGroupStates, PdHttpError>)>>,
        delete: Mutex<VecDeque<(Vec<String>, Result<(), PdHttpError>)>>,
        get: Mutex<VecDeque<(Vec<String>, Result<AffinityGroupStates, PdHttpError>)>>,
        get_all: Mutex<VecDeque<Result<AffinityGroupStates, PdHttpError>>>,
    }

    impl MockPdClient {
        fn expect_create(
            &self,
            groups: AffinityGroups,
            skip_exist_check: bool,
            answer: Result<AffinityGroupStates, PdHttpError>,
        ) {
            self.create
                .lock()
                .unwrap()
                .push_back((groups, skip_exist_check, answer));
        }

        fn expect_get(&self, ids: &[&str], answer: Result<AffinityGroupStates, PdHttpError>) {
            self.get
                .lock()
                .unwrap()
                .push_back((ids.iter().map(|id| (*id).to_owned()).collect(), answer));
        }

        fn expect_get_all(&self, answer: Result<AffinityGroupStates, PdHttpError>) {
            self.get_all.lock().unwrap().push_back(answer);
        }

        fn expect_delete(&self, ids: &[&str], answer: Result<(), PdHttpError>) {
            self.delete
                .lock()
                .unwrap()
                .push_back((ids.iter().map(|id| (*id).to_owned()).collect(), answer));
        }

        /// Go `AssertExpectations`: every scripted call happened.
        fn assert_expectations(&self) {
            assert!(
                self.create.lock().unwrap().is_empty(),
                "CreateAffinityGroups"
            );
            assert!(self.get.lock().unwrap().is_empty(), "GetAffinityGroups");
            assert!(
                self.get_all.lock().unwrap().is_empty(),
                "GetAllAffinityGroups"
            );
            assert!(self.delete.lock().unwrap().is_empty(), "BatchDeleteAffinityGroups");
        }
    }

    impl PdAffinityClient for MockPdClient {
        fn create_affinity_groups(
            &self,
            groups: &AffinityGroups,
            skip_exist_check: bool,
        ) -> Result<AffinityGroupStates, PdHttpError> {
            let (expected, expected_skip, answer) = self
                .create
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected CreateAffinityGroups call");
            assert_eq!(groups, &expected);
            assert_eq!(skip_exist_check, expected_skip);
            answer
        }

        fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
            let (expected, answer) = self
                .get
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected GetAffinityGroups call");
            assert_eq!(ids, expected.as_slice());
            answer
        }

        fn get_all_affinity_groups(&self) -> Result<AffinityGroupStates, PdHttpError> {
            self.get_all
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected GetAllAffinityGroups call")
        }

        fn batch_delete_affinity_groups(
            &self,
            ids: &[String],
            force: bool,
        ) -> Result<(), PdHttpError> {
            let (expected, answer) = self
                .delete
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected BatchDeleteAffinityGroups call");
            assert_eq!(ids, expected.as_slice());
            assert!(force);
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
        ids.iter()
            .map(|id| ((*id).to_owned(), affinity_group_state(id)))
            .collect()
    }

    /// Go `pdStatusErr`.
    fn pd_status_err(status_code: u16, text: &str) -> PdHttpError {
        PdHttpError::Message(format!(
            "request pd http api failed with status: '{status_code} {text}', body: 'test'"
        ))
    }

    /// Go `pdHTTPServiceErr`.
    fn pd_http_service_err(message: &str) -> PdHttpError {
        PdHttpError::Coded {
            code: tidb_errno::errcode::ErrHTTPServiceError,
            message: format!("HTTP request failed with status {message}"),
        }
    }

    fn manager_over(client: &Arc<MockPdClient>) -> PdManager {
        PdManager::new(Arc::clone(client) as Arc<dyn PdAffinityClient>)
    }

    #[test]
    fn create_affinity_groups_if_not_exists_use_skip_exist_check() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        let groups = groups(&[("g1", range("a", "b"))]);
        client.expect_create(groups.clone(), true, Ok(states(&["g1"])));
        manager
            .create_affinity_groups_if_not_exists(&groups)
            .unwrap();
        client.assert_expectations();
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsFallbackWhenSkipExistRejected`.
    #[test]
    fn create_affinity_groups_if_not_exists_fallback_when_skip_exist_rejected() {
        create_groups_if_not_exists_rechecks_single_group_conflict();

        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        let groups = groups(&[("g1", range("a", "b")), ("g2", range("c", "d"))]);
        client.expect_create(groups.clone(), true, Err(pd_status_err(409, "Conflict")));
        client.expect_get(&["g1", "g2"], Ok(states(&["g1"])));
        client.expect_create(
            [("g2".to_owned(), groups["g2"].clone())]
                .into_iter()
                .collect(),
            false,
            Ok(states(&["g2"])),
        );
        manager
            .create_affinity_groups_if_not_exists(&groups)
            .unwrap();
        client.assert_expectations();
    }

    /// Serializes the tests that install the package-level manager.
    static PACKAGE_MANAGER: Mutex<()> = Mutex::new(());

    /// Go `testCreateGroupsIfNotExistsRechecksSingleGroupConflict`.
    fn create_groups_if_not_exists_rechecks_single_group_conflict() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let conflict = pd_status_err(409, "Conflict");
        let groups = groups(&[("g1", range("a", "b"))]);
        for (name, range_count, attempts) in [("positive range count", 1, 1), ("zero range count", 0, MAX_RETRY_TIMES + 1)] {
            let client = Arc::new(MockPdClient::default());
            init_manager(Some(Arc::clone(&client) as Arc<dyn PdAffinityClient>));
            let mut state = affinity_group_state("g1");
            state.range_count = range_count;
            let states: AffinityGroupStates = [("g1".to_owned(), state)].into_iter().collect();
            for _ in 0..attempts {
                client.expect_create(groups.clone(), true, Err(conflict.clone()));
                client.expect_get(&["g1"], Ok(states.clone()));
                if range_count > 0 {
                    continue;
                }
                client.expect_create(groups.clone(), false, Err(conflict.clone()));
                client.expect_get(&["g1"], Ok(states.clone()));
            }
            let result = create_groups_if_not_exists(&groups);
            init_manager(None);
            if range_count > 0 {
                result.unwrap();
            } else {
                assert!(result.unwrap_err().is(&conflict), "{name}");
            }
            client.assert_expectations();
        }
    }

    /// Go `TestCreateGroupsIfNotExistsRechecksBatchConflict`.
    #[test]
    fn create_groups_if_not_exists_rechecks_batch_conflict() {
        let _serial = PACKAGE_MANAGER.lock().unwrap_or_else(PoisonError::into_inner);
        let conflict = pd_status_err(409, "Conflict");
        let groups = groups(&[("g1", range("a", "b")), ("g2", range("c", "d")), ("g3", range("e", "f"))]);
        let ids = ["g1", "g2", "g3"];
        let first = states(&["g1"]);
        let first_two = states(&["g1", "g2"]);
        let all = states(&["g1", "g2", "g3"]);
        let missing: AffinityGroups = groups.iter().filter(|(id, _)| *id != "g1").map(|(id, r)| (id.clone(), r.clone())).collect();
        let remaining: AffinityGroups = [("g3".to_owned(), groups["g3"].clone())].into_iter().collect();
        for (name, conflicts, final_read, want_err) in [
            ("all created concurrently", 1, &all, false),
            ("watcher catches up and one group still needs creation", 1, &first, false),
            ("final read sees all groups", MAX_RETRY_TIMES + 1, &all, false),
            ("watcher still stale after final conflict", MAX_RETRY_TIMES + 1, &first, true),
        ] {
            let client = Arc::new(MockPdClient::default());
            init_manager(Some(Arc::clone(&client) as Arc<dyn PdAffinityClient>));
            for i in 0..conflicts {
                let read = if i == conflicts - 1 { final_read } else { &first };
                client.expect_create(groups.clone(), true, Err(conflict.clone()));
                client.expect_get(&ids, Ok(first.clone()));
                client.expect_create(missing.clone(), false, Err(conflict.clone()));
                client.expect_get(&ids, Ok(read.clone()));
            }
            if conflicts == 1 && final_read.len() != groups.len() {
                client.expect_create(groups.clone(), true, Err(conflict.clone()));
                client.expect_get(&ids, Ok(first_two.clone()));
                client.expect_create(remaining.clone(), false, Ok(states(&["g3"])));
            }
            let result = create_groups_if_not_exists(&groups);
            init_manager(None);
            if want_err {
                assert!(result.unwrap_err().is(&conflict), "{name}");
            } else {
                result.unwrap_or_else(|error| panic!("{name}: {error}"));
            }
            client.assert_expectations();
        }
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsDoNotFallbackForNonCompatibilityError`.
    #[test]
    fn create_affinity_groups_if_not_exists_do_not_fallback_for_non_compatibility_error() {
        for (name, test_err) in [
            ("range conflict", pd_status_err(400, "Bad Request")),
            ("no HTTP status", pd_http_service_err("mock service error")),
            ("PD error text in service body", pd_http_service_err(&pd_status_err(409, "Conflict").to_string())),
            ("internal server error", pd_status_err(500, "Internal Server Error")),
        ] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
            let groups = groups(&[("g1", range("a", "b"))]);
            client.expect_create(groups.clone(), true, Err(test_err.clone()));
            assert_eq!(manager.create_affinity_groups_if_not_exists(&groups), Err(test_err), "{name}");
            // No GetAffinityGroups: the mock panics on an unscripted call.
            client.assert_expectations();
        }
    }

    /// Go `TestCreateAffinityGroupsIfNotExistsRejectsIncompleteResponse`.
    #[test]
    fn create_affinity_groups_if_not_exists_rejects_incomplete_response() {
        let groups = groups(&[("g1", range("a", "b")), ("g2", range("c", "d"))]);
        let mut wrong_id = affinity_group_state("other");
        wrong_id.range_count = 1;
        for (name, state) in [
            ("missing", None),
            ("zero value", Some(AffinityGroupState::default())),
            ("wrong ID", Some(wrong_id)),
            ("no ranges", Some(AffinityGroupState { group: AffinityGroup { id: "g2".to_owned(), ..AffinityGroup::default() }, ..AffinityGroupState::default() })),
        ] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
            let mut response = states(&["g1"]);
            if let Some(state) = state {
                response.insert("g2".to_owned(), state);
            }
            client.expect_create(groups.clone(), true, Ok(response));
            let error = manager.create_affinity_groups_if_not_exists(&groups).unwrap_err();
            assert!(error.to_string().contains("g2"), "{name}: {error}");
            client.assert_expectations();
        }
    }

    /// Go `TestDeleteAffinityGroups`.
    #[test]
    fn delete_affinity_groups_tolerates_absent_endpoint() {
        for (name, error, want_err) in [
            ("already absent", None, false),
            ("unsupported endpoint", Some(pd_status_err(404, "Not Found")), false),
            ("service unavailable", Some(pd_status_err(503, "Service Unavailable")), true),
        ] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
            client.expect_delete(&["g1"], error.clone().map_or(Ok(()), Err));
            let result = manager.delete_affinity_groups(&["g1".to_owned()]);
            if want_err {
                assert_eq!(result, Err(error.unwrap()), "{name}");
            } else {
                assert_eq!(result, Ok(()), "{name}");
            }
            client.assert_expectations();
        }
    }

    #[test]
    fn get_affinity_groups_filter_direct_response() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_get(&["g1", "g2"], Ok(states(&["g1", "g2", "g3"])));
        let result = manager
            .get_affinity_groups(&["g1".to_owned(), "g2".to_owned()])
            .unwrap();
        assert_eq!(result.len(), 2);
        assert!(result.contains_key("g1"));
        assert!(result.contains_key("g2"));
        assert!(!result.contains_key("g3"));
        client.assert_expectations();
    }

    #[test]
    fn get_affinity_groups_fallback_by_escaped_query_len() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        let id = "/".repeat(1365);
        let mut all = states(&["other"]);
        all.insert(id.clone(), affinity_group_state(&id));
        client.expect_get_all(Ok(all));
        let result = manager.get_affinity_groups(&["short".to_owned(), id.clone()]).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result.contains_key(&id));
        client.assert_expectations();
    }

    #[test]
    fn get_affinity_groups_fallback_when_ids_query_unsupported() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_get(&["g1"], Err(pd_status_err(400, "Bad Request")));
        client.expect_get_all(Ok(states(&["g1", "g2"])));
        let result = manager.get_affinity_groups(&["g1".to_owned()]).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result.contains_key("g1"));
        assert!(!result.contains_key("g2"));
        client.assert_expectations();
    }

    #[test]
    fn get_affinity_groups_fallback_for_http_service_error() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_get(&["g1"], Err(pd_http_service_err("mock service error")));
        client.expect_get_all(Ok(states(&["g1", "g2"])));
        let result = manager.get_affinity_groups(&["g1".to_owned()]).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result.contains_key("g1"));
        assert!(!result.contains_key("g2"));
        client.assert_expectations();
    }

    #[test]
    fn affinity_group_ids_escaped_query_len_boundary() {
        assert_eq!(
            affinity_group_ids_escaped_query_len(&["/".repeat(1364)]),
            MAX_AFFINITY_GROUP_IDS_QUERY_LEN
        );
        assert_eq!(
            affinity_group_ids_escaped_query_len(&["/".repeat(1365)]),
            MAX_AFFINITY_GROUP_IDS_QUERY_LEN + 3
        );
    }

    #[test]
    /// Go `TestGetAffinityGroupsBatchQueryBoundary`.
    fn get_affinity_groups_batch_query_boundary() {
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        let ids = ["/".repeat(1364), "other".to_owned()];
        for id in &ids {
            client.expect_get(&[id.as_str()], Ok(states(&[id.as_str()])));
        }
        let result = manager.get_affinity_groups(&ids).unwrap();
        assert_eq!(result, states(&[ids[0].as_str(), ids[1].as_str()]));
        client.assert_expectations();
    }

    /// Go `TestGetAffinityGroupsBatches`.
    #[test]
    fn get_affinity_groups_batches() {
        for (name, count, suffix, batch_sizes) in [
            ("ID count and duplicates", 250, String::new(), vec![100, 100, 50]),
            ("escaped query bytes", 30, "/".repeat(200), vec![6, 6, 6, 6, 6]),
        ] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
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
            let result = manager.get_affinity_groups(&ids).unwrap();
            assert_eq!(result, expected, "{name}");
            assert_eq!(ids, original, "{name}");
            client.assert_expectations();
        }
    }

    /// Go `TestGetAffinityGroupsBatchesCompatibility`.
    #[test]
    fn get_affinity_groups_batches_compatibility() {
        let ids: Vec<String> = (0..250).map(|i| format!("g{i:03}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let mut all_groups = states(&refs);
        all_groups.insert("unrequested".to_owned(), affinity_group_state("unrequested"));
        let expected = filter_affinity_groups(&all_groups, &ids);

        // An unsupported query on a later batch.
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_get(&refs[..100], Ok(filter_affinity_groups(&all_groups, &ids[..100])));
        client.expect_get(&refs[100..200], Err(pd_status_err(400, "Bad Request")));
        client.expect_get_all(Ok(all_groups.clone()));
        assert_eq!(manager.get_affinity_groups(&ids).unwrap(), expected);
        client.assert_expectations();

        // PD ignores the query, with or without unrequested groups.
        for response in [all_groups.clone(), expected.clone()] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
            client.expect_get(&refs[..100], Ok(response));
            assert_eq!(manager.get_affinity_groups(&ids).unwrap(), expected);
            client.assert_expectations();
        }

        let second_batch_id = ids[MAX_AFFINITY_GROUP_IDS_COUNT].clone();
        let mut ids0_two_ranges = all_groups[&ids[0]].clone();
        ids0_two_ranges.range_count = 2;
        for (name, first_read, scan, expected) in [
            ("first batch and full scan return 404", false, Err(pd_status_err(404, "Not Found")), AffinityGroupStates::new()),
            (
                "later batch and full scan return 404",
                true,
                Err(pd_status_err(404, "Not Found")),
                filter_affinity_groups(&all_groups, &ids[..2]),
            ),
            (
                "full scan replaces partial results and drops deleted groups",
                true,
                Ok([
                    (ids[0].clone(), ids0_two_ranges.clone()),
                    (second_batch_id.clone(), all_groups[&second_batch_id].clone()),
                    ("unrequested".to_owned(), all_groups["unrequested"].clone()),
                ]
                .into_iter()
                .collect()),
                [(ids[0].clone(), ids0_two_ranges.clone()), (second_batch_id.clone(), all_groups[&second_batch_id].clone())]
                    .into_iter()
                    .collect(),
            ),
        ] {
            let client = Arc::new(MockPdClient::default());
            let manager = manager_over(&client);
            let mut start = 0;
            if first_read {
                client.expect_get(&refs[..100], Ok(filter_affinity_groups(&all_groups, &ids[..2])));
                start = 100;
            }
            client.expect_get(&refs[start..start + 100], Err(pd_status_err(404, "Not Found")));
            client.expect_get_all(scan);
            assert_eq!(manager.get_affinity_groups(&ids).unwrap(), expected, "{name}");
            client.assert_expectations();
        }

        // A non-compatibility error on a later batch.
        let client = Arc::new(MockPdClient::default());
        let manager = manager_over(&client);
        client.expect_get(&refs[..100], Ok(filter_affinity_groups(&all_groups, &ids[..100])));
        client.expect_get(&refs[100..200], Err(PdHttpError::Message("context canceled".to_owned())));
        assert_eq!(
            manager.get_affinity_groups(&ids),
            Err(PdHttpError::Message("context canceled".to_owned()))
        );
        client.assert_expectations();
    }

    #[test]
    fn is_pd_http_status_error_match_by_code_only() {
        let error = PdHttpError::Message(
            "request pd http api failed with status: '400 UnknownText', body: 'test'".to_owned(),
        );
        assert!(is_pd_http_status_error(&error, 400));
        assert!(!is_pd_http_status_error(&error, 409));
    }

    #[test]
    fn mock_manager_creates_idempotently_and_deletes() {
        let manager = MockManager::new();
        let first = groups(&[("g1", range("a", "b"))]);
        manager
            .create_affinity_groups_if_not_exists(&first)
            .unwrap();
        let mut again = first.clone();
        again.get_mut("g1").unwrap().push(range("c", "d"));
        manager
            .create_affinity_groups_if_not_exists(&again)
            .unwrap();
        let held = manager.get_affinity_groups(&["g1".to_owned()]).unwrap();
        assert_eq!(held["g1"].range_count, 1);
        manager.delete_affinity_groups(&["g1".to_owned()]).unwrap();
        assert!(manager
            .get_affinity_groups(&["g1".to_owned()])
            .unwrap()
            .is_empty());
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

    impl Manager for RetryAffinityManager {
        fn create_affinity_groups_if_not_exists(&self, _: &AffinityGroups) -> Result<(), PdHttpError> {
            self.delete_affinity_groups(&[])
        }
        fn delete_affinity_groups(&self, _: &[String]) -> Result<(), PdHttpError> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            match self.errs.get(*calls - 1) {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }
        fn get_affinity_groups(&self, _: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
            Ok(AffinityGroupStates::new())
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
            ("retry_limit", vec![pd_status_err(503, "Service Unavailable"); 4], MAX_RETRY_TIMES + 1),
        ] {
            let manager = Arc::new(RetryAffinityManager {
                errs: errs.clone(),
                calls: Mutex::new(0),
            });
            *STATE.lock().unwrap() = Some(PackageState {
                manager: Arc::clone(&manager) as Arc<dyn Manager>,
                pd_client: None,
            });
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
}
