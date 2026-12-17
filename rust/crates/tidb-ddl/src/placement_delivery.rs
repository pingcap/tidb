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

//! Sending placement rule bundles to PD.
//!
//! boundary: PD's HTTP API, which is where placement rules live. Go reaches
//! it through `github.com/tikv/pd/client/http` --
//! `PDPlacementManager.PutRuleBundles` calls `SetPlacementRuleBundles`
//! (`pkg/domain/infosync/placement_manager.go:66`) on the info syncer's
//! derivation of the store's PD HTTP client -- and this module calls the
//! same client-rust port of it (`tikv_client::pd_http`).
//!
//! The bundle JSON needs no wire type of its own: [`tidb_placement::Bundle`]
//! already serialises to PD's four fields -- `group_id`, `group_index`,
//! `group_override`, `rules` -- which is why Go can cast it to
//! `*pd.GroupBundle`; the cast here goes through that JSON.

use std::time::Duration;

use tidb_placement::Bundle;
use tikv_client::pd_http;

/// Why a bundle delivery did not happen.
#[derive(Debug)]
pub enum PlacementDeliveryError {
    /// The bundles could not be encoded.
    Encode(String),
    /// The PD HTTP request failed: it could not be sent, PD answered with a
    /// status other than success (the error carries PD's body, which is what
    /// PD puts its own diagnostic in), or it ran past its deadline.
    Request(String),
    /// A runtime could not be started to drive the request.
    Runtime(String),
}

impl std::fmt::Display for PlacementDeliveryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Encode(detail) => write!(formatter, "encoding placement bundles: {detail}"),
            Self::Request(detail) => write!(formatter, "sending placement bundles: {detail}"),
            Self::Runtime(detail) => write!(formatter, "placement delivery runtime: {detail}"),
        }
    }
}

// One request on the store runtime, bounded by the caller's deadline (the
// timer is created inside the runtime).
fn request_pd<T: Send>(
    timeout: Duration,
    request: impl std::future::Future<Output = tikv_client::Result<T>> + Send,
) -> Result<T, PlacementDeliveryError> {
    tidb_kv::driver::tikv_store::block_on_store_runtime(async move {
        tokio::time::timeout(timeout, request).await
    })
    .map_err(PlacementDeliveryError::Runtime)?
    .map_err(|_| PlacementDeliveryError::Request("PD HTTP request timed out".to_owned()))?
    .map_err(|error| PlacementDeliveryError::Request(error.to_string()))
}

/// Go `PDPlacementManager.PutRuleBundles`: POSTs every bundle to PD through
/// `SetPlacementRuleBundles(ctx, bundles, true)`, on the info syncer's
/// derivation of the store's PD HTTP client `pd_http_client`, keyed and
/// ranged by the keyspace of the store's `codec`
/// ([`tidb_domain_infosync::placement_manager::encode_bundle`]).
///
/// Go sends `partial=true`, which means the named groups are replaced and
/// groups this request does not mention are left alone. `partial=false` would
/// drop every rule PD holds that is not in this payload, which for a single
/// table's change would erase the placement of every OTHER object.
///
/// An empty bundle list is not sent at all, matching Go's early return.
///
/// # Errors
///
/// Returns [`PlacementDeliveryError`] when the bundles cannot be encoded, the
/// request cannot be sent, or PD answers with a non-success status.
pub fn put_rule_bundles(
    pd_http_client: &pd_http::Client,
    codec: Option<&tikv_client::request::ApiV2Codec>,
    bundles: &[Bundle],
    timeout: Duration,
) -> Result<(), PlacementDeliveryError> {
    if bundles.is_empty() {
        return Ok(());
    }
    let bundles = bundles
        .iter()
        .map(|bundle| tidb_domain_infosync::placement_manager::encode_bundle(codec, bundle))
        .collect::<Result<Vec<_>, _>>()
        .map_err(PlacementDeliveryError::Encode)?;
    // Go's `(*pd.GroupBundle)(bundle)` cast.
    let rule_bundles = bundles
        .iter()
        .map(|bundle| serde_json::to_value(bundle).and_then(serde_json::from_value))
        .collect::<Result<Vec<pd_http::GroupBundle>, _>>()
        .map_err(|error| PlacementDeliveryError::Encode(error.to_string()))?;
    put_group_bundles(pd_http_client, &rule_bundles, timeout)
}

/// POSTs `bundles` as PD keeps them (`SetPlacementRuleBundles(ctx, bundles,
/// true)`): a bundle without rules removes its group's rules.
///
/// # Errors
///
/// As [`put_rule_bundles`].
pub fn put_group_bundles(
    pd_http_client: &pd_http::Client,
    bundles: &[pd_http::GroupBundle],
    timeout: Duration,
) -> Result<(), PlacementDeliveryError> {
    if bundles.is_empty() {
        return Ok(());
    }
    let pd_http_client = tidb_domain_infosync::pd_http::info_syncer_pd_http_client(pd_http_client);
    request_pd(timeout, pd_http_client.set_placement_rule_bundles(bundles, true))
}

/// The bundles PD keeps under `group_ids` (Go
/// `GetPlacementRuleBundleByGroup`), as PD keeps them; a group PD does not
/// know (404) is an empty bundle of that ID.
///
/// # Errors
///
/// The request cannot be sent, or PD answers with a status other than
/// success or 404.
pub fn get_group_bundles(
    pd_http_client: &pd_http::Client,
    group_ids: &[String],
    timeout: Duration,
) -> Result<Vec<pd_http::GroupBundle>, PlacementDeliveryError> {
    let pd_http_client = tidb_domain_infosync::pd_http::info_syncer_pd_http_client(pd_http_client);
    group_ids
        .iter()
        .map(|group_id| {
            let mut bundle = request_pd(timeout, pd_http_client.get_placement_rule_bundle_by_group(group_id))?;
            if bundle.id.is_empty() {
                bundle.id.clone_from(group_id);
            }
            Ok(bundle)
        })
        .collect()
}

