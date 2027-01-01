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

//! Go `domain/infosync`'s PD HTTP client (`GlobalInfoSyncerInit`): the
//! store's client with the info syncer's caller id and `pdResponseHandler`,
//! which turns any answer but 200, 404 and 412 into `ErrHTTPServiceError`;
//! and the info syncer's `pdHTTPCli` interface over it ([`PdHttpClient`],
//! Go `pdhttp.Client`), which `region.go`'s calls use.

use std::collections::HashMap;
use std::sync::Arc;

use tikv_client::pd_http;

/// Go infosync `GlobalInfoSyncerInit`'s client: the store's PD HTTP client
/// `WithCallerID("tidb-info-syncer").WithRespHandler(pdResponseHandler)`,
/// which the placement, label-rule, TiFlash replica and affinity managers
/// share.
pub fn info_syncer_pd_http_client(
    pd_http_client: &tikv_client::pd_http::Client,
) -> tikv_client::pd_http::Client {
    let handler: tikv_client::pd_http::RespHandleFunc = std::sync::Arc::new(pd_response_handler);
    pd_http_client
        .with_caller_id("tidb-info-syncer")
        .with_resp_handler(handler)
}

/// Go infosync `pdHTTPStatusError` (`error.go`, 727915525b9): the handler's
/// error with the HTTP status of PD's answer. Its text is the wrapped
/// error's, `ErrHTTPServiceError` carrying PD's body.
#[derive(Debug)]
pub struct PdHttpStatusError {
    /// Go `HTTPStatusCode()`.
    pub status_code: u16,
    /// The wrapped error's text (Go `Unwrap` / `Cause`).
    pub message: String,
}

impl std::fmt::Display for PdHttpStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PdHttpStatusError {}

/// The status-carrying error the info syncer's handler returned through
/// the PD client, if `error` is one.
#[must_use]
pub fn pd_http_status_error(error: &tikv_client::Error) -> Option<&PdHttpStatusError> {
    match error {
        tikv_client::Error::External(source) => source.downcast_ref::<PdHttpStatusError>(),
        _ => None,
    }
}

/// Go `isAffinityGroupAPIPath`.
fn is_affinity_group_api_path(request_path: &str) -> bool {
    const AFFINITY_GROUPS: &str = tikv_client::pd_http::AFFINITY_GROUPS;
    request_path == AFFINITY_GROUPS
        || request_path.ends_with(AFFINITY_GROUPS)
        || request_path.contains(&format!("{AFFINITY_GROUPS}/"))
}

/// Go `resp.Request.URL.Path` of a request URL.
fn url_path(url: &str) -> &str {
    let without_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    let path = without_scheme.find('/').map_or("", |start| &without_scheme[start..]);
    path.split(['?', '#']).next().unwrap_or_default()
}

/// Go infosync `pdResponseHandler`: a 200 answer decodes into the result;
/// outside the affinity group API a 404 or 412 answer is no error and leaves
/// the result's zero value (placement and the other PD callers rely on
/// that); any other answer is `ErrHTTPServiceError` carrying the body, with
/// the status ([`PdHttpStatusError`]).
fn pd_response_handler(
    resp: tikv_client::pd_http::HttpResponse,
    res: Option<&mut dyn tikv_client::pd_http::ResponseTarget>,
) -> tikv_client::Result<()> {
    if resp.status_code == 200 {
        return match res {
            Some(res) => res.unmarshal(&resp.body),
            None => Ok(()),
        };
    }
    tidb_logutil::bg_logger().warn(
        "response not 200",
        &[
            tidb_log::Field::new(
                "method",
                tidb_log::Value::Str(resp.request.method.as_str().to_owned()),
            ),
            tidb_log::Field::new("url", tidb_log::Value::Str(resp.request.url.clone())),
            tidb_log::Field::new(
                "http status",
                tidb_log::Value::U64(u64::from(resp.status_code)),
            ),
        ],
    );
    if !is_affinity_group_api_path(url_path(&resp.request.url))
        && (resp.status_code == 404 || resp.status_code == 412)
    {
        return Ok(());
    }
    Err(tikv_client::Error::External(Box::new(PdHttpStatusError {
        status_code: resp.status_code,
        message: format!("{}{}", http_service_error_prefix(), String::from_utf8_lossy(&resp.body)),
    })))
}

// Go `ErrHTTPServiceError.FastGen("%s", body)`'s text before the body.
fn http_service_error_prefix() -> String {
    // `[<class>:<code>]` of the definition, with an empty message.
    crate::infosync_errors::ERR_HTTP_SERVICE_ERROR
        .generate("")
        .to_string()
}

/// Whether `message` is the info syncer's `ErrHTTPServiceError` (see
/// [`info_syncer_pd_http_client`]), which Go keeps as a coded TiDB error.
pub fn is_http_service_error(message: &str) -> bool {
    message.starts_with(&http_service_error_prefix())
}

/// The info syncer's `ErrHTTPServiceError` that `message` carries, as the
/// coded error Go returns (`ErrHTTPServiceError.FastGen("%s", body)`).
pub fn http_service_error(message: &str) -> Option<tidb_terror::TerrorError> {
    message
        .strip_prefix(&http_service_error_prefix())
        .map(|body| crate::infosync_errors::ERR_HTTP_SERVICE_ERROR.generate(body))
}

/// The info syncer's `pdHTTPCli` (Go `pd.Client`), for the calls
/// `region.go` makes.
pub trait PdHttpClient: Send + Sync {
    /// Go `GetRegionsReplicatedStateByKeyRange`.
    fn get_regions_replicated_state_by_key_range(&self, _range: &pd_http::KeyRange) -> Result<String, String> {
        Err("placement state unavailable".to_owned())
    }
    /// Go `GetRegionDistributionByKeyRange`.
    fn get_region_distribution_by_key_range(
        &self,
        key_range: &pd_http::KeyRange,
        engine: &str,
    ) -> Result<pd_http::RegionDistributions, String>;
    /// Go `GetSchedulerConfig`.
    fn get_scheduler_config(&self, scheduler_name: &str) -> Result<serde_json::Value, String>;
    /// Go `CreateSchedulerWithInput`.
    fn create_scheduler_with_input(
        &self,
        name: &str,
        input: &mut HashMap<String, serde_json::Value>,
    ) -> Result<(), String>;
    /// Go `CancelSchedulerJob`.
    fn cancel_scheduler_job(&self, scheduler_name: &str, job_id: u64) -> Result<(), String>;
}

impl PdHttpClient for pd_http::Client {
    fn get_regions_replicated_state_by_key_range(&self, range: &pd_http::KeyRange) -> Result<String, String> {
        tidb_kv::driver::tikv_store::block_on_pd(
            pd_http::Client::get_regions_replicated_state_by_key_range(self, range),
        )
    }

    fn get_region_distribution_by_key_range(
        &self,
        key_range: &pd_http::KeyRange,
        engine: &str,
    ) -> Result<pd_http::RegionDistributions, String> {
        tidb_kv::driver::tikv_store::block_on_pd(
            pd_http::Client::get_region_distribution_by_key_range(self, key_range, engine),
        )
    }

    fn get_scheduler_config(&self, scheduler_name: &str) -> Result<serde_json::Value, String> {
        tidb_kv::driver::tikv_store::block_on_pd(pd_http::Client::get_scheduler_config(
            self,
            scheduler_name,
        ))
    }

    fn create_scheduler_with_input(
        &self,
        name: &str,
        input: &mut HashMap<String, serde_json::Value>,
    ) -> Result<(), String> {
        tidb_kv::driver::tikv_store::block_on_pd(
            pd_http::Client::create_scheduler_with_input(self, name, input),
        )
    }

    fn cancel_scheduler_job(&self, scheduler_name: &str, job_id: u64) -> Result<(), String> {
        tidb_kv::driver::tikv_store::block_on_pd(pd_http::Client::cancel_scheduler_job(
            self,
            scheduler_name,
            job_id,
        ))
    }
}

/// The info syncer's `pdHTTPCli` derived from the store's PD HTTP client,
/// or none.
#[must_use]
pub fn pd_http_cli_of(cli: Option<&pd_http::Client>) -> Option<Arc<dyn PdHttpClient>> {
    cli.map(|cli| Arc::new(info_syncer_pd_http_client(cli)) as Arc<dyn PdHttpClient>)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A non-200 PD answer through the info syncer's handler is Go's coded
    /// `ErrHTTPServiceError` (8243) carrying PD's body; other failures are not.
    #[test]
    fn http_service_errors_stay_coded_with_the_body() {
        let message = format!("{}rule not found", http_service_error_prefix());
        let error = http_service_error(&message).expect("an info syncer HTTP error");
        assert_eq!(error.to_sql_error().code, 8243);
        assert_eq!(error.message(), "rule not found");
        assert!(http_service_error("connection refused").is_none());
    }

    fn response(status_code: u16, path: &str, body: &str) -> tikv_client::pd_http::HttpResponse {
        tikv_client::pd_http::HttpResponse {
            status_code,
            status: status_code.to_string(),
            headers: Default::default(),
            body: body.as_bytes().to_vec(),
            request: tikv_client::pd_http::HttpRequest {
                method: "POST".parse().unwrap(),
                url: format!("http://pd{path}"),
                headers: Default::default(),
                body: Vec::new(),
            },
        }
    }

    /// Go `TestAffinityCreatePDHTTPStatus`'s gateway paths: a 404 or 412 of
    /// the affinity group API is an error with the status.
    #[test]
    fn affinity_paths_keep_not_found_status() {
        let affinity = tikv_client::pd_http::AFFINITY_GROUPS;
        for path in [format!("/gateway{affinity}"), format!("/gateway{affinity}/policies"), format!("{affinity}?ids=g1")] {
            for status in [404, 412] {
                let error = pd_response_handler(response(status, &path, "group already exists"), None).unwrap_err();
                assert_eq!(error.to_string(), "[domain:8243]group already exists", "{path} {status}");
                let status_error = pd_http_status_error(&error).expect("the status-carrying error");
                assert_eq!(status_error.status_code, status, "{path}");
                assert!(http_service_error(&error.to_string()).is_some());
            }
        }
    }

    /// Go `TestPDResponseHandlerPlacementCompatibility`: outside the affinity
    /// API a 404 or 412 is no error; a 400 is `ErrHTTPServiceError`.
    #[test]
    fn placement_keeps_legacy_not_found_handling() {
        for status in [404, 412, 400] {
            let result = pd_response_handler(response(status, "/pd/api/v1/config/placement-rule", "placement rule error"), None);
            if status == 400 {
                let error = result.unwrap_err();
                assert_eq!(error.to_string(), "[domain:8243]placement rule error");
                assert_eq!(http_service_error(&error.to_string()).unwrap().to_sql_error().code, 8243);
            } else {
                result.unwrap();
            }
        }
    }
}
