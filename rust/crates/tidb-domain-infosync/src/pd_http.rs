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
//! which turns any answer but 200, 404 and 412 into `ErrHTTPServiceError`.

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
    let url = tidb_go_url::parse(&resp.request.url).map_err(|error| tikv_client::Error::StringError(error.to_string()))?;
    tidb_logutil::bg_logger().warn(
        "response not 200",
        &[
            tidb_log::Field::string("method", resp.request.method.as_str()),
            tidb_log::Field::string("host", String::from_utf8_lossy(&url.host)),
            tidb_log::Field::string("url", String::from_utf8_lossy(&url.request_uri())),
            tidb_log::Field::uint("http status", resp.status_code),
        ],
    );
    if !is_affinity_group_api_path(&String::from_utf8_lossy(&url.path))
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

    /// Not a Go test: the warning of an answer other than 200 names the PD
    /// and the request it got, as Go's.
    #[test]
    fn a_failed_answer_is_logged_with_its_host_and_request_uri() {
        let _serial = tidb_logutil::global_logger_test_guard();
        let sink = std::sync::Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
        let _restore = tidb_log::replace_globals(tidb_log::init_test_logger(sink.clone(), &config).unwrap().0);
        pd_response_handler(response(500, "/pd/api/v1/stores?state=up", "busy"), None).unwrap_err();
        let logs = sink.string();
        assert!(
            logs.contains("[\"response not 200\"] [method=POST] [host=pd] [url=\"/pd/api/v1/stores?state=up\"] [\"http status\"=500]"),
            "{logs}"
        );
    }
}
