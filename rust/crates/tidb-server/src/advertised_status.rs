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

//! Go `pkg/server/internal/advertisedstatus` (`checker.go`, fe1f4b41b44): a
//! warning-only check that the advertised status endpoint (`advertise-address`
//! with the effective status port) answers `/info` with this TiDB's `ddl_id`.

use std::io::Read as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const ENDPOINT_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
const ENDPOINT_RESPONSE_BODY_LIMIT: usize = 1 << 20;
const ENDPOINT_WARNING_MESSAGE: &str = "failed to verify advertised status endpoint identity";

/// Go `endpointCheckReason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndpointCheckReason {
    RequestFailed,
    UnexpectedStatus,
    InvalidResponse,
    MissingIdentity,
    IdentityMismatch,
}

impl EndpointCheckReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::RequestFailed => "request-failed",
            Self::UnexpectedStatus => "unexpected-status",
            Self::InvalidResponse => "invalid-response",
            Self::MissingIdentity => "missing-identity",
            Self::IdentityMismatch => "identity-mismatch",
        }
    }
}

/// Go `Options`: the server-owned inputs of the check.
pub(crate) struct Options<'a> {
    /// Go `StatusListener`'s port, `None` without a listener.
    pub(crate) status_port: Option<u16>,
    pub(crate) advertise_address: &'a str,
    pub(crate) local_id: &'a str,
    pub(crate) report_status: bool,
    /// The cluster TLS of Go's `util.InternalHTTPClient`.
    pub(crate) security: &'a tidb_pd_client::ClusterSecurity,
}

/// Go `endpointCheckInput`.
struct EndpointCheckInput {
    endpoint: String,
    local_id: String,
}

/// Go `endpointCheckResult`.
#[derive(Debug, Default)]
struct EndpointCheckResult {
    err: Option<String>,
    remote_id: String,
    reason: Option<EndpointCheckReason>,
    status: String,
}

/// Go `Start`'s context: dropping it cancels the check, which then reports
/// nothing (`Server.Run` ending is not an endpoint failure).
pub(crate) struct EndpointCheck {
    cancelled: Arc<AtomicBool>,
}

impl Drop for EndpointCheck {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

/// Go `Start`: schedules one warning-only check when every prerequisite is
/// available.
pub(crate) fn start(options: &Options<'_>) -> Option<EndpointCheck> {
    let status_port = options.status_port?;
    if !options.report_status || options.advertise_address.is_empty() || options.local_id.is_empty()
    {
        return None;
    }
    let scheme = if options.security.is_tls_enabled() {
        "https"
    } else {
        "http"
    };
    let input = EndpointCheckInput {
        endpoint: format!(
            "{scheme}://{}/info",
            tidb_go_net::join_host_port(options.advertise_address, status_port)
        ),
        local_id: options.local_id.to_owned(),
    };
    let client = match new_endpoint_http_client(options.security) {
        Ok(client) => client,
        Err(error) => {
            let result = EndpointCheckResult {
                err: Some(error),
                reason: Some(EndpointCheckReason::RequestFailed),
                ..EndpointCheckResult::default()
            };
            log_endpoint_check_warning(&input, &result);
            return None;
        }
    };
    let cancelled = Arc::new(AtomicBool::new(false));
    let check = EndpointCheck {
        cancelled: Arc::clone(&cancelled),
    };
    std::thread::spawn(move || {
        let result = check_endpoint(&client, &input.endpoint, &input.local_id);
        if cancelled.load(Ordering::Acquire) || result.reason.is_none() {
            return;
        }
        log_endpoint_check_warning(&input, &result);
    });
    Some(check)
}

/// Go `newEndpointHTTPClient`: the internal client's TLS without a proxy or
/// redirects, which could make a different endpoint pass the check.
fn new_endpoint_http_client(
    security: &tidb_pd_client::ClusterSecurity,
) -> Result<reqwest::blocking::Client, String> {
    let builder = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(ENDPOINT_CHECK_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none());
    tidb_store_driver_txn::cluster_http::with_cluster_tls(builder, security)?
        .build()
        .map_err(|error| error.to_string())
}

/// The `ddl_id` of the `/info` response (Go decodes `serverinfo.StaticInfo`,
/// whose other fields the check does not read).
#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct ResponseInfo {
    #[serde(rename = "ddl_id")]
    id: String,
}

/// Go `checkEndpoint`.
fn check_endpoint(
    client: &reqwest::blocking::Client,
    endpoint: &str,
    expected_id: &str,
) -> EndpointCheckResult {
    let request_failed = |error: String| EndpointCheckResult {
        err: Some(error),
        reason: Some(EndpointCheckReason::RequestFailed),
        ..EndpointCheckResult::default()
    };
    let response = match client.get(endpoint).send() {
        Ok(response) => response,
        Err(error) => return request_failed(error.to_string()),
    };
    let status = response.status();
    let mut result = EndpointCheckResult {
        // Go `Response.Status`: "200 OK".
        status: format!(
            "{} {}",
            status.as_u16(),
            status.canonical_reason().unwrap_or_default()
        ),
        ..EndpointCheckResult::default()
    };
    if !status.is_success() {
        result.reason = Some(EndpointCheckReason::UnexpectedStatus);
        return result;
    }
    let mut body = Vec::new();
    let limit = u64::try_from(ENDPOINT_RESPONSE_BODY_LIMIT + 1).unwrap_or(u64::MAX);
    if let Err(error) = response.take(limit).read_to_end(&mut body) {
        result.reason = Some(EndpointCheckReason::RequestFailed);
        result.err = Some(error.to_string());
        return result;
    }
    if body.len() > ENDPOINT_RESPONSE_BODY_LIMIT {
        result.reason = Some(EndpointCheckReason::InvalidResponse);
        result.err = Some(format!(
            "response body exceeds {ENDPOINT_RESPONSE_BODY_LIMIT}-byte limit"
        ));
        return result;
    }
    // Go `json.Unmarshal` leaves the struct unchanged for `null`.
    let info = match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(serde_json::Value::Null) => Ok(ResponseInfo::default()),
        Ok(value) => serde_json::from_value::<ResponseInfo>(value),
        Err(error) => Err(error),
    };
    let info = match info {
        Ok(info) => info,
        Err(error) => {
            result.reason = Some(EndpointCheckReason::InvalidResponse);
            result.err = Some(error.to_string());
            return result;
        }
    };
    if info.id.is_empty() {
        result.reason = Some(EndpointCheckReason::MissingIdentity);
        result.err = Some("response does not contain ddl_id".to_owned());
        return result;
    }
    if info.id != expected_id {
        result.reason = Some(EndpointCheckReason::IdentityMismatch);
    }
    result.remote_id = info.id;
    result
}

/// Go `endpointWarningAction`.
const fn endpoint_warning_action(reason: EndpointCheckReason) -> &'static str {
    match reason {
        EndpointCheckReason::RequestFailed => {
            "check DNS, network, TLS, and whether this TiDB instance can complete a request to the advertised status endpoint"
        }
        EndpointCheckReason::UnexpectedStatus
        | EndpointCheckReason::InvalidResponse
        | EndpointCheckReason::MissingIdentity => {
            "check that advertise-address and status-port serve a valid TiDB /info response"
        }
        EndpointCheckReason::IdentityMismatch => {
            "check that advertise-address and status-port route directly to this TiDB instance and that no TiDB exists outside the intended topology"
        }
    }
}

/// Go `logEndpointCheckWarning`.
fn log_endpoint_check_warning(input: &EndpointCheckInput, result: &EndpointCheckResult) {
    tidb_logutil::bg_logger().warn(
        ENDPOINT_WARNING_MESSAGE,
        &endpoint_warning_fields(input, result),
    );
}

fn endpoint_warning_fields(
    input: &EndpointCheckInput,
    result: &EndpointCheckResult,
) -> Vec<tidb_log::Field> {
    let string =
        |key: &str, value: &str| tidb_log::Field::new(key, tidb_log::Value::Str(value.to_owned()));
    let reason = result.reason.map_or("", EndpointCheckReason::as_str);
    let action = result.reason.map_or(
        "inspect the error and advertised status endpoint",
        endpoint_warning_action,
    );
    let mut fields = vec![
        string("advertised-status-endpoint", &input.endpoint),
        string("local-tidb-id", &input.local_id),
        string("reason", reason),
        string("action", action),
    ];
    if !result.remote_id.is_empty() {
        fields.push(string("remote-tidb-id", &result.remote_id));
    }
    if !result.status.is_empty() {
        fields.push(string("http-status", &result.status));
    }
    if let Some(error) = &result.err {
        fields.push(string("error", error));
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    /// One-shot HTTP server answering every request with `response`.
    fn serve(response: Vec<u8>) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut request = [0_u8; 4096];
                let _ = stream.read(&mut request);
                let _ = stream.write_all(&response);
            }
        });
        format!("http://{address}/info")
    }

    fn http(status: &str, extra_headers: &str, body: &[u8]) -> Vec<u8> {
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        response
    }

    fn check(response: Vec<u8>) -> EndpointCheckResult {
        let client = new_endpoint_http_client(&tidb_pd_client::ClusterSecurity::default()).unwrap();
        check_endpoint(&client, &serve(response), "local-id")
    }

    // Go TestCheckEndpoint: each reason of the check.
    #[test]
    fn check_endpoint_classifies_the_response() {
        let ok = check(http(
            "200 OK",
            "",
            br#"{"ddl_id":"local-id","version":"x"}"#,
        ));
        assert_eq!(
            (ok.reason, ok.remote_id.as_str(), ok.status.as_str()),
            (None, "local-id", "200 OK")
        );

        let mismatch = check(http("200 OK", "", br#"{"ddl_id":"other-id"}"#));
        assert_eq!(mismatch.reason, Some(EndpointCheckReason::IdentityMismatch));
        assert_eq!(mismatch.remote_id, "other-id");

        let status = check(http("503 Service Unavailable", "", b""));
        assert_eq!(status.reason, Some(EndpointCheckReason::UnexpectedStatus));
        assert_eq!(status.status, "503 Service Unavailable");

        // A redirect is the redirecting endpoint's answer, never followed.
        let redirect = check(http(
            "302 Found",
            "Location: http://127.0.0.1:1/info\r\n",
            b"",
        ));
        assert_eq!(redirect.reason, Some(EndpointCheckReason::UnexpectedStatus));

        let invalid = check(http("200 OK", "", b"not json"));
        assert_eq!(invalid.reason, Some(EndpointCheckReason::InvalidResponse));

        for body in [&b"{}"[..], b"null", br#"{"ddl_id":""}"#] {
            let missing = check(http("200 OK", "", body));
            assert_eq!(
                missing.reason,
                Some(EndpointCheckReason::MissingIdentity),
                "{body:?}"
            );
            assert_eq!(
                missing.err.as_deref(),
                Some("response does not contain ddl_id")
            );
        }

        let oversized = check(http(
            "200 OK",
            "",
            &vec![b' '; ENDPOINT_RESPONSE_BODY_LIMIT + 1],
        ));
        assert_eq!(oversized.reason, Some(EndpointCheckReason::InvalidResponse));
        assert_eq!(
            oversized.err.as_deref(),
            Some("response body exceeds 1048576-byte limit")
        );
    }

    #[test]
    fn check_endpoint_reports_a_failed_request() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = new_endpoint_http_client(&tidb_pd_client::ClusterSecurity::default()).unwrap();
        let result = check_endpoint(&client, &format!("http://{address}/info"), "local-id");
        assert_eq!(result.reason, Some(EndpointCheckReason::RequestFailed));
        assert!(result.err.is_some());
    }

    // Go TestStartSkipsWhenPrerequisitesAreMissing.
    #[test]
    fn start_needs_every_prerequisite() {
        let security = tidb_pd_client::ClusterSecurity::default();
        let options = |status_port, advertise_address, local_id, report_status| Options {
            status_port,
            advertise_address,
            local_id,
            report_status,
            security: &security,
        };
        assert!(start(&options(None, "127.0.0.1", "id", true)).is_none());
        assert!(start(&options(Some(1), "", "id", true)).is_none());
        assert!(start(&options(Some(1), "127.0.0.1", "", true)).is_none());
        assert!(start(&options(Some(1), "127.0.0.1", "id", false)).is_none());
    }

    // Go logEndpointCheckWarning's fields.
    #[test]
    fn warning_fields_follow_go() {
        let input = EndpointCheckInput {
            endpoint: "http://h:1/info".to_owned(),
            local_id: "a".to_owned(),
        };
        let result = EndpointCheckResult {
            err: None,
            remote_id: "b".to_owned(),
            reason: Some(EndpointCheckReason::IdentityMismatch),
            status: "200 OK".to_owned(),
        };
        let keys: Vec<_> = endpoint_warning_fields(&input, &result)
            .iter()
            .map(|field| field.key.clone())
            .collect();
        assert_eq!(
            keys,
            [
                "advertised-status-endpoint",
                "local-tidb-id",
                "reason",
                "action",
                "remote-tidb-id",
                "http-status"
            ]
        );
    }
}
