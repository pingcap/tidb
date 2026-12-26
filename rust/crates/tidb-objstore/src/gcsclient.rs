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

//! Go `GCSStorage`'s storage client for what `opendal` cannot send: the
//! JSON API's object rewrite, which Go's `ObjectHandle.CopierFrom(...).Run`
//! sends to copy an object from any bucket.

use tidb_goruntime::proc::GoBlockOn as _;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::retry::{Retryer, SendError};

/// Go `storage.ScopeReadWrite`, the scope `opendal`'s GCS service asks for.
const GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";

/// Where a GCS storage's tokens come from, one source shared by `opendal`
/// and [`GcsClient`]: a service account or external account, the
/// environment's or the well-known credentials, the VM metadata, or an
/// `authorized_user` refresh token (Go `google.CredentialsFromJSON`).
pub(crate) type GcsToken =
    Arc<dyn reqsign_core::ProvideCredentialDyn<Credential = reqsign_google::Credential>>;

/// An `authorized_user` credentials file (`gcloud auth application-default
/// login`): an OAuth2 refresh token exchanged at `token_uri`.
#[derive(serde::Deserialize)]
pub(crate) struct AuthorizedUser {
    client_id: String,
    client_secret: String,
    refresh_token: String,
    #[serde(default)]
    token_uri: String,
    /// The client the grant is sent with.
    #[serde(skip)]
    http: Option<reqwest::Client>,
}

impl std::fmt::Debug for AuthorizedUser {
    /// Credentials never reach debug output.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthorizedUser { credentials: [REDACTED] }")
    }
}

impl reqsign_core::ProvideCredential for AuthorizedUser {
    type Credential = reqsign_google::Credential;

    /// Go `google.credentialsFile.tokenSource` for `authorized_user`: the
    /// OAuth2 refresh-token grant.
    async fn provide_credential(
        &self,
        _ctx: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<reqsign_google::Credential>> {
        let failed = |message: &str| reqsign_core::Error::credential_invalid(message.to_owned());
        let endpoint = if self.token_uri.is_empty() { "https://oauth2.googleapis.com/token" } else { &self.token_uri };
        let client = self.http.clone().unwrap_or_default();
        let response = client
            .post(endpoint)
            .form(&[
                ("grant_type", "refresh_token"),
                ("client_id", &self.client_id),
                ("client_secret", &self.client_secret),
                ("refresh_token", &self.refresh_token),
            ])
            .send()
            .await
            .map_err(|_| failed("GCS credential refresh failed"))?;
        if !response.status().is_success() {
            return Err(failed(&format!("GCS credential refresh: HTTP {}", response.status().as_u16())));
        }
        #[derive(serde::Deserialize)]
        struct Token {
            access_token: String,
            expires_in: i64,
        }
        let bytes = response.bytes().await.map_err(|_| failed("invalid GCS credential response"))?;
        let token: Token = serde_json::from_slice(&bytes).map_err(|_| failed("invalid GCS credential response"))?;
        let expires_at = reqsign_core::time::Timestamp::now()
            .checked_add(std::time::Duration::from_secs(u64::try_from(token.expires_in).unwrap_or(0)));
        Ok(Some(reqsign_google::Credential::with_token(reqsign_google::Token {
            access_token: token.access_token,
            expires_at,
        })))
    }
}

/// The token source of a storage's credentials blob (Go
/// `option.WithCredentialsJSON`), else of the environment's and the
/// well-known location's credentials, else of the VM metadata; `None` is
/// anonymous (Go `option.WithoutAuthentication`).
pub(crate) fn token_loader(
    credentials_blob: &str,
    no_credentials: bool,
    http: &reqwest::Client,
) -> Result<Option<GcsToken>> {
    if no_credentials && credentials_blob.is_empty() {
        return Ok(None);
    }
    if !credentials_blob.is_empty() {
        let value: serde_json::Value =
            serde_json::from_str(credentials_blob).map_err(|_| Error::other("invalid GCS credentials JSON"))?;
        if value["type"] == "authorized_user" {
            let mut user: AuthorizedUser = serde_json::from_value(value)
                .map_err(|_| Error::other("invalid GCS authorized_user credentials"))?;
            user.http = Some(http.clone());
            return Ok(Some(Arc::new(user)));
        }
        return Ok(Some(Arc::new(
            reqsign_google::StaticCredentialProvider::new(credentials_blob).with_scope(GCS_SCOPE),
        )));
    }
    // Go `google.FindDefaultCredentials`: without an environment or a
    // well-known credentials file, only Compute Engine's metadata server
    // remains.
    let in_env = std::env::var("GOOGLE_APPLICATION_CREDENTIALS").is_ok_and(|path| !path.is_empty());
    let well_known = std::env::var_os("HOME").is_some_and(|home| {
        std::path::Path::new(&home).join(".config/gcloud/application_default_credentials.json").is_file()
    });
    if !in_env && !well_known && !on_gce(http) {
        return Err(crate::berrors::annotate(
            crate::berrors::ERR_STORAGE_INVALID_CONFIG,
            "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information Or you should provide '--gcs.credentials-file'",
        ));
    }
    Ok(Some(Arc::new(
        reqsign_google::DefaultCredentialProvider::builder()
            .env(reqsign_google::EnvCredentialProvider::new().with_scope(GCS_SCOPE))
            .well_known(reqsign_google::WellKnownCredentialProvider::new().with_scope(GCS_SCOPE))
            .vm_metadata(reqsign_google::VmMetadataCredentialProvider::new().with_scope(GCS_SCOPE))
            .build(),
    )))
}

/// Go `metadata.OnGCE`, bounded: the metadata server (`GCE_METADATA_HOST`,
/// else `169.254.169.254`) answers with `Metadata-Flavor: Google`.
fn on_gce(http: &reqwest::Client) -> bool {
    let endpoint = std::env::var("GCE_METADATA_HOST")
        .map(|host| format!("http://{host}/"))
        .unwrap_or_else(|_| "http://169.254.169.254/".to_owned());
    // reqwest arms the timeout when the request is sent, which needs the
    // runtime's timer.
    let probe = async {
        http.get(endpoint)
            .header("Metadata-Flavor", "Google")
            .timeout(std::time::Duration::from_millis(500))
            .send()
            .await
    };
    crate::cloud::RUNTIME.go_block_on(probe).is_ok_and(|response| {
        response.headers().get("Metadata-Flavor").is_some_and(|value| value == "Google")
    })
}

pub(crate) struct GcsClient {
    pub http: reqwest::Client,
    /// What tokens load and requests sign through.
    pub ctx: reqsign_core::Context,
    pub token: Option<GcsToken>,
    /// The JSON API's base, `opendal`'s endpoint.
    pub endpoint: String,
    /// Go `opts.AccessRecording`.
    pub access_rec: Option<Arc<tidb_objstore_recording::AccessStats>>,
}

/// Go `roundTripperWrapper` and the storage client's retries, under
/// `opendal`'s GCS service.
pub(crate) struct Transport {
    pub sender: opendal_http_transport_reqwest::ReqwestTransport,
    pub access_rec: Option<Arc<tidb_objstore_recording::AccessStats>>,
}

/// Go `activeUploadWorkerCnt`: the parts being uploaded to GCS.
static ACTIVE_UPLOAD_WORKER_CNT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Go `GetActiveUploadWorkerCount`.
#[must_use]
pub fn get_active_upload_worker_count() -> i64 {
    ACTIVE_UPLOAD_WORKER_CNT.load(std::sync::atomic::Ordering::Relaxed)
}

/// One of [`ACTIVE_UPLOAD_WORKER_CNT`], until its part is sent or dropped.
struct ActiveUploadWorker;

impl ActiveUploadWorker {
    fn new() -> Self {
        ACTIVE_UPLOAD_WORKER_CNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self
    }
}

impl Drop for ActiveUploadWorker {
    fn drop(&mut self) {
        ACTIVE_UPLOAD_WORKER_CNT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl opendal::HttpTransport for Transport {
    async fn fetch(
        &self,
        req: http::Request<opendal::Buffer>,
    ) -> opendal::Result<http::Response<opendal::HttpBody>> {
        let has = |name: &str| {
            req.uri().query().is_some_and(|q| q.split('&').any(|p| p.split('=').next() == Some(name)))
        };
        // Go `GCSWriter`'s XML multipart requests go around the storage
        // client.
        let _worker = has("partNumber").then(ActiveUploadWorker::new);
        let retryer = if has("partNumber") {
            Retryer::GcsPart
        } else if has("uploads") || has("uploadId") {
            Retryer::GcsOnce
        } else {
            Retryer::Gcs
        };
        retryer
            .fetch(|| {
                if let Some(rec) = &self.access_rec {
                    rec.rec_request(Some(req.method().as_str()));
                }
                self.sender.fetch(req.clone())
            })
            .await
    }
}

impl GcsClient {
    /// One attempt of a rewrite request, authorized and counted.
    async fn send_rewrite(&self, url: &str) -> std::result::Result<reqwest::Response, SendError> {
        let mut req = http::Request::post(url)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(b"{}".to_vec())
            .map_err(|_| Error::other("invalid GCS rewrite request"))?;
        if let Some(loader) = &self.token {
            use reqsign_core::{ProvideCredential as _, SignRequest as _};
            let token = loader
                .provide_credential(&self.ctx)
                .await
                .map_err(|_| Error::other("cannot load the GCS token"))?;
            if let Some(token) = token {
                let (mut parts, body) = req.into_parts();
                reqsign_google::RequestSigner::new("storage")
                    .with_scope(GCS_SCOPE)
                    .sign_request(&self.ctx, &mut parts, Some(&token), None)
                    .await
                    .map_err(|_| Error::other("cannot sign the GCS request"))?;
                req = http::Request::from_parts(parts, body);
            }
        }
        let req = reqwest::Request::try_from(req).map_err(|_| Error::other("invalid GCS rewrite request"))?;
        if let Some(rec) = &self.access_rec {
            rec.rec_request(Some(req.method().as_str()));
        }
        self.http.execute(req).await.map_err(|cause| {
            let cause = cause.without_url();
            SendError { error: Error::other(format!("GCS rewrite: {cause}")), cause: Some(cause) }
        })
    }

    /// Go `ObjectHandle.CopierFrom(src).Run`: the rewrite of `src_bucket` /
    /// `src_name` to `dst_bucket` / `dst_name`, repeated with its rewrite
    /// token until the service reports it done.
    pub(crate) async fn rewrite(&self, src_bucket: &str, src_name: &str, dst_bucket: &str, dst_name: &str) -> Result<()> {
        let base = format!(
            "{}/storage/v1/b/{}/o/{}/rewriteTo/b/{}/o/{}",
            self.endpoint.trim_end_matches('/'),
            tidb_go_url::path_escape_string(src_bucket),
            tidb_go_url::path_escape_string(src_name),
            tidb_go_url::path_escape_string(dst_bucket),
            tidb_go_url::path_escape_string(dst_name),
        );
        let mut rewrite_token: Option<String> = None;
        loop {
            let url = match &rewrite_token {
                Some(token) => format!("{base}?rewriteToken={}", tidb_go_url::path_escape_string(token)),
                None => base.clone(),
            };
            let resp = Retryer::Gcs.run(|| self.send_rewrite(&url)).await?;
            let status = resp.status();
            let body = resp.bytes().await.unwrap_or_default();
            if !status.is_success() {
                let reason = serde_json::from_slice::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v.pointer("/error/message").and_then(|m| m.as_str()).map(str::to_owned))
                    .unwrap_or_default();
                return Err(Error::other(format!("GCS rewrite: status {}, {reason}", status.as_u16())));
            }
            let response: serde_json::Value =
                serde_json::from_slice(&body).map_err(|_| Error::other("GCS rewrite: an unreadable response"))?;
            if response.get("done").and_then(serde_json::Value::as_bool).unwrap_or(false) {
                return Ok(());
            }
            let Some(token) = response.get("rewriteToken").and_then(serde_json::Value::as_str) else {
                return Err(Error::other("GCS rewrite: not done and no rewrite token"));
            };
            rewrite_token = Some(token.to_owned());
        }
    }
}
