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

//! Go `s3store.s3Client`: the credentials an S3 storage signs with, and the
//! `CopyObject` request, which `opendal` cannot make for a source in another
//! bucket (its copy source is always its own bucket).

use tidb_goruntime::proc::GoBlockOn as _;
use std::sync::Arc;

use tidb_proto::backup::S3;

use crate::error::{Error, Result};
use crate::retry::SendError;
use crate::storeapi::Options;

/// The AWS credentials an S3 storage signs with, one source shared by
/// `opendal` and [`S3Client`]; `None` is anonymous.
pub(crate) type Credentials = Option<tidb_aws_sdk::SharedAwsCredentials>;

/// The client every S3 request is sent with.
///
/// Go `http.DefaultTransport`'s `ProxyFromEnvironment`: `HTTP_PROXY` /
/// `HTTPS_PROXY` minus `NO_PROXY`, never for a loopback host, and never the
/// operating system's proxy settings (which reqwest's `system-proxy`
/// feature, enabled elsewhere in the build, would otherwise read).
pub(crate) fn http_client() -> Result<reqwest::Client> {
    http_client_from_env(|key| std::env::var(key).ok())
}

fn http_client_from_env(getenv: impl Fn(&str) -> Option<String>) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().no_proxy();
    if let Some(proxy) = tidb_go_httpproxy::from_environment(getenv).map_err(Error::other)? {
        builder = builder.proxy(proxy);
    }
    builder.build().map_err(|_| Error::other("cannot create the S3 HTTP client"))
}

/// Go `NewS3Storage`'s credentials: an explicit profile
/// (`WithSharedConfigProfile`) wins; else `autoNewCred`'s static keys; else
/// `LoadDefaultConfig`'s chain (environment, `AWS_PROFILE`, credential
/// process, web identity, instance metadata). A role ARN assumes the role
/// with those as its source. KS3 (`NewKS3Storage`) reads the static keys, then
/// its SDK's `DefaultChainCredentials`.
pub(crate) fn credentials(s3: &S3, region: &str, opts: &Options, http: &reqwest::Client, ks3: bool) -> Result<Credentials> {
    if opts.no_credentials {
        return Ok(None);
    }
    let static_keys = !s3.access_key.is_empty() && !s3.secret_access_key.is_empty();
    let base: tidb_aws_sdk::SharedAwsCredentials = if !s3.profile.is_empty() {
        Arc::new(tidb_aws_sdk::ProfileCredentials::new(&s3.profile, region))
    } else if static_keys {
        let mut keys = reqsign_aws_v4::StaticCredentialProvider::new(&s3.access_key, &s3.secret_access_key);
        if !s3.session_token.is_empty() {
            keys = keys.with_session_token(&s3.session_token);
        }
        Arc::new(keys)
    } else if ks3 {
        // The environment, the shared profile, then the host's role.
        Arc::new(
            reqsign_core::ProvideCredentialChain::new()
                .push(reqsign_aws_v4::EnvCredentialProvider::new())
                .push(reqsign_aws_v4::ProfileCredentialProvider::new())
                .push(crate::ks3::Ec2RoleProvider::default()),
        )
    } else {
        Arc::new(crate::cloud::RUNTIME.go_block_on(tidb_aws_sdk::ProfileCredentials::default_chain(region)))
    };
    if s3.role_arn.is_empty() {
        return Ok(Some(base));
    }
    let sts = reqsign_core::Signer::new(
        tidb_aws_sdk::signing_context(http.clone()),
        base,
        reqsign_aws_v4::RequestSigner::new("sts", region),
    );
    let mut assume_role = reqsign_aws_v4::AssumeRoleCredentialProvider::new(s3.role_arn.clone(), sts)
        .with_region(region.to_owned())
        .with_regional_sts_endpoint();
    if !s3.external_id.is_empty() {
        assume_role = assume_role.with_external_id(s3.external_id.clone());
    }
    Ok(Some(Arc::new(CredentialsCache { provider: Arc::new(assume_role), current: tokio::sync::Mutex::default() })))
}

/// Go `aws.CredentialsCache`: a provider's credentials until they expire,
/// one retrieval at a time.
#[derive(Debug)]
pub(crate) struct CredentialsCache {
    pub provider: tidb_aws_sdk::SharedAwsCredentials,
    pub current: tokio::sync::Mutex<Option<tidb_aws_sdk::AwsCredential>>,
}

impl reqsign_core::ProvideCredential for CredentialsCache {
    type Credential = tidb_aws_sdk::AwsCredential;

    /// Go `CredentialsCache.Retrieve`.
    async fn provide_credential(
        &self,
        ctx: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<tidb_aws_sdk::AwsCredential>> {
        let mut current = self.current.lock().await;
        let now = reqsign_core::time::Timestamp::now();
        if current.as_ref().is_some_and(|c| c.expires_in.as_ref().is_none_or(|expires| *expires > now)) {
            return Ok(current.clone());
        }
        *current = self.provider.provide_credential(ctx).await?;
        Ok(current.clone())
    }
}

/// The storage's endpoint: the configured one, else (with credentials) the
/// environment's or the shared profile's.
pub(crate) fn configured_endpoint(s3: &S3, opts: &Options) -> Option<String> {
    if !s3.endpoint.is_empty() {
        Some(s3.endpoint.clone())
    } else if opts.no_credentials {
        None
    } else {
        crate::cloud::RUNTIME.go_block_on(tidb_aws_sdk::configured_endpoint_url())
    }
}

/// `opendal`'s S3 `build_endpoint`: the bucket's URL from the
/// [`configured_endpoint`] (else AWS's regional one), in virtual host or
/// path style.
pub(crate) fn bucket_endpoint(s3: &S3, region: &str, configured: Option<&str>) -> String {
    let mut endpoint = match configured {
        Some(endpoint) if endpoint.starts_with("http") => endpoint.to_owned(),
        Some(endpoint) => format!("https://{endpoint}"),
        None => "https://s3.amazonaws.com".to_owned(),
    };
    endpoint = endpoint.replace(&format!("//{}.", s3.bucket), "//");
    if let Ok(url) = reqwest::Url::parse(&endpoint) {
        endpoint = url.to_string().trim_end_matches('/').to_owned();
    }
    if endpoint == "https://s3.amazonaws.com" {
        endpoint = format!("https://s3.{region}.amazonaws.com");
    }
    if s3.force_path_style {
        format!("{endpoint}/{}", s3.bucket)
    } else {
        endpoint.replace("//", &format!("//{}.", s3.bucket))
    }
}

/// Go `s3Client`: what its `CopyObject` sends.
#[derive(Clone)]
pub(crate) struct S3Client {
    pub http: reqwest::Client,
    /// What credentials load and requests sign through.
    pub ctx: reqsign_core::Context,
    pub credentials: Credentials,
    pub region: String,
    /// The bucket's URL ([`bucket_endpoint`]).
    pub endpoint: String,
    pub sse: String,
    pub sse_kms_key_id: String,
    pub sse_kms_encryption_context: String,
    /// The bucket, for KS3's V2 signature.
    pub bucket: String,
    /// Go `KS3Storage`: V2-signed requests and ListObjects (V1).
    pub ks3: bool,
    pub path_style: bool,
    /// Go `opts.AccessRecording`.
    pub access_rec: Option<Arc<tidb_objstore_recording::AccessStats>>,
}

/// Go `noSuchKey`.
const NO_SUCH_KEY: &str = "NoSuchKey";

impl S3Client {
    /// Signs `request` as the storage's service checks it: SigV4, or KS3's V2.
    async fn sign(
        &self,
        mut request: http::Request<Vec<u8>>,
        credential: &tidb_aws_sdk::AwsCredential,
    ) -> std::result::Result<http::Request<Vec<u8>>, ()> {
        if !self.ks3 {
            return crate::s3_transport::sign_v4(&self.ctx, &self.region, request, credential).await;
        }
        let url = reqwest::Url::parse(&request.uri().to_string()).map_err(|_| ())?;
        let method = request.method().as_str().to_owned();
        crate::s3_transport::sign_v2(
            &method,
            &url,
            request.headers_mut(),
            &self.bucket,
            self.path_style,
            credential,
            chrono::Utc::now(),
        )?;
        Ok(request)
    }

    /// One attempt of `request`, signed and counted.
    async fn send_once(&self, mut request: http::Request<Vec<u8>>) -> std::result::Result<reqwest::Response, SendError> {
        use reqsign_core::ProvideCredential as _;
        if let Some(loader) = &self.credentials {
            let credential = loader
                .provide_credential(&self.ctx)
                .await
                .map_err(|_| Error::other("cannot load S3 credentials"))?
                .ok_or_else(|| Error::other("S3 credentials not found"))?;
            request = self
                .sign(request, &credential)
                .await
                .map_err(|()| Error::other("signing failed"))?;
        }
        let request = reqwest::Request::try_from(request).map_err(|_| Error::other("invalid request"))?;
        if let Some(rec) = &self.access_rec {
            rec.rec_request(Some(request.method().as_str()));
        }
        self.http
            .execute(request)
            .await
            .map_err(|cause| SendError { error: Error::other("HTTP request failed"), cause: Some(cause) })
    }

    /// Sends `request` as the SDK does, with its retries.
    async fn send(&self, request: http::Request<Vec<u8>>) -> Result<reqwest::Response> {
        Ok(crate::retry::Retryer::S3.run(|| self.send_once(request.clone())).await?)
    }

    /// Go `manager.GetBucketRegion`: the `x-amz-bucket-region` of a HEAD of
    /// the bucket, `us-east-1` when the response names none (Go's
    /// normalization).
    pub(crate) async fn get_bucket_region(&self) -> Result<String> {
        let request =
            http::Request::head(&self.endpoint).body(Vec::new()).map_err(|_| Error::other("invalid bucket request"))?;
        let response = self.send(request).await.map_err(|e| e.annotate("HeadBucket"))?;
        let header = response
            .headers()
            .get("x-amz-bucket-region")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty());
        let status = response.status();
        match header {
            Some(detected) => Ok(detected.to_owned()),
            None if status.is_success() => Ok("us-east-1".to_owned()),
            // A HEAD has no body: the SDK names the error after its status.
            None => Err(Error::other(format!(
                "HeadBucket: api error {}: HTTP {}",
                status.canonical_reason().unwrap_or_default().replace(' ', ""),
                status.as_u16()
            ))),
        }
    }

    /// Go `IsObjectLockEnabled`: whether the bucket's Object Lock
    /// configuration is `Enabled`; a refused question is `false`.
    pub(crate) async fn is_object_lock_enabled(&self) -> bool {
        let answer = async {
            let url = reqwest::Url::parse(&format!("{}?object-lock=", self.endpoint)).ok()?;
            let (status, body) = self.send_check(reqwest::Method::GET, url).await.ok()?;
            #[derive(serde::Deserialize)]
            struct ObjectLockConfiguration {
                #[serde(rename = "ObjectLockEnabled", default)]
                object_lock_enabled: String,
            }
            let config = quick_xml::de::from_reader::<_, ObjectLockConfiguration>(body.as_slice()).ok()?;
            Some((200..300).contains(&status) && config.object_lock_enabled == "Enabled")
        };
        answer.await.unwrap_or(false)
    }

    /// One request of a permission check: its status and body.
    async fn send_check(&self, method: reqwest::Method, url: reqwest::Url) -> Result<(u16, Vec<u8>)> {
        let request = http::Request::builder()
            .method(method.as_str())
            .uri(url.as_str())
            .body(Vec::<u8>::new())
            .map_err(|_| Error::other("invalid request"))?;
        let response = self.send(request).await?;
        let status = response.status().as_u16();
        let body = response.bytes().await.map_err(|_| Error::other("HTTP response failed"))?.to_vec();
        Ok((status, body))
    }

    /// Go `s3Client.CheckBucketExistence` (`HeadBucket`),
    /// `CheckListObjects` (`ListObjectsV2`, V1 for KS3, one key under the
    /// prefix), `CheckGetObject` (a random key, `NoSuchKey` meaning the
    /// permission is there) and `CheckPutAndDeleteObject`.
    pub(crate) fn check_permission(
        &self,
        ctx: &tidb_gocontext::Context,
        perm: crate::storeapi::Permission,
        prefix: &crate::storeapi::BucketPrefix,
        op: &opendal::Operator,
    ) -> Result<()> {
        use crate::storeapi::Permission as P;
        if matches!(perm, P::PutObject | P::PutAndDeleteObject) {
            let key = crate::s3_transport::protect_key(prefix.object_key(&format!("perm-check/{}", uuid::Uuid::new_v4())));
            let put = crate::cloud::run(ctx, op.write(&key, b"check".to_vec())).map(|_| ());
            // Go deletes the probe even when the put failed.
            let delete = crate::cloud::run(ctx, op.delete(&key));
            return put.and(delete);
        }
        let bucket = reqwest::Url::parse(&self.endpoint).map_err(|_| Error::other("invalid S3 bucket URL"))?;
        let (method, url) = match perm {
            P::AccessBuckets => (reqwest::Method::HEAD, bucket),
            P::ListObjects => {
                let mut url = bucket;
                if !self.ks3 {
                    url.query_pairs_mut().append_pair("list-type", "2");
                }
                url.query_pairs_mut().append_pair("max-keys", "1").append_pair("prefix", prefix.prefix_str());
                (reqwest::Method::GET, url)
            }
            _ => {
                let mut url = bucket;
                let key = prefix.object_key(&format!("perm-check/{}", uuid::Uuid::new_v4()));
                let path = format!("{}/{}", url.path().trim_end_matches('/'), opendal::raw::percent_encode_path(&key));
                url.set_path(&path);
                (reqwest::Method::GET, url)
            }
        };
        let check = self.send_check(method, url);
        crate::error::check_ctx(ctx)?;
        let (status, body) = crate::cloud::RUNTIME.go_block_on(async {
            tokio::pin!(check);
            loop {
                tokio::select! {
                    result = &mut check => return result,
                    () = tokio::time::sleep(std::time::Duration::from_millis(20)) => crate::error::check_ctx(ctx)?,
                }
            }
        })?;
        if (200..300).contains(&status) {
            return Ok(());
        }
        #[derive(serde::Deserialize)]
        struct ServiceError {
            #[serde(rename = "Code")]
            code: String,
        }
        let code = quick_xml::de::from_reader::<_, ServiceError>(body.as_slice()).map(|e| e.code).unwrap_or_default();
        if perm == P::GetObject && code == NO_SUCH_KEY {
            return Ok(());
        }
        Err(Error::other(if code.is_empty() { format!("HTTP {status}") } else { format!("{code}: HTTP {status}") }))
    }
    /// Go `s3Client.CopyObject`: a server-side copy of `from_key` in
    /// `from_bucket` to `to_key` in this bucket, under this storage's SSE
    /// settings (a copy does not keep the source's encryption). The service's
    /// refusal is its error code (empty when it names none) and the error.
    pub(crate) async fn copy_object(
        &self,
        from_bucket: &str,
        from_key: &str,
        to_key: &str,
    ) -> std::result::Result<(), (String, Error)> {
        let unsent = |error: Error| (String::new(), error);
        let invalid = |what: &str| unsent(Error::other(format!("invalid S3 copy {what}")));
        let target = format!("{}/{}", self.endpoint, opendal::raw::percent_encode_path(to_key));
        let mut req = http::Request::put(target).header(http::header::CONTENT_LENGTH, "0");
        // Go `path.Join(FromLoc.Bucket, fromKey)`.
        let source = crate::gopath::join(&[from_bucket, from_key]);
        req = req.header("x-amz-copy-source", opendal::raw::percent_encode_path(&source));
        for (name, value) in [
            ("x-amz-server-side-encryption", &self.sse),
            ("x-amz-server-side-encryption-aws-kms-key-id", &self.sse_kms_key_id),
            ("x-amz-server-side-encryption-context", &self.sse_kms_encryption_context),
        ] {
            if !value.is_empty() {
                req = req.header(name, value.as_str());
            }
        }
        let req = req.body(Vec::new()).map_err(|_| invalid("request"))?;
        let resp = self.send(req).await.map_err(|e| unsent(e.annotate("S3 CopyObject")))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        // A 200 can still carry an `<Error>` document.
        if status.is_success() && !body.contains("<Error>") {
            return Ok(());
        }
        let code = body
            .split_once("<Code>")
            .and_then(|(_, rest)| rest.split_once("</Code>"))
            .map_or("", |(code, _)| code);
        Err((code.to_owned(), Error::other(format!("S3 CopyObject: status {}, code {code}", status.as_u16()))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `opendal`'s `build_endpoint`, which the copy request must address
    /// exactly as the storage's other requests do.
    #[test]
    fn bucket_endpoint_follows_opendal() {
        let opts = Options { no_credentials: true, ..Options::default() };
        let bucket_endpoint_of = |s3: &S3, region: &str, opts: &Options| {
            bucket_endpoint(s3, region, configured_endpoint(s3, opts).as_deref())
        };
        let s3 = |endpoint: &str, path_style: bool| S3 {
            bucket: "bkt".into(),
            endpoint: endpoint.into(),
            force_path_style: path_style,
            ..S3::default()
        };
        assert_eq!(bucket_endpoint_of(&s3("", false), "us-west-2", &opts), "https://bkt.s3.us-west-2.amazonaws.com");
        assert_eq!(bucket_endpoint_of(&s3("", true), "us-west-2", &opts), "https://s3.us-west-2.amazonaws.com/bkt");
        assert_eq!(bucket_endpoint_of(&s3("http://127.0.0.1:9000/", true), "r", &opts), "http://127.0.0.1:9000/bkt");
        assert_eq!(bucket_endpoint_of(&s3("minio.local:443", true), "r", &opts), "https://minio.local/bkt");
        assert_eq!(bucket_endpoint_of(&s3("https://bkt.oss.example.com", false), "r", &opts), "https://bkt.oss.example.com");
    }

    /// Go `ProxyFromEnvironment` honors `NO_PROXY` for non-loopback hosts as
    /// well as skipping loopback hosts; reqwest's `Proxy::custom` ignores
    /// `.no_proxy(...)`.
    #[test]
    fn http_client_honors_no_proxy_and_skips_loopback() {
        use std::io::{Read, Write};
        use std::sync::atomic::{AtomicBool, Ordering};
        let serve = |answer: &'static str, hit: Arc<AtomicBool>| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || {
                while let Ok((mut stream, _)) = listener.accept() {
                    hit.store(true, Ordering::SeqCst);
                    let mut request = [0u8; 4096];
                    let read = stream.read(&mut request).unwrap_or(0);
                    let first = String::from_utf8_lossy(&request[..read]).lines().next().unwrap_or("").to_owned();
                    let body = format!("{answer} {first}");
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                }
            });
            port
        };
        let proxy_hit = Arc::new(AtomicBool::new(false));
        let direct_hit = Arc::new(AtomicBool::new(false));
        let proxy_port = serve("proxy", Arc::clone(&proxy_hit));
        let target_port = serve("direct", Arc::clone(&direct_hit));
        let proxy_url = format!("http://127.0.0.1:{proxy_port}");
        let client = http_client_from_env(|key| match key {
            "HTTP_PROXY" => Some(proxy_url.clone()),
            "NO_PROXY" => Some(".internal.invalid,10.0.0.0/8,external.example:9002".to_owned()),
            _ => None,
        })
        .unwrap();
        crate::cloud::RUNTIME.block_on(async {
            // Loopback bypasses HTTP_PROXY even when not listed in NO_PROXY.
            let direct = client
                .get(format!("http://127.0.0.1:{target_port}/health"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert_eq!(direct, "direct GET /health HTTP/1.1");
            assert!(!proxy_hit.load(Ordering::SeqCst), "loopback must bypass HTTP_PROXY");

            // A host matched by NO_PROXY must NOT be sent to HTTP_PROXY.
            let bypassed = client.head("http://minio.internal.invalid:9001/nfs").send().await;
            assert!(
                !proxy_hit.load(Ordering::SeqCst),
                "NO_PROXY host unexpectedly routed through HTTP_PROXY (response: {bypassed:?})"
            );

            let _ = client.head("http://external.example:9002/nfs").send().await;
            assert!(!proxy_hit.load(Ordering::SeqCst), "matching port must bypass HTTP_PROXY");

            // The same host on a different port still routes through HTTP_PROXY.
            let proxied = client
                .get("http://external.example:9001/nfs")
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert_eq!(proxied, "proxy GET http://external.example:9001/nfs HTTP/1.1");
            assert!(proxy_hit.load(Ordering::SeqCst));
        });
    }
}
