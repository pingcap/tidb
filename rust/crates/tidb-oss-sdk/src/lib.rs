// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `github.com/aliyun/alibabacloud-oss-go-sdk-v2` as consumed by TiDB.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
mod assume_role;
pub mod credentials;
mod default_provider;
pub mod signer;
use std::sync::Arc;

/// Go OSS SDK client's signing step: every request it sends is signed with
/// OSS V4 credentials.
pub struct Signer {
    /// Go `Config.CredentialsProvider`.
    pub credentials: Arc<credentials::Credentials>,
    /// Go `Config.Region`.
    pub region: String,
    /// Go request `Bucket`.
    pub bucket: String,
    /// Go SDK IP endpoint addressing.
    pub path_style: bool,
}

impl Signer {
    /// The credential a request is signed with.
    pub async fn credential(&self) -> Result<credentials::Credential, &'static str> {
        self.credentials.load().await.ok().flatten().ok_or("OSS credentials unavailable")
    }

    /// Go `SignerV4.Sign` at the final request boundary.
    pub async fn sign<B>(&self, mut request: http::Request<B>) -> Result<http::Request<B>, &'static str> {
        const SIGNING_FAILED: &str = "OSS request signing failed";
        let mut url = url::Url::parse(&request.uri().to_string()).map_err(|_| SIGNING_FAILED)?;
        let path = percent_encoding::percent_decode_str(url.path()).decode_utf8().map_err(|_| SIGNING_FAILED)?;
        // A key may start with `/`: only the URL's own separator goes.
        let bucket_path = if self.path_style { format!("/{}/", self.bucket) } else { "/".to_owned() };
        let key = path.strip_prefix(&bucket_path).unwrap_or_default().to_owned();
        let credential = self.credential().await?;
        request.headers_mut().remove(http::header::AUTHORIZATION);
        let method = request.method().as_str().to_owned();
        signer::sign(
            &method,
            &mut url,
            request.headers_mut(),
            &self.bucket,
            &key,
            &self.region,
            &credential,
            None,
            chrono::Utc::now(),
        )
        .map_err(|()| SIGNING_FAILED)?;
        *request.uri_mut() = url.as_str().parse().map_err(|_| SIGNING_FAILED)?;
        Ok(request)
    }
}

/// Go OSS SDK client's transport under `opendal`.
pub struct Transport {
    /// Go `Config.HTTPClient`.
    pub sender: opendal_http_transport_reqwest::ReqwestTransport,
    /// What authorizes each of them.
    pub signer: Arc<Signer>,
}

impl opendal::HttpTransport for Transport {
    async fn fetch(&self, request: http::Request<opendal::Buffer>) -> opendal::Result<http::Response<opendal::HttpBody>> {
        let request = self
            .signer
            .sign(request)
            .await
            .map_err(|text| opendal::Error::new(opendal::ErrorKind::Unexpected, text))?;
        self.sender.fetch(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A key is signed as it is, one that starts with `/` too: the service
    /// signs the key it was asked for.
    #[test]
    fn a_key_that_starts_with_a_slash_is_signed_whole() {
        let signer = |path_style| Signer {
            credentials: Arc::new(credentials::Credentials::new("ak", "sk", "", "", "")),
            region: "r".to_owned(),
            bucket: "b".to_owned(),
            path_style,
        };
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for (path_style, target) in [(false, "http://b.oss.test//a%20b"), (true, "http://127.0.0.1/b//a%20b")] {
            let signer = signer(path_style);
            runtime.block_on(async {
                let request = signer.sign(http::Request::get(target).body(()).unwrap()).await.unwrap();
                let date = request.headers()["x-oss-date"].to_str().unwrap();
                let now = chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ").unwrap().and_utc();
                let (mut url, mut headers) = (target.parse().unwrap(), http::HeaderMap::new());
                let credential = signer.credential().await.unwrap();
                signer::sign("GET", &mut url, &mut headers, "b", "/a b", "r", &credential, None, now).unwrap();
                assert_eq!(request.headers()["authorization"], headers["authorization"], "{target}");
            });
        }
    }
}
