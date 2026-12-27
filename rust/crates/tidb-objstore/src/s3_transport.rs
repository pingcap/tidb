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

//! What Go's S3 SDK clients put on a request that `opendal` does not: the
//! canned ACL of `s3Client.PutObject` / `CreateMultipartUpload`
//! (`options.Acl`), and `s3store.NewKS3Storage`'s KS3 SDK V2 signature in
//! place of SigV4.
use hmac::{KeyInit as _, Mac};
use http::{HeaderMap, Request, Response};
use reqsign_core::{ProvideCredential as _, SignRequest as _};

pub(crate) struct Transport {
    /// Sends the signed request.
    pub sender: opendal_http_transport_reqwest::ReqwestTransport,
    pub signer: Signer,
    pub acl: String,
    /// Go `SSEKMSEncryptionContext` of `PutObject` and
    /// `CreateMultipartUpload`; empty sends none.
    pub sse_kms_encryption_context: String,
}

/// What the storage's client does to each request before it goes out.
#[derive(Clone)]
pub(crate) struct Signer {
    /// What credentials load and requests sign through.
    pub ctx: reqsign_core::Context,
    /// `None` sends the request anonymously (Go `NoCredentials`).
    pub credentials: crate::s3client::Credentials,
    pub region: String,
    pub bucket: String,
    pub path_style: bool,
    pub ks3: bool,
    /// Go `opts.AccessRecording`.
    pub access_rec: Option<std::sync::Arc<tidb_objstore_recording::AccessStats>>,
}

impl Signer {
    /// The request of one attempt: signed with SigV4, or as the KS3 SDK's
    /// `v2.Sign`, then counted. Go counts in the last Finalize middleware
    /// (KS3: a Send handler), so a request that is not signed is no request.
    pub(crate) async fn sign<B>(&self, mut req: Request<B>) -> Result<Request<B>, &'static str> {
        const SIGNING_FAILED: &str = "object storage signing failed";
        const NO_CREDENTIALS: &str = "get identity: get credentials failed";
        if let Some(credentials) = &self.credentials {
            let cred =
                credentials.provide_credential(&self.ctx).await.ok().flatten().ok_or(NO_CREDENTIALS)?;
            req.headers_mut().remove(http::header::AUTHORIZATION);
            if self.ks3 {
                req.headers_mut().remove("x-amz-date");
                req.headers_mut().remove("x-amz-content-sha256");
                let url = url::Url::parse(&req.uri().to_string()).map_err(|_| SIGNING_FAILED)?;
                let method = req.method().as_str().to_owned();
                let now = chrono::Utc::now();
                sign_v2(&method, &url, req.headers_mut(), &self.bucket, self.path_style, &cred, now)
                    .map_err(|()| SIGNING_FAILED)?;
            } else {
                // `opendal` signed the request before: the signer would keep
                // that date, and sign with the time of now.
                req.headers_mut().remove("x-amz-date");
                req.headers_mut().remove("x-amz-security-token");
                req = sign_v4(&self.ctx, &self.region, req, &cred).await.map_err(|()| SIGNING_FAILED)?;
            }
        }
        if let Some(rec) = &self.access_rec {
            rec.rec_request(Some(req.method().as_str()));
        }
        Ok(req)
    }
}

/// The prefix of the texts of this crate's own transport errors, which
/// [`crate::cloud::native_error`] shows (a service's are parsed there).
pub(crate) const OWN_ERROR: &str = "objstore: ";

/// Stands for "nothing" where `opendal` would drop a part of an object key;
/// a noncharacter, so no key holds it.
const KEEP: char = '\u{10FFFE}';
/// [`KEEP`] in a request's URI.
const KEEP_ENCODED: &str = "%F4%8F%BF%BE";

/// `key` as `opendal` must be given it. Go sends an S3 or OSS key as it is;
/// `opendal` drops its empty and `.` segments (`normalize_path`), so those
/// are marked, and [`raw_key_uri`] takes the marks out of the request.
pub(crate) fn protect_key(key: String) -> String {
    let segments = key.split('/').count();
    let dropped = |(i, segment): (usize, &str)| (segment.is_empty() && i + 1 < segments) || segment == "." || segment == "..";
    if !key.split('/').enumerate().any(dropped) {
        return key;
    }
    let mut protected = String::with_capacity(key.len() + KEEP.len_utf8());
    for (i, segment) in key.split('/').enumerate() {
        if i > 0 {
            protected.push('/');
        }
        if dropped((i, segment)) {
            protected.push(KEEP);
        }
        protected.push_str(segment);
    }
    protected
}

/// Whether `key` holds [`protect_key`]'s marks.
pub(crate) fn is_protected(key: &str) -> bool {
    key.contains(KEEP)
}

/// Takes [`protect_key`]'s marks out of a request's URI. The HTTP client
/// resolves `.` and `..` segments, so a key with one is refused instead of
/// naming another object.
pub(crate) fn raw_key_uri(uri: &mut http::Uri) -> opendal::Result<()> {
    let marked = uri.to_string();
    if !marked.contains(KEEP_ENCODED) {
        return Ok(());
    }
    let raw = marked.replace(KEEP_ENCODED, "");
    let path = raw.split('?').next().unwrap_or_default();
    if path.split('/').any(|segment| segment == "." || segment == "..") {
        return Err(opendal::Error::new(
            opendal::ErrorKind::Unsupported,
            format!("{OWN_ERROR}an object key with a '.' or '..' path segment is not supported"),
        ));
    }
    *uri = raw
        .parse()
        .map_err(|_| opendal::Error::new(opendal::ErrorKind::Unexpected, format!("{OWN_ERROR}invalid object key")))?;
    Ok(())
}

impl opendal::HttpTransport for Transport {
    /// Go `client.PutObject` / `CreateMultipartUpload` and its SDK's
    /// attempts.
    async fn fetch(&self, mut req: Request<opendal::Buffer>) -> opendal::Result<Response<opendal::HttpBody>> {
        raw_key_uri(req.uri_mut())?;
        let has = |name: &str| {
            req.uri().query().is_some_and(|q| q.split('&').any(|p| p.split('=').next() == Some(name)))
        };
        let creates = req.method() == http::Method::PUT && !has("partNumber")
            || req.method() == http::Method::POST && has("uploads");
        if creates {
            let mut headers = vec![("x-amz-acl", &self.acl)];
            if !self.signer.ks3 {
                headers.push(("x-amz-server-side-encryption-context", &self.sse_kms_encryption_context));
            }
            for (name, value) in headers {
                if !value.is_empty() {
                    req.headers_mut().insert(name, value.parse().map_err(|_| own_error("invalid request header"))?);
                }
            }
        }
        crate::retry::Retryer::S3
            .fetch(|| {
                let req = req.clone();
                async move { self.sender.fetch(self.signer.sign(req).await.map_err(own_error)?).await }
            })
            .await
    }
}

fn own_error(text: &str) -> opendal::Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, format!("{OWN_ERROR}{text}"))
}

/// SigV4-signs `req` for S3 in `region` with `cred` (`aws-sdk`'s signer).
async fn sign_v4<B>(
    ctx: &reqsign_core::Context,
    region: &str,
    req: Request<B>,
    cred: &tidb_aws_sdk::AwsCredential,
) -> Result<Request<B>, ()> {
    let (mut parts, body) = req.into_parts();
    reqsign_aws_v4::RequestSigner::new("s3", region)
        .sign_request(ctx, &mut parts, Some(cred), None)
        .await
        .map_err(|_| ())?;
    Ok(Request::from_parts(parts, body))
}

/// Go KS3 SDK `v2.signer.build`: canonical headers/resource and HMAC-SHA1.
pub(crate) fn sign_v2(
    method: &str,
    url: &url::Url,
    headers: &mut HeaderMap,
    bucket: &str,
    path_style: bool,
    cred: &tidb_aws_sdk::AwsCredential,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), ()> {
    let date = now.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    headers.insert("date", date.parse().map_err(|_| ())?);
    // Go KS3 SDK v2 does not transmit SessionToken, including when the
    // native preparatory AWS signer added it.
    headers.remove("x-amz-security-token");
    let mut canonical = std::collections::BTreeMap::new();
    for name in headers
        .keys()
        .filter(|name| name.as_str().starts_with("x-amz-"))
    {
        let values = headers
            .get_all(name)
            .iter()
            .map(|v| v.to_str().map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ())?;
        canonical.insert(name.as_str(), values.join(","));
    }
    let mut resource = if path_style {
        url.path().to_owned()
    } else {
        format!("/{bucket}{}", url.path())
    };
    if resource == format!("/{bucket}") {
        resource.push('/');
    }
    let allowed = [
        "acl",
        "lifecycle",
        "location",
        "logging",
        "notification",
        "policy",
        "requestPayment",
        "torrent",
        "uploadId",
        "uploads",
        "versionId",
        "versioning",
        "versions",
        "website",
        "delete",
        "thumbnail",
        "cors",
        "pfop",
        "querypfop",
        "partNumber",
        "response-content-type",
        "response-content-language",
        "response-expires",
        "response-cache-control",
        "response-content-disposition",
        "response-content-encoding",
        "tagging",
        "fetch",
        "copy",
        "mirror",
        "restore",
    ];
    let mut query = std::collections::BTreeMap::<String, Vec<String>>::new();
    for (name, value) in url.query_pairs() {
        if allowed.contains(&name.as_ref()) {
            query
                .entry(name.into_owned())
                .or_default()
                .push(value.into_owned());
        }
    }
    if !query.is_empty() {
        resource.push('?');
        resource.push_str(
            &query
                .into_iter()
                .map(|(name, values)| {
                    let value = values.join(",");
                    if value.is_empty() {
                        name
                    } else {
                        format!("{name}={value}")
                    }
                })
                .collect::<Vec<_>>()
                .join("&"),
        );
    }
    let get = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    let mut text = format!(
        "{method}\n{}\n{}\n{date}\n",
        get("content-md5"),
        get("content-type")
    );
    for (name, value) in canonical {
        text.push_str(&format!("{name}:{value}\n"));
    }
    text.push_str(&resource);
    let mut mac = hmac::Hmac::<sha1::Sha1>::new_from_slice(cred.secret_access_key.as_bytes())
        .map_err(|_| ())?;
    mac.update(text.as_bytes());
    let signature = tidb_goruntime::go_base64::encode_to_string(&mac.finalize().into_bytes());
    headers.insert(
        "authorization",
        format!("AWS {}:{signature}", cred.access_key_id)
            .parse()
            .map_err(|_| ())?,
    );
    headers
        .get_mut("authorization")
        .unwrap()
        .set_sensitive(true);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request that was signed before, at another time and with another
    /// session, is signed as a new one: `opendal` signs each request first,
    /// and a retry comes a second or more after that.
    #[test]
    fn a_signed_request_is_signed_anew() {
        let keys = reqsign_aws_v4::StaticCredentialProvider::new("ak", "sk");
        let signer = Signer {
            ctx: tidb_aws_sdk::signing_context(crate::s3client::http_client().unwrap()),
            credentials: Some(std::sync::Arc::new(keys)),
            region: "us-east-1".into(),
            bucket: "b".into(),
            path_style: true,
            ks3: false,
            access_rec: None,
        };
        let sign = |old: &[(&str, &str)]| {
            let mut req = Request::get("http://127.0.0.1:1/b/f");
            for (name, value) in old {
                req = req.header(*name, *value);
            }
            let req = req.body(()).unwrap();
            crate::cloud::RUNTIME.block_on(signer.sign(req)).unwrap().into_parts().0.headers
        };
        let old = [
            ("authorization", "old"),
            ("x-amz-date", "20200101T000000Z"),
            ("x-amz-security-token", "old"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ];
        // Two in a row are in the same second, but for a rare one.
        for _ in 0..10 {
            let (again, new) = (sign(&old), sign(&[]));
            assert_ne!(again["x-amz-date"], "20200101T000000Z");
            if again["x-amz-date"] == new["x-amz-date"] {
                assert_eq!(again, new);
                return;
            }
        }
        panic!("never signed with the date of now");
    }

    /// Go `zzprobe/o15_extstore.TestKS3V2Signature`.
    #[test]
    fn test_ks3_v2_signature() {
        let url = url::Url::parse("http://127.0.0.1:1234/bucket/base/tenant/file").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-acl", "private".parse().unwrap());
        let mut cred = tidb_aws_sdk::AwsCredential {
            access_key_id: "fixture".into(),
            secret_access_key: "fixture".into(),
            session_token: None,
            expires_in: None,
        };
        sign_v2(
            "PUT",
            &url,
            &mut headers,
            "bucket",
            true,
            &cred,
            chrono::DateTime::from_timestamp(1702743657, 0).unwrap(),
        )
        .unwrap();
        assert_eq!(headers["date"], "Sat, 16 Dec 2023 16:20:57 GMT");
        assert_eq!(
            headers["authorization"],
            "AWS fixture:LUEDixzKXtZyrC5iF53ozMJNQJw="
        );
        // Go `TestKS3V2SignatureToken` captures the same signature with STS credentials.
        cred.session_token = Some("session_fixture".into());
        headers.insert("x-amz-security-token", "session_fixture".parse().unwrap());
        sign_v2(
            "PUT",
            &url,
            &mut headers,
            "bucket",
            true,
            &cred,
            chrono::DateTime::from_timestamp(1702743657, 0).unwrap(),
        )
        .unwrap();
        assert!(headers["authorization"].is_sensitive());
        assert!(!headers.contains_key("x-amz-security-token"));
        assert_eq!(
            headers["authorization"],
            "AWS fixture:LUEDixzKXtZyrC5iF53ozMJNQJw="
        );
    }
}
