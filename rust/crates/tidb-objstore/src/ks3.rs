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

//! What only a KS3 storage does (Go `pkg/objstore/s3store/ks3.go`).

use std::time::Duration;

/// Go `metadataCredentialsEndpoint` of the KS3 SDK.
const METADATA_CREDENTIALS_ENDPOINT: &str = "http://169.254.169.254/latest/meta-data/iam/security-credentials/";
/// Go `EC2RoleProvider{ExpiryWindow: 5 * time.Minute}` of the SDK's
/// `DefaultChainCredentials`.
const EXPIRY_WINDOW: chrono::TimeDelta = chrono::TimeDelta::minutes(5);
/// Go `http.DefaultTransport`'s dial timeout.
const DIAL_TIMEOUT: Duration = Duration::from_secs(30);

/// Go `maybeObjectAlreadyExists`: some versions of the server answer
/// `ObjectAlreayExists`.
pub(crate) fn maybe_object_already_exists(code: &str) -> bool {
    code == "ObjectAlreayExists" || code == "ObjectAlreadyExists"
}

/// The KS3 SDK's `EC2RoleProvider`: the credentials of the host's role, from
/// its metadata service.
#[derive(Debug)]
pub(crate) struct Ec2RoleProvider {
    endpoint: String,
    current: tokio::sync::Mutex<Option<(tidb_aws_sdk::AwsCredential, chrono::DateTime<chrono::Utc>)>>,
}

impl Default for Ec2RoleProvider {
    fn default() -> Self {
        Self::at(METADATA_CREDENTIALS_ENDPOINT)
    }
}

/// Go `ec2RoleCredRespBody`.
#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RoleCredentials {
    expiration: String,
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    token: String,
}

impl Ec2RoleProvider {
    pub(crate) fn at(endpoint: &str) -> Self {
        Self { endpoint: endpoint.to_owned(), current: tokio::sync::Mutex::default() }
    }

    async fn get(&self, ctx: &reqsign_core::Context, name: &str) -> reqsign_core::Result<String> {
        let invalid = |what| reqsign_core::Error::credential_invalid(what);
        let request = http::Request::get(format!("{}{name}", self.endpoint))
            .body(Default::default())
            .map_err(|_| invalid("invalid EC2 role request"))?;
        let response = tokio::time::timeout(DIAL_TIMEOUT, ctx.http_send_as_string(request))
            .await
            .map_err(|_| invalid("the EC2 metadata service does not answer"))??;
        if !response.status().is_success() {
            return Err(invalid("the EC2 metadata service has no role"));
        }
        Ok(response.into_body())
    }
}

impl reqsign_core::ProvideCredential for Ec2RoleProvider {
    type Credential = tidb_aws_sdk::AwsCredential;

    /// Go `EC2RoleProvider.Retrieve`, again once the credentials expire.
    async fn provide_credential(
        &self,
        ctx: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<tidb_aws_sdk::AwsCredential>> {
        let mut current = self.current.lock().await;
        if let Some((credential, _)) = current.as_ref().filter(|(_, expires_on)| *expires_on >= chrono::Utc::now()) {
            return Ok(Some(credential.clone()));
        }
        let roles = self.get(ctx, "").await?;
        let Some(role) = roles.lines().next() else {
            return Err(reqsign_core::Error::credential_invalid("empty EC2 Role list"));
        };
        let body = self.get(ctx, role).await?;
        let role: RoleCredentials = serde_json::from_str(&body)
            .map_err(|_| reqsign_core::Error::credential_invalid("failed to decode EC2 Role credentials"))?;
        let expiration = chrono::DateTime::parse_from_rfc3339(&role.expiration)
            .map_err(|_| reqsign_core::Error::credential_invalid("failed to decode EC2 Role credentials"))?
            .to_utc();
        let credential = tidb_aws_sdk::AwsCredential {
            access_key_id: role.access_key_id,
            secret_access_key: role.secret_access_key,
            session_token: (!role.token.is_empty()).then_some(role.token),
            expires_in: reqsign_core::time::Timestamp::from_second(expiration.timestamp()).ok(),
        };
        *current = Some((credential.clone(), expiration - EXPIRY_WINDOW));
        Ok(Some(credential))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqsign_core::ProvideCredential as _;
    use tidb_goruntime::proc::GoBlockOn as _;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::{Arc, Mutex};

    /// One request as the server saw it.
    #[derive(Clone, Debug, Default)]
    struct Seen {
        line: String,
        authorization: String,
        copy_source: String,
    }

    /// A server that answers `reply(line)` (a status and a body) and keeps
    /// what it was asked.
    fn serve(reply: impl Fn(usize, &str) -> (u16, String) + Send + Sync + 'static) -> (String, Arc<Mutex<Vec<Seen>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let log = Arc::new(Mutex::new(Vec::new()));
        let (seen, reply) = (Arc::clone(&log), Arc::new(reply));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let (seen, reply) = (Arc::clone(&seen), Arc::clone(&reply));
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let (mut request, mut length) = (Seen { line: line.trim().to_owned(), ..Seen::default() }, 0);
                        loop {
                            let mut header = String::new();
                            reader.read_line(&mut header).unwrap();
                            let Some((name, value)) = header.trim().split_once(':') else { break };
                            let value = value.trim().to_owned();
                            match name.to_ascii_lowercase().as_str() {
                                "content-length" => length = value.parse().unwrap(),
                                "authorization" => request.authorization = value,
                                "x-amz-copy-source" => request.copy_source = value,
                                _ => {}
                            }
                        }
                        reader.read_exact(&mut vec![0; length]).unwrap();
                        let nth = {
                            let mut seen = seen.lock().unwrap();
                            seen.push(request);
                            seen.len() - 1
                        };
                        let (status, body) = reply(nth, line.trim());
                        write!(stream, "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
                    }
                });
            }
        });
        (address, log)
    }

    fn ks3(address: &str, bucket: &str, prefix: &str, key: &str) -> Arc<dyn crate::storeapi::Storage> {
        crate::new_from_url(
            &tidb_gocontext::Context::background(),
            &format!("ks3://{bucket}/{prefix}?endpoint={address}&region=BEIJING&access-key={key}&secret-access-key=sk&force-path-style=true"),
        )
        .unwrap()
    }

    /// Go `KS3Storage.CopyFrom`: the source may be in any bucket, and an
    /// object already at the target is deleted before the copy runs again.
    #[test]
    fn a_ks3_copy_crosses_buckets_and_replaces_the_target() {
        let (address, log) = serve(|nth, line| match line.split(' ').next().unwrap() {
            "PUT" if nth == 0 => (409, "<Error><Code>ObjectAlreadyExists</Code></Error>".into()),
            "DELETE" => (204, String::new()),
            _ => (200, String::new()),
        });
        let (source, target) = (ks3(&address, "snapshot", "full", "ak1"), ks3(&address, "logs", "log", "ak2"));
        let spec = crate::storeapi::CopySpec { from: "1/a.sst".into(), to: "ingested/a.sst".into() };
        target.as_copier().unwrap().copy_from(&tidb_gocontext::Context::background(), &*source, &spec).unwrap();
        let seen = log.lock().unwrap().clone();
        let copy = "PUT /logs/log/ingested/a.sst HTTP/1.1";
        assert_eq!(
            seen.iter().map(|request| request.line.as_str()).collect::<Vec<_>>(),
            [copy, "DELETE /logs/log/ingested/a.sst HTTP/1.1", copy]
        );
        for request in [&seen[0], &seen[2]] {
            assert_eq!(request.copy_source, "snapshot/full/1/a.sst");
            // The source storage's client sends it, with KS3's V2 signature.
            assert!(request.authorization.starts_with("AWS ak1:"), "{}", request.authorization);
        }
    }

    /// Any other refusal of the service ends the copy.
    #[test]
    fn a_ks3_copy_reports_a_missing_source() {
        let (address, log) = serve(|_, _| (404, "<Error><Code>NoSuchKey</Code></Error>".into()));
        let store = ks3(&address, "b", "p", "ak");
        let spec = crate::storeapi::CopySpec { from: "x".into(), to: "y".into() };
        let error = store
            .as_copier()
            .unwrap()
            .copy_from(&tidb_gocontext::Context::background(), &*store, &spec)
            .unwrap_err()
            .to_string();
        assert!(error.contains("NoSuchKey"), "{error}");
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    /// The KS3 SDK's `EC2RoleProvider`: the first role listed, kept until
    /// five minutes before it expires.
    #[test]
    fn the_instance_role_gives_the_credentials() {
        for (left, asks_again) in [(3600, false), (240, true)] {
            let expiration = (chrono::Utc::now() + chrono::TimeDelta::seconds(left)).to_rfc3339();
            let (address, log) = serve(move |_, line| match line {
                "GET /roles/ HTTP/1.1" => (200, "first\nsecond\n".into()),
                "GET /roles/first HTTP/1.1" => (
                    200,
                    format!(r#"{{"Code":"Success","AccessKeyId":"ak","SecretAccessKey":"sk","Token":"t","Expiration":"{expiration}"}}"#),
                ),
                _ => (404, String::new()),
            });
            let provider = Ec2RoleProvider::at(&format!("{address}/roles/"));
            let context = tidb_aws_sdk::signing_context(crate::s3client::http_client().unwrap());
            for _ in 0..2 {
                let credential = crate::cloud::RUNTIME.go_block_on(provider.provide_credential(&context)).unwrap().unwrap();
                assert_eq!(
                    (credential.access_key_id.as_str(), credential.secret_access_key.as_str(), credential.session_token.as_deref()),
                    ("ak", "sk", Some("t"))
                );
            }
            assert_eq!(log.lock().unwrap().len(), if asks_again { 4 } else { 2 });
        }
        let (address, _) = serve(|_, _| (404, String::new()));
        let provider = Ec2RoleProvider::at(&format!("{address}/roles/"));
        let context = tidb_aws_sdk::signing_context(crate::s3client::http_client().unwrap());
        assert!(crate::cloud::RUNTIME.go_block_on(provider.provide_credential(&context)).is_err());
    }
}
