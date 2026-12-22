// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go AWS SDK credential configuration shared by objstore and metering_sdk.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
use aws_credential_types::provider::ProvideCredentials;

/// Go AWS SDK profile credentials: explicit profiles bypass ambient credentials,
/// while source profiles, role assumption, SSO and credential processes remain
/// the native SDK's responsibility.
pub struct ProfileCredentials(aws_credential_types::provider::SharedCredentialsProvider);
impl ProfileCredentials {
    /// Go `config.LoadDefaultConfig` default credential chain.
    pub async fn default_chain(region: &str) -> Self {
        let chain = aws_config::default_provider::credentials::DefaultCredentialsChain::builder()
            .region(aws_types::region::Region::new(region.to_owned()))
            .build()
            .await;
        Self(aws_credential_types::provider::SharedCredentialsProvider::new(chain))
    }
    /// Go `config.WithSharedConfigProfile`: an explicitly selected AWS profile.
    pub fn new(profile: &str, region: &str) -> Self {
        let config = aws_config::provider_config::ProviderConfig::without_region()
            .with_region(Some(aws_types::region::Region::new(region.to_owned())));
        Self(
            aws_credential_types::provider::SharedCredentialsProvider::new(
                aws_config::profile::ProfileFileCredentialsProvider::builder()
                    .configure(&config)
                    .profile_name(profile)
                    .build(),
            ),
        )
    }
}
impl std::fmt::Debug for ProfileCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProfileCredentials")
    }
}

impl reqsign_core::ProvideCredential for ProfileCredentials {
    type Credential = AwsCredential;

    /// Go `aws.CredentialsProvider.Retrieve`.
    async fn provide_credential(
        &self,
        _ctx: &reqsign_core::Context,
    ) -> reqsign_core::Result<Option<AwsCredential>> {
        let credentials = self.0.provide_credentials().await.map_err(|_| {
            reqsign_core::Error::credential_invalid("cannot load S3 profile credentials")
        })?;
        Ok(Some(AwsCredential {
            access_key_id: credentials.access_key_id().to_owned(),
            secret_access_key: credentials.secret_access_key().to_owned(),
            session_token: credentials.session_token().map(str::to_owned),
            expires_in: credentials.expiry().and_then(|expiry| {
                let seconds = expiry.duration_since(std::time::UNIX_EPOCH).ok()?.as_secs();
                reqsign_core::time::Timestamp::from_second(i64::try_from(seconds).ok()?).ok()
            }),
        }))
    }
}

/// The AWS credentials requests are signed with.
pub type AwsCredential = reqsign_aws_v4::Credential;

/// Go `config.LoadDefaultConfig`'s `BaseEndpoint`: `AWS_ENDPOINT_URL`, else
/// the profile's `endpoint_url`.
pub async fn configured_endpoint_url() -> Option<String> {
    aws_config::default_provider::endpoint_url::endpoint_url_provider(
        &aws_config::provider_config::ProviderConfig::default(),
    )
    .await
}

/// One AWS credential source shared by everything that signs for a storage
/// (`opendal` and the hand-made requests), so all sign with the same source.
pub type SharedAwsCredentials =
    std::sync::Arc<dyn reqsign_core::ProvideCredentialDyn<Credential = AwsCredential>>;

/// The signing context reqsign's providers and signers run in: HTTP through
/// `client`, files through Tokio, the process environment, and RustCrypto.
#[must_use]
pub fn signing_context(client: reqwest::Client) -> reqsign_core::Context {
    reqsign_core::Context::new()
        .with_http_send(reqsign_http_send_reqwest::ReqwestHttpSend::new(client))
        .with_file_read(reqsign_file_read_tokio::TokioFileRead)
        .with_env(reqsign_core::OsEnv)
        .with_crypto(reqsign_crypto_rustcrypto::RustCryptoProvider::new())
}

impl ProfileCredentials {
    /// Go `metering_sdk/provider.NewS3Provider` config.LoadDefaultConfig and
    /// stscreds.NewAssumeRoleProvider, including the shared endpoint and defaults.
    pub async fn meter(
        region: &str,
        endpoint: &str,
        access_key: &str,
        secret_key: &str,
        token: &str,
        role: &str,
    ) -> Result<(Self, String), String> {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if !region.is_empty() {
            loader = loader.region(aws_types::region::Region::new(region.to_owned()));
        }
        if !endpoint.is_empty() {
            loader = loader.endpoint_url(endpoint);
        }
        if !access_key.is_empty() && !secret_key.is_empty() {
            loader = loader.credentials_provider(aws_credential_types::Credentials::new(
                access_key,
                secret_key,
                (!token.is_empty()).then(|| token.to_owned()),
                None,
                "StaticCredentials",
            ));
        }
        let config = loader.load().await;
        let region = config
            .region()
            .map(|r| r.as_ref().to_owned())
            .unwrap_or_default();
        let credentials = if role.is_empty() {
            config
                .credentials_provider()
                .ok_or_else(|| "AWS credentials provider not found".to_owned())?
        } else {
            let session = format!(
                "aws-go-sdk-{}",
                chrono::Utc::now().timestamp_nanos_opt().unwrap()
            );
            let provider = aws_config::sts::AssumeRoleProvider::builder(role)
                .configure(&config)
                .session_name(session)
                .session_length(std::time::Duration::from_secs(900))
                .build()
                .await;
            aws_credential_types::provider::SharedCredentialsProvider::new(provider)
        };
        Ok((Self(credentials), region))
    }
}
