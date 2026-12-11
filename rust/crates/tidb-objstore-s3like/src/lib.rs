//! Go `pkg/objstore/s3like`: the S3 backend options a storage URL or BR
//! configuration carries, and their application to `backuppb.S3`
//! (`store.go`, `interface.go`). The S3 client itself is
//! `tidb-planner-extstore`'s; flag parsing is not ported.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_proto::backup::S3;

/// Go `OSSProvider`.
pub const OSS_PROVIDER: &str = "oss-sdk";

/// Go `HardcodedChunkSize`: the part size of a compressed upload.
pub const HARDCODED_CHUNK_SIZE: usize = 5 * 1024 * 1024;

/// Go `WriteBufferSize`: the default part size of an upload.
pub const WRITE_BUFFER_SIZE: usize = 5 * 1024 * 1024;
/// Go `KS3SDKProvider`.
pub const KS3_SDK_PROVIDER: &str = "ks3-sdk";
/// Go `TOSProvider` (51945ff0b92): the provider name for native Volcengine TOS.
pub const TOS_PROVIDER: &str = "tos-sdk";

/// Go `S3AccessKey`, the URL query key of the access key.
pub const S3_ACCESS_KEY: &str = "access-key";
/// Go `S3SecretAccessKey`.
pub const S3_SECRET_ACCESS_KEY: &str = "secret-access-key";
/// Go `S3RoleARN`.
pub const S3_ROLE_ARN: &str = "role-arn";
/// Go `S3ExternalID`.
pub const S3_EXTERNAL_ID: &str = "external-id";

/// Go `domainAWS`.
const DOMAIN_AWS: &str = "amazonaws.com";
/// Go `sseAWSKMS`: an SSE-KMS mode that accepts an encryption context.
const SSE_AWS_KMS: &str = "aws:kms";
/// Go `sseAWSKMSDSSE`.
const SSE_AWS_KMS_DSSE: &str = "aws:kms:dsse";

/// Go `berrors.ErrStorageInvalidConfig` annotated with `msg`.
pub fn invalid_config(msg: &str) -> String {
    format!("{msg}: [BR:ExternalStorage:ErrStorageInvalidConfig]invalid external storage config")
}

/// Go `S3BackendOptions`. Deliberately no `Debug`: it holds credentials.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct S3BackendOptions {
    /// Go `Endpoint` (json `endpoint`).
    pub endpoint: String,
    /// Go `Region` (json `region`).
    pub region: String,
    /// Go `StorageClass` (json `storage-class`).
    pub storage_class: String,
    /// Go `Sse` (json `sse`).
    pub sse: String,
    /// Go `SseKmsKeyID` (json `sse-kms-key-id`).
    pub sse_kms_key_id: String,
    /// Go `SseKmsContext` (json `sse-kms-context`): raw JSON, which
    /// [`S3BackendOptions::apply`] encodes for the protocol.
    pub sse_kms_context: String,
    /// Go `ACL` (json `acl`).
    pub acl: String,
    /// Go `AccessKey` (json `access-key`).
    pub access_key: String,
    /// Go `SecretAccessKey` (json `secret-access-key`).
    pub secret_access_key: String,
    /// Go `SessionToken` (json `session-token`).
    pub session_token: String,
    /// Go `Provider` (json `provider`).
    pub provider: String,
    /// Go `ForcePathStyle` (json `force-path-style`).
    pub force_path_style: bool,
    /// Go `UseAccelerateEndpoint` (json `use-accelerate-endpoint`).
    pub use_accelerate_endpoint: bool,
    /// Go `RoleARN` (json `role-arn`).
    pub role_arn: String,
    /// Go `ExternalID` (json `external-id`).
    pub external_id: String,
    /// Go `Profile` (json `profile`).
    pub profile: String,
    /// Go `ObjectLockEnabled` (json `object-lock-enabled`).
    pub object_lock_enabled: bool,
}

impl S3BackendOptions {
    /// Go `S3BackendOptions.Apply`: checks the endpoint and the key pair,
    /// then copies the options onto `s3`.
    pub fn apply(&self, s3: &mut S3) -> Result<(), String> {
        if !self.endpoint.is_empty() {
            // The parser error would quote the credential-bearing endpoint.
            let u = tidb_go_url::parse(&self.endpoint)
                .map_err(|_| invalid_config("invalid S3 endpoint URL"))?;
            if u.scheme.is_empty() {
                return Err("scheme not found in endpoint".into());
            }
            if u.host.is_empty() {
                return Err("host not found in endpoint".into());
            }
        }
        if self.profile.is_empty() {
            if self.access_key.is_empty() && !self.secret_access_key.is_empty() {
                return Err(invalid_config("access_key not found"));
            }
            if !self.access_key.is_empty() && self.secret_access_key.is_empty() {
                return Err(invalid_config("secret_access_key not found"));
            }
        }
        let encryption_context = encode_sse_kms_context(&self.sse_kms_context)?;
        // AWS rejects a context header unless the request explicitly selects
        // SSE-KMS, even when the bucket default is SSE-KMS.
        if !encryption_context.is_empty()
            && matches!(self.provider.as_str(), "" | "aws")
            && self.sse != SSE_AWS_KMS
            && self.sse != SSE_AWS_KMS_DSSE
        {
            return Err(invalid_config(&format!(
                "sse-kms-context requires sse={SSE_AWS_KMS} or sse={SSE_AWS_KMS_DSSE}"
            )));
        }
        s3.endpoint = self
            .endpoint
            .strip_suffix('/')
            .unwrap_or(&self.endpoint)
            .to_owned();
        s3.region.clone_from(&self.region);
        s3.storage_class.clone_from(&self.storage_class);
        s3.sse.clone_from(&self.sse);
        s3.sse_kms_key_id.clone_from(&self.sse_kms_key_id);
        s3.sse_kms_encryption_context = encryption_context;
        s3.acl.clone_from(&self.acl);
        s3.access_key.clone_from(&self.access_key);
        s3.secret_access_key.clone_from(&self.secret_access_key);
        s3.session_token.clone_from(&self.session_token);
        s3.force_path_style = self.force_path_style;
        s3.role_arn.clone_from(&self.role_arn);
        s3.external_id.clone_from(&self.external_id);
        s3.provider.clone_from(&self.provider);
        s3.profile.clone_from(&self.profile);
        Ok(())
    }

    /// Go `S3BackendOptions.SetForcePathStyle`: only ever turns path style
    /// off, for providers and AWS endpoints that need virtual-hosted style.
    pub fn set_force_path_style(&mut self, raw_url: &str) {
        if matches!(self.provider.as_str(), "alibaba" | "netease" | "tencent")
            || self.use_accelerate_endpoint
            || use_virtual_host_style_by_default(self, raw_url)
        {
            self.force_path_style = false;
        }
    }
}

/// Go `useVirtualHostStyleByDefault` (51945ff0b92 adds Volcengine). An
/// explicit `force-path-style` in the URL wins.
fn use_virtual_host_style_by_default(opts: &S3BackendOptions, raw_url: &str) -> bool {
    if raw_url.is_empty()
        || raw_url.contains("force-path-style")
        || raw_url.contains("force_path_style")
    {
        return false;
    }
    opts.provider == "aws"
        || opts.provider == "volcengine"
        || opts.endpoint.contains(DOMAIN_AWS)
        || !opts.role_arn.is_empty()
}

/// Go `encodeSSEKMSContext`: the user's JSON object of string pairs,
/// re-marshaled (keys sorted, Go's escaping) and base64-encoded once, before
/// the backend is persisted or sent to TiKV. Errors never quote the input.
pub fn encode_sse_kms_context(raw: &str) -> Result<String, String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    let values = json::parse_string_object(raw.as_bytes()).ok_or_else(|| {
        invalid_config(
            "sse-kms-context must be a UTF-8 JSON object with unique keys and string values",
        )
    })?;
    use base64::Engine as _;
    Ok(base64::engine::general_purpose::STANDARD.encode(json::marshal_string_map(&values)))
}

mod json;

#[cfg(test)]
mod tests;
