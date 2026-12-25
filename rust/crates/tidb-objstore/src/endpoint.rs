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

//! Go `pkg/objstore/endpoint.go`: which endpoints a statement's storage URL
//! may name.

use tidb_go_url::URL;
use tidb_objstore_s3like::{KS3_SDK_PROVIDER, OSS_PROVIDER, TOS_PROVIDER};

/// Go `usesS3API`: an `s3://` URL can select a native SDK instead of the S3
/// client, by any alias of `provider`.
fn uses_s3_api(scheme: &[u8], values: &tidb_go_url::Values) -> bool {
    scheme == b"s3"
        && !values_of(values, "provider").any(|provider| {
            [KS3_SDK_PROVIDER, OSS_PROVIDER, TOS_PROVIDER].iter().any(|native| native.as_bytes() == provider)
        })
}

/// Every value of the options that normalize to `name`.
fn values_of<'a>(values: &'a tidb_go_url::Values, name: &'a str) -> impl Iterator<Item = &'a [u8]> {
    values
        .0
        .iter()
        .filter(move |(key, _)| crate::normalize_query_parameter_key(&String::from_utf8_lossy(key)) == name)
        .flat_map(|(_, values)| values.iter().map(Vec::as_slice))
}

/// Go `isAllowedEndpoint`: "checks every spelling and occurrence of endpoint
/// before the storage parser selects a value. An empty endpoint selects the
/// provider default. For Azure's default endpoint, it also validates supplied
/// account names", which the default endpoint's host is built from.
/// `additional` is the value of `tidb_cloud_storage_allowed_endpoints`.
///
/// # Errors
///
/// The URL's query cannot be decoded.
pub fn is_allowed_endpoint(storage: &URL, additional: &str) -> Result<bool, String> {
    let values = crate::parse_query(storage)?;
    let s3_api = uses_s3_api(&storage.scheme, &values);
    let mut default_endpoint = !values
        .0
        .keys()
        .any(|key| crate::normalize_query_parameter_key(&String::from_utf8_lossy(key)) == "endpoint");
    for raw in values_of(&values, "endpoint") {
        if raw.is_empty() {
            default_endpoint = true;
        } else if !tidb_objstore_endpoint::is_allowed(raw, additional, s3_api) {
            return Ok(false);
        }
    }
    if matches!(storage.scheme.as_slice(), b"azure" | b"azblob") && default_endpoint {
        // Go `azureAccountName`.
        let is_account = |account: &[u8]| {
            (3..=24).contains(&account.len())
                && account.iter().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        };
        return Ok(values_of(&values, "account-name").all(|account| account.is_empty() || is_account(account)));
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::is_allowed_endpoint;

    /// Go `TestExplicitStorageEndpoints`.
    #[test]
    fn explicit_storage_endpoints() {
        const GCS: &str = "https://storage.googleapis.com";
        const OSS: &str = "https://oss-cn-hangzhou.aliyuncs.com";
        for (uri, allowed) in [
            ("s3://bucket".to_owned(), true),
            ("s3://bucket?endpoint=".to_owned(), true),
            (format!("s3://bucket?endpoint={GCS}"), true),
            ("s3://bucket?provider=gcs&endpoint=https://bucket.storage.googleapis.com".to_owned(), true),
            (format!("s3://bucket?provider=alibaba&endpoint={OSS}"), true),
            ("s3://bucket?endpoint=https://bucket.oss-cn-hangzhou-internal.aliyuncs.com".to_owned(), true),
            ("s3://bucket?endpoint=https://cn-hangzhou.oss.aliyuncs.com".to_owned(), true),
            ("s3://bucket?endpoint=https://s3.amazonaws.com".to_owned(), false),
            ("s3://bucket?endpoint=https://ecs.cn-hangzhou.aliyuncs.com".to_owned(), false),
            ("s3://bucket?endpoint=https://notoss-cn-hangzhou.aliyuncs.com".to_owned(), false),
            ("s3://bucket?endpoint=https://oss-cn-hangzhou.other.aliyuncs.com".to_owned(), false),
            ("s3://bucket?endpoint=https://notstorage.googleapis.com".to_owned(), false),
            ("s3://bucket?provider=gcs&endpoint=https://example.com".to_owned(), false),
            (format!("gs://bucket?endpoint={GCS}"), false),
            (format!("gcs://bucket?endpoint={GCS}"), false),
            (format!("oss://bucket?endpoint={OSS}"), false),
            (format!("ks3://bucket?endpoint={GCS}"), false),
            ("s3://bucket?provider=oss-sdk".to_owned(), true),
            (format!("s3://bucket?provider=oss-sdk&endpoint={OSS}"), false),
            (format!("s3://bucket?provider=gcs&PROVIDER=ks3-sdk&endpoint={GCS}"), false),
            (format!("s3://bucket?provider=tos-sdk&endpoint={GCS}"), false),
        ] {
            let storage = tidb_go_url::parse(&uri).unwrap();
            assert_eq!(is_allowed_endpoint(&storage, ""), Ok(allowed), "{uri}");
        }
        let undecodable = tidb_go_url::parse("s3://bucket?region=%zz&secret-access-key=secret-value").unwrap();
        assert!(!is_allowed_endpoint(&undecodable, "*").unwrap_err().contains("secret-value"));
    }

    /// Go `TestAzureAccountName`.
    #[test]
    fn azure_account_name() {
        let (longest, too_long) = ("a".repeat(24), "a".repeat(25));
        for (query, allowed) in [
            (String::new(), true),
            ("account-name=".to_owned(), true),
            ("account-name=account123".to_owned(), true),
            ("account-name=abc".to_owned(), true),
            ("account-name=123".to_owned(), true),
            (format!("account-name={longest}"), true),
            ("account-name=ab".to_owned(), false),
            (format!("account-name={too_long}"), false),
            ("account-name=Account".to_owned(), false),
            ("account-name=%E8%B4%A6%E6%88%B7%E5%90%8D".to_owned(), false),
            ("account-name=account%20name".to_owned(), false),
            ("account-name=invalid_name".to_owned(), false),
            ("endpoint=&account-name=invalid_name".to_owned(), false),
            ("endpoint=&account-name=account123".to_owned(), true),
            ("ACCOUNT_NAME=invalid_name".to_owned(), false),
            ("%61ccount-name=invalid_name".to_owned(), false),
            ("account-name=account123&account-name=invalid_name".to_owned(), false),
            ("account-name=account123&ACCOUNT_NAME=invalid_name".to_owned(), false),
            ("account-name=custom_account&endpoint=https://account.blob.core.windows.net".to_owned(), true),
            ("account-name=custom_account&endpoint=https://storage.example.com".to_owned(), true),
            ("account-name=invalid_name&endpoint=https://account.blob.core.windows.net&ENDPOINT=".to_owned(), false),
            ("account-name=invalid_name&endpoint=https://account.blob.core.windows.net&endpoint=".to_owned(), false),
            ("account-name=invalid_name&endpoint=&endpoint=https://account.blob.core.windows.net".to_owned(), false),
        ] {
            for scheme in ["azure", "azblob"] {
                let storage = tidb_go_url::parse(format!("{scheme}://container/data.csv?{query}")).unwrap();
                let allowed_by = is_allowed_endpoint(&storage, "account.blob.core.windows.net,*.example.com");
                assert_eq!(allowed_by, Ok(allowed), "{scheme} {query}");
            }
        }
        let other = tidb_go_url::parse("s3://bucket?account-name=invalid_name").unwrap();
        assert_eq!(is_allowed_endpoint(&other, ""), Ok(true));
    }
    /// Go `TestKS3RequiresExplicitEndpoint`: the KS3 SDK cannot resolve an
    /// endpoint from a region alone, and the refused backend stays as it was.
    #[test]
    fn ks3_requires_an_explicit_endpoint() {
        for uri in [
            "ks3://bucket/prefix?region=cn-beijing-6",
            "ks3://bucket/prefix?region=cn-beijing-6&endpoint=",
            "s3://bucket/prefix?provider=ks3-sdk&region=cn-beijing-6",
            "s3://bucket/prefix?provider=ks3-sdk&region=cn-beijing-6&endpoint=",
        ] {
            let mut backend = crate::parse_backend(uri, None).unwrap();
            let original = backend.clone();
            let ctx = tidb_gocontext::Context::background();
            let Err(error) = crate::storage::new_with_backend(&ctx, &mut backend, None) else {
                panic!("{uri} opened");
            };
            assert!(error.to_string().contains("KS3 endpoint is required"), "{uri}: {error}");
            assert_eq!(backend, original, "invalid configuration must not mutate the backend");
        }
    }
}
