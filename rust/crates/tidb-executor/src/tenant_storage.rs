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

//! The external storage a tenant's statement may name on a multi-keyspace
//! node (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §7).
//!
//! This server's disk, files and cloud identity belong to the operator, and
//! every tenant's statement runs in this process. So a statement brings its
//! own credentials: a storage that would use the server's instead could read
//! what another tenant stores there. Go asks the same of a next-generation
//! IMPORT INTO under SEM (`checkNextGenS3PathWithSem`), and like Go a role is
//! assumed with the keyspace's name as its external ID.

use std::borrow::Cow;

use tidb_objstore::extract_query_parameters;

use crate::multi_keyspace::refuse_on_multi_keyspace_node;
use crate::DriverError;

/// Go `s3like.S3ExternalID`.
const EXTERNAL_ID: &str = "external-id";

/// The URL to use for `url`, which a statement of `keyspace` names for
/// `feature`: the same one on a single-keyspace node, and one that carries
/// the keyspace's external ID for an S3-like storage on a multi-keyspace
/// node.
///
/// # Errors
/// The node serves several keyspaces, and `url` is on the server's disk,
/// needs a program or a file of the server, or names no credentials of its own.
pub fn tenant_storage_url<'a>(feature: &str, url: &'a str, keyspace: &str) -> Result<Cow<'a, str>, DriverError> {
    if !tidb_keyspace::is_multi_keyspace_mode() {
        return Ok(Cow::Borrowed(url));
    }
    let refuse = |what: &str| -> Result<Cow<'a, str>, DriverError> {
        refuse_on_multi_keyspace_node(&format!("{feature} {what}")).map(|()| Cow::Borrowed(url))
    };
    let mut parsed = tidb_objstore::parse_raw_url(url).map_err(DriverError::unsupported)?;
    let query = parsed.query();
    match parsed.scheme.to_ascii_lowercase().as_slice() {
        b"noop" => Ok(Cow::Borrowed(url)),
        scheme @ (b"s3" | b"ks3" | b"oss" | b"tos") => {
            let mut options = tidb_objstore::BackendOptions::default().s3;
            let is_tos = scheme == b"tos";
            extract_query_parameters(&mut parsed, &mut options).map_err(DriverError::unsupported)?;
            if !options.profile.is_empty() {
                return refuse("with a credentials profile of the server");
            }
            if !options.external_id.is_empty() && options.external_id != keyspace {
                return refuse("with another external ID than the keyspace's name");
            }
            let has_keys = !options.access_key.is_empty() && !options.secret_access_key.is_empty();
            if options.role_arn.is_empty() {
                if !has_keys {
                    return refuse("without an access key and a secret access key, or a role ARN,");
                }
                return Ok(Cow::Borrowed(url));
            }
            if is_tos {
                // Its STS takes no external ID (Go 51945ff0b92).
                return refuse("from TOS with a role ARN");
            }
            let mut query = query;
            let is_external_id = |key: &[u8]| {
                tidb_objstore::normalize_query_parameter_key(&String::from_utf8_lossy(key))
                    == EXTERNAL_ID
            };
            query.0.retain(|key, _| !is_external_id(key));
            query.set(EXTERNAL_ID, keyspace.to_owned());
            parsed.raw_query = query.encode();
            Ok(Cow::Owned(parsed.string()))
        }
        b"azure" | b"azblob" => {
            let mut options = tidb_objstore::AzblobBackendOptions::default();
            extract_query_parameters(&mut parsed, &mut options).map_err(DriverError::unsupported)?;
            if options.account_name.is_empty() || (options.account_key.is_empty() && options.sas_token.is_empty()) {
                return refuse("without an account name and an account key or SAS token");
            }
            Ok(Cow::Borrowed(url))
        }
        // Its credentials are the server's, or a file on the server's disk.
        b"gs" | b"gcs" => refuse("with Google Cloud Storage"),
        b"hdfs" => refuse("with HDFS"),
        _ => refuse("with the server's disk"),
    }
}

/// Gives `plan` storages its keyspace may use ([`tenant_storage_url`]): the
/// data source and, when `stmt` names one, the storage of the sorted data.
/// The server's own (`tidb_cloud_storage_uri`) is the operator's choice.
///
/// # Errors
/// The node serves several keyspaces, and this keyspace may not use one of
/// the storages, or `enable_dist_task` is off: then only this node may run
/// the import, and DXF runs in the SYSTEM keyspace alone, so the statement
/// would wait for ever.
pub fn check_import(
    plan: &mut tidb_executor_importer::Plan,
    stmt: &tidb_ast::ImportIntoStmt,
    enable_dist_task: bool,
) -> Result<(), DriverError> {
    if !enable_dist_task {
        refuse_on_multi_keyspace_node("IMPORT INTO with tidb_enable_dist_task = OFF")?;
    }
    if plan.data_source_type == "file" {
        plan.path = tenant_storage_url("IMPORT INTO", &plan.path, &plan.keyspace)?.into_owned();
    }
    let named = stmt.options.iter().any(|option| option.name.eq_ignore_ascii_case("cloud_storage_uri"));
    if named && !plan.cloud_storage_uri.is_empty() {
        let feature = "IMPORT INTO with a cloud_storage_uri";
        plan.cloud_storage_uri = tenant_storage_url(feature, &plan.cloud_storage_uri, &plan.keyspace)?.into_owned();
    }
    Ok(())
}

#[cfg(test)]
#[path = "tenant_storage_tests.rs"]
mod tests;
