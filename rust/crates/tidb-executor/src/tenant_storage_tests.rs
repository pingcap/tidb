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

use super::*;

/// The process mode, held for one test at a time.
struct SharedNode(#[allow(dead_code)] tidb_goruntime::sync::MutexGuard<'static, ()>);

impl SharedNode {
    fn enter() -> Self {
        static ONE: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());
        let guard = ONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        tidb_keyspace::set_multi_keyspace_mode(true);
        Self(guard)
    }
}

impl Drop for SharedNode {
    fn drop(&mut self) {
        tidb_keyspace::set_multi_keyspace_mode(false);
    }
}

fn url_of(url: &str) -> Result<String, u16> {
    tenant_storage_url("BACKUP", url, "ks_a").map(Cow::into_owned).map_err(|error| error.to_mysql_error().code)
}

/// A tenant's statement brings its own credentials; what would use the
/// server's disk, files or cloud identity is refused with 1235. A
/// single-keyspace node changes and refuses nothing.
#[test]
fn a_tenant_brings_its_own_credentials() {
    let refused = [
        "s3://bucket/dir",
        "S3://bucket/dir",
        "s3://bucket/dir?access-key=ak",
        "s3://bucket/dir?profile=operator&access-key=ak&secret-access-key=sk",
        "s3://bucket/dir?external-id=ks_b&role-arn=arn",
        "s3://bucket/dir?External_ID=ks_b&role-arn=arn",
        "tos://bucket/dir?role-arn=arn",
        "gcs://bucket/dir?credentials-file=/etc/key.json",
        "gs://bucket/dir",
        "azure://bucket/dir",
        "azblob://bucket/dir?account-name=name",
        "hdfs://host/dir",
        "local:///tmp/dir",
        "file:///tmp/dir",
        "/tmp/dir",
        "dir",
        "unknown://dir",
    ];
    let allowed = [
        "s3://bucket/dir?access-key=ak&secret-access-key=s%2Bk&endpoint=http://127.0.0.1:9000",
        "oss://bucket/dir?access_key=ak&secret_access_key=sk",
        "azure://bucket/dir?account-name=name&account-key=key",
        "azure://bucket/dir?account-name=name&sas-token=token",
        "noop://",
    ];
    {
        let _shared = SharedNode::enter();
        for url in refused {
            assert_eq!(url_of(url), Err(1235), "{url}");
        }
        for url in allowed {
            assert_eq!(url_of(url).as_deref(), Ok(url));
        }
        // The role is assumed for this keyspace, whatever the statement says.
        for url in ["s3://bucket/dir?role-arn=arn", "s3://bucket/dir?External_ID=ks_a&role-arn=arn"] {
            assert_eq!(url_of(url).unwrap(), "s3://bucket/dir?external-id=ks_a&role-arn=arn");
        }
    }
    let _one = SharedNode::enter();
    tidb_keyspace::set_multi_keyspace_mode(false);
    for url in refused.iter().chain(&allowed) {
        assert_eq!(url_of(url).as_deref(), Ok(*url));
    }
}
