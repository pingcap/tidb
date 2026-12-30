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

//! Go `PutKVToEtcd` of `pkg/ddl/util/util.go`.

use std::time::{Duration, Instant};

use tidb_gocontext::Context;
use tidb_log::{Field, Value};
use tidb_pd_client::{EtcdClient, KEY_OP_DEFAULT_TIMEOUT, KEY_OP_RETRY_INTERVAL};

/// Go `(*clientv3.Client).Put`.
pub trait EtcdPut {
    /// Puts `key` once, within `timeout`, under `lease` unless that is `None`.
    ///
    /// # Errors
    /// The request failed.
    fn put(&self, key: &str, value: &[u8], lease: Option<i64>, timeout: Duration) -> Result<(), String>;
}

impl EtcdPut for EtcdClient {
    fn put(&self, key: &str, value: &[u8], lease: Option<i64>, timeout: Duration) -> Result<(), String> {
        match lease {
            Some(lease) => self.put_with_lease_with_timeout(key.as_bytes(), value, lease, timeout),
            None => self.put_with_timeout(key.as_bytes(), value, timeout),
        }
        .map_err(|error| error.to_string())
    }
}

/// Go `PutKVToEtcd`: puts `key` under `lease` unless that is `None`, up to
/// `retry_cnt` times.
///
/// # Errors
/// `ctx` ended, or the last attempt failed.
pub fn put_kv_to_etcd<E: EtcdPut + ?Sized>(
    ctx: &Context,
    etcd: &E,
    retry_cnt: usize,
    key: &str,
    value: &[u8],
    lease: Option<i64>,
) -> Result<(), String> {
    let mut result = Ok(());
    for i in 0..retry_cnt {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }

        // Mock error for test
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/util/PutKVToEtcdError").is_some_and(|val| val.bool())
            && key.contains("all_schema_versions")
        {
            continue;
        }

        let timeout = ctx.deadline().map_or(KEY_OP_DEFAULT_TIMEOUT, |deadline| {
            deadline.saturating_duration_since(Instant::now()).min(KEY_OP_DEFAULT_TIMEOUT)
        });
        result = etcd.put(key, value, lease, timeout);
        let Err(error) = &result else {
            return result;
        };
        tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[error]).inc();
        log_put_kv_failed(key, value, error, i);
        tidb_goruntime::proc::sleep(KEY_OP_RETRY_INTERVAL);
    }
    result
}

/// The line of Go `PutKVToEtcd` and `PutKVToEtcdMono` for one failed attempt.
pub fn log_put_kv_failed(key: &str, value: &[u8], error: &str, retry_cnt: usize) {
    tidb_ddl_logutil::ddl_logger().warn(
        "etcd-cli put kv failed",
        &[
            Field::string("key", key),
            Field::string("value", String::from_utf8_lossy(value)),
            tidb_logutil::zap_error(error),
            Field::new("retryCnt", Value::I64(retry_cnt as i64)),
        ],
    );
}
