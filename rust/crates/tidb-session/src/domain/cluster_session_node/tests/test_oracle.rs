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

//! The store's oracle under a test's eye: client-go's `SetOracle` with a
//! test oracle.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tikv_client::oracle::{Oracle, OracleOption, OracleResult, ReadTimestampValidator, TimestampFuture};

/// The store's own oracle, counting its timestamp requests and failing one
/// on demand.
pub(super) struct TestOracle {
    inner: Arc<dyn Oracle>,
    /// The next dispatched timestamp request fails.
    pub(super) fail: AtomicBool,
    /// The timestamps asked for.
    pub(super) requests: AtomicU64,
}

/// Puts a [`TestOracle`] over the oracle of `store`.
pub(super) fn install<S: tidb_store_driver_txn::transaction::StoreClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
) -> Arc<TestOracle> {
    let oracle = Arc::new(TestOracle {
        inner: store.store().get_oracle(),
        fail: AtomicBool::new(false),
        requests: AtomicU64::new(0),
    });
    store.store().set_oracle(Arc::clone(&oracle) as Arc<dyn Oracle>);
    oracle
}

struct Failed;
#[async_trait::async_trait]
impl TimestampFuture for Failed {
    async fn wait(&self) -> OracleResult<u64> {
        Err("injected timestamp wait failure".into())
    }
}
#[async_trait::async_trait]
impl ReadTimestampValidator for TestOracle {
    async fn validate_read_timestamp(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> OracleResult<()> {
        self.inner
            .validate_read_timestamp(read_timestamp, is_stale_read, option)
            .await
    }
}
#[async_trait::async_trait]
impl Oracle for TestOracle {
    async fn get_timestamp(&self, option: &OracleOption) -> OracleResult<u64> {
        self.requests.fetch_add(1, Ordering::AcqRel);
        self.inner.get_timestamp(option).await
    }
    fn get_timestamp_async(&self, option: &OracleOption) -> Box<dyn TimestampFuture> {
        self.requests.fetch_add(1, Ordering::AcqRel);
        if self.fail.swap(false, Ordering::AcqRel) {
            Box::new(Failed)
        } else {
            self.inner.get_timestamp_async(option)
        }
    }
    async fn get_low_resolution_timestamp(&self, option: &OracleOption) -> OracleResult<u64> {
        self.inner.get_low_resolution_timestamp(option).await
    }
    fn get_low_resolution_timestamp_async(
        &self,
        option: &OracleOption,
    ) -> Box<dyn TimestampFuture> {
        self.inner.get_low_resolution_timestamp_async(option)
    }
    fn set_low_resolution_timestamp_update_interval(
        &self,
        update_interval: Duration,
    ) -> OracleResult<()> {
        self.inner
            .set_low_resolution_timestamp_update_interval(update_interval)
    }
    async fn get_stale_timestamp(
        &self,
        transaction_scope: &str,
        previous_seconds: u64,
    ) -> OracleResult<u64> {
        self.inner
            .get_stale_timestamp(transaction_scope, previous_seconds)
            .await
    }
    fn is_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> bool {
        self.inner.is_expired(lock_timestamp, ttl, option)
    }
    fn until_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> i64 {
        self.inner.until_expired(lock_timestamp, ttl, option)
    }
    fn close(&self) {}
    async fn get_external_timestamp(&self) -> OracleResult<u64> {
        self.inner.get_external_timestamp().await
    }
    async fn set_external_timestamp(&self, timestamp: u64) -> OracleResult<()> {
        self.inner.set_external_timestamp(timestamp).await
    }
    async fn get_all_tso_keyspace_group_min_timestamp(&self) -> OracleResult<u64> {
        self.inner.get_all_tso_keyspace_group_min_timestamp().await
    }
}
