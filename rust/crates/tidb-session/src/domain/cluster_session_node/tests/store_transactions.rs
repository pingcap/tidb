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

//! Tests of the store-transaction seam (`tidb_domain_core::cluster_transactions`) that
//! need the embedded unistore the server crate owns.

use std::sync::Arc;
use std::time::Duration;

use std::sync::atomic::{AtomicUsize, Ordering};
use tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener;
use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_kv::storage::StorageError;
use tidb_kv::Key;

use tidb_domain_core::cluster_transactions::*;

#[derive(Debug)]
struct BatchCountingSnapshot {
    get_calls: Arc<AtomicUsize>,
    batch_get_calls: Arc<AtomicUsize>,
}

impl ClusterSnapshot for BatchCountingSnapshot {
    fn get(&self, _key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.get_calls.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }

    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.batch_get_calls.fetch_add(1, Ordering::Relaxed);
        Ok(keys
            .iter()
            .map(|key| (key.as_bytes().to_vec(), b"value".to_vec()))
            .collect())
    }

    fn scan(
        &self,
        _start: &Key,
        _end: &Key,
        _limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        Ok(Vec::new())
    }
}

#[test]
fn session_activation_retains_options_after_timestamp_future_failure() {
    use std::sync::atomic::AtomicBool;
    use tikv_client::oracle::{
        Oracle, OracleOption, OracleResult, ReadTimestampValidator, TimestampFuture,
    };

    /// The store's oracle, failing the next dispatched timestamp once:
    /// client-go's `SetOracle` with a test oracle.
    struct FailingOnce {
        inner: Arc<dyn Oracle>,
        fail: Arc<AtomicBool>,
    }
    struct Failed;
    #[async_trait::async_trait]
    impl TimestampFuture for Failed {
        async fn wait(&self) -> OracleResult<u64> {
            Err("injected timestamp wait failure".into())
        }
    }
    #[async_trait::async_trait]
    impl ReadTimestampValidator for FailingOnce {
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
    impl Oracle for FailingOnce {
        async fn get_timestamp(&self, option: &OracleOption) -> OracleResult<u64> {
            self.inner.get_timestamp(option).await
        }
        fn get_timestamp_async(&self, option: &OracleOption) -> Box<dyn TimestampFuture> {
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
    let stack =
        tidb_ddl::embedded_store::in_process_stack(&tidb_pd_client::ClusterSecurity::plaintext())
            .unwrap();
    let fail = Arc::new(AtomicBool::new(false));
    let store = stack.tikv_store.store();
    store.set_oracle(Arc::new(FailingOnce {
        inner: store.get_oracle(),
        fail: fail.clone(),
    }));
    let opener = RealOptimisticTransactionOpener::from_capabilities(
        (*stack.tikv_store).clone(),
        Duration::from_secs(3),
    )
    .unwrap();
    let transactions = RealClusterTransactions::new(opener, Duration::from_secs(3));
    for pessimistic in [false, true] {
        fail.store(true, Ordering::Release);
        let options = SessionTransactionOptions {
            commit_protocol: tidb_store_driver_txn::transaction::CommitProtocol::two_phase_only(),
            assertion_level: tidb_proto::KvrpcAssertionLevel::Strict,
            kv_context: None,
            temporary_tables: None,
            entry_size_limit: 0,
            guarantee_linearizability: true,
            low_resolution_tso: false,
            backoff_lock_fast: tikv_client::kv::DEF_BACKOFF_LOCK_FAST,
            backoff_weight: tikv_client::kv::DEF_BACKOFF_WEIGHT,
            disable_txn_file: false,
            txn_file_min_mutation_size: 0,
            kill_signal: None,
            commit_ts_upper_bound_check: None,
            request_source: None,
            background_goroutine_lifecycle_hooks: None,
            commit_hook: None,
        };
        let pending = transactions
            .prepare_autocommit_txn("default", pessimistic, false, false, None, options)
            .unwrap();
        let transaction = pending.wait().unwrap();
        assert!(!fail.load(Ordering::Acquire));
        let buffer = MutationBuffer::new();
        transaction.bind_mutation_buffer(&buffer);
        buffer
            .stage_owned_batch([(
                Key::from_bytes(b"absent"),
                Some(b"value".to_vec()),
                false,
                tidb_kv::AssertionOp::AssertExist,
            )])
            .unwrap();
        let error = transaction
            .commit(&buffer)
            .expect_err("fallback must retain Strict");
        assert_eq!(error.code, 8141, "{error:?}");
    }
}

