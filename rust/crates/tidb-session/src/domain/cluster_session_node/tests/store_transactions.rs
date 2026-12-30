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

use std::time::Duration;

use std::sync::atomic::Ordering;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_store_driver_txn::session_commit_protocol::SessionTransactionOptions;
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use tidb_store_driver_txn::cluster_table_storage::{bind_mutation_buffer, commit_mem_buffer};
use tidb_kv::Key;

use tidb_domain_core::cluster_transactions::*;

#[test]
fn session_activation_retains_options_after_timestamp_future_failure() {
    let stack =
        tidb_ddl::embedded_store::in_process_stack(&tidb_pd_client::ClusterSecurity::plaintext())
            .unwrap();
    let oracle = super::test_oracle::install(&stack.tikv_store);
    let opener = TikvStorage::from_capabilities(
        (*stack.tikv_store).clone(),
        Duration::from_secs(3),
    )
    .unwrap();
    let transactions = RealClusterTransactions::new(opener, Duration::from_secs(3));
    for pessimistic in [false, true] {
        oracle.fail.store(true, Ordering::Release);
        let options = SessionTransactionOptions {
            commit_protocol: tidb_store_driver_txn::transaction::CommitProtocol::two_phase_only(),
            assertion_level: tidb_proto::KvrpcAssertionLevel::Strict,
            kv_context: None,
            temporary_tables: None,
            entry_size_limit: 0,
            guarantee_linearizability: true,
            write_level: tidb_kv::TxnWriteLevel::default(),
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
            .prepare_ts_future(TsFuture::Oracle { low_resolution: false }, "default", pessimistic, None);
        let mut transaction = pending.wait(options).unwrap();
        assert!(!oracle.fail.load(Ordering::Acquire));
        let buffer = MutationBuffer::new();
        bind_mutation_buffer(&mut *transaction, &buffer);
        buffer
            .stage_owned_batch([(
                Key::from_bytes(b"absent"),
                Some(b"value".to_vec()),
                false,
                tidb_kv::AssertionOp::AssertExist,
            )])
            .unwrap();
        let error = commit_mem_buffer(transaction, &buffer, Vec::new())
            .expect_err("fallback must retain Strict");
        assert_eq!(error.code, 8141, "{error:?}");
    }
}

