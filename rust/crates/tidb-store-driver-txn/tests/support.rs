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

//! What the test binaries of this package share.

use std::sync::Arc;

use tidb_store_driver_txn::transaction::client::TikvTxn;
use tikv_client::{PdClient, Transaction};

/// Go `NewTiKVTxn` over a client transaction on `pd`'s store.
pub(crate) fn txn_on<S: PdClient>(
    pd: &Arc<S>,
    runtime: &Arc<tokio::runtime::Runtime>,
    transaction: Transaction<S>,
) -> Box<TikvTxn<S>> {
    let store = runtime
        .block_on(tikv_client::tikv::KvStore::new_with_pd_client(
            pd.clone(),
            Arc::new(tikv_client::tikv::MockSafePointKv::new()),
            tikv_client::Config::default(),
        ))
        .expect("a store over the mock PD");
    TikvTxn::new_tikv_txn(&std::sync::Arc::new(tidb_kv::driver::tikv_store::TikvStore::new(runtime.clone(), store)), transaction, 0)
}
