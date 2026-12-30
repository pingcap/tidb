// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/store/copr/store.go`: the coprocessor side of a TiKV store.

use std::sync::Arc;

use tidb_config::tikvcfg::CoprocessorCache;
use tidb_kv::driver::tikv_store::TikvStore;

use crate::cop_client::CopClient;
use crate::cop_paging::{CopRuntimeConfig, NativeCopTransport};
use crate::copr_cache::{CoprCache, CoprCacheError};

/// Go `getEndPointType`.
pub(crate) fn get_end_point_type(t: tidb_kv::StoreType) -> tikv_client::EndpointType {
    match t {
        tidb_kv::StoreType::TiFlash if tidb_config::config_tree::config::get_global_config().disaggregated_tiflash => {
            tikv_client::EndpointType::TiFlashCompute
        }
        tidb_kv::StoreType::TiFlash => tikv_client::EndpointType::TiFlash,
        tidb_kv::StoreType::TiDb => tikv_client::EndpointType::TiDb,
        _ => tikv_client::EndpointType::TiKv,
    }
}

/// Go `copr.Store`: the TiKV store with its coprocessor cache, which every
/// client of the store shares.
pub struct Store<S: tikv_client::PdClient = tikv_client::PdRpcClient> {
    kv_store: Arc<TikvStore<S>>,
    copr_cache: Option<CoprCache>,
}

impl<S: tikv_client::PdClient + 'static> Store<S> {
    /// Go `NewStore`.
    ///
    /// # Errors
    /// The cache's settings are not usable.
    pub fn new(kv_store: Arc<TikvStore<S>>, copr_cache_config: &CoprocessorCache) -> Result<Self, CoprCacheError> {
        Ok(Self { kv_store, copr_cache: CoprCache::from_config(copr_cache_config)? })
    }

    /// Go `Close`: releases what the store allocated for coprocessor reads.
    pub fn close(&self) {
        if let Some(cache) = &self.copr_cache {
            cache.close();
        }
    }

    /// Go `GetClient`.
    #[must_use]
    pub fn get_client(self: &Arc<Self>) -> Arc<dyn tidb_kv::Client> {
        Arc::new(CopClient::new(Arc::clone(self)))
    }

    /// The TiKV store itself.
    pub(crate) fn kv_store(&self) -> &TikvStore<S> {
        &self.kv_store
    }

    /// One read's transport over the store.
    #[must_use]
    pub fn transport(&self) -> NativeCopTransport<TikvStore<S>> {
        NativeCopTransport::new(
            Arc::clone(&self.kv_store),
            CopRuntimeConfig { shared_cache: self.copr_cache.clone(), ..CopRuntimeConfig::default() },
        )
    }
}
