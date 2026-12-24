//! The TiKV store the IMPORT INTO tasks of this instance import into: what
//! Go's `pkg/dxf/importinto` reaches through `kv.Storage` (its PD client,
//! codec and allocators) and `infosync`.

use std::sync::Arc;

use tikv_client::PdClient as _;

use tidb_domain_core::domain::Domain;
use tidb_lightning_backend_kv::AllocatorType;
use tidb_domain_core::node_config::NodeConfig;
use tidb_kv::driver::tikv_store::TikvStore;
use tidb_pd_client::EtcdClient;
use tidb_store_driver_txn::transaction::TikvStorage;
use tidb_table::table_from_meta::TableAutoIds;

/// [`tidb_dxf_importinto::ImportStore`] over a TiKV store: this node's, or
/// that of a task's keyspace on a next-gen service node.
pub(crate) struct TikvImportStore {
    storage: TikvStorage,
    /// This instance.
    domain: Arc<Domain>,
    config: Arc<NodeConfig>,
    /// The store is not this node's: its etcd namespace and allocators are
    /// its keyspace's, not the domain's.
    other_keyspace: bool,
}

impl TikvImportStore {
    pub(crate) fn new(storage: TikvStorage, domain: Arc<Domain>, config: Arc<NodeConfig>) -> Self {
        Self { storage, domain, config, other_keyspace: false }
    }

    fn store(&self) -> &TikvStore {
        self.storage.store()
    }

    /// Go `store.NewEtcdCli(store)`: a client under the store's keyspace
    /// namespace.
    fn etcd_client(&self) -> Result<Arc<EtcdClient>, String> {
        if !self.other_keyspace {
            return self.domain.etcd_client().ok_or_else(|| "this instance has no etcd client".to_owned());
        }
        let mut client = EtcdClient::connect_with_security(
            self.config.pd_endpoints.clone(),
            std::time::Duration::from_secs(5),
            Arc::new(self.config.cluster_security.clone()),
            self.store().io_runtime().clone(),
        )
        .map_err(|e| e.to_string())?;
        client.set_etcd_cli_by_namespace(&tidb_keyspace::make_keyspace_etcd_namespace(self.store()));
        Ok(Arc::new(client))
    }

    /// Go `autoIDRequirement`: the store's allocators, and the AutoID service
    /// its etcd names.
    fn auto_ids(&self) -> Result<Arc<dyn TableAutoIds>, String> {
        if !self.other_keyspace {
            return Ok(Arc::clone(&self.domain.auto_ids));
        }
        let service = tidb_autoid::auto_id_client::AutoIdClient::for_keyspace(
            Arc::new(tidb_autoid::auto_id_client::EtcdAutoIdLeader(self.etcd_client()?)),
            self.config.cluster_security.clone(),
            self.store().store().keyspace().context_keyspace_id().unwrap_or(tikv_client::tikv::NULLSPACE_ID),
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(
            tidb_domain_core::cluster_auto_id_seam::ClusterTableAutoIds::new(
                self.storage.clone(),
                crate::cluster_stack::TRANSACTION_RPC_TIMEOUT,
            )
            .with_service(Arc::new(service)),
        ))
    }
}

/// The etcd client of `domain`'s imports and restores. On a node that serves
/// several keyspaces it finds TiCDC's changefeeds of the domain's keyspace,
/// which its own keyspace-prefixed client cannot see (design §6.10).
pub(crate) fn keyspace_etcd(
    domain: &Domain,
    client: Arc<tidb_pd_client::EtcdClient>,
) -> Option<Arc<dyn tidb_domain_serverinfo::serverinfo_syncer::EtcdOps>> {
    let keyspace = domain.keyspace_context();
    keyspace_etcd_for(domain, client, keyspace.as_ref().map_or("", |ks| ks.name()))
}

// A SYSTEM executor can run a task over another keyspace's storage.
// Its changefeed check must use that store's name, even on a shared node.
fn keyspace_etcd_for(
    domain: &Domain,
    client: Arc<EtcdClient>,
    keyspace: &str,
) -> Option<Arc<dyn tidb_domain_serverinfo::serverinfo_syncer::EtcdOps>> {
    let ops = |client| -> Arc<dyn tidb_domain_serverinfo::serverinfo_syncer::EtcdOps> {
        Arc::new(tidb_ddl::etcd_ops::EtcdClientOps::new(client))
    };
    if !tidb_keyspace::is_multi_keyspace_mode() {
        return Some(ops(client));
    }
    let cluster = ops(domain.unprefixed_etcd_client()?);
    if keyspace.is_empty() { return None; }
    Some(Arc::new(tidb_br::keyspace_etcd::KeyspaceEtcd::new(ops(client), cluster, keyspace)))
}

impl tidb_dxf_importinto::ImportStore for TikvImportStore {
    fn for_storage(
        &self,
        storage: &dyn tidb_kv::kv_storage::Storage,
    ) -> Result<Option<Arc<dyn tidb_dxf_importinto::ImportStore>>, String> {
        let storage = storage
            .as_any()
            .and_then(|storage| storage.downcast_ref::<TikvStorage>())
            .ok_or_else(|| "IMPORT INTO needs a TiKV store".to_owned())?;
        if storage.store().get_keyspace() == self.store().get_keyspace() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            storage: storage.clone(),
            domain: Arc::clone(&self.domain),
            config: Arc::clone(&self.config),
            other_keyspace: true,
        })))
    }

    fn import_client(&self) -> Result<Arc<dyn tidb_ingestor_ingestctrl::region_job::ImportClient>, String> {
        let security = tidb_config::config_tree::config::get_global_config().security.clone();
        let security = tidb_pd_client::ClusterSecurity::new(
            security.cluster_ssl_ca,
            security.cluster_ssl_cert,
            security.cluster_ssl_key,
            security.cluster_verify_cn,
        );
        Ok(Arc::new(tidb_ingestor_ingestctrl::region_job::RemoteImportClient::new(self.store().clone(), security)))
    }

    /// Go `codecV2.GetKeyspace`: `'x'` and the 3-byte keyspace ID; empty
    /// under API V1.
    fn keyspace(&self) -> Vec<u8> {
        match self.store().store().keyspace() {
            tikv_client::request::Keyspace::Enable { keyspace_id: id } => {
                vec![b'x', (id >> 16) as u8, (id >> 8) as u8, id as u8]
            }
            _ => Vec::new(),
        }
    }

    fn rebase_allocator(
        &self,
        db_id: i64,
        table: &tidb_model::TableInfo,
        tp: AllocatorType,
        base: i64,
    ) -> Result<(), String> {
        let auto_ids = self.auto_ids()?;
        let allocator = match tp {
            AllocatorType::RowId => auto_ids.row_allocator_for(db_id, table),
            AllocatorType::AutoIncrement => auto_ids.allocator_for(db_id, table),
            AllocatorType::AutoRandom => auto_ids.random_allocator_for(db_id, table),
        };
        // Go `Rebase(ctx, base, false)` takes the int64 base as is.
        allocator.0.rebase(base as u64).map_err(|e| e.to_string())
    }

    fn etcd(&self) -> Option<Arc<dyn tidb_domain_serverinfo::serverinfo_syncer::EtcdOps>> {
        keyspace_etcd_for(&self.domain, self.etcd_client().ok()?, self.store().get_keyspace())
    }

    fn local_server_info(&self) -> Option<serde_json::Value> {
        let info = self.domain.server_info()?.get_local_server_info();
        serde_json::to_value(info).ok()
    }

    fn cluster_id(&self) -> Option<u64> {
        Some(self.store().cluster_id())
    }

    fn table_is_empty(&self, table: &tidb_model::TableInfo) -> Result<bool, String> {
        let mut mocked = None;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/checkImportIntoTableIsEmpty", |val| {
            mocked = match val.as_string().as_deref() {
                Some("error") => Some(Err("check is empty get error".to_owned())),
                Some("notEmpty") => Some(Ok(false)),
                _ => None,
            };
        });
        if let Some(mocked) = mocked {
            return mocked;
        }
        let mut ids = vec![table.id];
        if let Some(partition) = &table.partition {
            ids = partition.read().definitions.snapshot().iter().map(|d| d.id).collect();
        }
        let mut snapshot = tidb_kv::kv_storage::Storage::begin_read_only(&self.storage).map_err(|e| e.to_string())?;
        let call = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), std::time::Duration::from_secs(60)).0;
        for id in ids {
            let start = tidb_tablecodec::table_key::gen_table_record_prefix(id);
            let end = tidb_kv::Key::from(start.clone()).prefix_next().into_bytes();
            if !snapshot.scan(&start, &end, Some(1), &call).map_err(|e| e.to_string())?.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Go `importer.GetRegionSplitSizeKeys` (`ingestctrl.GetRegionSplitSizeKeys`):
    /// the `coprocessor` config of the first non-TiFlash, non-tombstone
    /// store with a status address that answers `GET /config`.
    fn region_split_size_keys(&self) -> Result<(i64, i64), String> {
        let pd = self.store().store().pd_client();
        let stores = self.store().block_on(async move { pd.get_all_stores().await }).map_err(|e| e.to_string())?;
        let security = &tidb_config::config_tree::config::get_global_config().security;
        let tls = !security.cluster_ssl_ca.is_empty();
        for store in stores {
            let tiflash = store.labels.iter().any(|l| l.key == "engine" && (l.value == "tiflash" || l.value == "tiflash_compute"));
            if store.status_address.is_empty()
                || tiflash
                || store.state == tidb_proto::metapb::StoreState::Tombstone as i32
            {
                continue;
            }
            match get_split_conf_from_store(&store.status_address, tls) {
                Ok(conf) => return Ok(conf),
                Err(error) => tidb_logutil::bg_logger().warn(
                    "get region split size and keys failed",
                    &[
                        tidb_log::Field::new("error", tidb_log::Value::Str(error)),
                        tidb_log::Field::new("store", tidb_log::Value::Str(store.status_address.clone())),
                    ],
                ),
            }
        }
        Err("get region split size and keys failed".to_owned())
    }

    fn kv_storage(&self) -> Option<Arc<dyn tidb_kv::kv_storage::Storage>> {
        Some(Arc::new(self.storage.clone()))
    }

    fn max_node_count_by_stores(&self) -> usize {
        let pd = self.store().store().pd_client();
        match self.store().block_on(async move { pd.get_all_stores().await }) {
            Ok(stores) => (stores.len() / 3).max(3),
            Err(error) => {
                tidb_logutil::bg_logger().warn(
                    "failed to get all stores for calculating max node count",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
                );
                0
            }
        }
    }
}

/// Go `getSplitConfFromStore`: `coprocessor.region-split-size` (a go-units
/// decimal size) and `region-split-keys` from the store's `/config`.
fn get_split_conf_from_store(host: &str, tls: bool) -> Result<(i64, i64), String> {
    let scheme = if tls { "https" } else { "http" };
    let body: serde_json::Value = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| e.to_string())?
        .get(format!("{scheme}://{host}/config"))
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .map_err(|e| e.to_string())?
        .json()
        .map_err(|e| e.to_string())?;
    let coprocessor = &body["coprocessor"];
    let size = tidb_config_configtypes::from_human_size(coprocessor["region-split-size"].as_str().unwrap_or_default())?;
    Ok((size, coprocessor["region-split-keys"].as_i64().unwrap_or_default()))
}
