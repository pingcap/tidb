// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! PD client's `clients/metastorage` package: the meta storage client
//! interface, its watch response, and service address discovery.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::errs;
use super::opt::MetaStorageOption;
use crate::proto::meta_storagepb;
use crate::Result;

/// The response of a watch request.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WatchResponse {
    pub events: Vec<meta_storagepb::Event>,
    pub compact_revision: i64,
}

/// The meta storage client interface.
#[async_trait]
pub trait Client: Send + Sync {
    /// Watches a key or prefix. The channel closes when the watch ends.
    async fn watch(
        &self,
        key: &[u8],
        opts: &[MetaStorageOption],
    ) -> Result<mpsc::Receiver<WatchResponse>>;
    /// Gets the value for a key.
    async fn get(
        &self,
        key: &[u8],
        opts: &[MetaStorageOption],
    ) -> Result<meta_storagepb::GetResponse>;
    /// Puts a key-value pair into meta storage.
    async fn put(
        &self,
        key: &[u8],
        value: &[u8],
        opts: &[MetaStorageOption],
    ) -> Result<meta_storagepb::PutResponse>;
}

fn wrap_by_cause(definition: errs::Definition, cause: crate::Error) -> crate::Error {
    definition
        .wrap(Some(Arc::new(cause)))
        .expect("a cause is given")
        .gen_with_stack_by_cause()
        .into()
}

/// Go `DiscoveryMSAddrs`: the sorted addresses of every member registered
/// under `service_key`, whose prefix read is `get`.
pub(crate) async fn discovery_ms_addrs(
    service_key: &str,
    get: impl std::future::Future<Output = Result<meta_storagepb::GetResponse>>,
) -> Result<Vec<String>> {
    let resp = get
        .await
        .map_err(|error| wrap_by_cause(errs::ERR_CLIENT_GET_META_STORAGE_CLIENT, error))?;
    if let Some(error) = resp
        .header
        .as_ref()
        .and_then(|header| header.error.as_ref())
    {
        return Err(wrap_by_cause(
            errs::ERR_CLIENT_GET_PROTO_CLIENT,
            crate::Error::StringError(error.message.clone()),
        ));
    }
    let mut sorted_addrs = Vec::with_capacity(resp.kvs.len());
    for kv in &resp.kvs {
        match ServiceRegistryEntry::deserialize(&kv.value) {
            Ok(entry) => sorted_addrs.push(entry.service_addr),
            Err(error) => log::warn!(
                "service-key" = service_key,
                key:% = String::from_utf8_lossy(&kv.key),
                error:% = error;
                "try to deserialize service registry entry failed"
            ),
        }
    }
    sorted_addrs.sort();
    Ok(sorted_addrs)
}

/// The registry entry of a service.
#[derive(Clone, Debug, Default, PartialEq, serde_derive::Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub(crate) struct ServiceRegistryEntry {
    #[serde(deserialize_with = "gostd::json_fields::null_as_default")]
    pub(crate) service_addr: String,
}

impl ServiceRegistryEntry {
    /// Go `Deserialize`.
    fn deserialize(data: &[u8]) -> std::result::Result<Self, serde_json::Error> {
        serde_json::from_slice(data).inspect_err(|error| {
            log::warn!(error:% = error; "json unmarshal the service registry entry failed");
        })
    }
}
