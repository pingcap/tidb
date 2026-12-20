// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `internal/unionstore.KVUnionStore`: a transaction's write
//! buffer over the snapshot it reads, the view `KVTxn`'s reads go through.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::kv::GetOption;
use crate::pd::{PdClient, PdRpcClient};
use crate::request::{EncodeKeyspace, KeyMode, Keyspace, TruncateKeyspace};
use crate::transaction::buffer::scan_memdb_and_fetch;
use crate::transaction::unionstore::MemDb;
use crate::transaction::KvSnapshot;
use crate::error::StaticError;
use crate::{BoundRange, Key, KvPair, Result, Value, ValueEntry};

/// client-go `KVUnionStore`: the MemDB answers what it holds (a pipelined
/// MemDB its flushed tier too, as `PipelinedMemDB.Get`), the snapshot the
/// rest. Both halves are shared, so readers clone the store and read through
/// `&self`.
pub struct UnionStore<PdC: PdClient = PdRpcClient> {
    /// The transaction's buffer; none for a reader that buffers no writes,
    /// which reads its snapshot alone (client-go `KVSnapshot`).
    memdb: Option<Arc<MemDb>>,
    snapshot: Arc<KvSnapshot<PdC>>,
    keyspace: Keyspace,
}

impl<PdC: PdClient> Clone for UnionStore<PdC> {
    fn clone(&self) -> Self {
        Self {
            memdb: self.memdb.clone(),
            snapshot: Arc::clone(&self.snapshot),
            keyspace: self.keyspace,
        }
    }
}

impl<PdC: PdClient> UnionStore<PdC> {
    /// client-go `NewUnionStore`.
    pub(crate) fn new(memdb: Arc<MemDb>, snapshot: Arc<KvSnapshot<PdC>>, keyspace: Keyspace) -> Self {
        Self {
            memdb: Some(memdb),
            snapshot,
            keyspace,
        }
    }

    /// `snapshot` read alone, as by a reader that buffers no writes
    /// (client-go `KVStore.GetSnapshot`): no MemDB to build or consult.
    pub(crate) fn over_snapshot(snapshot: Arc<KvSnapshot<PdC>>, keyspace: Keyspace) -> Self {
        Self {
            memdb: None,
            snapshot,
            keyspace,
        }
    }

    /// client-go `KVUnionStore.GetMemBuffer`: none for a snapshot reader.
    pub fn get_mem_buffer(&self) -> Option<&Arc<MemDb>> {
        self.memdb.as_ref()
    }

    /// The snapshot the store reads through.
    pub fn get_snapshot(&self) -> &Arc<KvSnapshot<PdC>> {
        &self.snapshot
    }

    pub(crate) fn keyspace(&self) -> Keyspace {
        self.keyspace
    }

    /// The MemDB's answer for the logical `key`: `None` when it holds none,
    /// else its value (`Some(None)` for a deletion).
    fn buffered(&self, key: &Key) -> Result<Option<Option<Value>>> {
        let Some(memdb) = &self.memdb else {
            return Ok(None);
        };
        match memdb.get(<&[u8]>::from(key)) {
            Ok(value) => Ok(Some((!value.is_empty()).then_some(value))),
            Err(StaticError::NotExist) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// client-go `KVUnionStore.Get`.
    #[inline]
    pub async fn get(&self, key: impl Into<Key>) -> Result<Option<Value>> {
        self.get_key(key.into()).await
    }

    /// client-go `KVUnionStore.Get` on the caller's goroutine: the buffer,
    /// then [`KvSnapshot::get_blocking`].
    pub fn get_blocking(&self, key: impl Into<Key>) -> Result<Option<Value>>
    where
        PdC: 'static,
    {
        let key = key.into();
        if let Some(value) = self.buffered(&key)? {
            return Ok(value);
        }
        Ok(self.snapshot.get_blocking(key, &[])?.map(|entry| entry.value))
    }

    async fn get_key(&self, key: Key) -> Result<Option<Value>> {
        if let Some(value) = self.buffered(&key)? {
            return Ok(value);
        }
        self.snapshot.get(key).await
    }

    /// client-go `KVUnionStore.Get` with `GetOption`s: the buffer never
    /// supplies a commit timestamp.
    #[inline]
    pub async fn get_with_options(
        &self,
        key: impl Into<Key>,
        options: &[GetOption],
    ) -> Result<Option<ValueEntry>> {
        self.get_with_options_key(key.into(), options).await
    }

    async fn get_with_options_key(
        &self,
        key: Key,
        options: &[GetOption],
    ) -> Result<Option<ValueEntry>> {
        if let Some(value) = self.buffered(&key)? {
            return Ok(value.map(|value| ValueEntry::new(value, 0)));
        }
        self.snapshot.get_with_options(key, options).await
    }

    /// client-go `KVTxn.BatchGet` over `BufferBatchGetter`: the MemDB's
    /// answers (a deletion hides the key), the snapshot's for the rest.
    pub async fn batch_get(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        Ok(self
            .batch_get_with_options(keys, &[])
            .await?
            .into_iter()
            .map(|(key, entry)| KvPair(key, entry.value))
            .collect())
    }

    /// [`Self::batch_get`] with `GetOption`s.
    pub async fn batch_get_with_options(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        options: &[GetOption],
    ) -> Result<BTreeMap<Key, ValueEntry>> {
        let keys = keys.into_iter().map(Into::into).collect::<Vec<Key>>();
        let mut entries = BTreeMap::new();
        // A snapshot reader (no MemDB) asks the snapshot for every key.
        let missing = match &self.memdb {
            None => keys,
            Some(memdb) => {
                let raw_keys = keys.iter().map(|key| Vec::from(key.clone())).collect::<Vec<_>>();
                let buffered = memdb.batch_get(&raw_keys)?;
                let mut missing = Vec::new();
                for key in keys {
                    match buffered.get(<&[u8]>::from(&key)) {
                        Some(value) if value.is_empty() => {}
                        Some(value) => {
                            entries.insert(key, ValueEntry::new(value.clone(), 0));
                        }
                        None => missing.push(key),
                    }
                }
                missing
            }
        };
        if !missing.is_empty() {
            entries.extend(self.snapshot.batch_get_with_options(missing, options).await?);
        }
        Ok(entries)
    }

    /// client-go `KVUnionStore.BatchGet` on the caller's goroutine.
    pub fn batch_get_with_options_blocking(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        options: &[GetOption],
    ) -> Result<BTreeMap<Key, ValueEntry>>
    where
        PdC: 'static,
    {
        let keys = keys.into_iter().map(Into::into).collect::<Vec<Key>>();
        let mut entries = BTreeMap::new();
        // A snapshot reader (no MemDB) asks the snapshot for every key.
        let missing = match &self.memdb {
            None => keys,
            Some(memdb) => {
                let raw_keys = keys.iter().map(|key| Vec::from(key.clone())).collect::<Vec<_>>();
                let buffered = memdb.batch_get(&raw_keys)?;
                let mut missing = Vec::new();
                for key in keys {
                    match buffered.get(<&[u8]>::from(&key)) {
                        Some(value) if value.is_empty() => {}
                        Some(value) => {
                            entries.insert(key, ValueEntry::new(value.clone(), 0));
                        }
                        None => missing.push(key),
                    }
                }
                missing
            }
        };
        if !missing.is_empty() {
            entries.extend(self.snapshot.batch_get_with_options_blocking(missing, options)?);
        }
        Ok(entries)
    }

    /// client-go `KVUnionStore.Iter` / `IterReverse` drained to `limit`.
    pub async fn scan(
        &self,
        range: impl Into<BoundRange>,
        limit: u32,
        reverse: bool,
    ) -> Result<Vec<KvPair>> {
        self.scan_with(range, limit, false, reverse).await
    }

    /// [`Self::scan`], the snapshot half reading keys only when `key_only`.
    pub(crate) async fn scan_with(
        &self,
        range: impl Into<BoundRange>,
        limit: u32,
        key_only: bool,
        reverse: bool,
    ) -> Result<Vec<KvPair>> {
        let keyspace = self.keyspace;
        let range = range.into().encode_keyspace(keyspace, KeyMode::Txn);
        let snapshot = &self.snapshot;
        let pairs = scan_memdb_and_fetch(self.memdb.as_deref(), keyspace, range, limit, reverse, |range, limit| {
            snapshot.scan_physical(range, limit, key_only, reverse)
        })
        .await?;
        Ok(pairs.map(|pair| pair.truncate_keyspace(keyspace)).collect())
    }
}
