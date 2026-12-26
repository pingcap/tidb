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

//! DML maintenance of an index Go's DDL is still adding or dropping: the
//! state-dependent half of `pkg/table/tables/index.go` (`index.create`,
//! `index.Delete`, `GenTempIdxKeyByState`,
//! `FetchDuplicatedHandleForTempIndexKey`) and `IsIndexWritable`.
//!
//! While an ADD INDEX backfills with the merge method, DML writes go to the
//! TEMPORARY index (`BackfillStateRunning`) or to both the index and the
//! temporary index (`ReadyToMerge`/`Merging`), as history elements the
//! DDL's merge step replays. A node that skipped these indexes, or wrote the
//! real key in the running stage, would leave the finished index missing or
//! carrying rows the merge cannot reconcile.

use tidb_tablecodec::{
    decode_handle_in_index_value, decode_temp_index_value_refs, index_key_to_temp_index_key,
    temp_index_key_to_index_key, TempIndexValueElem, TEMP_INDEX_KEY_TYPE_BACKFILL,
    TEMP_INDEX_KEY_TYPE_DELETE, TEMP_INDEX_KEY_TYPE_MERGE, TEMP_INDEX_KEY_TYPE_NONE,
};
use tidb_kv::storage::TableStorage;
use tidb_kv::{Handle, Key};

use tidb_kv::storage::StorageError;

use super::table_meta::IndexState;
use super::{Index, KvTableError, NonPublicIndex, TableCommon, TableHandle};

#[cfg(test)]
mod duplicate_tests;

/// Go `GenTempIdxKeyByState`: the index key a DML write uses (`None` when
/// it writes only the temporary index), the temporary-index key it writes
/// too, and the history element's key version.
pub(super) fn gen_temp_idx_key_by_state(
    index: IndexState,
    index_key: Vec<u8>,
) -> Result<(Option<Vec<u8>>, Option<Vec<u8>>, u8), KvTableError> {
    let to_temp = |mut key: Vec<u8>| -> Result<Vec<u8>, KvTableError> {
        index_key_to_temp_index_key(&mut key)
            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
        Ok(key)
    };
    if index.is_public() {
        return Ok((Some(index_key), None, TEMP_INDEX_KEY_TYPE_NONE));
    }
    match index.backfill {
        tidb_model::BackfillState::RUNNING => {
            let temp = to_temp(index_key)?;
            // Transactions in DeleteOnly/WriteOnly commit before the backfill
            // snapshot, so their temp index writes must not be replayed on merge.
            let version = if index.state == tidb_model::SchemaState::DELETE_ONLY
                || index.state == tidb_model::SchemaState::WRITE_ONLY
            {
                TEMP_INDEX_KEY_TYPE_DELETE
            } else {
                TEMP_INDEX_KEY_TYPE_BACKFILL
            };
            Ok((None, Some(temp), version))
        }
        tidb_model::BackfillState::READY_TO_MERGE | tidb_model::BackfillState::MERGING => {
            let temp = to_temp(index_key.clone())?;
            Ok((Some(index_key), Some(temp), TEMP_INDEX_KEY_TYPE_MERGE))
        }
        _ => Ok((Some(index_key), None, TEMP_INDEX_KEY_TYPE_NONE)),
    }
}

/// One encoded temporary-index history element appended to `previous`
/// (Go `TempIndexValueElem.Encode(previous)`).
pub(super) fn encode_temp_value(
    previous: &[u8],
    element: &TempIndexValueElem,
) -> Result<Vec<u8>, KvTableError> {
    let mut output = previous.to_vec();
    element
        .encode(&mut output)
        .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
    Ok(output)
}

pub(super) fn txn_handle(handle: &TableHandle) -> Result<tidb_kv::Handle, KvTableError> {
    Ok(match handle {
        TableHandle::Int(value) => tidb_kv::IntHandle::new(*value).into(),
        TableHandle::Common(bytes) => tidb_kv::CommonHandle::new(bytes.clone())
            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?
            .into(),
    })
}

impl IndexState {
    /// Go `getKeysNeedCheckOneRow`'s key for a distinct entry: an index a DDL
    /// is backfilling (not public, backfill state not inapplicable) checks
    /// its temporary key, with the reader's key version (`tempKeyVer`).
    pub(crate) fn check_key(self, key: Vec<u8>) -> Result<(Vec<u8>, u8), KvTableError> {
        if self.is_public() || self.backfill == tidb_model::BackfillState::INAPPLICABLE {
            return Ok((key, TEMP_INDEX_KEY_TYPE_NONE));
        }
        let (_, temp_key, key_version) = gen_temp_idx_key_by_state(self, key)?;
        Ok((temp_key.expect("a backfilling index has a temporary key"), key_version))
    }
}

/// Each index with the state its writes go by: Go `DeletableIndices`.
pub(super) fn with_states<'a>(
    indexes: &'a [Index],
    nonpublic: &'a [NonPublicIndex],
) -> impl Iterator<Item = (&'a Index, IndexState)> {
    indexes
        .iter()
        .map(|index| (index, IndexState::of(index)))
        .chain(nonpublic.iter().map(|nonpublic| (&nonpublic.index, nonpublic.state)))
}

impl TableCommon {
    /// The indexes Go's batch checker walks (`t.Indices()` that are
    /// `IsIndexWritable`): the public ones, then each writable one a DDL is
    /// still adding or dropping, as the write path orders them.
    pub(crate) fn writable_unique_check_indexes(&self) -> impl Iterator<Item = (&Index, IndexState)> {
        with_states(&self.indexes, &self.nonpublic_indexes)
            .filter(|(_, state)| state.is_index_writable())
    }

    /// Go `FetchDuplicatedHandle` for a distinct key: the handle `key`
    /// already maps to in the transaction, through the temporary index's
    /// history for a temporary key.
    pub(crate) fn fetch_duplicated_handle(
        &self,
        store: &dyn TableStorage,
        key: &[u8],
        reader_temp_key_ver: u8,
    ) -> Result<Option<Handle>, KvTableError> {
        if tidb_tablecodec::table_key::is_temp_index_key(key) {
            return Ok(self.fetch_duplicated_handle_for_temp_index_key(store, key, reader_temp_key_ver)?.0);
        }
        let Some(value) = self.get_key_in_txn(store, key)? else {
            return Ok(None);
        };
        let handle = decode_handle_in_index_value(&value).map_err(|e| KvTableError::Decode(format!("{e:?}")))?;
        let handle = handle.ok_or_else(|| KvTableError::Decode("index value contains no handle".to_owned()))?;
        Ok(Some(handle))
    }

    /// Go `getKeyInTxn`: the value the transaction sees, `None` for absent
    /// (or deleted).
    pub(super) fn get_key_in_txn(&self, store: &dyn TableStorage, key: &[u8]) -> Result<Option<Vec<u8>>, KvTableError> {
        match store.get(&Key::from_bytes(key.to_vec())) {
            Ok(value) if value.is_empty() => Ok(None),
            Ok(value) => Ok(Some(value)),
            Err(StorageError::NotFound) => Ok(None),
            Err(error) => Err(KvTableError::from(error)),
        }
    }

    /// Go `FetchDuplicatedHandleForTempIndexKey`: the handle a unique write
    /// would duplicate, judged from the temporary index's history and the
    /// original index, plus the temporary key's raw value.
    /// `reader_temp_key_ver` is the caller's own key version.
    pub(super) fn fetch_duplicated_handle_for_temp_index_key(
        &self,
        store: &dyn TableStorage,
        temp_key: &[u8],
        reader_temp_key_ver: u8,
    ) -> Result<(Option<Handle>, Option<Vec<u8>>), KvTableError> {
        let decode_error = |error| KvTableError::Encode(format!("{error:?}"));
        let Some(temp_raw) = self.get_key_in_txn(store, temp_key)? else {
            return Ok((self.fetch_origin_duplicated_handle(store, temp_key)?, None));
        };
        let history = decode_temp_index_value_refs(&temp_raw).map_err(decode_error)?;
        let Some((current, older)) = history.split_last() else {
            return Ok((None, Some(temp_raw)));
        };
        // Merge-state writes also change the normal key, and a double-writing
        // reader runs after the backfill covered the pre-reorg writes.
        let covered_by_normal_key = |key_version: u8| {
            key_version == TEMP_INDEX_KEY_TYPE_MERGE
                || (key_version == TEMP_INDEX_KEY_TYPE_DELETE && reader_temp_key_ver == TEMP_INDEX_KEY_TYPE_MERGE)
        };
        let normal_key_is_current = covered_by_normal_key(current.key_version);
        if !current.delete && !normal_key_is_current {
            let handle = decode_handle_in_index_value(current.value).map_err(decode_error)?;
            return Ok((handle, Some(temp_raw)));
        }
        let Some(origin_handle) = self.fetch_origin_duplicated_handle(store, temp_key)? else {
            return Ok((None, Some(temp_raw)));
        };
        if !current.delete {
            // Temporary INSERTs can survive merge, while Inapplicable writers
            // change only the normal key.
            return Ok((Some(origin_handle), Some(temp_raw)));
        }
        if current.handle.as_ref().is_some_and(|deleted| origin_handle.equal(deleted)) {
            // Merge-state deletes remove the normal key, so one that is still
            // there is a later owner. Running deletes, including rollback 'd'
            // markers, can leave a stale normal key.
            return Ok((normal_key_is_current.then_some(origin_handle), Some(temp_raw)));
        }
        // A newer delete for another handle does not supersede this owner's
        // history. Its row may still exist after moving to a different
        // indexed value.
        for element in older.iter().rev() {
            let handle = if element.delete {
                element.handle.clone()
            } else {
                decode_handle_in_index_value(element.value).map_err(decode_error)?
            };
            if !handle.is_some_and(|handle| origin_handle.equal(&handle)) {
                continue;
            }
            if element.delete && !covered_by_normal_key(element.key_version) {
                return Ok((None, Some(temp_raw)));
            }
            break;
        }
        // A different-handle delete can also leave a stale normal key for a
        // missing row. A global index's entry names its row's partition.
        let row_key = tidb_tablecodec::table_key::encode_row_key(
            origin_handle
                .partition_id()
                .unwrap_or_else(|| tidb_tablecodec::table_key::decode_table_id(temp_key)),
            &origin_handle.clone().encoded(),
        );
        if self.get_key_in_txn(store, &row_key)?.is_none() {
            return Ok((None, Some(temp_raw)));
        }
        Ok((Some(origin_handle), Some(temp_raw)))
    }

    /// Go `fetchOriginDuplicatedHandle`: the handle the normal key of
    /// `temp_key` maps to.
    fn fetch_origin_duplicated_handle(
        &self,
        store: &dyn TableStorage,
        temp_key: &[u8],
    ) -> Result<Option<Handle>, KvTableError> {
        let mut origin_key = temp_key.to_vec();
        temp_index_key_to_index_key(&mut origin_key)
            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
        let Some(origin) = self.get_key_in_txn(store, &origin_key)? else {
            return Ok(None);
        };
        decode_handle_in_index_value(&origin).map_err(|error| KvTableError::Encode(format!("{error:?}")))
    }

    /// Go `metrics.DDLAddOneTempIndexWrite(sctx.ConnectionID(), c.tblInfo.ID, doubleWrite)`.
    pub(super) fn add_one_temp_index_write(&self, connection_id: Option<u64>, double_write: bool) {
        tidb_metrics::ddl_ingest_collector::ddl_add_one_temp_index_write(
            connection_id.unwrap_or(0),
            self.table_id,
            double_write,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `GenTempIdxKeyByState` (fe76f7d1e2e): a running backfill's temp
    /// write is 'd' in delete-only AND write-only (those transactions commit
    /// before the backfill snapshot, so merge must drop them), 'b' only in
    /// write-reorganization, and 'm' once merging double-writes.
    #[test]
    fn temp_index_key_version_follows_the_index_state() {
        use tidb_model::{BackfillState, SchemaState};
        let key = tidb_tablecodec::table_key::encode_index_seek_key(100, 1, b"v");
        let mut temp = key.clone();
        index_key_to_temp_index_key(&mut temp).unwrap();
        let cases = [
            (SchemaState::DELETE_ONLY, BackfillState::RUNNING, None, TEMP_INDEX_KEY_TYPE_DELETE),
            (SchemaState::WRITE_ONLY, BackfillState::RUNNING, None, TEMP_INDEX_KEY_TYPE_DELETE),
            (SchemaState::WRITE_REORGANIZATION, BackfillState::RUNNING, None, TEMP_INDEX_KEY_TYPE_BACKFILL),
            (
                SchemaState::WRITE_REORGANIZATION,
                BackfillState::READY_TO_MERGE,
                Some(key.clone()),
                TEMP_INDEX_KEY_TYPE_MERGE,
            ),
            (SchemaState::WRITE_REORGANIZATION, BackfillState::MERGING, Some(key.clone()), TEMP_INDEX_KEY_TYPE_MERGE),
        ];
        for (state, backfill, want_key, want_ver) in cases {
            let (got_key, got_temp, got_ver) =
                gen_temp_idx_key_by_state(IndexState { state, backfill }, key.clone()).unwrap();
            assert_eq!((got_key, got_temp, got_ver), (want_key, Some(temp.clone()), want_ver), "{state:?} {backfill:?}");
        }
        // A public index keeps to its own key whatever its backfill state.
        for (state, backfill) in [
            (SchemaState::WRITE_ONLY, BackfillState::INAPPLICABLE),
            (SchemaState::PUBLIC, BackfillState::MERGING),
        ] {
            let (got_key, got_temp, got_ver) =
                gen_temp_idx_key_by_state(IndexState { state, backfill }, key.clone()).unwrap();
            assert_eq!((got_key, got_temp, got_ver), (Some(key.clone()), None, TEMP_INDEX_KEY_TYPE_NONE));
        }
    }
}
