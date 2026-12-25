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
//!
//! Go marks some of these writes `SetNeedLocked`; the cluster tier locks
//! every key a pessimistic statement staged, which covers them.

use std::borrow::Cow;

use tidb_datatype::{Datum, SessionTimeZone};
use tidb_tablecodec::{
    decode_handle_in_index_value, decode_temp_index_value_refs, index_key_to_temp_index_key,
    temp_index_key_to_index_key, TempIndexValueElem, TEMP_INDEX_KEY_TYPE_BACKFILL,
    TEMP_INDEX_KEY_TYPE_DELETE, TEMP_INDEX_KEY_TYPE_MERGE, TEMP_INDEX_KEY_TYPE_NONE,
};
use tidb_kv::storage::TableStorage;
use tidb_kv::{AssertionOp, Handle, Key};

use tidb_kv::storage::StorageError;

use super::{TableCommon, KvTableError, NonPublicIndex, TableHandle};

#[cfg(test)]
mod duplicate_tests;

/// Go `GenTempIdxKeyByState`: the index key a DML write uses (`None` when
/// it writes only the temporary index), the temporary-index key it writes
/// too, and the history element's key version.
fn gen_temp_idx_key_by_state(
    index: &NonPublicIndex,
    index_key: Vec<u8>,
) -> Result<(Option<Vec<u8>>, Option<Vec<u8>>, u8), KvTableError> {
    let to_temp = |mut key: Vec<u8>| -> Result<Vec<u8>, KvTableError> {
        index_key_to_temp_index_key(&mut key)
            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
        Ok(key)
    };
    match index.backfill_state {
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
fn encode_temp_value(
    previous: &[u8],
    element: &TempIndexValueElem,
) -> Result<Vec<u8>, KvTableError> {
    let mut output = previous.to_vec();
    element
        .encode(&mut output)
        .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
    Ok(output)
}

fn txn_handle(handle: &TableHandle) -> Result<tidb_kv::Handle, KvTableError> {
    Ok(match handle {
        TableHandle::Int(value) => tidb_kv::IntHandle::new(*value).into(),
        TableHandle::Common(bytes) => tidb_kv::CommonHandle::new(bytes.clone())
            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?
            .into(),
    })
}

impl NonPublicIndex {
    /// Go `getKeysNeedCheckOneRow`'s key for a distinct entry: an index a DDL
    /// is backfilling (not public, backfill state not inapplicable) checks
    /// its temporary key, with the reader's key version (`tempKeyVer`).
    pub(crate) fn check_key(&self, key: Vec<u8>) -> Result<(Vec<u8>, u8), KvTableError> {
        if self.state == tidb_model::SchemaState::PUBLIC
            || self.backfill_state == tidb_model::BackfillState::INAPPLICABLE
        {
            return Ok((key, TEMP_INDEX_KEY_TYPE_NONE));
        }
        let (_, temp_key, key_version) = gen_temp_idx_key_by_state(self, key)?;
        Ok((temp_key.expect("a backfilling index has a temporary key"), key_version))
    }
}

impl TableCommon {
    /// The indexes Go's batch checker walks (`t.Indices()` that are
    /// `IsIndexWritable`): the public ones, then each writable one a DDL is
    /// still adding or dropping, as the write path orders them.
    pub(crate) fn writable_unique_check_indexes(&self) -> Vec<(super::Index, Option<NonPublicIndex>)> {
        self.indexes
            .iter()
            .map(|index| (index.clone(), None))
            .chain(
                self.nonpublic_indexes
                    .iter()
                    .filter(|nonpublic| nonpublic.is_index_writable())
                    .map(|nonpublic| (nonpublic.index.clone(), Some(nonpublic.clone()))),
            )
            .collect()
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
    fn get_key_in_txn(&self, store: &dyn TableStorage, key: &[u8]) -> Result<Option<Vec<u8>>, KvTableError> {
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
    fn fetch_duplicated_handle_for_temp_index_key(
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
    fn add_one_temp_index_write(&self, connection_id: Option<u64>, double_write: bool) {
        tidb_metrics::ddl_ingest_collector::ddl_add_one_temp_index_write(
            connection_id.unwrap_or(0),
            self.table_id,
            double_write,
        );
    }

    /// Go `index.create` for a non-public index (never from backfill):
    /// assertions are skipped (`ignoreAssertion` for every non-public
    /// state), and a temporary key carries a history element.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_nonpublic_index_entries(
        &self,
        store: &dyn TableStorage,
        index: &NonPublicIndex,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
        lazy_dup_check: bool,
        pessimistic: bool,
        check_in_prewrite: bool,
    ) -> Result<(), KvTableError> {
        // Go `index.create`'s region (the statement's writes pass their ctx).
        let _create = tidb_tracing::start_thread_region("index.Create");
        let kv_index = &index.index;
        for entry in self.index_entries_for_write(kv_index, row, handle, physical_id, zone)? {
            let value = self.index_entry_value_marked(
                kv_index,
                &entry.values,
                row,
                handle,
                entry.distinct,
                false,
                physical_id,
                zone,
            )?;
            let (key, temp_key, key_version) = gen_temp_idx_key_by_state(index, entry.key)?;
            // In the running stage the write's key IS the temporary key.
            let (key, temp_key, key_is_temp) = match key {
                Some(key) => (key, temp_key, false),
                None => (
                    temp_key.expect("a running stage writes a temp key"),
                    None,
                    true,
                ),
            };
            let has_temp_key = key_is_temp || temp_key.is_some();
            let element = |distinct: bool| TempIndexValueElem {
                value: value.clone(),
                handle: None,
                key_version,
                delete: false,
                distinct,
                global: false,
            };
            if !entry.distinct {
                let stored = if key_is_temp {
                    encode_temp_value(&[], &element(false))?
                } else {
                    value.clone()
                };
                store
                    .set(Key::from_bytes(key), stored)
                    .map_err(KvTableError::from)?;
                if key_is_temp {
                    self.add_one_temp_index_write(connection_id, false);
                }
                if let Some(temp_key) = temp_key {
                    store
                        .set(
                            Key::from_bytes(temp_key),
                            encode_temp_value(&[], &element(false))?,
                        )
                        .map_err(KvTableError::from)?;
                    self.add_one_temp_index_write(connection_id, true);
                }
                continue;
            }
            if has_temp_key {
                // The memory buffer alone cannot answer for a temporary key:
                // a lazily checked value could overwrite its history.
                let probe = if key_is_temp {
                    key.clone()
                } else {
                    temp_key.clone().expect("a merge stage writes a temp key")
                };
                let (duplicate, previous) =
                    self.fetch_duplicated_handle_for_temp_index_key(store, &probe, key_version)?;
                if duplicate.is_some() {
                    return Err(KvTableError::Mysql(
                        tidb_terror::MysqlError::from_terror(
                            &tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[
                                self.index_duplicate_value_text(kv_index, row).into(),
                                (self.qualified_key(kv_index.read().name.original())).into(),
                            ]),
                        ),
                    ));
                }
                let previous = previous.unwrap_or_default();
                let stored = if key_is_temp {
                    encode_temp_value(&previous, &element(true))?
                } else {
                    value.clone()
                };
                store
                    .set(Key::from_bytes(key), stored)
                    .map_err(KvTableError::from)?;
                if key_is_temp {
                    self.add_one_temp_index_write(connection_id, false);
                }
                if let Some(temp_key) = temp_key {
                    store
                        .set(
                            Key::from_bytes(temp_key),
                            encode_temp_value(&previous, &element(true))?,
                        )
                        .map_err(KvTableError::from)?;
                    self.add_one_temp_index_write(connection_id, true);
                }
                continue;
            }
            // `BackfillStateInapplicable`: the index key itself, checked like
            // a public unique entry but written without an assertion.
            let key = Key::from_bytes(key);
            let lazy_check = self.check_insert_key_with_hint(
                store,
                &key,
                lazy_dup_check,
                || {
                    (
                        Cow::Owned(self.index_duplicate_value_text(kv_index, row)),
                        Cow::Owned(self.qualified_key(kv_index.read().name.original())),
                    )
                },
            )?;
            store
                .set_with_flags(
                    key,
                    value,
                    super::index_entries::deferred_check_flags(
                        lazy_check,
                        pessimistic && check_in_prewrite,
                    ),
                    AssertionOp::AssertUnknown,
                )
                .map_err(KvTableError::from)?;
        }
        Ok(())
    }

    /// Go `index.Delete` for a non-public index: the index key is removed
    /// (a distinct key only when it still names this row while a backfill
    /// runs, #52914) and the temporary index records a delete element; no
    /// assertion, because a non-public entry need not exist.
    pub(crate) fn remove_nonpublic_index_entries(
        &self,
        store: &dyn TableStorage,
        index: &NonPublicIndex,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
    ) -> Result<(), KvTableError> {
        let kv_index = &index.index;
        let deleted_handle = txn_handle(handle)?;
        for (key, distinct) in self.index_keys_for_row(kv_index, row, handle, physical_id, zone)? {
            let (key, temp_key, key_version) = gen_temp_idx_key_by_state(index, key)?;
            let double_write = key_version == TEMP_INDEX_KEY_TYPE_MERGE;
            let previous = match (&temp_key, kv_index.read().unique) {
                (Some(temp_key), true) => self.get_key_in_txn(store, temp_key)?.unwrap_or_default(),
                _ => Vec::new(),
            };
            // Go `fullHandle`: a global index's delete names the row's
            // partition too.
            let global = kv_index.read().global;
            let full_handle: tidb_kv::Handle = if global {
                tidb_kv::PartitionHandle::new(physical_id, Some(deleted_handle.clone())).into()
            } else {
                deleted_handle.clone()
            };
            let element = TempIndexValueElem {
                value: Vec::new(),
                handle: Some(full_handle.clone()),
                key_version,
                delete: true,
                distinct,
                global,
            };
            if let Some(key) = key {
                let mut ok_to_delete = true;
                if distinct && index.backfill_state != tidb_model::BackfillState::INAPPLICABLE
                {
                    if let Some(origin) = self.get_key_in_txn(store, &key)? {
                        let origin_handle = decode_handle_in_index_value(&origin)
                            .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
                        // Go: a global index value always encodes the
                        // partition, so the full handle is compared -- the
                        // same handle in another partition is another row.
                        if !origin_handle.as_ref().is_some_and(|origin| full_handle.equal(origin)) {
                            // The key now belongs to an ingested row.
                            ok_to_delete = false;
                        }
                    }
                }
                // Go `index.Delete`: `SetNeedLocked` on a distinct key, and on
                // a non-distinct one while DDL may merge the temporary index.
                let merging = matches!(
                    index.backfill_state,
                    tidb_model::BackfillState::READY_TO_MERGE | tidb_model::BackfillState::MERGING
                );
                if ok_to_delete {
                    if distinct || merging {
                        store
                            .delete_with_flags(
                                Key::from_bytes(key),
                                &[tidb_kv::FlagsOp::SetNeedLocked],
                                tidb_kv::AssertionOp::AssertNone,
                            )
                            .map_err(KvTableError::from)?;
                    } else {
                        store
                            .delete(Key::from_bytes(key))
                            .map_err(KvTableError::from)?;
                    }
                }
            }
            if let Some(temp_key) = temp_key {
                let base: &[u8] = if distinct { &previous } else { &[] };
                store
                    .set(
                        Key::from_bytes(temp_key),
                        encode_temp_value(base, &element)?,
                    )
                    .map_err(KvTableError::from)?;
                self.add_one_temp_index_write(connection_id, double_write);
            }
        }
        Ok(())
    }

    /// Go `rebuildUpdateRecordIndices` over the non-public indexes: an index
    /// whose columns (and partial-index condition) did not change is
    /// untouched; otherwise every deletable index drops the old entry and
    /// every writable one files the new.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rebuild_update_record_indices(
        &self,
        store: &dyn TableStorage,
        indexes: &[NonPublicIndex],
        old_row: &[Datum],
        new_row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
        lazy_dup_check: bool,
        pessimistic: bool,
        check_in_prewrite: bool,
    ) -> Result<(), KvTableError> {
        let common_handle_unchanged = self
            .common_handle_offsets
            .iter()
            .all(|offset| old_row.get(*offset) == new_row.get(*offset));
        for index in indexes {
            if index.index.clustered_primary {
                continue;
            }
            let old_holds = self.index_condition_holds(&index.index, old_row, zone)?;
            let new_holds = self.index_condition_holds(&index.index, new_row, zone)?;
            let untouched = common_handle_unchanged
                && old_holds == new_holds
                && index
                    .index
                    .column_offsets
                    .iter()
                    .all(|offset| old_row.get(*offset) == new_row.get(*offset));
            if untouched {
                continue;
            }
            if old_holds {
                self.remove_nonpublic_index_entries(store, index, old_row, handle, physical_id, zone, connection_id)?;
            }
            if new_holds && index.is_index_writable() {
                self.create_nonpublic_index_entries(store, 
                    index,
                    new_row,
                    handle,
                    physical_id,
                    zone,
                    connection_id,
                    lazy_dup_check,
                    pessimistic,
                    check_in_prewrite,
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::Index;

    fn nonpublic(
        state: tidb_model::SchemaState,
        backfill_state: tidb_model::BackfillState,
    ) -> NonPublicIndex {
        NonPublicIndex {
            index: Index {
                info: tidb_model::GoShared::new(tidb_model::IndexInfo::default()),
                column_offsets: Vec::new(),
                clustered_primary: false,
            },
            state,
            backfill_state,
        }
    }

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
                gen_temp_idx_key_by_state(&nonpublic(state, backfill), key.clone()).unwrap();
            assert_eq!((got_key, got_temp, got_ver), (want_key, Some(temp.clone()), want_ver), "{state:?} {backfill:?}");
        }
        let (got_key, got_temp, got_ver) = gen_temp_idx_key_by_state(
            &nonpublic(SchemaState::WRITE_ONLY, BackfillState::INAPPLICABLE),
            key.clone(),
        )
        .unwrap();
        assert_eq!((got_key, got_temp, got_ver), (Some(key), None, TEMP_INDEX_KEY_TYPE_NONE));
    }
}
