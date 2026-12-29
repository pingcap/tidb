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

//! Index entries of a byte-backed table: the key one row produces for one
//! index, the entries a write adds and removes, and the point read a unique
//! index answers.
//!
//! Mirrors the index half of Go `pkg/tablecodec/tablecodec.go`
//! (`GenIndexKey`, `TruncateIndexValues`, `DecodeHandleInIndexValue`) as
//! `pkg/table/tables/index.go` drives it.
//!
//! Split out of [`super`] because it is one subject: every function here
//! turns row VALUES into an index KEY or reads a handle back out of one, and
//! the key-building half takes the session `time_zone` for the same reason
//! the row codec does -- Go's `GenIndexKey(enc, loc, ...)` converts a
//! `TIMESTAMP` key part to UTC before encoding it, so the entry a Shanghai
//! session files is the entry a UTC session seeks.

use std::borrow::{Borrow, Cow};

use tidb_tablecodec::table_key::encode_index_seek_key;
use tidb_codec::Encoder;
use tidb_datatype::{is_bin_collation, Datum, SessionTimeZone};
use tidb_tablecodec::{
    datum_with_prefix_len, decode_handle_in_index_value, decode_index_values_from_columns, TempIndexValueElem,
    encode_truncated_index_key_refs, generate_index_value_with_columns, render_index_values_from_columns,
    skip_index_key_columns,
    index_kv_is_unique, IndexColumn as CodecIndexColumn, IndexInfo as CodecIndexInfo,
    IndexValueHandle, TableColumn as CodecTableColumn, TableInfo as CodecTableInfo,
};
use tidb_kv::{AssertionOp, CommonHandle, Key};

use tidb_datatype::UNSPECIFIED_LENGTH;
use tidb_kv::storage::{StorageError, TableStorage};

use super::index_states::{encode_temp_value, gen_temp_idx_key_by_state, txn_handle, with_states};
use super::table_meta::IndexState;
use super::{
    datum_text, CreateIdxOpt, DupKeyCheckMode, Index, KvTableError, TableCommon, TableHandle, UpdateRecordOpt,
};

/// Go `tables.NewIndex(physicalID, tblInfo, idxInfo)`'s `GenIndexKey`: the
/// key of `values`, which may be the index's leading columns only, and
/// whether they are distinct.
///
/// It reads the metadata alone. A DDL makes keys of an index it is still
/// adding, whose `StateNone`, and that of its hidden columns, no built table
/// takes ([`crate::table_from_meta::table_from_meta`]).
///
/// # Errors
///
/// A value its column's changing type does not take, or one that does not
/// encode.
pub fn gen_index_key(
    tbl_info: &tidb_model::TableInfo,
    idx_info: &tidb_model::index::IndexInfo,
    physical_id: i64,
    mut values: Vec<Datum>,
    handle: Option<&TableHandle>,
    zone: &SessionTimeZone,
) -> Result<(Vec<u8>, bool), KvTableError> {
    let columns: Vec<_> = tbl_info.columns.iter_deref().collect();
    for (value, part) in values.iter_mut().zip(idx_info.columns.iter_deref()) {
        let part = part.read();
        let column = usize::try_from(part.offset).ok().and_then(|offset| columns.get(offset)).ok_or_else(|| {
            KvTableError::Encode(format!(
                "index {} covers unknown column {}",
                idx_info.name.original(),
                part.name.original()
            ))
        })?;
        let column = column.read();
        // Go `castIndexValuesToChangingTypes`.
        let changing = column.changing_field_type.as_ref().filter(|_| part.use_changing_type).map(|tp| tp.read().clone());
        if let Some(changing) = &changing {
            *value = cast_to_changing_type(value, changing)?;
        }
        // Go `tablecodec.TruncateIndexValues`.
        if part.length != UNSPECIFIED_LENGTH {
            let field_type = changing.as_ref().unwrap_or(&column.field_type);
            if let Cow::Owned(prefix) = datum_with_prefix_len(value, part.length, field_type) {
                *value = prefix;
            }
        }
    }
    key_of_index_values(
        Encoder::new(tidb_datatype::new_collation_enabled()),
        zone,
        tbl_info.has_clustered_index(),
        idx_info,
        |index_id| {
            tbl_info
                .get_partition_info()
                .and_then(|partition| {
                    let partition = partition.read();
                    let is_new = partition
                        .ddl_changed_index
                        .as_ref()
                        .is_some_and(|changed| changed.read().get(&index_id).copied().unwrap_or(false));
                    (partition.new_table_id != 0 && is_new).then_some(partition.new_table_id)
                })
                .unwrap_or(tbl_info.id)
        },
        physical_id,
        values.iter(),
        handle,
    )
}

/// Go `table.CastColumnValueWithStrictMode`.
fn cast_to_changing_type(value: &Datum, changing: &tidb_datatype::FieldType) -> Result<Datum, KvTableError> {
    let converted = value
        .convert_to_in_context(changing, &tidb_datatype::ConversionContext::strict(), SessionTimeZone::utc_ref())
        .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
    match converted.error {
        None => Ok(converted.value),
        Some(error) => Err(KvTableError::Encode(format!("{error:?}"))),
    }
}

/// What Go `index.GenIndexKey` does with values already cast and cut to the
/// index's prefixes: a global index's keys go to its table, with the
/// partition in the handle from V1 on.
#[allow(clippy::too_many_arguments)]
fn key_of_index_values<'a>(
    encoder: Encoder,
    zone: &SessionTimeZone,
    has_clustered_index: bool,
    info: &tidb_model::index::IndexInfo,
    global_index_table_id: impl FnOnce(i64) -> i64,
    physical_id: i64,
    values: impl Clone + Iterator<Item = &'a Datum>,
    handle: Option<&TableHandle>,
) -> Result<(Vec<u8>, bool), KvTableError> {
    let handle = handle.map(|handle| -> Result<tidb_kv::Handle, KvTableError> {
        let handle = txn_handle(handle)?;
        if info.global && info.global_index_version >= 1 {
            return Ok(tidb_kv::PartitionHandle::new(physical_id, Some(handle)).into());
        }
        Ok(handle)
    }).transpose()?;
    // The key parts are projected already; the rest of the metadata only
    // controls the prefix and the handle suffix.
    let index_info = CodecIndexInfo {
        id: info.id,
        columns: Vec::new(),
        unique: info.unique,
        global: info.global,
        global_index_version: info.global_index_version,
        primary: info.primary,
    };
    let table_id = if info.global { global_index_table_id(info.id) } else { physical_id };
    encode_truncated_index_key_refs(
        encoder,
        Some(zone),
        has_clustered_index,
        &index_info,
        table_id,
        values,
        handle.as_ref(),
    )
    .map_err(|error| KvTableError::Encode(format!("{error:?}")))
}

/// One index entry `ADMIN CHECK` reads back.
pub struct IndexEntryForCheck {
    /// The entry's key.
    pub key: Vec<u8>,
    /// The entry's value.
    pub value: Vec<u8>,
    /// The row the entry points to.
    pub handle: TableHandle,
    /// The physical table the entry's row is stored under: the partition a
    /// local entry's key names, or the one a global entry's value records.
    pub physical_id: i64,
}

/// Go `tables.BuildRowcodecColInfoForIndexColumns`: each key part's column at
/// `GetIdxChangingFieldType`.
pub fn build_rowcodec_col_info_for_index_columns(
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
) -> smallvec::SmallVec<[tidb_rowcodec::ColumnInfo; 4]> {
    index
        .columns
        .iter_deref()
        .map(|part| {
            let part = part.read();
            let column = table.columns.get(part.offset as usize).expect("an index part names a column");
            let column = column.read();
            let field_type = tidb_model::get_idx_changing_field_type(&part, &column).clone();
            tidb_rowcodec::ColumnInfo {
                id: column.id,
                is_pk_handle: table.pk_is_handle && field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY),
                virtual_generated: false,
                field_type,
            }
        })
        .collect()
}

/// Go `tables.GenIndexValueFromIndex`: the indexed columns' values of one
/// index KV, rendered as text, time values in `time.Local`.
///
/// # Errors
/// The key or the value does not decode as an entry of `index`.
pub fn gen_index_value_from_index(
    use_new_collation: bool,
    key: &[u8],
    value: &[u8],
    table: &tidb_model::TableInfo,
    index: &tidb_model::IndexInfo,
) -> Result<Vec<Vec<u8>>, KvTableError> {
    let columns = build_rowcodec_col_info_for_index_columns(index, table);
    render_index_values_from_columns(use_new_collation, Some(&SessionTimeZone::Local), &columns, key, value)
        .map_err(|error| KvTableError::Decode(format!("{error:?}")))
}

/// One entry key a row files under one index (see
/// [`TableCommon::index_entry_keys`]).
pub struct IndexEntryKey<V = Datum> {
    /// The encoded entry key.
    pub key: Vec<u8>,
    /// Whether the key is unique (a non-NULL unique key).
    pub distinct: bool,
    /// The value tuple the key encodes, before key truncation.
    pub values: Vec<V>,
}

/// `tablecodec.DecodeHandleInIndexValue` of a distinct entry, whose value
/// always holds its row's handle.
pub fn handle_of_index_value(value: &[u8]) -> Result<tidb_kv::Handle, KvTableError> {
    decode_handle_in_index_value(value)
        .map_err(|error| KvTableError::Decode(format!("{error:?}")))?
        .ok_or_else(|| KvTableError::Decode("index value contains no handle".to_owned()))
}

pub(crate) struct UniquePointRead {
    physical_ids: Vec<i64>,
    index_id: i64,
    encoded: Vec<u8>,
}

impl UniquePointRead {
    pub fn get(
        self,
        store: &dyn TableStorage,
    ) -> Result<Option<TableHandle>, KvTableError> {
        Ok(self.get_with_partition(store)?.map(|(handle, _)| handle))
    }

    /// [`Self::get`] plus the partition a GLOBAL index entry records for its
    /// row (Go `tablecodec.SplitIndexValue(value).PartitionID`).
    pub(crate) fn get_with_partition(
        self,
        store: &dyn TableStorage,
    ) -> Result<Option<(TableHandle, Option<i64>)>, KvTableError> {
        for physical_id in self.physical_ids {
            let key = Key::from_bytes(encode_index_seek_key(
                physical_id,
                self.index_id,
                &self.encoded,
            ));
            match store.get(&key) {
                Ok(entry) => {
                    let handle = handle_of_index_value(&entry)?;
                    return Ok(Some((convert_handle(&handle), handle.partition_id())));
                }
                Err(StorageError::NotFound) => {}
                Err(error) => return Err(KvTableError::from(error)),
            }
        }
        Ok(None)
    }
}

/// Go `addRecord` / `index.create`'s flags for a write whose duplicate check
/// was deferred (`presume`): `SetPresumeKeyNotExists`, and in a pessimistic
/// transaction checking in prewrite (`DupKeyCheckInPrewrite`) also
/// `SetNeedConstraintCheckInPrewrite`.
pub(crate) fn deferred_check_flags(
    presume: bool,
    check_in_prewrite: bool,
) -> &'static [tidb_kv::FlagsOp] {
    use tidb_kv::FlagsOp;
    match (presume, check_in_prewrite) {
        (false, _) => &[],
        (true, false) => &[FlagsOp::SetPresumeKeyNotExists],
        (true, true) => &[
            FlagsOp::SetPresumeKeyNotExists,
            FlagsOp::SetNeedConstraintCheckInPrewrite,
        ],
    }
}

impl TableCommon {
    /// Record and unique-index writes share Go's Get/GetLocal duplicate check.
    /// Returns whether a local miss deferred the absence check (Go setPresume /
    /// lazyCheck). A tombstone is an observed deletion and sets no presumption.
    /// Storage errors are never evidence of absence.
    pub fn check_insert_key(
        &self,
        store: &dyn TableStorage,
        key: &Key,
        duplicate_value: &str,
        duplicate_key: &str,
        lazy: bool,
    ) -> Result<bool, KvTableError> {
        self.check_insert_key_with_hint(store, key, lazy, || {
            (Cow::Borrowed(duplicate_value), Cow::Borrowed(duplicate_key))
        })
    }

    /// Builds diagnostic text only when returning or deferring a duplicate.
    #[inline(never)] // seldom run: kept out of its hot caller
    pub(super) fn check_insert_key_with_hint<'a>(
        &self,
        store: &dyn TableStorage,
        key: &Key,
        lazy: bool,
        hint: impl Fn() -> (Cow<'a, str>, Cow<'a, str>),
    ) -> Result<bool, KvTableError> {
        let presume = self.probe_insert_key(store, key, lazy, &hint)?;
        if presume {
            self.cache_table_info_for(store, key);
        }
        Ok(presume)
    }

    /// Go `txn.CacheTableInfo(physicalTableID, tblInfo)` (`addRecord`,
    /// `index.create`): the table a deferred duplicate check names its key
    /// by when prewrite or a lock finds it present.
    pub(super) fn cache_table_info_for(&self, store: &dyn TableStorage, key: &Key) {
        let physical_id = tidb_tablecodec::table_key::decode_table_id(key.as_bytes());
        store.cache_table_info(physical_id, &self.meta);
    }

    /// Checks for a duplicate and reports whether a local miss defers the check.
    /// The caller records a deferred hint when it is ready to write the value.
    pub(super) fn probe_insert_key<'a>(
        &self,
        store: &dyn TableStorage,
        key: &Key,
        lazy: bool,
        hint: impl FnOnce() -> (Cow<'a, str>, Cow<'a, str>),
    ) -> Result<bool, KvTableError> {
        // Go `addRecord` / `index.create`: "Always check key for temporary
        // table because it does not write to TiKV" -- no prewrite would ever
        // see a presumption (`tables.go:898`, `index.go:476`).
        let lazy = lazy && !self.is_temporary();
        let value = if lazy {
            store.get_local(key)
        } else {
            store.get(key)
        };
        match value {
            Ok(value) if !value.is_empty() => {
                let (duplicate_value, duplicate_key) = hint();
                Err(KvTableError::Mysql(tidb_terror::MysqlError::from_owned_terror(
                    tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[
                        duplicate_value.into_owned().into(),
                        duplicate_key.into_owned().into(),
                    ]),
                )))
            }
            Ok(_) => Ok(false),
            Err(StorageError::NotFound) => Ok(lazy),
            Err(error) => Err(KvTableError::from(error)),
        }
    }

    /// Every stored entry of one index, as `(entry key, the handle it names)`.
    pub fn index_entries_for_check(
        &mut self,
        store: &dyn TableStorage,
        index_id: i64,
    ) -> Result<Vec<(Vec<u8>, TableHandle)>, KvTableError> {
        Ok(self
            .index_entry_records_for_check(store, index_id)?
            .into_iter()
            .map(|entry| (entry.key, entry.handle))
            .collect())
    }

    /// Every entry of index `index_id`, as `ADMIN CHECK` reads them.
    pub fn index_entry_records_for_check(
        &mut self,
        store: &dyn TableStorage,
        index_id: i64,
    ) -> Result<Vec<IndexEntryForCheck>, KvTableError> {
        let Some(index) = self
            .indexes
            .iter()
            .find(|index| index.read().id == index_id)
            .cloned()
        else {
            return Err(KvTableError::Decode("no such index".to_owned()));
        };
        let common = !self.common_handle_offsets().is_empty();
        let mut entries = Vec::new();
        let physical_ids = if index.read().global {
            vec![self.global_index_table_id(index.read().id)]
        } else {
            self.record_physical_ids()
        };
        for physical_id in physical_ids {
            let (low, high) = crate::tables::index_key_bounds(physical_id, index_id);
            let mut iterator = store
                .iter(Some(&Key::from_bytes(low)), Some(&Key::from_bytes(high)))
                .map_err(KvTableError::from)?;
            while iterator.valid() {
                let key = iterator.key().as_bytes().to_vec();
                let value = iterator.value().to_vec();
                let handle = index_entry_handle(&index, &key, &value, common)?;
                let row_physical_id = if index.read().global {
                    tidb_tablecodec::decode_index_handle(&key, &value, index.column_offsets.len())
                        .map_err(|e| KvTableError::Decode(format!("{e:?}")))?
                        .as_ref()
                        .and_then(tidb_kv::Handle::partition_id)
                        .unwrap_or(physical_id)
                } else {
                    physical_id
                };
                entries.push(IndexEntryForCheck {
                    key,
                    value,
                    handle,
                    physical_id: row_physical_id,
                });
                iterator.next().map_err(KvTableError::from)?;
            }
            iterator.close();
        }
        Ok(entries)
    }

    /// The values an index entry `key`/`value` holds.
    pub fn index_entry_values_for_check(
        &self,
        index: &Index,
        key: &[u8],
        value: &[u8],
        zone: &SessionTimeZone,
    ) -> Result<Vec<Datum>, KvTableError> {
        let columns = build_rowcodec_col_info_for_index_columns(&index.read(), &self.read_meta());
        decode_index_values_from_columns(self.use_new_collation, Some(zone), &columns, key, value)
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))
    }

    /// Go `index.Exist(ec, loc, txn, indexedValues, h)`: every entry key the
    /// row encodes to must be stored, and a distinct (unique) entry must name
    /// `handle` (Go returns `kv.ErrKeyExists` with the handle it names).
    pub fn index_exist_for_check(
        &mut self,
        store: &dyn TableStorage,
        index: &Index,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<IndexExistence, KvTableError> {
        let common = !self.common_handle_offsets().is_empty();
        for (key, distinct) in self.index_keys_for_check(index, row, handle, physical_id, zone)? {
            let value = match store.get(&Key::from_bytes(key.clone())) {
                Ok(value) => value,
                Err(tidb_kv::storage::StorageError::NotFound) => return Ok(IndexExistence::Missing),
                Err(error) => return Err(KvTableError::from(error)),
            };
            if distinct {
                let stored = index_entry_handle(index, &key, &value, common)?;
                if &stored != handle {
                    return Ok(IndexExistence::OtherHandle(stored));
                }
            }
        }
        Ok(IndexExistence::Exists)
    }

    /// The values `row` files under `index`.
    pub fn index_values_for_check(&self, index: &Index, row: &[Datum]) -> Vec<Datum> {
        self.index_values(index, row)
    }

    /// The values one index entry is built from: the indexed columns of
    /// `row`, each CUT to its key part's declared prefix (Go
    /// `tablecodec.TruncateIndexValues`, which `GenIndexKey` calls first).
    ///
    /// This is the only place the cut happens, which is what makes the key a
    /// write stores and the key a read seeks the same key by construction --
    /// and what makes a UNIQUE prefix index enforce uniqueness ON THE PREFIX,
    /// because two rows sharing it produce one key. Captured from real TiDB:
    /// with `unique key uidx(a(3))` holding `'abcdef'`, inserting `'abcxyz'`
    /// is rejected.
    pub fn index_values(&self, index: &Index, row: &[Datum]) -> Vec<Datum> {
        self.projected_index_values(index, row).map(Cow::into_owned).collect()
    }

    /// Renders duplicate-key values directly from the row projection.
    pub fn index_duplicate_value_text(&self, index: &Index, row: &[Datum]) -> String {
        duplicate_value_text_parts(self.projected_index_values(index, row))
    }

    /// Projects indexed values, borrowing unchanged values from the row.
    pub fn projected_index_values<'a>(
        &'a self,
        index: &'a Index,
        row: &'a [Datum],
    ) -> impl Iterator<Item = Cow<'a, Datum>> + 'a {
        let info = index.read();
        let index_id = info.id;
        index
            .column_offsets
            .iter()
            .enumerate()
            .map(move |(position, offset)| {
                // Go `castIndexValuesToChangingTypes` before
                // `TruncateIndexValues`, which cuts by the part's type.
                let value = row.get(*offset).unwrap_or(&Datum::Null);
                let cast = self.cast_index_values_to_changing_types(index_id, position, *offset, value);
                let length = info.columns.get(position)
                    .map_or(UNSPECIFIED_LENGTH, |column| column.read().length);
                if length == UNSPECIFIED_LENGTH {
                    return cast.map_or(Cow::Borrowed(value), Cow::Owned);
                }
                let Some(field_type) = self.get_idx_changing_field_type(index_id, position, *offset) else {
                    return cast.map_or(Cow::Borrowed(value), Cow::Owned);
                };
                if let Some(mut cast) = cast {
                    tidb_tablecodec::cut_datum_by_prefix_len(&mut cast, length, &field_type);
                    Cow::Owned(cast)
                } else {
                    datum_with_prefix_len(value, length, &field_type)
                }
            })
    }

    /// Go `IndexInfo.MVIndex`: whether one of `index`'s key parts is a
    /// multi-valued (`CAST(... AS ... ARRAY)`) hidden column. Go's DDL sets
    /// the flag from exactly this test (`buildIndexColumns`).
    pub fn mv_index(&self, index: &Index) -> bool {
        index.column_offsets.iter().any(|offset| {
            self.columns.get(*offset)
                .is_some_and(|column| column.read().field_type.is_array())
        })
    }

    /// Go `index.getIndexedValue`: the value tuples one row files under
    /// `index`. An ordinary index files the one tuple `values` is; a
    /// multi-valued index files one tuple per DISTINCT element of its array
    /// part (deduplicated by `BinaryJSON.HashValue`), one tuple holding the
    /// NULL when the array is NULL, and nothing for an empty array.
    pub fn get_indexed_value(
        &self,
        index: &Index,
        values: Vec<Datum>,
    ) -> Result<Vec<Vec<Datum>>, KvTableError> {
        if !self.mv_index(index) {
            return Ok(vec![values]);
        }
        self.expand_index_values(index, values, |value| value)
    }

    fn expand_index_values<V: Borrow<Datum> + Clone>(
        &self,
        index: &Index,
        values: Vec<V>,
        wrap: impl Fn(Datum) -> V,
    ) -> Result<Vec<Vec<V>>, KvTableError> {
        let is_array_part = |position: usize| {
            self.columns.get(index.column_offsets[position])
                .is_some_and(|column| column.read().field_type.is_array())
        };
        let json_error = |error| KvTableError::Encode(format!("{error:?}"));
        let mut tuples = Vec::new();
        let mut json_index = 0;
        let mut json_is_null = false;
        let mut seen = std::collections::HashSet::new();
        while !json_is_null {
            let mut tuple = Vec::with_capacity(values.len());
            for (position, value) in values.iter().enumerate() {
                if !is_array_part(position) {
                    tuple.push(value.clone());
                    continue;
                }
                // A non-JSON datum here is an element a cleanup passed in
                // directly; it files as itself, like a NULL array.
                let Datum::Json(array) = value.borrow() else {
                    tuple.push(value.clone());
                    json_is_null = true;
                    continue;
                };
                let element_count = array.element_count().map_err(json_error)?;
                loop {
                    if json_index >= element_count {
                        return Ok(tuples);
                    }
                    let element = array
                        .array_get(json_index)
                        .map_err(json_error)?
                        .ok_or_else(|| KvTableError::Encode("a JSON array element is missing".to_owned()))?;
                    json_index += 1;
                    if !seen.insert(element.hash_value().map_err(json_error)?) {
                        continue;
                    }
                    tuple.push(wrap(json_element_datum(&element)?));
                    break;
                }
            }
            tuples.push(tuple);
        }
        Ok(tuples)
    }

    /// Go `index.create`/`Delete`'s per-tuple `GenIndexKey`: every entry key
    /// one row produces for one index, each with Go's `distinct` flag and the
    /// value tuple it encodes.
    ///
    /// `distinct` is true only for a unique index whose indexed values are all
    /// non-NULL -- MySQL lets a unique index hold any number of NULLs, so a
    /// NULL-bearing entry is stored the non-distinct way (handle appended to
    /// the key) and never collides.
    pub fn index_entry_keys(
        &self,
        index: &Index,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<IndexEntryKey>, KvTableError> {
        let values = self.index_values(index, row);
        if self.mv_index(index) {
            self.expand_index_values(index, values, |value| value)?
                .into_iter()
                .map(|values| self.encode_index_entry(index, values, handle, physical_id, zone, false))
                .collect()
        } else {
            Ok(vec![self.encode_index_entry(index, values, handle, physical_id, zone, true)?])
        }
    }

    /// Borrows unchanged key parts through key and value encoding.
    pub fn index_entries_for_write<'a>(
        &'a self,
        index: &'a Index,
        row: &'a [Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<IndexEntryKey<Cow<'a, Datum>>>, KvTableError> {
        let values = self.projected_index_values(index, row).collect();
        if self.mv_index(index) {
            self.expand_index_values(index, values, Cow::Owned)?
                .into_iter()
                .map(|values| self.encode_index_entry(index, values, handle, physical_id, zone, false))
                .collect()
        } else {
            let entry = self.encode_index_entry(index, values, handle, physical_id, zone, true)?;
            Ok(vec![entry])
        }
    }

    fn encode_index_entry<V: Borrow<Datum>>(
        &self,
        index: &Index,
        values: Vec<V>,
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        prefixes_applied: bool,
    ) -> Result<IndexEntryKey<V>, KvTableError> {
        let (key, distinct) = self.index_key_of_values(
            index,
            &values,
            Some(handle),
            physical_id,
            zone,
            prefixes_applied,
        )?;
        Ok(IndexEntryKey {
            key,
            distinct,
            values,
        })
    }

    /// Go `GenIndexKVIter` without the values: the key of each entry `row`
    /// files in `index`, and whether it is distinct.
    pub fn index_keys_for_row(
        &self,
        index: &Index,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<(Vec<u8>, bool)>, KvTableError> {
        if self.mv_index(index) {
            return Ok(self.index_entries_for_write(index, row, handle, physical_id, zone)?
                .into_iter()
                .map(|entry| (entry.key, entry.distinct))
                .collect());
        }
        let key = self.index_key_for_row(index, row, handle, physical_id, zone)?;
        Ok(vec![key])
    }

    fn index_key_for_row(
        &self,
        index: &Index,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<(Vec<u8>, bool), KvTableError> {
        if index.column_offsets.len() == 1 {
            let value = self.projected_index_values(index, row).next().unwrap();
            return self.index_key_of_values(index, &[value], Some(handle), physical_id, zone, true);
        }
        let values: Vec<_> = self.projected_index_values(index, row).collect();
        self.index_key_of_values(index, &values, Some(handle), physical_id, zone, true)
    }

    /// Go `addUnchangedKeysForLockByRow`'s `lockUniqueKeys` half: one key
    /// per public unique index (`idx.FetchValues` + `GenIndexKey`) of the row
    /// as it stands; a clustered primary key is the record key itself.
    pub fn unchanged_unique_lock_keys(
        &self,
        handle: &TableHandle,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Vec<Vec<u8>>, KvTableError> {
        let zone = ctx.time_zone();
        let physical_id = self.locate_partition(row, ctx)?;
        let mut keys = Vec::new();
        for index in self.indexes.iter() {
            if !index.read().unique
                || index.read().state != tidb_model::SchemaState::PUBLIC
                || index.clustered_primary
            {
                continue;
            }
            let (key, _) = self.index_key_for_row(index, row, handle, physical_id, &zone)?;
            keys.push(key);
        }
        Ok(keys)
    }

    /// Go `table.Index.GenIndexKey(ec, loc, indexedValues, h, nil)` for
    /// the index `index_id` of this table on `physical_id` (the table or one
    /// of its partitions): the key and whether its values are distinct. A
    /// `None` handle is Go's `nil`, the key of the values alone (a foreign
    /// key check's lookup prefix).
    pub fn gen_index_key(
        &self,
        index_id: i64,
        values: &[Datum],
        handle: Option<&TableHandle>,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<(Vec<u8>, bool), KvTableError> {
        // Go `tables.NewIndex` takes any `IndexInfo` of `tblInfo.Indices`,
        // a DDL's non-public index included.
        let Some(index) = self
            .indexes
            .iter()
            .find(|index| index.read().id == index_id)
            .or_else(|| self.nonpublic_indexes.iter().map(|nonpublic| &nonpublic.index).find(|index| index.read().id == index_id))
        else {
            return Err(KvTableError::Decode("no such index".to_owned()));
        };
        self.index_key_of_values(index, values, handle, physical_id, zone, false)
    }

    /// Go `GenIndexKey` over one value tuple and an optional handle.
    fn index_key_of_values(
        &self,
        index: &Index,
        values: &[impl Borrow<Datum>],
        handle: Option<&TableHandle>,
        physical_id: i64,
        zone: &SessionTimeZone,
        prefixes_applied: bool,
    ) -> Result<(Vec<u8>, bool), KvTableError> {
        let info = index.read();
        let mut truncated = None;
        if !prefixes_applied || self.changing_index_parts.contains_key(&info.id) {
            for (position, value) in values.iter().enumerate() {
                let length = info.columns.get(position)
                    .map_or(UNSPECIFIED_LENGTH, |column| column.read().length);
                let column = &self.columns[index.column_offsets[position]];
                if length == UNSPECIFIED_LENGTH {
                    continue;
                }
                // During a column change the original and changing type
                // can have different byte or rune prefix rules.
                let value = datum_with_prefix_len(value.borrow(), length, &column.read().field_type);
                if let Cow::Owned(_) = value {
                    let parts = truncated.get_or_insert_with(|| {
                        values.iter().map(|value| Cow::Borrowed(value.borrow())).collect::<Vec<_>>()
                    });
                    parts[position] = value;
                }
            }
        }
        let values = values.iter().enumerate().map(|(position, value)| match &truncated {
            Some(parts) => parts[position].as_ref(),
            None => value.borrow(),
        });
        key_of_index_values(
            Encoder::new(self.use_new_collation),
            zone,
            self.pk_handle_offset().is_some() || !self.common_handle_offsets().is_empty(),
            &info,
            |index_id| self.global_index_table_id(index_id),
            physical_id,
            values,
            handle,
        )
    }

    /// The `tidb-tablecodec` projection of this table's metadata, which is
    /// what [`tidb_tablecodec::generate_index_value`] reads to decide an entry's FORMAT.
    ///
    /// Only the clustered PRIMARY KEY appears in `indices`: that list is read
    /// for exactly one purpose, `common_pk_restored_column_ids`, and the index
    /// being written is passed separately. This tier's own index list never
    /// holds a clustered primary key (`ddl::table_constraints` skips it, since
    /// its encoding IS the row key), so the entry has to be synthesised here.
    pub fn codec_table_info(&self) -> CodecTableInfo {
        let common_handle = !self.common_handle_offsets().is_empty();
        CodecTableInfo {
            // The write row's columns, Go `TableCommon.Columns`: every
            // column at its offset, which every index's key parts address.
            columns: self
                .columns
                .iter()
                .enumerate()
                .map(|(offset, column)| self.codec_column_info(offset, column))
                .collect(),
            indices: if common_handle {
                vec![CodecIndexInfo {
                    id: 0,
                    columns: self
                        .common_handle_offsets()
                        .iter()
                        .enumerate()
                        .map(|(position, offset)| CodecIndexColumn {
                            offset: *offset,
                            length: self
                                .common_handle_prefix_lengths()
                                .get(position)
                                .copied()
                                .unwrap_or(UNSPECIFIED_LENGTH),
                            use_changing_type: false,
                        })
                        .collect(),
                    unique: true,
                    global: false,
                    global_index_version: 0,
                    primary: true,
                }]
            } else {
                Vec::new()
            },
            pk_is_handle: self.pk_handle_offset().is_some(),
            is_common_handle: common_handle,
            common_handle_version: self.common_handle_version() as u8,
        }
    }

    /// Go `tables.GenIndexValueFromIndex`: the indexed columns' values of
    /// one index KV, rendered as text, time values in `time.Local`.
    ///
    /// # Errors
    /// The key or the value does not decode as an entry of `index`.
    pub fn gen_index_value_from_index(&self, index: &Index, key: &[u8], value: &[u8]) -> Result<Vec<Vec<u8>>, KvTableError> {
        gen_index_value_from_index(self.use_new_collation, key, value, &self.read_meta(), &index.read())
    }

    /// The `tidb-tablecodec` view of one of this table's indexes.
    pub(crate) fn codec_index_info(&self, index: &Index) -> CodecIndexInfo {
        let info = index.read();
        let changing_parts = self.changing_index_parts.get(&info.id);
        CodecIndexInfo {
            id: info.id,
            columns: index
                .column_offsets
                .iter()
                .enumerate()
                .map(|(position, offset)| CodecIndexColumn {
                    offset: *offset,
                    length: info
                        .columns
                        .get(position)
                        .map_or(UNSPECIFIED_LENGTH, |column| column.read().length),
                    use_changing_type: changing_parts.is_some_and(|parts| parts.contains(&position)),
                })
                .collect(),
            unique: info.unique,
            global: info.global,
            global_index_version: info.global_index_version,
            primary: info.primary,
        }
    }

    fn codec_column_info(&self, offset: usize, column: &crate::column::Column) -> CodecTableColumn {
        let column = column.read();
        CodecTableColumn {
            id: column.id,
            offset,
            primary_key: column
                .field_type
                .has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY),
            field_type: column.field_type.clone(),
            changing_field_type: self.changing_field_types.get(&offset).cloned(),
        }
    }

    /// Go `tables.NeedRestoredData`: whether ANY of `index`'s key parts stores
    /// a column whose new-collation sort key loses the original bytes.
    pub(crate) fn index_needs_restored_data(&self, index: &Index) -> bool {
        if !self.use_new_collation {
            return false;
        }
        let index_id = index.read().id;
        index
            .column_offsets
            .iter()
            .enumerate()
            .any(|(position, offset)| {
                self.get_idx_changing_field_type(index_id, position, *offset)
                    .is_some_and(|field_type| {
                        field_type.need_restored_data_with_collation(self.use_new_collation)
                    })
            })
    }

    /// Go `tables.TryGetHandleRestoredDataWrapper`: the clustered PRIMARY
    /// KEY's own restored data, which a version-1 common-handle table repeats
    /// in EVERY secondary index entry so an index-only read can rebuild the
    /// handle columns as well as the indexed ones.
    ///
    /// Each value is cut to the primary key's prefix, or to `index`'s longer
    /// prefix of the same column (Go `TryTruncateRestoredData`). The caller
    /// answers for Go's `CommonHandleVersion == 0`, which restores nothing.
    fn handle_restored_data(&self, index: &Index, row: &[Datum]) -> Vec<Datum> {
        if !self.use_new_collation {
            return Vec::new();
        }
        self.common_handle_offsets()
            .iter()
            .enumerate()
            .filter_map(|(position, offset)| {
                let column = self.public_columns.get(*offset)?.read();
                if !column
                    .field_type
                    .need_restored_data_with_collation(self.use_new_collation)
                {
                    return None;
                }
                let mut length = self
                    .common_handle_prefix_lengths()
                    .get(position)
                    .copied()
                    .unwrap_or(UNSPECIFIED_LENGTH);
                if length != UNSPECIFIED_LENGTH {
                    // Go `maxIndexLen`.
                    if let Some(in_index) = index.column_offsets.iter().position(|it| it == offset) {
                        let index_length = index
                            .read()
                            .columns
                            .get(in_index)
                            .map_or(UNSPECIFIED_LENGTH, |column| column.read().length);
                        length = if index_length == UNSPECIFIED_LENGTH {
                            UNSPECIFIED_LENGTH
                        } else {
                            length.max(index_length)
                        };
                    }
                }
                let value = tidb_tablecodec::datum_with_prefix_len(
                    row.get(*offset).unwrap_or(&Datum::Null),
                    length,
                    &column.field_type,
                );
                // Go `ConvertDatumToTailSpaceCount`: a bin collation's sort
                // key differs from the data only by the trailing spaces it
                // trimmed, so the COUNT restores it and the string would be a
                // second copy of the key.
                if is_bin_collation(column.field_type.collation_name()) {
                    return Some(Datum::Int(tidb_stringutil::get_tail_space_count(value.as_raw_bytes().unwrap_or_default())));
                }
                Some(value.into_owned())
            })
            .collect()
    }

    /// Go `index.GenIndexValue` -> `tablecodec.GenIndexValuePortal`: the bytes
    /// one index entry stores.
    ///
    /// This exists because the entry value is not merely "the handle, or a
    /// marker": for any indexed column under a new collation the key is a
    /// LOSSY sort key, and the restored data in this value is the only place
    /// the original bytes survive. A writer that stores its own simpler value
    /// is self-consistent and still feeds a Go reader -- an index-only scan,
    /// `ADMIN CHECK INDEX`, a DDL backfill -- case-folded or space-stripped
    /// data.
    pub fn gen_index_value(
        &self,
        index: &Index,
        values: &[impl Borrow<Datum>],
        row: &[Datum],
        handle: &TableHandle,
        distinct: bool,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<u8>, KvTableError> {
        self.index_entry_value_marked(
            index,
            values,
            row,
            handle,
            distinct,
            false,
            physical_id,
            zone,
        )
    }

    /// [`Self::gen_index_value`] with Go's `untouched` flag
    /// (`UncommittedIndexKVFlag`), which marks an entry an UPDATE rewrote
    /// without changing and which the commit then drops.
    pub(super) fn index_entry_value_marked(
        &self,
        index: &Index,
        values: &[impl Borrow<Datum>],
        row: &[Datum],
        handle: &TableHandle,
        distinct: bool,
        untouched: bool,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<u8>, KvTableError> {
        let common_bytes;
        let handle = match handle {
            TableHandle::Int(value) => IndexValueHandle::Int(*value),
            TableHandle::Common(bytes) => {
                common_bytes = CommonHandle::normalize_encoding(Cow::Borrowed(bytes))
                    .map_err(|e| KvTableError::Encode(format!("{e:?}")))?;
                IndexValueHandle::Common(&common_bytes)
            }
        };
        let need_restored_data = self.index_needs_restored_data(index);
        let common_handle_version = if self.common_handle_offsets().is_empty() {
            0
        } else {
            self.common_handle_version()
        };
        let handle_restored_data = if common_handle_version == 0 {
            Vec::new()
        } else {
            self.handle_restored_data(index, row)
        };
        let index_columns = if need_restored_data || !handle_restored_data.is_empty() {
            self.codec_index_info(index).columns
        } else {
            Vec::new()
        };
        let global = index.read().global;
        generate_index_value_with_columns(
            self.use_new_collation,
            Some(zone),
            common_handle_version == 1,
            global,
            &index_columns,
            need_restored_data,
            distinct,
            untouched,
            values,
            handle,
            if global { physical_id } else { 0 },
            &handle_restored_data,
            |offset| {
                self.columns
                    .get(offset)
                    .map(|column| Cow::Owned(self.codec_column_info(offset, column)))
            },
            || {
                self.common_handle_offsets()
                    .iter()
                    .filter_map(|offset| {
                        let column = self.columns.get(*offset)?.read();
                        column
                            .field_type
                            .need_restored_data_with_collation(self.use_new_collation)
                            .then_some(column.id)
                    })
                    .collect()
            },
        )
        .map_err(|e| KvTableError::Encode(format!("{e:?}")))
    }

    /// Go `addIndices`: writes every index entry for `row`, rejecting a duplicate on a unique
    /// index as Go's `index.Create` does with `ErrKeyExists`.
    #[allow(clippy::too_many_arguments)]
    pub fn add_indices(
        &self,
        store: &dyn TableStorage,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
        opt: CreateIdxOpt,
        pessimistic: bool,
    ) -> Result<(), KvTableError> {
        // A partition being reorganized carries its own index set.
        let (indexes, nonpublic) = self.partition_index_sets(physical_id);
        for (index, state) in with_states(&indexes, &nonpublic) {
            // A clustered PRIMARY's key IS the record handle; there is no
            // separate `_i` entry to write.
            if !state.is_index_writable() || index.clustered_primary {
                continue;
            }
            if !self.index_condition_holds(index, row, zone)? {
                continue;
            }
            self.create_index_entries(
                store,
                index,
                state,
                row,
                handle,
                physical_id,
                zone,
                connection_id,
                false,
                opt,
                pessimistic,
            )?;
        }
        Ok(())
    }

    /// Go `index.create` for one index over `row`: every entry key it files,
    /// a unique one checked for a duplicate first.
    ///
    /// `untouched` marks an index the UPDATE did not touch: each entry is
    /// staged with the untouched flag, without a duplicate check or assertion,
    /// unless the transaction's buffer already holds a live value for the key
    /// ("should not overwrite the key with un-commit flag").
    #[allow(clippy::too_many_arguments)]
    pub(super) fn create_index_entries(
        &self,
        store: &dyn TableStorage,
        index: &Index,
        state: IndexState,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
        mut untouched: bool,
        opt: CreateIdxOpt,
        pessimistic: bool,
    ) -> Result<(), KvTableError> {
        // Go `index.create`'s region (the statement's writes pass their ctx).
        let _create = tidb_tracing::start_thread_region("index.Create");
        // Go `addIndices` composes the message from the row's (cut) values
        // before any multi-valued expansion, which is why a duplicate element
        // reports the whole array (`'["y"]'`).
        // Go `allowOverwriteOfOldGlobalIndex`: in TRUNCATE PARTITION's
        // delete-reorganization state a global index key may still point at
        // a truncated partition; such an entry is overwritten, not a
        // duplicate.
        let overwritable_partitions = || -> Option<Vec<i64>> {
            let meta = self.meta.read();
            match meta.get_partition_info() {
                Some(partition) if index.read().global => {
                    let partition = partition.read();
                    (partition.ddl_state == tidb_model::SchemaState::DELETE_REORGANIZATION
                        && partition.ddl_action == tidb_model::ActionType::ACTION_TRUNCATE_TABLE_PARTITION)
                        .then(|| partition.ids_in_ddl_to_ignore().snapshot())
                }
                _ => None,
            }
        };
        let duplicate_hint = || -> (Cow<'_, str>, Cow<'_, str>) {
            (
                Cow::Owned(self.index_duplicate_value_text(index, row)),
                Cow::Owned(self.qualified_key(index.read().name.original())),
            )
        };
        let key_exists = || {
            let (value, key) = duplicate_hint();
            KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                &tidb_kv::kv_errors::ERR_KEY_EXISTS
                    .fast_gen_by_args(&[value.into_owned().into(), key.into_owned().into()]),
            ))
        };
        let lazy = opt.dup_key_check() == DupKeyCheckMode::Lazy;
        // The rows of a partition being truncated are no one's duplicates, so
        // a global index is checked even for a caller that did.
        let skip_check = opt.dup_key_check() == DupKeyCheckMode::Skip
            && overwritable_partitions().is_none_or(|partitions| partitions.is_empty());
        for entry in self.index_entries_for_write(index, row, handle, physical_id, zone)? {
            let (key, temp_key, key_version) = gen_temp_idx_key_by_state(state, entry.key)?;
            // While the backfill runs, the temporary key is the one key
            // written.
            let (key, temp_key, key_is_temp) = match key {
                Some(key) => (key, temp_key, false),
                None => (temp_key.expect("a running backfill has a temporary key"), None, true),
            };
            let key = Key::from_bytes(key);
            if untouched {
                match store.get_local(&key) {
                    Ok(staged) if !staged.is_empty() => continue,
                    // The key is deleted in the buffer, and an optimistic
                    // transaction checks a presumed-absent key only by
                    // committing it: such an entry, and the ones after it,
                    // are written as touched.
                    Ok(_) => {
                        untouched = pessimistic
                            || !store.get_flags(&key).is_some_and(tidb_kv::KeyFlags::has_presume_key_not_exists);
                    }
                    Err(StorageError::NotFound) => {}
                    Err(error) => return Err(KvTableError::from(error)),
                }
            }
            if untouched && (key_is_temp || temp_key.is_some()) {
                // Untouched entries never reach the storage, and nobody reads
                // the temporary index's.
                continue;
            }
            let value = self.index_entry_value_marked(
                index,
                &entry.values,
                row,
                handle,
                entry.distinct,
                untouched,
                physical_id,
                zone,
            )?;
            if untouched {
                store.set(key, value).map_err(KvTableError::from)?;
                continue;
            }
            // DDL may write the same non-distinct key, without locking the
            // record; the statement locks the key itself.
            let checked = entry.distinct && !skip_check;
            let ddl_race_flags: &[tidb_kv::FlagsOp] = if !checked && state.may_ddl_merging_temp_index() {
                &[tidb_kv::FlagsOp::SetNeedLocked]
            } else {
                &[]
            };
            if key_is_temp || temp_key.is_some() {
                // The memory buffer alone cannot answer for a temporary key:
                // a lazily checked value could overwrite its history.
                let previous = if entry.distinct {
                    let probe = Key::from_bytes(temp_key.as_deref().unwrap_or(key.as_bytes()).to_vec());
                    if checked {
                        let (duplicate, previous) =
                            self.fetch_duplicated_handle_for_temp_index_key(store, &probe, key_version)?;
                        if duplicate.is_some() {
                            return Err(key_exists());
                        }
                        previous
                    } else {
                        // "Skipping the duplicate check must not erase another
                        // handle's pending delete."
                        self.get_key_in_txn(store, &probe)?
                    }
                    .unwrap_or_default()
                } else {
                    Vec::new()
                };
                let element = |value| TempIndexValueElem {
                    value,
                    handle: None,
                    key_version,
                    delete: false,
                    distinct: entry.distinct,
                    global: false,
                };
                if let Some(temp_key) = temp_key {
                    let history = encode_temp_value(&previous, &element(value.clone()))?;
                    store
                        .set_with_flags(key, value, ddl_race_flags, AssertionOp::AssertNone)
                        .map_err(KvTableError::from)?;
                    store
                        .set(Key::from_bytes(temp_key), history)
                        .map_err(KvTableError::from)?;
                } else {
                    store
                        .set(key, encode_temp_value(&previous, &element(value))?)
                        .map_err(KvTableError::from)?;
                }
                self.add_one_temp_index_write(connection_id, !key_is_temp);
                continue;
            }
            let overwritable_partitions = if checked { overwritable_partitions() } else { None };
            if let Some(ignored) = overwritable_partitions.as_ref() {
                // Go: the mem buffer first (a tombstone counts as found),
                // then a non-lazy snapshot read.
                let existing = match store.get_local(&key) {
                    Err(StorageError::NotFound) => store.get(&key),
                    found => found,
                };
                let existing = match existing {
                    Ok(existing) if !existing.is_empty() => Some(existing),
                    Ok(_) | Err(StorageError::NotFound) => None,
                    Err(error) => return Err(KvTableError::from(error)),
                };
                if let Some(existing) = existing {
                    let old_partition = match decode_handle_in_index_value(&existing)
                        .map_err(|error| KvTableError::Encode(format!("{error:?}")))?
                    {
                        Some(tidb_kv::Handle::Partition(partition)) => Some(partition.partition_id()),
                        _ => None,
                    };
                    if !old_partition.is_some_and(|pid| ignored.contains(&pid)) {
                        return Err(key_exists());
                    }
                    // "Simply overwrite it": the first assertion set wins.
                    store
                        .set_with_flags(key, value, &[], AssertionOp::AssertUnknown)
                        .map_err(KvTableError::from)?;
                    continue;
                }
                // Not found: Go's ordinary not-found path below.
            }
            let lazy_check = if checked {
                self.check_insert_key_with_hint(store, &key, lazy, duplicate_hint)?
            } else {
                lazy
            };
            let (flags, assertion) = (
                if checked {
                    deferred_check_flags(lazy_check, opt.checks_in_prewrite(pessimistic))
                } else {
                    ddl_race_flags
                },
                if !state.is_public() {
                    AssertionOp::AssertNone
                } else if lazy_check && !pessimistic {
                    AssertionOp::AssertUnknown
                } else {
                    AssertionOp::AssertNotExist
                },
            );
            store
                .set_with_flags(key, value, flags, assertion)
                .map_err(KvTableError::from)?;
        }
        Ok(())
    }

    /// Go `index.Delete`'s flags on the index key it removes: a distinct key
    /// is locked by a pessimistic transaction (`SetNeedLocked`), and so is a
    /// non-distinct one while a DDL may be merging the temporary index into it
    /// (`mayDDLMergingTempIndex`: DDL writes that key without locking the
    /// record).
    fn index_delete_flags(state: IndexState, distinct: bool) -> &'static [tidb_kv::FlagsOp] {
        if distinct || state.may_ddl_merging_temp_index() {
            &[tidb_kv::FlagsOp::SetNeedLocked]
        } else {
            &[]
        }
    }

    /// Go `index.Delete` for one index over `row`: removes every entry key it
    /// filed (a distinct key only when it still names this row while a
    /// backfill runs, #52914), and files a delete element in the temporary
    /// index.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn remove_index_entries(
        &self,
        store: &dyn TableStorage,
        index: &Index,
        state: IndexState,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
    ) -> Result<(), KvTableError> {
        // Go `fullHandle`: a global index's delete names the row's partition
        // too.
        let full_handle = || -> Result<tidb_kv::Handle, KvTableError> {
            let handle = txn_handle(handle)?;
            Ok(if index.read().global {
                tidb_kv::PartitionHandle::new(physical_id, Some(handle)).into()
            } else {
                handle
            })
        };
        for (key, distinct) in self.index_keys_for_row(index, row, handle, physical_id, zone)? {
            let (key, temp_key, key_version) = gen_temp_idx_key_by_state(state, key)?;
            // Read before the index key goes, as the history to append to.
            let history = match &temp_key {
                None => None,
                Some(temp_key) => {
                    let previous = if index.read().unique {
                        self.get_key_in_txn(store, &Key::from_bytes(temp_key.clone()))?.unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let element = TempIndexValueElem {
                        value: Vec::new(),
                        handle: Some(full_handle()?),
                        key_version,
                        delete: true,
                        distinct,
                        global: index.read().global,
                    };
                    Some(encode_temp_value(if distinct { &previous } else { &[] }, &element)?)
                }
            };
            if let Some(key) = key {
                // The key may belong to an ingested row now. A global index
                // value always encodes the partition, so the full handle is
                // compared: the same handle in another partition is another
                // row.
                let replaced = distinct
                    && state.backfill != tidb_model::BackfillState::INAPPLICABLE
                    && match self.get_key_in_txn(store, &Key::from_bytes(key.clone()))? {
                        None => false,
                        Some(origin) => {
                            let origin = decode_handle_in_index_value(&origin)
                                .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
                            let full_handle = full_handle()?;
                            !origin.is_some_and(|origin| full_handle.equal(&origin))
                        }
                    };
                if !replaced {
                    let assertion = if state.is_public() {
                        AssertionOp::AssertExist
                    } else {
                        // The entry need not exist yet.
                        AssertionOp::AssertNone
                    };
                    store
                        .delete_with_flags(
                            Key::from_bytes(key),
                            Self::index_delete_flags(state, distinct),
                            assertion,
                        )
                        .map_err(KvTableError::from)?;
                }
            }
            if let (Some(temp_key), Some(history)) = (temp_key, history) {
                store
                    .set(Key::from_bytes(temp_key), history)
                    .map_err(KvTableError::from)?;
                self.add_one_temp_index_write(
                    connection_id,
                    key_version == tidb_tablecodec::TEMP_INDEX_KEY_TYPE_MERGE,
                );
            }
        }
        Ok(())
    }

    /// Go `removeRowIndices`: removes every index entry for `row`.
    pub fn remove_row_indices(
        &self,
        store: &dyn TableStorage,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        connection_id: Option<u64>,
    ) -> Result<(), KvTableError> {
        // Go `removeRowIndices` walks `DeletableIndices`: every index that
        // is not `StateNone`, a DDL's half-built ones included.
        let (indexes, nonpublic) = self.partition_index_sets(physical_id);
        for (index, state) in with_states(&indexes, &nonpublic) {
            // A clustered PRIMARY's key IS the record handle; deleting the
            // row already removed it.
            if index.clustered_primary {
                continue;
            }
            if !self.index_condition_holds(index, row, zone)? {
                continue;
            }
            self.remove_index_entries(store, index, state, row, handle, physical_id, zone, connection_id)?;
        }
        Ok(())
    }

    /// Go `rebuildUpdateRecordIndices`: rewrites the index entries the update
    /// changes.
    ///
    /// Go skips an index none of whose `Meta().Columns` / `AffectColumn`
    /// offsets are touched, under `SkipWriteUntouchedIndices`. A rewrite whose
    /// resulting key AND value are byte-identical to the stored entry changes
    /// no committed state and no read result, so exactly those rewrites are
    /// skipped here too: the same rows as Go, minus work whose only effect was
    /// storing the same bytes again (which also keeps single-row updates
    /// inside one region, where 1PC lives).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rebuild_update_record_indices(
        &self,
        store: &dyn TableStorage,
        old_row: &[Datum],
        new_row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        opt: UpdateRecordOpt,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let connection_id = ctx.connection_id();
        let pessimistic = ctx.pessimistic_transaction();
        // Go's untouched rewrite exists only where the commit drops it; for
        // pipelined DML Go disables the untouched optimization to avoid extra
        // RPCs for `MemBuffer.Get()`.
        let write_untouched =
            !opt.skip_write_untouched_indices() && store.filters_untouched_index_values() && !store.is_pipelined();
        let opt = opt.get_create_idx_opt();
        let (indexes, nonpublic) = self.partition_index_sets(physical_id);
        // Under case-insensitive or PAD SPACE collations a common-handle column
        // can change its raw bytes (`'ABC'` -> `'abc'`) while keeping the exact
        // same collation-encoded `TableHandle`. Secondary index values embed
        // the restored common-handle columns, so we cannot skip untouched
        // indexes when any common-handle column changed.
        let common_handle_unchanged = self
            .common_handle_offsets
            .iter()
            .all(|offset| old_row.get(*offset) == new_row.get(*offset));
        let create = |index, state: IndexState, untouched| {
            if !state.is_index_writable() {
                return Ok(());
            }
            self.create_index_entries(
                store,
                index,
                state,
                new_row,
                handle,
                physical_id,
                zone,
                connection_id,
                untouched,
                opt,
                pessimistic,
            )
        };
        let remove = |index, state| {
            self.remove_index_entries(store, index, state, old_row, handle, physical_id, zone, connection_id)
        };
        for (index, state) in with_states(&indexes, &nonpublic) {
            // A clustered PRIMARY's key IS the record handle; updating the row
            // already rewrote it.
            if index.clustered_primary {
                continue;
            }
            let old_holds = self.index_condition_holds(index, old_row, zone)?;
            let new_holds = self.index_condition_holds(index, new_row, zone)?;
            match (old_holds, new_holds) {
                (false, false) => continue,
                (false, true) => {
                    create(index, state, false)?;
                    continue;
                }
                (true, false) => {
                    remove(index, state)?;
                    continue;
                }
                (true, true) => {}
            }
            // If none of the indexed columns (nor any common-handle column
            // embedded in the index payload's restored handle) changed, the
            // entry key and payload cannot change either. Avoid encoding both
            // keys and values in this common non-index UPDATE path; Go's
            // `SkipWriteUntouchedIndices` makes the same early decision.
            if common_handle_unchanged
                && index
                    .column_offsets
                    .iter()
                    .all(|offset| old_row.get(*offset) == new_row.get(*offset))
            {
                // Inside a transaction Go writes the untouched entry
                // (`rebuildUpdateRecordIndices` without
                // `SkipWriteUntouchedIndices`).
                if write_untouched {
                    create(index, state, true)?;
                }
                continue;
            }
            // A multi-valued row files a SET of keys, which the old and new
            // arrays may share. Go `rebuildUpdateRecordIndices` removes every
            // old key and then creates every new one; a shared key keeps the
            // delete's AssertExist because the first assertion wins
            // (`setAssertion`). The entries of an index a DDL is still adding
            // are always filed anew: its temporary index records each change;
            // a global index's may overwrite a truncated partition's entry.
            if self.mv_index(index) || !state.is_public() || index.read().global {
                remove(index, state)?;
                create(index, state, false)?;
                continue;
            }
            self.rewrite_touched_index_entry(
                store,
                index,
                state,
                old_row,
                new_row,
                handle,
                physical_id,
                zone,
                opt,
                pessimistic,
                write_untouched,
            )?;
        }
        Ok(())
    }

    /// [`Self::rebuild_update_record_indices`]'s delete and create of a public
    /// index with one entry per row, some column of which was assigned: what
    /// the assignment leaves byte-identical is not stored again.
    #[allow(clippy::too_many_arguments)]
    fn rewrite_touched_index_entry(
        &self,
        store: &dyn TableStorage,
        index: &Index,
        state: IndexState,
        old_row: &[Datum],
        new_row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
        opt: CreateIdxOpt,
        pessimistic: bool,
        write_untouched: bool,
    ) -> Result<(), KvTableError> {
        let old_values: Vec<_> = self.projected_index_values(index, old_row).collect();
        let new_values: Vec<_> = self.projected_index_values(index, new_row).collect();
        let (old_key, old_distinct) =
            self.index_key_of_values(index, &old_values, Some(handle), physical_id, zone, true)?;
        let (new_key, new_distinct) =
            self.index_key_of_values(index, &new_values, Some(handle), physical_id, zone, true)?;
        if old_key == new_key && old_distinct == new_distinct {
            let old_value = self.index_entry_value_marked(
                index,
                &old_values,
                old_row,
                handle,
                old_distinct,
                false,
                physical_id,
                zone,
            )?;
            let new_value = self.index_entry_value_marked(
                index,
                &new_values,
                new_row,
                handle,
                new_distinct,
                false,
                physical_id,
                zone,
            )?;
            if old_value == new_value {
                // Byte-identical entry. Go deletes and re-creates it (its
                // columns WERE touched); outside a transaction that
                // stores the same bytes again and is skipped here, inside
                // one it leaves the entry in the membuffer, where the
                // transaction's `UnionScanExec` reads it.
                if write_untouched {
                    let old_flags = Self::index_delete_flags(state, old_distinct);
                    store
                        .delete_with_flags(
                            Key::from_bytes(old_key),
                            old_flags,
                            AssertionOp::AssertExist,
                        )
                        .map_err(KvTableError::from)?;
                    store
                        .set_with_assertion(
                            Key::from_bytes(new_key),
                            new_value,
                            AssertionOp::AssertNotExist,
                        )
                        .map_err(KvTableError::from)?;
                }
                return Ok(());
            }
            // Same index key, different payload (a covering or appended
            // column changed): overwrite the entry in place.
            store
                .set_with_assertion(
                    Key::from_bytes(new_key),
                    new_value,
                    AssertionOp::AssertExist,
                )
                .map_err(KvTableError::from)?;
            return Ok(());
        }
        let value = self.index_entry_value_marked(
            index,
            &new_values,
            new_row,
            handle,
            new_distinct,
            false,
            physical_id,
            zone,
        )?;
        let key = Key::from_bytes(new_key);
        let lazy_check = if new_distinct {
            self.check_insert_key_with_hint(
                store,
                &key,
                opt.dup_key_check() == DupKeyCheckMode::Lazy,
                || {
                    (
                        Cow::Owned(duplicate_value_text_parts(
                            new_values.iter().map(Cow::as_ref),
                        )),
                        Cow::Owned(self.qualified_key(index.read().name.original())),
                    )
                },
            )?
        } else {
            false
        };
        let old_flags = Self::index_delete_flags(state, old_distinct);
        store
            .delete_with_flags(
                Key::from_bytes(old_key),
                old_flags,
                AssertionOp::AssertExist,
            )
            .map_err(KvTableError::from)?;
        store
            .set_with_flags(
                key,
                value,
                deferred_check_flags(lazy_check, opt.checks_in_prewrite(pessimistic)),
                if lazy_check && !pessimistic {
                    AssertionOp::AssertUnknown
                } else {
                    AssertionOp::AssertNotExist
                },
            )
            .map_err(KvTableError::from)
    }

    /// Looks a row handle up through a unique index, the point-get Go plans as
    /// `PointGetPlan` on a unique key. `None` when no entry matches.
    pub fn lookup_unique(
        &self,
        store: &dyn TableStorage,
        index_id: i64,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<Option<TableHandle>, KvTableError> {
        match self.unique_point_read(index_id, values, zone)? {
            Some(read) => read.get(store),
            None => Ok(None),
        }
    }

    /// [`Self::lookup_unique`] plus the partition a global index entry
    /// records for its row.
    pub fn lookup_unique_with_partition(
        &self,
        store: &dyn TableStorage,
        index_id: i64,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<Option<(TableHandle, Option<i64>)>, KvTableError> {
        match self.unique_point_read(index_id, values, zone)? {
            Some(read) => read.get_with_partition(store),
            None => Ok(None),
        }
    }

    pub(crate) fn unique_point_read(
        &self,
        index_id: i64,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<Option<UniquePointRead>, KvTableError> {
        let Some(index) = self.indexes.iter().find(|index| index.read().id == index_id) else {
            return Err(KvTableError::Decode("no such index".to_owned()));
        };
        if !index.read().unique || values.contains(&Datum::Null) {
            // Only a distinct entry stores the handle in its value.
            return Ok(None);
        }
        // A prefix index's entry is filed under a CUT value, so finding one
        // does not prove the row matches: `'abcxyz'` and `'abcdef'` share the
        // key of `uidx(a(3))`. Go declines the plan outright
        // (`point_get_plan.go`'s `idxInfo.HasPrefixIndex()`); declining the
        // LOOKUP as well means no caller can reach a wrong row through this
        // door even if a future planner forgets the rule.
        if index.has_prefix() {
            return Ok(None);
        }
        let encoded = Encoder::new(self.use_new_collation)
            .encode_key_in_timezone(zone, values)
            .map_err(|e| KvTableError::Encode(format!("{e:?}")))?;
        let physical_ids = if index.read().global {
            vec![self.global_index_table_id(index.read().id)]
        } else {
            self.record_physical_ids()
        };
        Ok(Some(UniquePointRead {
            physical_ids,
            index_id: index.read().id,
            encoded,
        }))
    }

    /// Go `EncodeUniqueIndexKey` for a unique-index point read's values: the
    /// index keys the read gets, which a locking read locks
    /// (`PointGetExecutor.Next`). Empty when the read has no unique key.
    pub fn encode_unique_index_key(
        &self,
        index_id: i64,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<Vec<Key>, KvTableError> {
        Ok(self
            .unique_point_read(index_id, values, zone)?
            .map_or_else(Vec::new, |read| {
                read.physical_ids
                    .iter()
                    .map(|physical_id| {
                        Key::from_bytes(encode_index_seek_key(
                            *physical_id,
                            read.index_id,
                            &read.encoded,
                        ))
                    })
                    .collect()
            }))
    }

    /// Go `BatchPointGetExec.initialize`'s `EncodeUniqueIndexKey` per retained
    /// value list: the index key, and the partition a routed local key reads
    /// its row from; `None` for a list that names no key.
    pub fn unique_batch_index_keys(
        &self,
        index_id: i64,
        values: &[Vec<Datum>],
        zone: &SessionTimeZone,
        route_ctx: Option<&dyn tidb_exprctx::Columns>,
    ) -> Result<Vec<Option<(Key, Option<i64>)>>, KvTableError> {
        let Some(index) = self
            .indexes
            .iter()
            .find(|index| index.read().id == index_id)
            .cloned()
        else {
            return Err(KvTableError::Decode("no such index".to_owned()));
        };
        if !index.read().unique || index.has_prefix() {
            return Err(KvTableError::Decode(
                "batch point lookup requires a non-prefix unique index".to_owned(),
            ));
        }
        let physical_ids = if index.read().global {
            vec![self.global_index_table_id(index.read().id)]
        } else {
            self.record_physical_ids()
        };
        let routed = match (physical_ids.as_slice(), route_ctx) {
            ([_], _) => None,
            (_, Some(ctx)) if self.partition.is_some() => Some(ctx),
            _ => {
                return Err(KvTableError::Decode(
                    "batch unique lookup requires one retained physical table".to_owned(),
                ))
            }
        };
        let mut keys = Vec::with_capacity(values.len());
        let mut routes = Vec::with_capacity(values.len());
        for values in values {
            if values.len() != index.column_offsets.len() || values.contains(&Datum::Null) {
                keys.push(None);
                routes.push(None);
                continue;
            }
            let physical_id = match routed {
                None => physical_ids[0],
                Some(ctx) => {
                    let mut row = vec![Datum::Null; self.public_columns.len()];
                    for (offset, value) in index.column_offsets.iter().zip(values) {
                        if let Some(slot) = row.get_mut(*offset) {
                            *slot = value.clone();
                        }
                    }
                    // Go `BatchPointGetPlan.getPartitionIdxs` skips a key on
                    // any routing error.
                    match self.row_partition_route(&row, ctx) {
                        Ok(Some((_, id))) if physical_ids.contains(&id) => id,
                        _ => {
                            keys.push(None);
                            routes.push(None);
                            continue;
                        }
                    }
                }
            };
            let encoded = Encoder::new(self.use_new_collation)
                .encode_key_in_timezone(zone, values)
                .map_err(|error| KvTableError::Encode(format!("{error:?}")))?;
            keys.push(Some(Key::from_bytes(encode_index_seek_key(
                physical_id,
                index.read().id,
                &encoded,
            ))));
            routes.push(routed.map(|_| physical_id));
        }
        Ok(keys
            .into_iter()
            .zip(routes)
            .map(|(key, route)| key.map(|key| (key, route)))
            .collect())
    }

    /// Resolves [`Self::unique_batch_index_keys`] through one `BatchGet`.
    pub fn lookup_unique_index_keys(
        &self,
        store: &dyn TableStorage,
        keys: &[Option<(Key, Option<i64>)>],
    ) -> Result<Vec<Option<(TableHandle, Option<i64>)>>, KvTableError> {
        let request = keys
            .iter()
            .flatten()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let entries = if request.is_empty() {
            std::collections::HashMap::new()
        } else {
            store.batch_get(&request).map_err(KvTableError::from)?
        };
        keys.iter()
            .map(|key| {
                let Some((key, route)) = key else {
                    return Ok(None);
                };
                let route = *route;
                entries
                    .get(key)
                    .map(|entry| {
                        let handle = handle_of_index_value(entry)?;
                        Ok((
                            convert_handle(&handle),
                            route.or_else(|| handle.partition_id()),
                        ))
                    })
                    .transpose()
            })
            .collect()
    }
}

/// Go `types.NewDatum(BinaryJSON.GetValue())`: the datum a multi-valued
/// index files for one array element, which `CAST(... AS ... ARRAY)` already
/// converted to the element type.
fn json_element_datum(element: &tidb_datatype::BinaryJSON) -> Result<Datum, KvTableError> {
    use tidb_datatype::{
        JSON_TYPE_CODE_DATE, JSON_TYPE_CODE_DATETIME, JSON_TYPE_CODE_DURATION,
        JSON_TYPE_CODE_FLOAT64, JSON_TYPE_CODE_INT64, JSON_TYPE_CODE_STRING,
        JSON_TYPE_CODE_UINT64,
    };
    let json_error = |error| KvTableError::Encode(format!("{error:?}"));
    Ok(match element.type_code() {
        JSON_TYPE_CODE_INT64 => element.as_i64().map_or(Datum::Null, Datum::Int),
        JSON_TYPE_CODE_UINT64 => element.as_u64().map_or(Datum::Null, Datum::UInt),
        JSON_TYPE_CODE_FLOAT64 => element.as_f64().map_or(Datum::Null, Datum::Real),
        JSON_TYPE_CODE_STRING => element
            .as_string()
            .map_or(Datum::Null, |bytes| Datum::Bytes(bytes.to_vec())),
        JSON_TYPE_CODE_DURATION => Datum::Duration(element.as_duration().map_err(json_error)?),
        // Go `GetTime` reads the default fsp (0).
        JSON_TYPE_CODE_DATE | JSON_TYPE_CODE_DATETIME => {
            Datum::Time(element.as_time(0).map_err(json_error)?)
        }
        // Go logs "unreachable JSON type" and files `NewDatum(nil)`.
        _ => Datum::Null,
    })
}

/// The row handle an index entry names.
///
/// A distinct entry keeps the handle in its value; a non-distinct entry keeps
/// it appended to its key, which is the same split Go's index reader makes.

/// A kv handle as a table handle.
pub fn convert_handle(handle: &tidb_kv::Handle) -> TableHandle {
    match handle.int_value() {
        Some(value) => TableHandle::Int(value),
        None => TableHandle::Common(handle.clone().encoded()),
    }
}

/// The handle an index entry `key`/`value` points to.
pub fn index_entry_handle(
    index: &Index,
    key: &[u8],
    value: &[u8],
    common: bool,
) -> Result<TableHandle, KvTableError> {
    // Only a DISTINCT entry stores the handle in the value, and the value's
    // own shape says whether it is one -- Go asks `tablecodec.IndexKVIsUnique`
    // rather than comparing against a marker byte, because a non-distinct
    // entry's value is not always that byte: a restored-data index stores a
    // rowcodec payload, and a version-1 common-handle table stores its three
    // version bytes.
    if index.read().unique && index_kv_is_unique(value) {
        return Ok(convert_handle(&handle_of_index_value(value)?));
    }
    // The handle is appended to the key after the indexed values.
    let rest = skip_index_key_columns(key, index.column_offsets.len())
        .map_err(|e| KvTableError::Decode(format!("{e:?}")))?;
    if common {
        return Ok(TableHandle::Common(rest.to_vec()));
    }
    // Go `decodeHandleInIndexKey`: a version-1 global index puts the
    // partition id ahead of the handle; the value carries it as well, which
    // is where the reader takes the row's partition from.
    let mut handle = tidb_tablecodec::decode_handle_in_index_key(rest)
        .map_err(|e| KvTableError::Decode(format!("{e:?}")))?;
    while let tidb_kv::Handle::Partition(partition) = handle {
        handle = partition.inner().clone();
    }
    match handle.int_value() {
        Some(value) => Ok(TableHandle::Int(value)),
        None => Err(KvTableError::Decode(format!(
            "an index key ended with {handle:?} rather than an integer handle"
        ))),
    }
}

/// The `Duplicate entry '...'` value MySQL prints, from the values the ENTRY
/// holds.
///
/// Go builds it the same way -- `tables.go`'s `TruncateIndexValues` then
/// `genIndexKeyStrs` -- so a unique prefix index reports the CUT value:
/// `'abc'`, not the `'abcxyz'` that was offered.
pub fn duplicate_value_text(values: &[Datum]) -> String {
    duplicate_value_text_parts(values.iter())
}

pub(super) fn duplicate_value_text_parts(values: impl Iterator<Item = impl Borrow<Datum>>) -> String {
    values
        .map(|value| match value.borrow() {
            Datum::Bytes(bytes) => tidb_stringutil::fmt_non_ascii_printable_char_to_hex(bytes, bytes.len(), true),
            Datum::Bit(literal) | Datum::BinaryLiteral(literal) => {
                tidb_stringutil::fmt_non_ascii_printable_char_to_hex(literal.as_bytes(), literal.as_bytes().len(), true)
            }
            Datum::String(text) if text.collation() == tidb_charset::Collation::Binary => {
                tidb_stringutil::fmt_non_ascii_printable_char_to_hex(text.bytes(), text.bytes().len(), true)
            }
            value => datum_text(value),
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// The key range one index occupies: `t{tid}_i{iid}` and its `PrefixNext`.
///
/// Kept here rather than in `kv_table` because the whole-index sweep is this
/// check's need; every other reader of an index has datum bounds.
#[must_use]
pub fn index_key_bounds(table_id: i64, index_id: i64) -> (Vec<u8>, Vec<u8>) {
    let low = tidb_tablecodec::table_key::encode_index_seek_key(table_id, index_id, &[]);
    let high = tidb_kv::Key::from_bytes(low.clone())
        .prefix_next()
        .as_bytes()
        .to_vec();
    (low, high)
}

/// Go `index.Exist`'s answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexExistence {
    /// Every entry is stored and names the row.
    Exists,
    /// An entry is missing.
    Missing,
    /// A distinct entry names another row (Go `kv.ErrKeyExists`).
    OtherHandle(TableHandle),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column::Column;
    use tidb_charset::Collation;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_kv::storage::MemTableStorage;
    use tidb_model::{ColumnInfo, GoShared, IndexColumn, IndexInfo};

    #[test]
    fn unique_index_diagnostic_runs_only_for_a_conflict() {
        let table = TableCommon::with_collation(1, Vec::new(), false);
        let mut store = MemTableStorage::new();
        let key = Key::from_bytes(b"unique".to_vec());
        let calls = std::cell::Cell::new(0);
        let diagnostic = || {
            calls.set(calls.get() + 1);
            (Cow::Borrowed("abc"), Cow::Borrowed("table.idx"))
        };

        assert!(!table.check_insert_key_with_hint(&mut store, &key, false, diagnostic).unwrap());
        assert_eq!(calls.get(), 0);
        // Go's deferred check only flags the key; the text is decoded from
        // the key when prewrite or a lock finds it (`extractKeyExistsErr`).
        assert!(table.check_insert_key_with_hint(&mut store, &key, true, diagnostic).unwrap());
        assert_eq!(calls.get(), 0);

        store.set(key.clone(), vec![1]).unwrap();
        let err = table.check_insert_key_with_hint(&mut store, &key, false, diagnostic).unwrap_err();
        let KvTableError::Mysql(err) = err else {
            panic!("expected duplicate-key error");
        };
        assert!(err.message.contains("'abc'"));
        assert!(err.message.contains("'table.idx'"));
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn primary_duplicate_is_reported_before_row_encoding() {
        let columns = (1..=2)
            .map(|id| {
                Column::new(GoShared::new(ColumnInfo {
                    id,
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    ..ColumnInfo::default()
                }))
            })
            .collect();
        let mut table = TableCommon::with_collation(1, columns, false);
        table.set_name("bench");
        table.set_pk_handle_offset(0);
        let context = tidb_tblctx::StaticMutateContext::new();
        let mut store = MemTableStorage::new();
        table
            .insert_row(&mut store, &[Datum::Int(71), Datum::Int(42)], &context)
            .unwrap();
        let malformed = Datum::Raw(vec![0xff]);
        let error = table
            .insert_row(&mut store, &[Datum::Int(71), malformed.clone()], &context)
            .unwrap_err()
            .into_mysql_error();
        assert_eq!(error.code, 1062);
        assert_eq!(error.message, "Duplicate entry '71' for key 'bench.PRIMARY'");
        assert!(matches!(
            table.insert_row(&mut store, &[Datum::Int(72), malformed], &context),
            Err(KvTableError::Encode(_))
        ));
    }

    #[test]
    fn index_write_borrows_companion_values_when_expanding_array() {
        let types = [
            FieldType::new(FieldTypeCode::LongLong).with_array(true),
            FieldType::new(FieldTypeCode::Blob).with_collation(Collation::Binary),
        ];
        let columns = types
            .into_iter()
            .map(|field_type| {
                Column::new(GoShared::new(ColumnInfo {
                    field_type,
                    ..Default::default()
                }))
            })
            .collect();
        let table = TableCommon::with_collation(1, columns, false);
        let index = Index::new(
            IndexInfo {
                id: 2,
                columns: [0, 1]
                    .into_iter()
                    .map(|offset| IndexColumn {
                        offset,
                        length: UNSPECIFIED_LENGTH,
                        ..Default::default()
                    })
                    .collect::<Vec<_>>()
                    .into(),
                ..Default::default()
            },
            vec![0, 1],
        );
        let row = [
            Datum::Json(tidb_datatype::BinaryJSON::parse("[7,7,9]").unwrap()),
            Datum::Bytes(vec![0xff; 128]),
        ];
        let handle = TableHandle::Int(8);
        let zone = SessionTimeZone::utc();
        let entries = table
            .index_entries_for_write(&index, &row, &handle, 1, &zone)
            .unwrap();
        let owned = table
            .index_entry_keys(&index, &row, &handle, 1, &zone)
            .unwrap();
        assert_eq!(entries.len(), 2);
        for (entry, owned) in entries.iter().zip(owned) {
            assert_eq!(entry.key, owned.key);
            assert_eq!(entry.distinct, owned.distinct);
            assert!(matches!(
                &entry.values[1],
                Cow::Borrowed(value) if std::ptr::eq(*value, &row[1])
            ));
            let owned_value = table
                .gen_index_value(&index, &owned.values, &row, &handle, owned.distinct, 1, &zone)
                .unwrap();
            assert_eq!(
                table.gen_index_value(&index, &entry.values, &row, &handle, entry.distinct, 1, &zone)
                    .unwrap(),
                owned_value
            );
        }
    }

    #[test]
    fn changing_index_type_preserves_projected_values_and_key_prefix() {
        let binary = FieldType::new(FieldTypeCode::Varchar).with_collation(Collation::Binary);
        let changing = FieldType::new(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4Bin);
        let column = Column::new(GoShared::new(ColumnInfo {
            id: 1,
            field_type: binary,
            changing_field_type: Some(GoShared::new(changing.clone())),
            ..Default::default()
        }));
        let mut table = TableCommon::with_collation(1, vec![column], false);
        table.set_changing_field_type(0, changing);
        table.set_changing_index_parts(2, vec![0]);
        let index = Index::new(
            IndexInfo {
                id: 2,
                unique: true,
                columns: vec![IndexColumn {
                    offset: 0,
                    length: 1,
                    use_changing_type: true,
                    ..Default::default()
                }]
                .into(),
                ..Default::default()
            },
            vec![0],
        );
        let row = [Datum::new_collation_string_datum(
            "éx".as_bytes().to_vec(),
            Collation::Utf8Mb4Bin,
        )];
        let handle = TableHandle::Int(7);
        let zone = SessionTimeZone::utc();
        let mut entries = table.index_entry_keys(&index, &row, &handle, 1, &zone).unwrap();
        let entry = entries.pop().unwrap();
        assert_eq!(entry.values[0].go_bytes(), "é".as_bytes());

        let value_key = Encoder::new(false).encode_key(&[Datum::Bytes(vec![0xc3])]).unwrap();
        let expected = encode_index_seek_key(1, 2, &value_key);
        let value = 7_i64.to_be_bytes();
        assert_eq!(
            table
                .index_entry_values_for_check(&index, &entry.key, &value, &zone)
                .unwrap(),
            vec![Datum::new_collation_string_datum(
                vec![0xc3],
                Collation::Utf8Mb4Bin,
            )],
        );
        assert_eq!(
            table
                .gen_index_value_from_index(&index, &entry.key, &value)
                .unwrap(),
            vec![vec![0xc3]],
        );
        assert_eq!((entry.key, entry.distinct), (expected.clone(), true));
        assert_eq!(table.index_keys_for_row(&index, &row, &handle, 1, &zone).unwrap(), vec![(expected, true)]);
    }
    /// Go `TryGetHandleRestoredDataWrapper` and `TryTruncateRestoredData`:
    /// version 1 stores the handle's restored value in a secondary index
    /// entry, cut to the primary key's prefix; version 0 stores none.
    #[test]
    fn restored_handle_values_follow_the_version_and_the_primary_prefix() {
        let columns = [
            FieldType::new(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4GeneralCi),
            FieldType::new(FieldTypeCode::LongLong),
        ]
        .into_iter()
        .enumerate()
        .map(|(offset, field_type)| {
            Column::new(GoShared::new(ColumnInfo { id: offset as i64 + 1, field_type, ..Default::default() }))
        })
        .collect();
        let mut table = TableCommon::with_collation(1, columns, true);
        table.set_common_handle_offsets(vec![0]);
        table.update_meta(|meta| {
            let primary = meta.indices.get(0).unwrap();
            primary.read().columns.get(0).unwrap().write().length = 3;
        });
        assert_eq!(table.common_handle_prefix_lengths(), [3]);
        let index = Index::new(
            IndexInfo {
                id: 2,
                columns: vec![IndexColumn { offset: 1, length: UNSPECIFIED_LENGTH, ..Default::default() }].into(),
                ..Default::default()
            },
            vec![1],
        );
        let row = [
            Datum::new_collation_string_datum(b"abcdef".to_vec(), Collation::Utf8Mb4GeneralCi),
            Datum::Int(5),
        ];
        let handle = TableHandle::Common(tidb_codec::encode_key(&[Datum::Bytes(b"ABC".to_vec())]).unwrap());
        let value = |table: &TableCommon| {
            table
                .index_entry_value_marked(
                    &index,
                    &row[1..],
                    &row,
                    &handle,
                    false,
                    false,
                    1,
                    &SessionTimeZone::utc(),
                )
                .unwrap()
        };
        let holds = |value: &[u8], text: &[u8]| value.windows(text.len()).any(|part| part == text);

        table.set_common_handle_version(1);
        let version_1 = value(&table);
        assert!(holds(&version_1, b"abc"), "{version_1:?}");
        assert!(!holds(&version_1, b"abcd"), "{version_1:?}");
        table.set_common_handle_version(0);
        assert_eq!(value(&table), b"0");
    }
}
