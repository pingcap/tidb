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

//! Go `pkg/table/tables/mutation_checker.go`: the row and index mutations one
//! `AddRecord` / `UpdateRecord` staged, read back from its memory-buffer
//! stage, must agree with the row it wrote (`tidb_enable_mutation_checker`).


/// Go `checkDataConsistency`'s `indexIDToInfo` map over a table's few
/// indexes: searched in place (the last entry of an ID wins, as a map
/// insert would), with no hashing or allocation per mutation check.
struct IndexById<'a>(smallvec::SmallVec<[(i64, &'a Index); 8]>);

impl<'a> From<smallvec::SmallVec<[(i64, &'a Index); 8]>> for IndexById<'a> {
    fn from(entries: smallvec::SmallVec<[(i64, &'a Index); 8]>) -> Self {
        Self(entries)
    }
}

impl<'a> IndexById<'a> {
    fn get(&self, id: &i64) -> Option<&&'a Index> {
        self.0.iter().rev().find(|(entry, _)| entry == id).map(|(_, index)| index)
    }
}

use tidb_charset::Collation;
use tidb_datatype::{Datum, SessionTimeZone};
use tidb_kv::storage::{StagingHandle, TableStorage};
use tidb_kv::Key;
use tidb_tablecodec::table_key::{decode_index_id, decode_row_key, decode_table_id};
use tidb_tablecodec::{
    cut_datum_by_prefix_len, decode_column_value, decode_index_handle, decode_index_kv_refs,
    decode_current_temp_index_value, is_record_key, temp_index_key_to_index_key,
    temp_index_value_is_untouched, HandleStatus, INDEX_ID_MASK,
};

use super::{Index, KvTableError, TableCommon};

/// Go `mutation`: one key the stage wrote.
#[derive(Debug, Clone, Default)]
struct Mutation {
    /// Inline for the usual index entry: a table and index prefix, a number
    /// and an integer handle.
    key: smallvec::SmallVec<[u8; 40]>,
    value: smallvec::SmallVec<[u8; 16]>,
    /// Only for index mutations: the key's index id, temp-index bit kept.
    index_id: i64,
}

/// A stage's index mutations, inline for a table with an index or two.
type IndexMutations = smallvec::SmallVec<[Mutation; 2]>;

impl TableCommon {
    /// Go `CheckDataConsistency`: whether the handles and indexed values the
    /// stage `sh` wrote match `row_to_insert` / `row_to_remove`.
    pub fn check_data_consistency(
        &self,
        store: &dyn TableStorage,
        zone: &SessionTimeZone,
        physical_table_id: i64,
        row_to_insert: Option<&[Datum]>,
        row_to_remove: Option<&[Datum]>,
        sh: StagingHandle,
    ) -> Result<(), KvTableError> {
        if self.read_meta().partition.is_some() {
            // Go: "TODO: Support check for partitions as well".
            return Ok(());
        }
        if store.is_pipelined() {
            return Ok(());
        }
        if sh.0 == 0 {
            // A backend that stages nothing.
            return Ok(());
        }
        let (index_mutations, row_insertion) =
            collect_table_mutations_from_buffer_stage(physical_table_id, store, sh)?;
        // Go `t.Indices()`: the public indexes and the ones a DDL is adding
        // or dropping.
        let index_id_to_info: IndexById<'_> = self
            .indexes()
            .iter()
            .chain(self.nonpublic_indexes.iter().map(|nonpublic| &nonpublic.index))
            .filter(|index| !(index.read().primary && self.read_meta().is_common_handle))
            .map(|index| (index.read().id, index))
            .collect::<smallvec::SmallVec<_>>()
            .into();
        if !row_insertion.key.is_empty() {
            self.check_handle_consistency(&row_insertion, &index_mutations, &index_id_to_info)?;
        }
        self.check_index_keys(zone, row_to_insert, row_to_remove, &index_mutations, &index_id_to_info)
    }

    /// Go `checkHandleConsistency`: a PUT of an index implies the PUT of the
    /// row with the same handle. Deletions are not checked: their values are
    /// unknown.
    fn check_handle_consistency(
        &self,
        row_insertion: &Mutation,
        index_mutations: &[Mutation],
        index_id_to_info: &IndexById<'_>,
    ) -> Result<(), KvTableError> {
        let insertion_handle = decode_row_key(&row_insertion.key)
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
        for m in index_mutations {
            if m.value.is_empty() {
                continue;
            }
            let idx_id = m.index_id & INDEX_ID_MASK;
            let index = index_id_to_info
                .get(&idx_id)
                .ok_or_else(|| KvTableError::Decode("index not found".to_owned()))?;
            let columns_len = index.read().columns.len();
            let index_handle = if idx_id != m.index_id {
                // A temporary index's value carries its write history.
                if temp_index_value_is_untouched(&m.value) {
                    // Never committed to the storage.
                    continue;
                }
                let current = decode_current_temp_index_value(&m.value)
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                let value = current.map(|operation| operation.value).unwrap_or_default();
                if value.is_empty() {
                    // A deletion.
                    continue;
                }
                let mut org_key = m.key.to_vec();
                temp_index_key_to_index_key(&mut org_key)
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                decode_index_handle(&org_key, value, columns_len)
            } else {
                decode_index_handle(&m.key, &m.value, columns_len)
            }
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
            let Some(index_handle) = index_handle else {
                continue;
            };
            // Go: the handle types can differ (issue 29520).
            let same_kind = index_handle.is_int() == insertion_handle.is_int();
            if same_kind && index_handle.encoded() != insertion_handle.encoded() {
                return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                    &crate::tables_errors::ERR_INCONSISTENT_HANDLE.gen_with_stack_by_args(&[
                        self.read_meta().name.original().to_owned().into(),
                        index.read().name.original().to_owned().into(),
                        format!("{index_handle}").into(),
                        format!("{insertion_handle}").into(),
                        format!("{m:?}").into(),
                        format!("{row_insertion:?}").into(),
                    ]),
                )));
            }
        }
        Ok(())
    }

    /// Go `checkIndexKeys`: every index mutation decodes to the values of the
    /// row it was written for -- an added entry to `row_to_insert`, a deleted
    /// one to `row_to_remove`.
    fn check_index_keys(
        &self,
        zone: &SessionTimeZone,
        row_to_insert: Option<&[Datum]>,
        row_to_remove: Option<&[Datum]>,
        index_mutations: &[Mutation],
        index_id_to_info: &IndexById<'_>,
    ) -> Result<(), KvTableError> {
        let use_new_collate = self.use_new_collation;
        for m in index_mutations {
            let idx_id = m.index_id & INDEX_ID_MASK;
            let index = index_id_to_info
                .get(&idx_id)
                .ok_or_else(|| KvTableError::Decode("index not found".to_owned()))?;
            let mut is_tmp_idx_val_and_deleted = false;
            let value = if idx_id != m.index_id {
                if temp_index_value_is_untouched(&m.value) {
                    continue;
                }
                let Some(current) = decode_current_temp_index_value(&m.value)
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?
                else {
                    continue;
                };
                is_tmp_idx_val_and_deleted = current.delete;
                current.value
            } else {
                m.value.as_slice()
            };
            // When the key alone cannot give back the original value.
            if value.is_empty() && self.index_needs_restored_data(index) {
                continue;
            }
            let row_col_infos = self.build_rowcodec_col_info_for_index_columns(index);
            let decoded_index_values = decode_index_kv_refs(
                use_new_collate,
                &m.key,
                value,
                index.read().columns.len(),
                HandleStatus::NotNeeded,
                &row_col_infos,
            )
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
            let mut index_data = smallvec::SmallVec::<[Datum; 4]>::with_capacity(decoded_index_values.len());
            for (position, encoded) in decoded_index_values.iter().enumerate() {
                let offset = index.column_offsets[position];
                let field_type = self.columns[offset].read().field_type.array_type();
                index_data.push(
                    decode_column_value(encoded, &field_type, Some(zone))
                        .map_err(|error| KvTableError::Decode(format!("{error:?}")))?,
                );
            }
            // An add-index backfill state.
            let input = if value.is_empty() || is_tmp_idx_val_and_deleted {
                row_to_remove
            } else {
                row_to_insert
            };
            if let Some(input) = input {
                self.compare_index_data(use_new_collate, index_data, input, index)?;
            }
        }
        Ok(())
    }

    /// Go `compareIndexData`: the decoded index data is a subset of `input`.
    fn compare_index_data(
        &self,
        use_new_collate: bool,
        index_data: impl IntoIterator<Item = Datum>,
        input: &[Datum],
        index: &Index,
    ) -> Result<(), KvTableError> {
        let info = index.read();
        for (position, mut decoded_mutation_datum) in index_data.into_iter().enumerate() {
            let offset = index.column_offsets[position];
            let column = self.columns[offset].read();
            let length = info.columns.get(position).map_or(tidb_datatype::UNSPECIFIED_LENGTH, |column| column.read().length);
            let Some(mut expected_datum) = input.get(offset).cloned() else {
                continue;
            };
            cut_datum_by_prefix_len(&mut expected_datum, length, &column.field_type);
            cut_datum_by_prefix_len(&mut decoded_mutation_datum, length, &column.field_type);
            let collator = get_collator_with_collate(use_new_collate, &decoded_mutation_datum);
            let comparison = compare_index_and_val(
                &expected_datum,
                &decoded_mutation_datum,
                collator,
                column.field_type.is_array() && matches!(expected_datum, Datum::Json(_)),
            )?;
            if comparison != std::cmp::Ordering::Equal {
                return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                    &crate::tables_errors::ERR_INCONSISTENT_INDEXED_VALUE
                        .gen_with_stack_by_args(&[
                            self.read_meta().name.original().to_owned().into(),
                            info.name.original().to_owned().into(),
                            column.name.original().to_owned().into(),
                            decoded_mutation_datum.string().into(),
                            expected_datum.string().into(),
                        ]),
                )));
            }
        }
        Ok(())
    }

    /// Go `BuildRowcodecColInfoForIndexColumns`: each key part's column,
    /// Go `tblInfo.Columns[idxCol.Offset]` (which reaches a column a DDL is
    /// adding or changing), at Go's `GetIdxChangingFieldType`.
    fn build_rowcodec_col_info_for_index_columns(&self, index: &Index) -> smallvec::SmallVec<[tidb_rowcodec::ColumnInfo; 4]> {
        let pk_is_handle = self.read_meta().pk_is_handle;
        let index_id = index.read().id;
        index
            .column_offsets
            .iter()
            .enumerate()
            .map(|(position, offset)| {
                let col = self.columns[*offset].read();
                let ft = self
                    .get_idx_changing_field_type(index_id, position, *offset)
                    .unwrap_or_else(|| col.field_type.clone());
                tidb_rowcodec::ColumnInfo {
                    id: col.id,
                    is_pk_handle: pk_is_handle && tidb_mysql::has_pri_key_flag(ft.flags() as usize),
                    virtual_generated: false,
                    field_type: ft,
                }
            })
            .collect()
    }
}

/// Go `corruptMutations` (only used in tests): `cmds` is a comma separated
/// list, each a kind of corruption to the stage's mutations. The injection
/// depends on the actual encoding rules.
fn corrupt_mutations(
    physical_table_id: i64,
    store: &dyn TableStorage,
    sh: StagingHandle,
    cmds: &str,
) -> Result<(), KvTableError> {
    let (mut index_mutations, _) = collect_table_mutations_from_buffer_stage(physical_table_id, &*store, sh)?;
    // Go's `key[len(key)-1]++` on a byte.
    let bump = |bytes: &mut [u8]| {
        let last = bytes.last_mut().expect("a nonempty key or value");
        *last = last.wrapping_add(1);
    };
    for cmd in cmds.split(',') {
        match cmd {
            // an extra index mutation
            "extraIndex" => {
                let Some(index_mutation) = index_mutations.first() else {
                    continue;
                };
                let mut key = index_mutation.key.to_vec();
                bump(&mut key);
                if index_mutation.value.is_empty() {
                    store.delete(Key::from(key))?;
                } else {
                    store.set(Key::from(key), index_mutation.value.to_vec())?;
                }
            }
            // an index mutation is missing; "missingIndex" should be placed in
            // front of "extraIndex"es, in case it removes the mutation that
            // was just added
            "missingIndex" => {
                store.remove_from_buffer(&Key::from(index_mutations[0].key.to_vec()));
            }
            // a corrupted index mutation. Go bumps the mutation's own key
            // slice, which later commands see.
            "corruptIndexKey" => {
                let index_mutation = &mut index_mutations[0];
                store.remove_from_buffer(&Key::from(index_mutation.key.to_vec()));
                bump(&mut index_mutation.key);
                if index_mutation.value.is_empty() {
                    store.delete(Key::from(index_mutation.key.to_vec()))?;
                } else {
                    store.set(Key::from(index_mutation.key.to_vec()), index_mutation.value.to_vec())?;
                }
            }
            "corruptIndexValue" => {
                let Some(index_mutation) = index_mutations.first_mut() else {
                    continue;
                };
                if !index_mutation.value.is_empty() {
                    bump(&mut index_mutation.value);
                    store.set(Key::from(index_mutation.key.to_vec()), index_mutation.value.to_vec())?;
                }
            }
            _ => {
                return Err(KvTableError::Mysql(tidb_terror::MysqlError::unknown(format!(
                    "unknown command to corrupt mutation: {cmd}"
                ))));
            }
        }
    }
    Ok(())
}

/// Go `injectMutationError`.
pub(super) fn inject_mutation_error(
    physical_table_id: i64,
    store: &dyn TableStorage,
    sh: StagingHandle,
) -> Result<(), KvTableError> {
    if let Some(commands) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/table/tables/corruptMutations") {
        return corrupt_mutations(physical_table_id, store, sh, &commands.string());
    }
    Ok(())
}

/// Go `collectTableMutationsFromBufferStage`: the stage's index mutations
/// and its only row insertion (an empty mutation when there is none) for
/// the table `physical_table_id`.
fn collect_table_mutations_from_buffer_stage(
    physical_table_id: i64,
    store: &dyn TableStorage,
    sh: StagingHandle,
) -> Result<(IndexMutations, Mutation), KvTableError> {
    let mut index_mutations = IndexMutations::new();
    let mut row_insertion = Mutation::default();
    let mut err = None;
    store.inspect_stage(sh, &mut |key, _flags, data| {
        let key = key.as_bytes();
        // Only the current table.
        if decode_table_id(key) != physical_table_id {
            return;
        }
        let mut m = Mutation {
            key: key.into(),
            value: data.into(),
            index_id: 0,
        };
        if is_record_key(key) {
            if !data.is_empty() {
                if row_insertion.key.is_empty() {
                    row_insertion = m;
                } else {
                    err = Some(KvTableError::Decode(format!(
                        "multiple row mutations added/mutated, one = {row_insertion:?}, another = {m:?}"
                    )));
                }
            }
        } else {
            match decode_index_id(key) {
                Ok(index_id) => m.index_id = index_id,
                Err(error) => err = Some(KvTableError::Decode(format!("{error:?}"))),
            }
            index_mutations.push(m);
        }
    });
    match err {
        Some(error) => Err(error),
        None => Ok((index_mutations, row_insertion)),
    }
}

/// Go `collate.GetCollatorWithCollate(useNewCollate, d.Collation())`.
fn get_collator_with_collate(use_new_collate: bool, datum: &Datum) -> Collation {
    if !use_new_collate {
        return Collation::Binary;
    }
    match datum {
        Datum::String(value) => value.collation(),
        _ => Collation::Binary,
    }
}

/// Go `CompareIndexAndVal`: for a multi-valued index, whether the row's JSON
/// array holds the indexed value.
pub fn compare_index_and_val(
    row_val: &Datum,
    idx_val: &Datum,
    collator: Collation,
    cmp_mv_index: bool,
) -> Result<std::cmp::Ordering, KvTableError> {
    let compare = |left: &Datum, right: &Datum, collation| {
        left.compare(right, collation)
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))
    };
    if cmp_mv_index {
        let Datum::Json(json) = row_val else {
            return compare(idx_val, row_val, collator);
        };
        let mut result = std::cmp::Ordering::Less;
        let json_error = |error| KvTableError::Decode(format!("{error:?}"));
        for element in 0..json.element_count().map_err(json_error)? {
            let Some(item) = json.array_get(element).map_err(json_error)? else {
                continue;
            };
            let json_datum = Datum::new_json(item);
            result = compare(&json_datum, idx_val, Collation::Binary)?;
            if result == std::cmp::Ordering::Equal {
                break;
            }
        }
        return Ok(result);
    }
    compare(idx_val, row_val, collator)
}
