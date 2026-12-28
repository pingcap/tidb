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

//! Stored-row decoding shared by scans, point reads, DDL reorg, and ADMIN.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldTypeFlags;
use tidb_rowcodec::RawRowValue;
use tidb_tablecodec::table_key::RECORD_ROW_KEY_LEN;
use tidb_datatype::{Datum, FieldType, FieldTypeCode, SessionTimeZone};
use tidb_tablecodec::decode_table_row_to_map;
use tidb_kv::CommonHandle;

use tidb_datatype::UNSPECIFIED_LENGTH;
use super::raw_row::common_handle_columns;
use super::{KvTableError, RowDecodeContext, TableCommon, TableHandle};

/// Which generated columns a decoder evaluates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GeneratedColumnSelection {
    /// Treat generated columns as ordinary stored columns.
    None,
    /// Evaluate only virtual columns omitted from stored row bytes.
    Virtual,
    /// Recompute every generated column, including stored columns.
    All,
}

/// One decoded row in both table-column order and column-id form.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedRow {
    /// The row in table-column order.
    pub values: Vec<Datum>,
    /// The row by column id.
    pub by_id: BTreeMap<i64, Datum>,
}

impl DecodedRow {
    /// Values in table-column order, including decoded defaults and generated values.
    pub fn values(&self) -> &[Datum] {
        &self.values
    }

    /// The decoded column-id map.
    pub fn by_id(&self) -> &BTreeMap<i64, Datum> {
        &self.by_id
    }

    /// Takes both representations.
    pub fn into_parts(self) -> (Vec<Datum>, BTreeMap<i64, Datum>) {
        (self.values, self.by_id)
    }
}

/// Everything needed to turn one record key/value pair into a table row.
#[derive(Clone)]
pub struct RowDecoder {
    /// The table schema this decoder reads, SHARED with the catalog's
    /// `TableCommon` (`Arc`): building the decoder per execute must not deep-copy
    /// every column's name and collation strings again.
    columns: Arc<Vec<crate::column::Column>>,
    /// Columns for generated-column evaluation: the shared schema when any
    /// virtual generated column is decoded, with every non-generated entry's
    /// expression nulled; `None` when there is nothing to evaluate, so the
    /// common no-generated-columns case never copies the schema at all.
    evaluation_columns: Option<Arc<Vec<crate::column::Column>>>,
    column_types: BTreeMap<i64, FieldType>,
    decoded_offsets: BTreeSet<usize>,
    generated_offsets: BTreeSet<usize>,
    changing_dependencies: BTreeMap<usize, usize>,
    pk_handle_offset: Option<usize>,
    common_handle_offsets: Vec<usize>,
    common_handle_prefix_lengths: Vec<i64>,
    use_new_collation: bool,
    keep: Option<Vec<ProjectedColumn>>,
    context: RowDecodeContext,
    /// Table/point readers use FillVirtualColumnValue; reorg uses RowDecoder.
    fill_virtual_values: bool,
    /// Row V2 metadata built once per cursor rather than once per row.
    v2_columns: Vec<tidb_rowcodec::ColumnInfo>,
    /// Column IDs supplied by the clustered handle in Row V2.
    v2_handle_column_ids: Vec<i64>,
    /// The common table-read shape can decode directly into a datum vector.
    /// Generated/default/DDL shapes retain the map-based compatibility path.
    v2_fast_path: bool,
}

/// The last use moves a decoded datum; earlier duplicate uses must clone it.
#[derive(Clone)]
struct ProjectedColumn {
    offset: usize,
    consume: bool,
}

fn projection_columns(keep: &[usize]) -> Vec<ProjectedColumn> {
    let mut seen = BTreeSet::new();
    let mut columns: Vec<_> = keep
        .iter()
        .rev()
        .map(|offset| ProjectedColumn {
            offset: *offset,
            consume: seen.insert(*offset),
        })
        .collect();
    columns.reverse();
    columns
}

/// Go `rowcodec.ChunkDecoder` as `executor.NewRowDecoder` makes it: writes a
/// new-format stored row straight into the output chunk, without a datum row
/// between. A cached plan keeps it.
#[derive(Clone, Debug)]
pub struct ChunkDecoder {
    /// Every column of the table, which keeps the list.
    columns: Arc<[ChunkDecoderColumn]>,
    /// The offset in `columns` of each output column, or `None` for
    /// `_tidb_rowid`.
    outputs: Box<[Option<usize>]>,
}

/// Go `rowcodec.ColInfo` with the column's place in the handle.
#[derive(Debug)]
pub(super) struct ChunkDecoderColumn {
    id: i64,
    field_type: FieldType,
    handle: HandleColumn,
}

/// Where a column the row does not store is in its handle (Go `handleColIDs`).
#[derive(Clone, Copy, Debug)]
enum HandleColumn {
    None,
    Int,
    Common(usize),
}

impl ChunkDecoderColumn {
    pub(super) fn of_table(table: &TableCommon) -> Arc<[Self]> {
        let column = |(offset, column): (usize, &crate::column::Column)| {
            let column = column.read();
            let handle = if table.pk_handle_offset == Some(offset) {
                HandleColumn::Int
            } else {
                table
                    .common_handle_offsets
                    .iter()
                    .position(|part| *part == offset)
                    .filter(|_| !column.field_type.need_restored_data())
                    .map_or(HandleColumn::None, HandleColumn::Common)
            };
            Self { id: column.id, field_type: column.field_type.clone(), handle }
        };
        table.columns().iter().enumerate().map(column).collect()
    }
}

impl ChunkDecoder {
    pub(super) fn new(columns: Arc<[ChunkDecoderColumn]>, outputs: Box<[Option<usize>]>) -> Self {
        Self { columns, outputs }
    }

    /// Go `ChunkDecoder.DecodeToChunk`: appends the row of `table`, the
    /// decoder's own, that `handle` names.
    pub fn decode_to_chunk(
        &self,
        table: &TableCommon,
        row_data: &[u8],
        handle: &TableHandle,
        context: &RowDecodeContext,
        chunk: &mut Chunk,
    ) -> Result<(), KvTableError> {
        let failed = |error: tidb_rowcodec::RowPackageError| KvTableError::Decode(format!("{error:?}"));
        let (row, _) = tidb_rowcodec::RowDecoder::parse(row_data).map_err(|error| failed(error.into()))?;
        let mut handle_parts = None;
        for (index, output) in self.outputs.iter().enumerate() {
            let Some(offset) = *output else {
                match handle {
                    TableHandle::Int(value) => chunk.append_int64(index, *value),
                    TableHandle::Common(_) => chunk.append_null(index),
                }
                continue;
            };
            let column = &self.columns[offset];
            let stored = row.column(column.id).map_err(|error| failed(error.into()))?;
            if let RawRowValue::NotNull { bytes, .. } = stored {
                column.append(index, bytes, context.zone(), chunk).map_err(failed)?;
                continue;
            }
            // "Only try to decode handle when there is no corresponding column
            // in the value": a prefixed clustered index keeps only a prefix.
            match (column.handle, handle) {
                (HandleColumn::Int, TableHandle::Int(value)) => {
                    chunk.append_int64(index, *value);
                    continue;
                }
                (HandleColumn::Common(part), TableHandle::Common(encoded)) => {
                    let parts = match &handle_parts {
                        Some(parts) => parts,
                        None => handle_parts.insert(common_handle_columns(encoded)?),
                    };
                    let decoded = parts.get(part).copied().flatten().and_then(|part| {
                        tidb_codec::decode_one_typed_in_timezone(part, &column.field_type, Some(context.zone())).ok()
                    });
                    if let Some((_, value)) = decoded {
                        chunk.append_datum(index, &value);
                        continue;
                    }
                }
                _ => {}
            }
            if matches!(stored, RawRowValue::Null) {
                chunk.append_null(index);
                continue;
            }
            let default = table.columns()[offset]
                .origin_default_value(context.type_flags(), context.zone(), context.expression())?;
            chunk.append_datum(index, &default);
        }
        Ok(())
    }
}

impl ChunkDecoderColumn {
    /// Go `ChunkDecoder.decodeColToChunk`.
    fn append(
        &self,
        index: usize,
        bytes: &[u8],
        zone: &SessionTimeZone,
        chunk: &mut Chunk,
    ) -> Result<(), tidb_rowcodec::RowPackageError> {
        match self.field_type.code() {
            FieldTypeCode::LongLong
            | FieldTypeCode::Long
            | FieldTypeCode::Int24
            | FieldTypeCode::Short
            | FieldTypeCode::Tiny => {
                if self.field_type.is_unsigned() {
                    chunk.append_uint64(index, tidb_rowcodec::decode_raw_uint(bytes)?);
                } else {
                    chunk.append_int64(index, tidb_rowcodec::decode_raw_int(bytes)?);
                }
            }
            FieldTypeCode::VarString
            | FieldTypeCode::Varchar
            | FieldTypeCode::String
            | FieldTypeCode::Blob
            | FieldTypeCode::TinyBlob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob => chunk.append_bytes(index, bytes),
            _ => chunk.append_datum(index, &tidb_rowcodec::decode_chunk_datum(bytes, &self.field_type, Some(zone))?),
        }
        Ok(())
    }
}

impl RowDecoder {
    /// Builds a full-schema decoder, equivalent to Go `NewRowDecoder` with
    /// `BuildFullDecodeColMap` when `generated` is [`GeneratedColumnSelection::All`].
    pub fn new(
        columns: Vec<crate::column::Column>,
        pk_handle_offset: Option<usize>,
        common_handle_offsets: Vec<usize>,
        generated: GeneratedColumnSelection,
        context: RowDecodeContext,
    ) -> Result<Self, KvTableError> {
        let common_handle_prefix_lengths =
            vec![UNSPECIFIED_LENGTH; common_handle_offsets.len()];
        Self::build(
            Arc::new(columns),
            pk_handle_offset,
            common_handle_offsets,
            common_handle_prefix_lengths,
            generated,
            None,
            context.expression().new_collation_enabled(),
            context,
        )
    }

    /// Builds a decoder for a subset of table-column offsets. Dependencies
    /// of selected generated columns are included automatically.
    pub fn projected(
        columns: Vec<crate::column::Column>,
        pk_handle_offset: Option<usize>,
        common_handle_offsets: Vec<usize>,
        generated: GeneratedColumnSelection,
        offsets: &[usize],
        context: RowDecodeContext,
    ) -> Result<Self, KvTableError> {
        let common_handle_prefix_lengths =
            vec![UNSPECIFIED_LENGTH; common_handle_offsets.len()];
        Self::build(
            Arc::new(columns),
            pk_handle_offset,
            common_handle_offsets,
            common_handle_prefix_lengths,
            generated,
            Some(offsets),
            context.expression().new_collation_enabled(),
            context,
        )
    }

    /// A decoder for reading the table's stored columns.
    pub fn for_table_read(
        columns: Arc<Vec<crate::column::Column>>,
        pk_handle_offset: Option<usize>,
        common_handle_offsets: Vec<usize>,
        common_handle_prefix_lengths: Vec<i64>,
        keep: Option<&[usize]>,
        use_new_collation: bool,
        context: RowDecodeContext,
    ) -> Result<Self, KvTableError> {
        let mut decoder = Self::build(
            columns,
            pk_handle_offset,
            common_handle_offsets,
            common_handle_prefix_lengths,
            GeneratedColumnSelection::Virtual,
            keep,
            use_new_collation,
            context,
        )?;
        decoder.fill_virtual_values = true;
        Ok(decoder)
    }

    /// A decoder that also recomputes the generated columns.
    pub fn for_recomputed_read(
        columns: Arc<Vec<crate::column::Column>>,
        pk_handle_offset: Option<usize>,
        common_handle_offsets: Vec<usize>,
        common_handle_prefix_lengths: Vec<i64>,
        use_new_collation: bool,
        context: RowDecodeContext,
    ) -> Result<Self, KvTableError> {
        Self::build(
            columns,
            pk_handle_offset,
            common_handle_offsets,
            common_handle_prefix_lengths,
            GeneratedColumnSelection::All,
            None,
            use_new_collation,
            context,
        )
    }

    fn build(
        columns: Arc<Vec<crate::column::Column>>,
        pk_handle_offset: Option<usize>,
        common_handle_offsets: Vec<usize>,
        common_handle_prefix_lengths: Vec<i64>,
        generated: GeneratedColumnSelection,
        keep: Option<&[usize]>,
        use_new_collation: bool,
        context: RowDecodeContext,
    ) -> Result<Self, KvTableError> {
        let context = context.with_new_collation_enabled(use_new_collation);
        let width = columns.len();
        if common_handle_offsets.len() != common_handle_prefix_lengths.len()
            || pk_handle_offset.is_some_and(|offset| offset >= width)
            || common_handle_offsets.iter().any(|offset| *offset >= width)
        {
            return Err(KvTableError::Decode(
                "row decoder handle column is outside the table schema".to_owned(),
            ));
        }
        if pk_handle_offset.is_some() && !common_handle_offsets.is_empty() {
            return Err(KvTableError::Decode(
                "a table cannot have both integer and common handles".to_owned(),
            ));
        }

        let candidate_generated_offsets: BTreeSet<usize> = columns
            .iter()
            .enumerate()
            .filter_map(|(offset, column)| {
                let generation = column.generated.as_ref()?;
                match generated {
                    GeneratedColumnSelection::None => None,
                    GeneratedColumnSelection::Virtual if generation.stored => None,
                    GeneratedColumnSelection::Virtual | GeneratedColumnSelection::All => {
                        Some(offset)
                    }
                }
            })
            .collect();

        let mut decoded_offsets: BTreeSet<usize> = keep
            .map(|offsets| offsets.iter().copied().collect())
            .unwrap_or_else(|| (0..width).collect());
        if decoded_offsets.iter().any(|offset| *offset >= width) {
            return Err(KvTableError::Decode(
                "row decoder projection is outside the table schema".to_owned(),
            ));
        }
        loop {
            let before = decoded_offsets.len();
            for offset in decoded_offsets.clone() {
                if !candidate_generated_offsets.contains(&offset) {
                    continue;
                }
                let generated = columns[offset]
                    .generated
                    .as_ref()
                    .expect("generated offset has generation metadata");
                let dependencies =
                    crate::generated_column::dependency_offsets(&columns, &generated.dependencies)
                        .map_err(|name| {
                            KvTableError::Decode(format!(
                                "generated column `{}` reads missing column `{name}`",
                                columns[offset].read().name
                            ))
                        })?;
                decoded_offsets.extend(dependencies);
            }
            if decoded_offsets.len() == before {
                break;
            }
        }

        // A projected decoder evaluates only generated columns in its decode
        // map. Dependencies that are themselves generated join that map in
        // the fixed-point loop above; unrelated generated columns do not run
        // over a row full of NULL placeholders and cannot add warnings or
        // errors to a statement that never selected them.
        let generated_offsets = candidate_generated_offsets
            .intersection(&decoded_offsets)
            .copied()
            .collect::<BTreeSet<_>>();

        let column_types = decoded_offsets
            .iter()
            .map(|offset| (columns[*offset].read().id, columns[*offset].read().field_type.clone()))
            .collect();
        // Only a DECODED virtual generated column needs evaluation. When
        // there is none -- the common table -- `evaluation_columns` stays
        // `None` and no copy of the schema is made for it; when there is,
        // the copy nulls every non-evaluated expression exactly as before.
        let evaluation_columns = if generated_offsets.is_empty() {
            None
        } else {
            let mut evaluation_columns = (*columns).clone();
            for (offset, column) in evaluation_columns.iter_mut().enumerate() {
                if !generated_offsets.contains(&offset) {
                    column.generated = None;
                }
            }
            Some(Arc::new(evaluation_columns))
        };

        let v2_columns = columns
            .iter()
            .enumerate()
            .map(|(offset, column)| tidb_rowcodec::ColumnInfo {
                id: column.read().id,
                is_pk_handle: pk_handle_offset == Some(offset),
                virtual_generated: false,
                field_type: column.read().field_type.clone(),
            })
            .collect();
        let v2_handle_column_ids = pk_handle_offset
            .and_then(|offset| columns.get(offset).map(|column| column.read().id))
            .into_iter()
            .chain(
                common_handle_offsets
                    .iter()
                    .zip(&common_handle_prefix_lengths)
                    .filter(|(_, length)| **length == UNSPECIFIED_LENGTH)
                    .filter_map(|(offset, _)| columns.get(*offset).map(|column| column.read().id)),
            )
            .collect();
        let v2_fast_path = generated_offsets.is_empty()
            && columns.iter().all(|column| column.origin_default.is_none())
            // The typed rowcodec fast path uses the default (new-collation)
            // restored-data policy. Old-collation common handles must use the
            // map path so `fill_handle_columns_if` can materialize their
            // handle components, matching Go's mode-sensitive decoder.
            && (use_new_collation || common_handle_offsets.is_empty());

        Ok(Self {
            columns,
            evaluation_columns,
            column_types,
            decoded_offsets,
            generated_offsets,
            changing_dependencies: BTreeMap::new(),
            pk_handle_offset,
            common_handle_offsets,
            common_handle_prefix_lengths,
            use_new_collation,
            keep: keep.map(projection_columns),
            context,
            fill_virtual_values: false,
            v2_columns,
            v2_handle_column_ids,
            v2_fast_path,
        })
    }

    /// Marks `target_offset` as the changing form of `dependency_offset`.
    /// Missing target bytes are cast from the dependency during full decode;
    /// split-phase decode leaves the target for the DDL worker to set.
    pub fn with_changing_column(
        mut self,
        target_offset: usize,
        dependency_offset: usize,
    ) -> Result<Self, KvTableError> {
        if target_offset >= self.columns.len() || dependency_offset >= self.columns.len() {
            return Err(KvTableError::Decode(
                "changing-column dependency is outside the table schema".to_owned(),
            ));
        }
        for offset in [target_offset, dependency_offset] {
            self.decoded_offsets.insert(offset);
            self.column_types.insert(
                self.columns[offset].read().id,
                self.columns[offset].read().field_type.clone(),
            );
        }
        self.changing_dependencies
            .insert(target_offset, dependency_offset);
        self.v2_fast_path = false;
        Ok(self)
    }

    /// The ids of the columns the decoder decodes.
    pub fn decoded_column_ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.column_types.keys().copied()
    }

    /// Physical inputs needed before evaluating this decoder's projection.
    /// Dependency expansion is shared with byte-level row decoding.
    /// Every column the projection decodes, generated ones included: Go's
    /// `TableScan.Columns` after `ExpandVirtualColumn`.
    pub fn decoded_offsets(&self) -> Vec<usize> {
        self.decoded_offsets.iter().copied().collect()
    }

    /// The stored columns the decoder reads: its offsets less the generated ones.
    pub fn physical_offsets(&self) -> Vec<usize> {
        self.decoded_offsets
            .iter()
            .copied()
            .filter(|offset| !self.generated_offsets.contains(offset))
            .collect()
    }

    /// The handle a record `key` encodes.
    pub fn record_handle(&self, key: &[u8]) -> Result<TableHandle, KvTableError> {
        if self.common_handle_offsets.is_empty() {
            return decode_int_handle(key).map(TableHandle::Int);
        }
        let bytes = key
            .get(RECORD_ROW_KEY_LEN - 8..)
            .ok_or_else(|| KvTableError::Decode("record key is too short".to_owned()))?;
        Ok(TableHandle::Common(bytes.to_vec()))
    }

    /// Decodes and evaluates one value with an already decoded handle.
    pub fn decode_and_eval(
        &self,
        handle: &TableHandle,
        value: &[u8],
    ) -> Result<DecodedRow, KvTableError> {
        let mut decoded = self.decode_existing_inner(handle, value, false)?;
        self.eval_remaining(&mut decoded)?;
        Ok(decoded)
    }

    /// First phase of DDL column reorg: decodes existing values and ordinary
    /// defaults, but leaves changing and generated columns unevaluated.
    pub fn decode_existing(
        &self,
        handle: &TableHandle,
        value: &[u8],
    ) -> Result<DecodedRow, KvTableError> {
        self.decode_existing_inner(handle, value, true)
    }

    fn decode_existing_inner(
        &self,
        handle: &TableHandle,
        value: &[u8],
        split_phase: bool,
    ) -> Result<DecodedRow, KvTableError> {
        let mut by_id =
            decode_table_row_to_map(value, &self.column_types, Some(self.context.zone()))
                .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
        let mut values = vec![Datum::Null; self.columns.len()];
        for offset in &self.decoded_offsets {
            let column = &self.columns[*offset];
            if let Some(value) = by_id.get(&column.read().id) {
                values[*offset] = value.clone();
            }
        }
        fill_handle_columns_if(
            &self.columns,
            self.pk_handle_offset,
            &self.common_handle_offsets,
            &self.common_handle_prefix_lengths,
            &mut values,
            handle,
            HandleDecodeContext {
                zone: self.context.zone(),
                use_new_collation: self.use_new_collation,
            },
            |offset| self.decoded_offsets.contains(&offset),
        )?;
        for offset in self.handle_offsets() {
            let column = &self.columns[offset];
            if self.decoded_offsets.contains(&offset)
                && !column
                    .read().field_type
                    .need_restored_data_with_collation(self.use_new_collation)
            {
                by_id
                    .entry(column.read().id)
                    .or_insert_with(|| values[offset].clone());
            }
        }

        for offset in &self.decoded_offsets {
            let column = &self.columns[*offset];
            if by_id.contains_key(&column.read().id) {
                continue;
            }
            if self.generated_offsets.contains(offset)
                || (split_phase && self.changing_dependencies.contains_key(offset))
            {
                continue;
            }
            let value = if let Some(dependency) = self.changing_dependencies.get(offset) {
                self.changing_value(*offset, *dependency, &by_id)?
            } else {
                self.origin_default(*offset)?
            };
            values[*offset] = value.clone();
            if split_phase {
                by_id.insert(column.read().id, value);
            }
        }
        Ok(DecodedRow { values, by_id })
    }

    fn handle_offsets(&self) -> impl Iterator<Item = usize> + '_ {
        self.pk_handle_offset
            .into_iter()
            .chain(self.common_handle_offsets.iter().copied())
    }

    fn origin_default(&self, offset: usize) -> Result<Datum, KvTableError> {
        let column = &self.columns[offset];
        if column.origin_default.is_none() && column.read().field_type.flags() & FieldTypeFlags::NOT_NULL != 0 {
            return Err(KvTableError::Decode("Miss column".to_owned()));
        }
        column
            .origin_default_value(self.context.type_flags(), self.context.zone(), self.context.expression())
    }

    fn changing_value(
        &self,
        target_offset: usize,
        dependency_offset: usize,
        row: &BTreeMap<i64, Datum>,
    ) -> Result<Datum, KvTableError> {
        let dependency_id = self.columns[dependency_offset].read().id;
        let Some(source) = row.get(&dependency_id) else {
            return self.origin_default(target_offset);
        };
        crate::column::cast_table_value_with_flags(
            source.clone(),
            &self.columns[target_offset].read().field_type,
            self.columns[target_offset].read().name.original(),
            self.context.expression(),
            self.context.type_flags(),
            false,
        )
        .map_err(|error| KvTableError::Mysql(error.to_mysql_error()))
    }

    /// Updates both row representations before [`Self::eval_remaining`].
    pub fn set_column_value(
        &self,
        row: &mut DecodedRow,
        offset: usize,
        value: Datum,
    ) -> Result<(), KvTableError> {
        let Some(column) = self.columns.get(offset) else {
            return Err(KvTableError::Decode(
                "decoded-row update is outside the table schema".to_owned(),
            ));
        };
        row.values[offset] = value.clone();
        row.by_id.insert(column.read().id, value);
        Ok(())
    }

    /// Evaluates the configured generated columns left-to-right and adds
    /// their values to the column-id map.
    pub fn eval_remaining(&self, row: &mut DecodedRow) -> Result<(), KvTableError> {
        let Some(evaluation_columns) = &self.evaluation_columns else {
            // No decoded virtual generated column: every value in `row` is
            // already final, so there is nothing left to evaluate.
            return Ok(());
        };
        let evaluated = crate::generated_column::materialize_with(
            evaluation_columns,
            &mut row.values,
            false,
            self.context.expression(),
            |column, value| {
                let cast = if self.fill_virtual_values {
                    crate::generated_column::cast_virtual_column_value(
                        value,
                        &column.read().field_type,
                        column.read().name.original(),
                        self.context.expression(),
                        self.context.type_flags(),
                    )
                } else {
                    crate::column::cast_table_value_with_flags(
                        value,
                        &column.read().field_type,
                        column.read().name.original(),
                        self.context.expression(),
                        self.context.type_flags(),
                        true,
                    )
                };
                cast.map_err(|error| KvTableError::Mysql(error.to_mysql_error()))
            },
        );
        if let Err(error) = evaluated {
            return Err(self.qualify_error(error, evaluation_columns, row));
        }
        for offset in &self.generated_offsets {
            row.by_id
                .insert(self.columns[*offset].read().id, row.values[*offset].clone());
        }
        Ok(())
    }

    fn qualify_error(
        &self,
        error: KvTableError,
        columns: &[crate::column::Column],
        row: &DecodedRow,
    ) -> KvTableError {
        match (error, self.context.qualifier()) {
            (KvTableError::Generation { column, detail, eval: eval @ Some(_) }, Some(qualifier)) => {
                crate::generated_column::qualify_error(
                    crate::generated_column::GenerationError { column, detail, eval },
                    columns,
                    &row.values,
                    self.context.expression(),
                    qualifier.to_owned(),
                )
                .into()
            }
            (error, _) => error,
        }
    }

    /// Decodes a record `key`/`value` into its handle and row.
    pub fn decode_record(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(TableHandle, Vec<Datum>), KvTableError> {
        let handle = self.record_handle(key)?;
        if self.v2_fast_path && tidb_rowcodec::is_new_format(value) {
            let codec_handle = match &handle {
                TableHandle::Int(value) => tidb_rowcodec::Handle::Int(*value),
                TableHandle::Common(encoded) => {
                    let common = tidb_kv::CommonHandle::new(encoded.clone())
                        .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                    tidb_rowcodec::Handle::Common(
                        self.common_handle_offsets
                            .iter()
                            .enumerate()
                            .filter(|(position, _)| {
                                self.common_handle_prefix_lengths.get(*position).copied()
                                    == Some(UNSPECIFIED_LENGTH)
                            })
                            .filter_map(|(part, _)| {
                                common.encoded_column(part).map(<[u8]>::to_vec)
                            })
                            .collect(),
                    )
                }
            };
            let values = tidb_rowcodec::decode_row_to_datums(
                value,
                &self.v2_columns,
                &tidb_rowcodec::DecodeRowOptions {
                    handle_column_ids: &self.v2_handle_column_ids,
                    handle: Some(&codec_handle),
                    timezone: Some(self.context.zone()),
                    ..tidb_rowcodec::DecodeRowOptions::default()
                },
            )
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))?
            .values;
            return Ok((handle, self.project_values(values)));
        }
        let decoded = self.decode_and_eval(&handle, value)?;
        let (values, _) = decoded.into_parts();
        Ok((handle, self.project_values(values)))
    }

    fn project_values(&self, mut values: Vec<Datum>) -> Vec<Datum> {
        let Some(keep) = &self.keep else {
            return values;
        };
        keep.iter()
            .map(|column| {
                if column.consume {
                    std::mem::replace(&mut values[column.offset], Datum::Null)
                } else {
                    values[column.offset].clone()
                }
            })
            .collect()
    }
}

/// The integer handle at the end of an encoded record key.
pub(crate) fn decode_int_handle(key: &[u8]) -> Result<i64, KvTableError> {
    let tail: [u8; 8] = key
        .get(key.len().wrapping_sub(8)..)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| KvTableError::Decode("record key is too short for a handle".to_owned()))?;
    Ok(i64::from_be_bytes(tail) ^ i64::MIN)
}

/// Restores integer or common-handle columns into a row.
pub fn fill_handle_columns(
    columns: &[crate::column::Column],
    pk_handle_offset: Option<usize>,
    common_handle_offsets: &[usize],
    common_handle_prefix_lengths: &[i64],
    row: &mut [Datum],
    handle: &TableHandle,
    zone: &SessionTimeZone,
    use_new_collation: bool,
) -> Result<(), KvTableError> {
    fill_handle_columns_if(
        columns,
        pk_handle_offset,
        common_handle_offsets,
        common_handle_prefix_lengths,
        row,
        handle,
        HandleDecodeContext {
            zone,
            use_new_collation,
        },
        |_| true,
    )
}

#[derive(Clone, Copy)]
struct HandleDecodeContext<'a> {
    zone: &'a SessionTimeZone,
    use_new_collation: bool,
}

fn fill_handle_columns_if(
    columns: &[crate::column::Column],
    pk_handle_offset: Option<usize>,
    common_handle_offsets: &[usize],
    common_handle_prefix_lengths: &[i64],
    row: &mut [Datum],
    handle: &TableHandle,
    context: HandleDecodeContext<'_>,
    selected: impl Fn(usize) -> bool,
) -> Result<(), KvTableError> {
    let unflatten = |offset: usize, value: Datum| -> Result<Datum, KvTableError> {
        tidb_tablecodec::unflatten_datum(value, &columns[offset].read().field_type, Some(context.zone))
            .map_err(|error| KvTableError::Decode(format!("{error:?}")))
    };
    match handle {
        TableHandle::Int(value) => {
            if let Some(offset) = pk_handle_offset {
                if !selected(offset) {
                    return Ok(());
                }
                let decoded = if columns[offset].read().field_type.is_unsigned() {
                    Datum::UInt(*value as u64)
                } else {
                    Datum::Int(*value)
                };
                row[offset] = unflatten(offset, decoded)?;
            }
        }
        TableHandle::Common(bytes) => {
            let mut rest: &[u8] = bytes;
            for (position, offset) in common_handle_offsets.iter().enumerate() {
                let (remaining, value) = tidb_codec::decode_one(rest)
                    .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                rest = remaining;
                // Go's `DecodeHandleToDatumMap` deliberately skips a common-
                // handle column whose collation key loses information. The
                // original bytes are carried in the row value; decoding the
                // handle here would replace them with the sort key.
                let prefix_length = common_handle_prefix_lengths
                    .get(position)
                    .copied()
                    .unwrap_or(UNSPECIFIED_LENGTH);
                if prefix_length == UNSPECIFIED_LENGTH
                    && selected(*offset)
                    && !columns[*offset]
                        .read().field_type
                        .need_restored_data_with_collation(context.use_new_collation)
                {
                    row[*offset] = unflatten(*offset, value)?;
                }
            }
        }
    }
    Ok(())
}

/// Go `fillRowChecksum` for one point-get row: `NULL` for a row in the old
/// format, otherwise the decimal text of `RowData.Checksum` over every table
/// column sorted by ID -- the stored values (`DecodeRowWithMapNew`), the
/// handle columns the value does not carry (`DecodeHandleToDatumMap`), and
/// each still-missing column's `GetColOriginDefaultValue`.
pub fn fill_row_checksum(
    table: &super::TableCommon,
    handle: &TableHandle,
    value: &[u8],
    context: &RowDecodeContext,
) -> Result<Datum, KvTableError> {
    if !tidb_rowcodec::is_new_format(value) {
        return Ok(Datum::Null);
    }
    let decode_error = |error: &dyn std::fmt::Debug| KvTableError::Decode(format!("{error:?}"));
    let zone = context.zone();
    let columns = table.public_columns.as_slice();
    let column_types = columns
        .iter()
        .map(|column| (column.read().id, column.read().field_type.clone()))
        .collect::<BTreeMap<_, _>>();
    let mut datums = decode_table_row_to_map(value, &column_types, Some(zone))
        .map_err(|error| decode_error(&error))?;
    // Go: `PKIsHandle` names the integer handle column, `IsCommonHandle`
    // the primary index's columns in index order.
    let handle_column_ids = match table.pk_handle_offset() {
        Some(offset) => vec![columns[offset].read().id],
        None => table
            .common_handle_offsets()
            .iter()
            .map(|offset| columns[*offset].read().id)
            .collect(),
    };
    let kv_handle: tidb_kv::Handle = match handle {
        TableHandle::Int(value) => tidb_kv::IntHandle::new(*value).into(),
        TableHandle::Common(encoded) => CommonHandle::new(encoded.clone())
            .map_err(|error| decode_error(&error))?
            .into(),
    };
    tidb_tablecodec::decode_handle_to_datum_map(
        Some(&kv_handle),
        &handle_column_ids,
        &column_types,
        Some(zone),
        &mut datums,
    )
    .map_err(|error| decode_error(&error))?;
    let mut row = tidb_rowcodec::RowData::default();
    for column in columns {
        let datum = match datums.remove(&column.read().id) {
            Some(datum) => datum,
            None => column_origin_default_for_checksum(column, context)?,
        };
        row.columns.push(tidb_rowcodec::DatumColumn {
            id: column.read().id,
            field_type: column.read().field_type.clone(),
            datum,
        });
    }
    row.columns.sort_by_key(|column| column.id);
    let checksum = row
        .checksum(Some(zone))
        .map_err(|error| decode_error(&error))?;
    Ok(Datum::new_string_datum(checksum.to_string()))
}

/// Go `table.GetColOriginDefaultValue` with its `getColDefaultValueFromNil`
/// arms, under the statement's own strictness.
fn column_origin_default_for_checksum(
    column: &crate::column::Column,
    context: &RowDecodeContext,
) -> Result<Datum, KvTableError> {
    if column.origin_default.is_some() {
        return column
            .origin_default_value(context.type_flags(), context.zone(), context.expression());
    }
    crate::column_default::get_col_default_value_from_nil(
        &column.read().field_type,
        column.read().name.original(),
        column.read().field_type.flags() & FieldTypeFlags::NOT_NULL != 0,
        context.expression(),
    )
    .map_err(KvTableError::from)
}

#[cfg(test)]
mod tests {
    use super::super::PointRowDecoder;
    use super::*;
    use crate::column::Column;
    use tidb_charset::Collation;
    use tidb_datatype::{
        BinaryJSON, BinaryLiteral, CoreTime, Decimal, FieldTypeFlags, MySqlDuration, MysqlEnum, MysqlSet, Time,
        TimeType, VectorFloat32,
    };
    use tidb_model::{go_runtime::GoShared, ColumnInfo};
    use tidb_tblctx::StaticMutateContext;

    /// One value of every column type a table can have.
    fn typed_values() -> Vec<(FieldType, Datum)> {
        let field = |code| FieldType::new(code);
        let text = |code| FieldType::new(code).with_collation(Collation::DEFAULT);
        let string = |bytes: &[u8]| Datum::new_collation_string_datum(bytes.to_vec(), Collation::DEFAULT);
        let time = |date, kind, fsp| Datum::Time(Time::new(date, kind, fsp).unwrap());
        let mut values = Vec::new();
        for code in [
            FieldTypeCode::Tiny, FieldTypeCode::Short, FieldTypeCode::Int24, FieldTypeCode::Long, FieldTypeCode::LongLong,
        ] {
            let mut unsigned = field(code);
            unsigned.add_flags(FieldTypeFlags::UNSIGNED);
            values.push((field(code), Datum::Int(-101)));
            values.push((unsigned, Datum::UInt(201)));
        }
        for code in [
            FieldTypeCode::VarString, FieldTypeCode::Varchar, FieldTypeCode::String, FieldTypeCode::TinyBlob,
            FieldTypeCode::Blob, FieldTypeCode::MediumBlob, FieldTypeCode::LongBlob,
        ] {
            values.push((text(code), string(b"abc")));
            values.push((text(code), string(b"")));
        }
        let decimal = |scale| field(FieldTypeCode::NewDecimal).with_flen(6).with_decimal(scale);
        let choice = |code| text(code).with_elems(["a", "b"]);
        values.extend([
            (field(FieldTypeCode::Year), Datum::Int(1999)),
            (field(FieldTypeCode::Float), Datum::Float32(6.5)),
            (field(FieldTypeCode::Double), Datum::Real(-2.25)),
            (decimal(4), Datum::Decimal(Decimal::from_literal("11.9900"))),
            // "frac > col.Ft.GetDecimal()": rounded to the column's scale.
            (decimal(1), Datum::Decimal(Decimal::from_literal("11.9900"))),
            (field(FieldTypeCode::Date).with_decimal(0), time(CoreTime::from_date(2011, 11, 10, 0, 0, 0, 0), TimeType::Date, 0)),
            (
                field(FieldTypeCode::Datetime).with_decimal(3),
                time(CoreTime::from_date(2011, 11, 10, 11, 11, 11, 123_000), TimeType::DateTime, 3),
            ),
            (
                field(FieldTypeCode::Timestamp).with_decimal(6),
                time(CoreTime::from_date(2011, 11, 10, 11, 11, 11, 999_999), TimeType::Timestamp, 6),
            ),
            (
                field(FieldTypeCode::Duration).with_decimal(2),
                Datum::Duration(MySqlDuration::from_nanoseconds(14_400_120_000_000, 2).unwrap()),
            ),
            (choice(FieldTypeCode::Enum), Datum::Enum(MysqlEnum::new("b", 2), Collation::DEFAULT)),
            // "ignore error deliberately, to read empty enum value".
            (choice(FieldTypeCode::Enum), Datum::Enum(MysqlEnum::new("", 0), Collation::DEFAULT)),
            (choice(FieldTypeCode::Set), Datum::Set(MysqlSet::new("a,b", 3), Collation::DEFAULT)),
            (field(FieldTypeCode::Bit).with_flen(12), Datum::Bit(BinaryLiteral::from(vec![0x0a, 0x05]))),
            (field(FieldTypeCode::Json), Datum::Json(BinaryJSON::parse(r#"{"a":[1,"x"]}"#).unwrap())),
            (field(FieldTypeCode::VectorFloat32), Datum::VectorFloat32(VectorFloat32::parse("[1.5,2]").unwrap())),
        ]);
        values
    }

    fn column(id: i64, field_type: FieldType) -> Column {
        let name = tidb_ast::CiString::new(format!("c{id}"));
        Column::new(GoShared::new(ColumnInfo { id, name, field_type, version: 1, ..ColumnInfo::default() }))
    }

    fn context(zone: &SessionTimeZone) -> RowDecodeContext {
        RowDecodeContext::for_query(&StaticMutateContext::for_reorg_meta(0, zone.clone()))
    }

    fn encode(zone: &SessionTimeZone, ids: &[i64], values: &[Datum]) -> Vec<u8> {
        tidb_tablecodec::encode_table_row(Some(zone), values, ids, true, None).unwrap()
    }

    /// `row` through the chunk decoder, checked against the datum decoder.
    fn decoded_both_ways(table: &TableCommon, handle: &TableHandle, row: &[u8], zone: &SessionTimeZone) -> Vec<Datum> {
        let context = context(zone);
        let types: Vec<_> = table.columns().iter().map(|column| column.read().field_type.clone()).collect();
        let outputs = (0..types.len()).map(Some).collect();
        let mut chunk = Chunk::new_chunk_with_capacity(&types, 1);
        table.chunk_decoder(outputs).unwrap().decode_to_chunk(table, row, handle, &context, &mut chunk).unwrap();
        let mut by_datums = Chunk::new_chunk_with_capacity(&types, 1);
        let datums = PointRowDecoder::new(table, 0..table.columns().len()).decode(table, handle, row, &context).unwrap();
        for (index, datum) in datums.iter().enumerate() {
            by_datums.append_datum(index, datum);
        }
        assert_eq!(chunk.num_rows(), 1);
        let values = chunk.get_row(0).get_datum_row(&types);
        assert_eq!(values, by_datums.get_row(0).get_datum_row(&types));
        values
    }

    /// Go `ChunkDecoder.DecodeToChunk` over every column type: stored, NULL
    /// and absent from a row written before the column was added.
    #[test]
    fn the_chunk_decoder_writes_what_the_datum_decoder_reads() {
        let (types, stored): (Vec<_>, Vec<_>) = typed_values().into_iter().unzip();
        let ids: Vec<_> = (1..=types.len() as i64).collect();
        let columns: Vec<_> = ids.iter().zip(&types).map(|(id, field)| column(*id, field.clone())).collect();
        let nulls = vec![Datum::Null; types.len()];
        let handle = TableHandle::Int(7);
        for zone in [SessionTimeZone::utc(), SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("Asia/Shanghai").unwrap())] {
            let table = TableCommon::new(21, columns.clone());
            let values = decoded_both_ways(&table, &handle, &encode(&zone, &ids, &stored), &zone);
            for ((value, stored), field) in values.iter().zip(&stored).zip(&types) {
                if field.code() == FieldTypeCode::NewDecimal && field.decimal() == 1 {
                    assert_eq!(value, &Datum::Decimal(Decimal::from_literal("12.0")));
                } else {
                    assert_eq!(value, stored, "{field:?}");
                }
            }
            assert_eq!(decoded_both_ways(&table, &handle, &encode(&zone, &ids, &nulls), &zone), nulls);
            assert_eq!(decoded_both_ways(&table, &handle, &encode(&zone, &[], &[]), &zone), nulls);

            // A row without the column reads its origin default; a stored NULL
            // stays NULL.
            let mut with_default = column(1, FieldType::new(FieldTypeCode::LongLong));
            with_default.origin_default = Some(Datum::Int(11));
            let table = TableCommon::new(21, vec![with_default]);
            assert_eq!(decoded_both_ways(&table, &handle, &encode(&zone, &[], &[]), &zone), [Datum::Int(11)]);
            assert_eq!(decoded_both_ways(&table, &handle, &encode(&zone, &[1], &[Datum::Null]), &zone), [Datum::Null]);
        }
    }

    /// Go `tryAppendHandleColumn`: a column the value omits comes from the
    /// handle, one it stores (a prefixed clustered index) does not.
    #[test]
    fn the_chunk_decoder_reads_handle_columns_from_the_handle() {
        let zone = SessionTimeZone::utc();
        let signed = FieldType::new(FieldTypeCode::LongLong);
        let mut unsigned = signed.clone();
        unsigned.add_flags(FieldTypeFlags::UNSIGNED);
        for (field, expected) in [(signed.clone(), Datum::Int(-1)), (unsigned.clone(), Datum::UInt(u64::MAX))] {
            let mut table = TableCommon::new(21, vec![column(1, field), column(2, signed.clone())]);
            table.set_pk_handle_offset(0);
            let row = encode(&zone, &[2], &[Datum::Int(5)]);
            assert_eq!(decoded_both_ways(&table, &TableHandle::Int(-1), &row, &zone), [expected, Datum::Int(5)]);
        }

        let binary = FieldType::new(FieldTypeCode::Varchar).with_collation(Collation::Binary);
        let string = |bytes: &[u8]| Datum::new_collation_string_datum(bytes.to_vec(), Collation::Binary);
        let mut table = TableCommon::new(21, vec![column(1, signed.clone()), column(2, unsigned), column(3, binary)]);
        table.set_common_handle_offsets(vec![1, 2]);
        let handle = TableHandle::Common(tidb_codec::encode_key(&[Datum::UInt(9), string(&[0xe0; 129])]).unwrap());
        for (ids, stored, last) in [
            (&[1][..], vec![Datum::Int(5)], string(&[0xe0; 129])),
            (&[1, 3][..], vec![Datum::Int(5), string(b"whole")], string(b"whole")),
        ] {
            let row = encode(&zone, ids, &stored);
            assert_eq!(decoded_both_ways(&table, &handle, &row, &zone), [Datum::Int(5), Datum::UInt(9), last]);
        }

        // `_tidb_rowid`, twice around a stored column.
        let table = TableCommon::new(21, vec![column(1, signed.clone())]);
        let types = [signed.clone(), signed.clone(), signed];
        let mut chunk = Chunk::new_chunk_with_capacity(&types, 1);
        let row = encode(&zone, &[1], &[Datum::Int(5)]);
        let decoder = table.chunk_decoder([None, Some(0), None].into()).unwrap();
        decoder.decode_to_chunk(&table, &row, &TableHandle::Int(3), &context(&zone), &mut chunk).unwrap();
        assert_eq!(chunk.get_row(0).get_datum_row(&types), [Datum::Int(3), Datum::Int(5), Datum::Int(3)]);
    }

    #[test]
    fn the_chunk_decoder_reports_a_damaged_row_as_the_datum_decoder_does() {
        let context = context(&SessionTimeZone::utc());
        let field = FieldType::new(FieldTypeCode::LongLong);
        let table = TableCommon::new(21, vec![column(1, field.clone())]);
        let handle = TableHandle::Int(1);
        let damaged = [tidb_rowcodec::ROW_CODEC_VERSION, tidb_rowcodec::ROW_FLAG_CHECKSUM, 0, 0, 0, 0, 7];
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 1);
        let error =
            table.chunk_decoder([Some(0)].into()).unwrap().decode_to_chunk(&table, &damaged, &handle, &context, &mut chunk).unwrap_err();
        let expected = PointRowDecoder::new(&table, 0..table.columns().len()).decode(&table, &handle, &damaged, &context).unwrap_err();
        assert_eq!(format!("{error:?}"), format!("{expected:?}"));
        assert_eq!(chunk.num_rows(), 0);
    }
}
