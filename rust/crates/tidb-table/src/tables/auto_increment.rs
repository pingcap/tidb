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

//! The table's `AUTO_INCREMENT` machinery, split out of `kv_table.rs`.
//!
//! The shared allocator handle a node keeps across catalog rebuilds
//! ([`TableAutoId`]) and the [`TableCommon`] methods that mark the column,
//! rebase the counter and allocate ids for the rows an executor builds.
//!
//! The counting itself is one level down in [`super::auto_id`]; this module
//! is the seam between that counter and a table's columns.

use tidb_autoid::{self as auto_id, AutoIdAllocator, AutoIdError, AutoIdStore, AutoIdStoreError};
use super::TableCommon;
use std::sync::Arc;
use tidb_datatype::Datum;

/// One table's live auto-increment allocator, held by whoever owns the
/// table's lifetime rather than by the table itself.
///
/// Cloning shares the reserved range and the counter's home, which is what
/// lets a node keep one allocator per table across catalog rebuilds and hand
/// each rebuilt [`TableCommon`] a clone of it -- Go's arrangement, where the
/// allocator sits on the domain's table cache and the `TableInfo` carries no
/// counter at all.
#[derive(Clone, Debug)]
pub struct TableAutoId(pub AutoIdAllocator);

impl TableAutoId {
    /// Drops any reserved range, so the next id comes from a fresh read of
    /// the stored counter. See `AutoIdAllocator::forget_reservation`.
    pub fn forget_reservation(&self) {
        self.0.forget_reservation();
    }

}

impl TableAutoId {
    /// An allocator over `store`, reserving `step` ids at a time.
    #[must_use]
    pub fn over(store: Arc<dyn AutoIdStore>, step: u64) -> Self {
        TableAutoId(AutoIdAllocator::over(store, step))
    }

    /// A table-bound AutoID service allocator; transport is shared by the process.
    pub fn service(service: Arc<dyn tidb_autoid::AutoIdService>) -> Self {
        Self(AutoIdAllocator::service(service))
    }

    /// Whether both handles drive the same allocator, and so the same
    /// reserved range.
    ///
    /// The registry that hands these out must answer the same table with
    /// clones of one allocator; this is how that invariant is asserted rather
    /// than assumed.
    #[must_use]
    pub fn same_allocator_as(&self, other: &TableAutoId) -> bool {
        self.0.shares_cache_with(&other.0)
    }

    /// A fresh cached range over the same persistent counter.
    #[must_use]
    pub fn with_step(&self, step: u64) -> Self {
        TableAutoId(self.0.with_step(step))
    }
}

/// Go `getAutoRecordID`: the id an AUTO_INCREMENT value rebases the
/// allocator to, as its 64-bit pattern (`rebase4Unsigned` reads it back as
/// `uint64` for an unsigned column). A FLOAT/DOUBLE value rounds half away
/// from zero on INSERT and truncates on UPDATE (`int64(f)`).
#[must_use]
pub fn get_auto_record_id(value: &Datum, is_insert: bool) -> u64 {
    match value {
        Datum::Int(value) => *value as u64,
        Datum::UInt(value) => *value,
        Datum::Real(value) | Datum::Float32(value) => {
            if is_insert {
                value.round() as i64 as u64
            } else {
                *value as i64 as u64
            }
        }
        _ => 0,
    }
}

impl TableCommon {
    /// Marks the AUTO_INCREMENT column.
    ///
    /// The column's signedness travels to the allocator here, because it is
    /// what decides the domain every later id is compared and counted in
    /// (Go's `isUnsigned`, taken from the same `ColumnInfo` flag).
    pub fn set_auto_increment_offset(&mut self, offset: usize) {
        self.auto_increment_offset = Some(offset);
        let unsigned = self
            .public_columns
            .get(offset)
            .is_some_and(|column| column.read().field_type.is_unsigned());
        self.auto_id.set_unsigned(unsigned);
    }

    /// Gives the table an allocator built elsewhere and kept alive across
    /// catalog rebuilds.
    ///
    /// This is the seam the cluster tier uses to give the counter the meta-key
    /// home Go gives it, and the sharing is as load-bearing as the home. Go's
    /// allocator lives on the domain's table cache, not on the `TableInfo`, so
    /// it outlives every schema reload; this tier rebuilds its `TableCommon`s
    /// whenever the schema version or the stats snapshot moves, and an
    /// allocator rebuilt with them would throw away its reserved range and
    /// reserve a fresh one -- leaving a visible hole in the ids on a table
    /// nothing was wrong with. Handing in a [`TableAutoId`] the node already
    /// holds is what keeps the range across the rebuild.
    ///
    /// The column's signedness is re-derived rather than carried, since it is
    /// a fact about this table's column and
    /// [`set_auto_increment_offset`](Self::set_auto_increment_offset) may run
    /// on either side of this call.
    pub fn set_auto_id(&mut self, shared: TableAutoId) {
        self.auto_id = shared.0.into();
        if let Some(offset) = self.auto_increment_offset {
            self.set_auto_increment_offset(offset);
        }
    }

    /// What a full AUTO_INCREMENT domain answers. An `AUTO_ID_CACHE=1` table
    /// draws its ids from Go's autoid service, whose failures cross the RPC as
    /// plain text and surface as 1105: a signed column's overflow reads
    /// `auto increment action failed`, an unsigned column's carries the
    /// original 1467 as its prefix. Every other allocator raises 1467 itself.
    #[must_use]
    pub fn auto_id_exhausted_error(&self) -> tidb_terror::MysqlError {
        if self.auto_id_cache() != 1 {
            return tidb_terror::MysqlError::from_terror(
                &tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                    .gen_with_stack_by_args(&[]),
            );
        }
        let unsigned = self
            .auto_increment_offset
            .and_then(|offset| self.public_columns.get(offset))
            .is_some_and(|column| column.read().field_type.is_unsigned());
        // Go wraps the allocator's `autoid.ErrAutoincReadFailed` into a plain
        // error through its `Error()` text, so the class prefix is part of the
        // 1105 message.
        let message = if unsigned {
            tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                .fast_gen_by_args(&[])
                .to_string()
        } else {
            "auto increment action failed".to_owned()
        };
        tidb_terror::MysqlError::unknown(message)
    }

    /// The AUTO_INCREMENT column's offset, if any.
    #[must_use]
    pub fn auto_increment_offset(&self) -> Option<usize> {
        self.auto_increment_offset
    }

    /// The AUTO_INCREMENT column's name.
    #[must_use]
    fn auto_increment_column_name(&self) -> Option<String> {
        self.auto_increment_offset
            .and_then(|offset| self.public_columns.get(offset))
            .map(|column| column.read().name.original().to_owned())
    }

    /// Rows produced by Go's `ShowNextRowIDExec` for this table.
    pub fn next_global_row_ids(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<Vec<(String, i64, &'static str)>, AutoIdStoreError> {
        let mut rows = Vec::new();
        let has_implicit_row_id =
            self.pk_handle_offset.is_none() && self.common_handle_offsets.is_empty();
        if has_implicit_row_id || (self.auto_increment_offset.is_some() && self.row_id.is_none()) {
            let column = if self.pk_handle_offset.is_some() {
                self.auto_increment_column_name().unwrap_or_default()
            } else {
                "_tidb_rowid".to_owned()
            };
            rows.push((
                column,
                self.row_id_allocator_in(ctx).next_global()? as i64,
                "_TIDB_ROWID",
            ));
        }
        if self.row_id.is_some() && self.auto_increment_offset.is_some() {
            rows.push((
                self.auto_increment_column_name().unwrap_or_default(),
                self.auto_id_allocator_in(ctx).next_global()? as i64,
                "AUTO_INCREMENT",
            ));
        }
        if let Some(spec) = self.auto_random {
            let column = self
                .public_columns
                .get(spec.offset)
                .map(|column| column.read().name.original().to_owned())
                .unwrap_or_default();
            rows.push((
                column,
                self.auto_random_id.next_global()? as i64,
                "AUTO_RANDOM",
            ));
        }
        Ok(rows)
    }

    /// CREATE-time `AUTO_ID_CACHE=n`: Go's "can't alter between 1 and
    /// non-1" guard is ALTER-only -- at CREATE the option simply chooses the
    /// allocator shape (a fresh table has no counters to preserve), so this
    /// rebuilds with the requested step, single-point included.
    pub fn init_auto_id_cache(&mut self, cache: u64) {
        let step = if cache == 0 {
            tidb_autoid::get_step()
        } else {
            cache
        };
        self.auto_id = self.auto_id.with_step(step).into();
        if cache == 1 && self.row_id.is_none() {
            self.row_id = Some(AutoIdAllocator::new());
        }
        self.auto_random_id = self.auto_random_id.with_step(step).into();
        self.update_meta(|meta| meta.auto_id_cache = i64::try_from(cache).unwrap_or(i64::MAX));
    }

    /// Go's `AUTO_INCREMENT=n` table option: the first id the table hands out.
    ///
    /// Go seeds the allocator so the next id is `n`, so `AUTO_INCREMENT=100`
    /// at CREATE makes the first row land on 100. On an existing table
    /// (`ALTER TABLE ... AUTO_INCREMENT=n`) it is a Rebase, which only ever
    /// moves the counter UP -- naming a smaller number leaves it alone.
    ///
    /// `next_id` carries the option's 64-bit PATTERN (Go's
    /// `int64(opt.UintValue)`), and `rebase_to_next` reads it in the auto
    /// column's own domain -- Go's `adjustNewBaseToNextGlobalID`, which is
    /// why `ALTER TABLE ... AUTO_INCREMENT = 18446744073709551615` really does
    /// move a `BIGINT UNSIGNED` counter to the top of its range while the same
    /// number on a signed column is a negative base and moves nothing.
    /// CREATE does NOT share that domain-aware read; see
    /// `auto_increment_option`'s caller.
    ///
    /// Go's CREATE stores the base in meta (`CreateTableAndSetAutoID`) and the
    /// table's allocator is loaded empty, so the first draw reserves the
    /// default step from that base rather than an adapted one.
    pub fn rebase_auto_increment(&mut self, next_id: i64) -> Result<(), AutoIdStoreError> {
        self.auto_id.rebase_to_next(next_id as u64)?;
        self.auto_id.forget_reservation();
        Ok(())
    }

    /// Go `t.Allocators(ctx).Get(autoid.AutoIncrementType).Rebase(ctx, id,
    /// true)`: a written id moves the counter past it, and the store crossing
    /// reserves a window, so an ascending run of written ids pays the
    /// counter's home once per window. `id` is the value's 64-bit pattern,
    /// read in the column's own domain.
    ///
    /// # Errors
    ///
    /// The allocator's.
    pub fn rebase_auto_increment_value(
        &self,
        id: u64,
        call: &super::AutoIdCall,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<(), AutoIdStoreError> {
        self.auto_id_allocator_in(ctx).rebase_allocating_in(call, id)
    }

    /// Go `table.AllocAutoIncrementValue`: the next id for one row.
    ///
    /// # Errors
    ///
    /// The allocator's.
    pub fn alloc_auto_increment_value(
        &self,
        step: (u64, u64),
        call: &super::AutoIdCall,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<u64, AutoIdError> {
        let _region = tidb_tracing::start_thread_region_ex("table.AllocAutoIncrementValue");
        let (increment, offset) = auto_id::get_increment_and_offset(step.0, step.1);
        self.auto_id_allocator_in(ctx).alloc_in(call, increment, offset)
    }

    /// Go `table.AllocBatchAutoIncrementValue`: `n` consecutive ids for the
    /// rows of one run, as the batch's first id and the increment; the k-th
    /// row takes `first + k * increment`.
    ///
    /// # Errors
    ///
    /// The allocator's.
    pub fn alloc_batch_auto_increment_value(
        &self,
        n: u64,
        step: (u64, u64),
        call: &super::AutoIdCall,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<(u64, u64), AutoIdError> {
        let (increment, offset) = auto_id::get_increment_and_offset(step.0, step.1);
        let (min, _) = self.auto_id_allocator_in(ctx).alloc_batch_in(call, n, increment, offset)?;
        // "Because AutoIncrement always allocate from 1, signed and unsigned
        // value can be unified as the unsigned handle."
        Ok((tidb_autoid::seek_to_first_auto_id_unsigned(min, increment, offset), increment))
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode};

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::LongLong)
    }

    /// A table whose only column is an AUTO_INCREMENT `BIGINT`, signed or not.
    fn auto_increment_table(unsigned: bool) -> TableCommon {
        let mut table = TableCommon::new(
            7,
            vec![crate::column::Column {
                info: tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("id"),
                    field_type: long().with_unsigned(unsigned),
                    version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                }),
                generated: None,
                default_value: None,
                origin_default: None,
            }],
        );
        table.set_auto_increment_offset(0);
        table
    }

    fn call() -> super::super::AutoIdCall {
        super::super::AutoIdCall::with_timeout(std::time::Duration::from_secs(30))
    }

    fn rebase(table: &TableCommon, id: u64) {
        table.rebase_auto_increment_value(id, &call(), None).unwrap();
    }

    fn alloc(table: &TableCommon) -> Result<u64, AutoIdError> {
        table.alloc_auto_increment_value((1, 1), &call(), None)
    }

    /// An explicit id at the domain's end leaves the allocator with nothing to
    /// hand out, and it says so instead of wrapping or repeating.
    ///
    /// Captured from TiDB: `BIGINT` at `9223372036854775807` and `BIGINT
    /// UNSIGNED` at both `18446744073709551614` and `18446744073709551615` all
    /// answer the next insert with `[autoid:1467]`. The unsigned pair is here
    /// rather than in the session tests because a literal above `i64::MAX` is
    /// not yet expressible in this tier's SQL.
    #[test]
    fn the_allocator_refuses_at_the_end_of_the_columns_domain() {
        for (unsigned, explicit, pattern) in [
            (false, Datum::Int(i64::MAX), i64::MAX as u64),
            (true, Datum::UInt(u64::MAX), u64::MAX),
            (true, Datum::UInt(u64::MAX - 1), u64::MAX - 1),
        ] {
            let table = auto_increment_table(unsigned);
            assert_eq!(get_auto_record_id(&explicit, true), pattern);
            rebase(&table, pattern);
            assert_eq!(alloc(&table), Err(AutoIdError::Exhausted), "unsigned={unsigned}");
        }
    }

    /// An explicit UNSIGNED id above `i64::MAX` rebases the allocator in its
    /// own domain, and the id that follows it is the next unsigned integer --
    /// not the low id a signed reading of the counter would have re-issued on
    /// top of the row just written.
    #[test]
    fn an_unsigned_explicit_id_rebases_in_the_unsigned_domain() {
        let table = auto_increment_table(true);
        rebase(&table, 1 << 63);
        assert_eq!(alloc(&table), Ok((1 << 63) + 1));
    }

    /// The same explicit id on a SIGNED column is a value the counter is
    /// already past (Go's rebase only ever moves up), so allocation carries on
    /// from where it was.
    #[test]
    fn a_signed_explicit_id_below_the_counter_does_not_move_it() {
        let table = auto_increment_table(false);
        rebase(&table, -5_i64 as u64);
        assert_eq!(alloc(&table), Ok(1));
    }
}
