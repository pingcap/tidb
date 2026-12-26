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


//! Go `pkg/executor/aggregate/agg_util.go`: `GetGroupKey`, the group keys'
//! Go memory (`getGroupKeyMemUsage`), and `AfFinalResult`.
//!
//! The partial workers charge their key buffers by Go's capacities, so each
//! key's capacity follows Go's appends: a key starts at `10 *
//! len(groupByItems)` bytes, each `codec.HashGroupKey` piece grows it as
//! Go's `append` does, and a compact string reserves exactly
//! (`reallocBytes`).

use tidb_chunk::chunk::Chunk;
use tidb_codec::{COMPACT_BYTES_FLAG, NIL_FLAG, VARINT_FLAG};
use tidb_datatype::{EvalType, FieldTypeCode, RuntimeCollator};
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::AggPartialResultMapper;
use tidb_expr::expression::Expression;
use tidb_exprctx::Columns;
use tidb_goruntime::go_runtime::{go_64_next_slice_capacity_for_element, GoSliceElementLayout};

/// Go `defaultGroupKeyCap`: a pooled key buffer's capacity.
pub(crate) const DEFAULT_GROUP_KEY_CAP: usize = 8;
/// Go `aggfuncs.DefSliceSize`.
const DEF_SLICE_SIZE: i64 = 24;

/// Go `AfFinalResult`: a final worker's chunk, or its error.
pub(crate) struct AfFinalResult {
    pub(crate) chk: Option<Chunk>,
    pub(crate) err: Option<ExecError>,
    /// Go `giveBackCh`: where the main thread returns `chk`.
    pub(crate) give_back_ch: Option<tidb_goruntime::chan::Sender<Chunk>>,
}

/// Go's deferred `recover()` and `recoveryHashAgg`: a worker's panic (a
/// tracker's kill among them) becomes an error on `output`, and the worker's
/// remaining deferred work still runs.
pub(crate) fn recover_hash_agg(output: &tidb_goruntime::chan::Sender<AfFinalResult>, body: impl FnOnce()) {
    let log = |panic: &(dyn std::any::Any + Send)| {
        tidb_logutil::bg_logger().warn(
            "parallel hash aggregation panicked",
            &tidb_driver_error::panic_recovery::panic_fields("error", panic),
        );
    };
    if let Err(error) = tidb_driver_error::panic_recovery::recover_and_log(log, || {
        body();
        Ok(())
    }) {
        let _ = output.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
    }
}

/// Go `partialOutputChs`: the mappers the partial workers hand to the final
/// ones. The final workers start when every partial worker has ended, so
/// nobody waits for a mapper: a list for all of them, not a channel each.
#[derive(Default)]
pub(crate) struct ShuffledMappers(std::sync::Mutex<Vec<Vec<AggPartialResultMapper>>>);

impl ShuffledMappers {
    /// One partial worker's mappers, one for each final worker.
    pub(crate) fn push(&self, mappers: Vec<AggPartialResultMapper>) {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(mappers);
    }

    /// Each final worker's mappers in turn, in the order they were pushed.
    pub(crate) fn take(&self) -> impl Iterator<Item = Vec<AggPartialResultMapper>> {
        let pushed = std::mem::take(&mut *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        let mut pushed: Vec<_> = pushed.into_iter().map(Vec::into_iter).collect();
        std::iter::repeat_with(move || pushed.iter_mut().filter_map(Iterator::next).collect())
    }
}

/// Go's `[][]byte` group keys, with the capacities Go's appends leave. The
/// keys of a chunk are one buffer, not one allocation a row: a group that is
/// kept copies its key.
#[derive(Clone, Debug)]
pub(crate) struct GroupKeys {
    encoded: KeyBuffer,
    /// The keys as they were before the item being encoded.
    prefixes: KeyBuffer,
    /// Go `cap(groupKey[i])`, kept from chunk to chunk.
    key_caps: Vec<usize>,
    /// Go `cap(groupKey)`.
    cap: usize,
}

/// Byte strings back to back.
#[derive(Clone, Debug, Default)]
struct KeyBuffer {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl KeyBuffer {
    fn start(&self, i: usize) -> usize {
        i.checked_sub(1).map_or(0, |previous| self.ends[previous])
    }

    fn get(&self, i: usize) -> &[u8] {
        &self.bytes[self.start(i)..self.ends[i]]
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }
}

impl GroupKeys {
    /// Go `getBuffer`'s `make([][]byte, 0, defaultGroupKeyCap)`.
    pub(crate) fn new() -> Self {
        Self {
            encoded: KeyBuffer::default(),
            prefixes: KeyBuffer::default(),
            key_caps: Vec::new(),
            cap: DEFAULT_GROUP_KEY_CAP,
        }
    }

    /// The `i`th key.
    pub(crate) fn key(&self, i: usize) -> &[u8] {
        self.encoded.get(i)
    }

    /// Go `len(groupKey)`.
    pub(crate) fn len(&self) -> usize {
        self.key_caps.len()
    }

    /// Empty keys for `num_rows` rows: Go's truncation of the buffers it has
    /// and `append(groupKey, make([]byte, 0, 10*len(groupByItems)))` for the
    /// others.
    fn reset(&mut self, num_rows: usize, key_cap: usize) {
        self.key_caps.truncate(num_rows);
        for len in self.key_caps.len()..num_rows {
            if len + 1 > self.cap {
                self.cap = go_64_next_slice_capacity_for_element(len + 1, self.cap, 24, GoSliceElementLayout::PointerBearing);
            }
        }
        self.key_caps.resize(num_rows, key_cap);
        self.encoded.clear();
        self.encoded.ends.resize(num_rows, 0);
    }

    /// Appends one item's bytes to every row's key: `append` is called for
    /// each row in turn, about `item_bytes` in all.
    fn append_item(&mut self, item_bytes: usize, mut append: impl FnMut(usize, &mut KeyWriter<'_>) -> Result<(), ExecError>) -> Result<(), ExecError> {
        std::mem::swap(&mut self.encoded, &mut self.prefixes);
        self.encoded.clear();
        self.encoded.bytes.reserve(self.prefixes.bytes.len() + item_bytes);
        self.encoded.ends.reserve(self.key_caps.len());
        for (row, cap) in self.key_caps.iter_mut().enumerate() {
            let start = self.encoded.bytes.len();
            self.encoded.bytes.extend_from_slice(self.prefixes.get(row));
            append(row, &mut KeyWriter { bytes: &mut self.encoded.bytes, start, cap })?;
            self.encoded.ends.push(self.encoded.bytes.len());
        }
        Ok(())
    }
}

/// One key being appended to, at the end of its buffer.
struct KeyWriter<'a> {
    bytes: &'a mut Vec<u8>,
    start: usize,
    /// Go `cap` of the key's own slice.
    cap: &'a mut usize,
}

impl KeyWriter<'_> {
    /// Go `append(b, bytes...)`.
    fn append(&mut self, bytes: &[u8]) {
        let new_len = self.bytes.len() - self.start + bytes.len();
        if new_len > *self.cap {
            *self.cap = go_64_next_slice_capacity_for_element(new_len, *self.cap, 1, GoSliceElementLayout::NoPointers);
        }
        self.bytes.extend_from_slice(bytes);
    }

    /// Go `codec.reallocBytes(b, n)`: room for `n` more bytes, exactly.
    fn realloc(&mut self, n: usize) {
        *self.cap = (*self.cap).max(self.bytes.len() - self.start + n);
    }
}

/// Go `failpointError`.
pub(crate) fn failpoint_error() -> Result<(), ExecError> {
    let mut err = Ok(());
    tidb_failpoint::inject(
        "github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest",
        |value| {
            if value.bool() && tidb_go_rand::int31n(1000) < 3 {
                err = Err(ExecError::internal(
                    "Random fail is triggered in ParallelAggSpillDiskAction",
                ));
            }
        },
    );
    err
}

/// Go `getGroupKeyMemUsage`.
pub(crate) fn get_group_key_mem_usage(group_key: &GroupKeys) -> i64 {
    let keys: usize = group_key.key_caps.iter().sum();
    keys as i64 + DEF_SLICE_SIZE * group_key.cap as i64
}

fn encode_varint_stack(buf: &mut [u8; 10], value: i64) -> usize {
    let mut ux = (value as u64) << 1;
    if value < 0 {
        ux = !ux;
    }
    let mut i = 0;
    while ux >= 0x80 {
        buf[i] = (ux as u8) | 0x80;
        ux >>= 7;
        i += 1;
    }
    buf[i] = ux as u8;
    i + 1
}

/// Appends one item's `HashGroupKey` bytes in Go's append pieces.
fn append_hash_group_key_pieces(key: &mut KeyWriter<'_>, eval_type: EvalType, encoded: &[u8]) -> Result<(), ExecError> {
    let (flag, rest) = encoded.split_first().ok_or_else(|| ExecError::internal("an empty group key"))?;
    key.append(std::slice::from_ref(flag));
    if *flag == NIL_FLAG {
        return Ok(());
    }
    match eval_type {
        // `EncodeDecimal`: precision and frac, then `WriteBin`'s bytes.
        EvalType::Decimal => {
            let (head, bin) = rest.split_at(2.min(rest.len()));
            key.append(head);
            key.append(bin);
        }
        // `EncodeCompactBytes`: `reallocBytes(b, MaxVarintLen64+len(data))`,
        // then the varint length and the data.
        EvalType::String => {
            let (data_after, len) = tidb_codec::decode_varint(rest).map_err(|error| ExecError::internal(error.to_string()))?;
            let varint_len = rest.len() - data_after.len();
            key.realloc(10 + len as usize);
            key.append(&rest[..varint_len]);
            key.append(data_after);
        }
        // `EncodeVarint` / `EncodeFloat` / `EncodeInt` / `EncodeMySQLTime`
        // append once; a JSON document's `HashValue` is appended as one
        // piece.
        _ => key.append(rest),
    }
    Ok(())
}

/// Go `GetGroupKey`: each row's key over `group_by_items`, evaluated and
/// encoded one item (one column) at a time.
pub(crate) fn get_group_key(ctx: &dyn Columns, input: &Chunk, group_key: &mut GroupKeys, group_by_items: &[Expression]) -> Result<(), ExecError> {
    let num_rows = input.num_rows();
    group_key.reset(num_rows, 10 * group_by_items.len());

    let timezone = ctx.time_zone();
    let mut encoded = Vec::new();
    for item in group_by_items {
        let field_type = item.static_type().ok_or_else(|| ExecError::internal("HashAgg group expression has no field type"))?;
        let key_type = crate::group_key::group_key_type(field_type);
        let eval_type = key_type.eval_type();

        // Direct column encoding for variable-width string and integer group
        // columns avoids per-row `Datum` allocation and intermediate `encoded`
        // buffers while honoring virtual `Chunk::sel()` and exact Go `key_caps`.
        if let Expression::Column(col) = item {
            if let Ok(col_idx) = usize::try_from(col.index) {
                if col_idx < input.num_cols() {
                    let col_code = field_type.code();
                    if eval_type == EvalType::String
                        && matches!(
                            col_code,
                            FieldTypeCode::String
                                | FieldTypeCode::VarString
                                | FieldTypeCode::Varchar
                                | FieldTypeCode::Blob
                                | FieldTypeCode::TinyBlob
                                | FieldTypeCode::MediumBlob
                                | FieldTypeCode::LongBlob
                        )
                    {
                        let col_read = input.column(col_idx);
                        let collator = key_type.runtime_collator();
                        let has_nulls = col_read.null_count() > 0;
                        let borrowed_data = col_read.borrow_var_data();
                        let sel = input.sel();
                        let data_bytes = if sel.is_none() { borrowed_data.map_or(0, <[u8]>::len) } else { 0 };
                        group_key.append_item(data_bytes + 3 * num_rows, |row, key| {
                            let phys = sel.map_or(row, |s| s[row]);
                            if has_nulls && col_read.is_null(phys) {
                                key.append(&[NIL_FLAG]);
                                return Ok(());
                            }
                            let cell_guard;
                            let cell_bytes: &[u8] = if let Some(data) = borrowed_data {
                                col_read.slice_var_cell(data, phys)
                            } else {
                                cell_guard = col_read.get_bytes(phys);
                                &cell_guard
                            };
                            let sort_key = collator.immutable_key(cell_bytes);
                            let mut varint_buf = [0u8; 10];
                            let varint_len = encode_varint_stack(&mut varint_buf, sort_key.len() as i64);
                            key.append(&[COMPACT_BYTES_FLAG]);
                            key.realloc(10 + sort_key.len());
                            key.append(&varint_buf[..varint_len]);
                            key.append(&sort_key);
                            Ok(())
                        })?;
                        continue;
                    }
                    if eval_type == EvalType::Int
                        && matches!(
                            col_code,
                            FieldTypeCode::Tiny
                                | FieldTypeCode::Short
                                | FieldTypeCode::Int24
                                | FieldTypeCode::Long
                                | FieldTypeCode::LongLong
                                | FieldTypeCode::Year
                        )
                    {
                        let col_read = input.column(col_idx);
                        let has_nulls = col_read.null_count() > 0;
                        let is_unsigned = field_type.is_unsigned() && col_code != FieldTypeCode::Year;
                        let sel = input.sel();
                        group_key.append_item(4 * num_rows, |row, key| {
                            let phys = sel.map_or(row, |s| s[row]);
                            if has_nulls && col_read.is_null(phys) {
                                key.append(&[NIL_FLAG]);
                                return Ok(());
                            }
                            let int_val = if is_unsigned {
                                col_read.get_uint64(phys) as i64
                            } else {
                                col_read.get_int64(phys)
                            };
                            let mut varint_buf = [0u8; 10];
                            let varint_len = encode_varint_stack(&mut varint_buf, int_val);
                            key.append(&[VARINT_FLAG]);
                            key.append(&varint_buf[..varint_len]);
                            Ok(())
                        })?;
                        continue;
                    }
                }
            }
        }

        let mut truncated = false;
        group_key.append_item(0, |row, key| {
            let value = item.eval(ctx, input.get_row(row)).map_err(ExecError::Eval)?;
            encoded.clear();
            match tidb_codec::append_hash_group_key_in_timezone(&timezone, &value, &key_type, &mut encoded) {
                Ok(()) => {}
                // The key holds the digits that fit. Go `HashGroupKey` stops
                // at this row and leaves the later rows without a key.
                Err(tidb_codec::CodecError::DecimalTruncated) => truncated = true,
                Err(error) => return Err(ExecError::internal(error.to_string())),
            }
            append_hash_group_key_pieces(key, eval_type, &encoded)
        })?;
        // Go `err = errCtx.HandleError(err)`, once for the column.
        if truncated {
            ctx.handle_truncate_error(tidb_datatype::types_errors::ERR_TRUNCATED.gen_with_stack_by_args(&[]))?;
        }
    }
    Ok(())
}


/// Go's `sync.WaitGroup`.
#[derive(Default)]
pub(crate) struct WaitGroup {
    count: tidb_goruntime::sync::Mutex<usize>,
    done: tidb_goruntime::sync::Condvar,
}

impl WaitGroup {
    pub(crate) fn new(count: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self { count: tidb_goruntime::sync::Mutex::new(count), done: tidb_goruntime::sync::Condvar::new() })
    }

    /// Go `Add(1)`.
    pub(crate) fn add(&self) {
        *self.count.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
    }

    /// Go `Done`.
    pub(crate) fn done(&self) {
        let mut count = self.count.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *count -= 1;
        if *count == 0 {
            self.done.notify_all();
        }
    }

    /// Go `Wait`.
    pub(crate) fn wait(&self) {
        let mut count = self.count.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while *count > 0 {
            count = self.done.wait(count).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

/// What follows a stage of workers: every worker of the stage holds it, and
/// the last one to let go of it runs it. Go parks a goroutine on the stage's
/// `sync.WaitGroup` for that.
pub(crate) struct AfterStage(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl AfterStage {
    pub(crate) fn new(next: impl FnOnce() + Send + 'static) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self(std::sync::Mutex::new(Some(Box::new(next)))))
    }
}

impl Drop for AfterStage {
    fn drop(&mut self) {
        if let Some(next) = self.0.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            next();
        }
    }
}

#[cfg(test)]
mod sel_fast_path_tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_exprctx::NoColumns;

    #[test]
    fn get_group_key_honors_virtual_sel_vector() {
        let int_ft = FieldType::new(FieldTypeCode::LongLong);
        let str_ft = FieldType::new(FieldTypeCode::Varchar);
        let mut chk = Chunk::new(&[int_ft.clone(), str_ft.clone()], 4, 4);
        chk.append_int64(0, 10);
        chk.append_bytes(1, b"alpha");
        chk.append_null(0);
        chk.append_null(1);
        chk.append_int64(0, -30);
        chk.append_bytes(1, b"gamma");
        chk.set_sel(Some(vec![2, 0, 1]));

        let mut c0 = Column::new(1, int_ft.clone());
        c0.index = 0;
        let mut c1 = Column::new(2, str_ft.clone());
        c1.index = 1;
        let items = vec![Expression::Column(c0), Expression::Column(c1)];
        let mut fast_keys = GroupKeys::new();
        get_group_key(&NoColumns, &chk, &mut fast_keys, &items).unwrap();

        let tz = NoColumns.time_zone();
        let int_kt = crate::group_key::group_key_type(&int_ft);
        let str_kt = crate::group_key::group_key_type(&str_ft);
        for logical in 0..chk.num_rows() {
            let mut expected = Vec::new();
            let v0 = items[0].eval(&NoColumns, chk.get_row(logical)).unwrap();
            let v1 = items[1].eval(&NoColumns, chk.get_row(logical)).unwrap();
            tidb_codec::append_hash_group_key_in_timezone(&tz, &v0, &int_kt, &mut expected).unwrap();
            tidb_codec::append_hash_group_key_in_timezone(&tz, &v1, &str_kt, &mut expected).unwrap();
            assert_eq!(fast_keys.key(logical), expected.as_slice(), "mismatch at logical row {logical}");
        }
    }

    /// The buffers of one worker, chunk after chunk: each key is its own
    /// row's, and the capacities are the ones Go's appends leave.
    #[test]
    fn group_keys_are_reused_across_chunks() {
        let int_ft = FieldType::new(FieldTypeCode::LongLong);
        let str_ft = FieldType::new(FieldTypeCode::Varchar);
        let items: Vec<_> = [&int_ft, &str_ft]
            .into_iter()
            .enumerate()
            .map(|(index, ft)| {
                let mut column = Column::new(index as i64 + 1, ft.clone());
                column.index = index as _;
                Expression::Column(column)
            })
            .collect();
        let long = [b'x'; 40];
        let mut keys = GroupKeys::new();
        // Two items: a key starts at 20 bytes; the string piece, after three of
        // the integer and its own flag, reserves ten
        // bytes past its own length, exactly.
        for (rows, caps, slices) in [(3, vec![20, 53, 20], 8), (1, vec![20], 8), (9, vec![20, 53, 20, 20, 53, 20, 20, 53, 20], 16)] {
            let mut chk = Chunk::new(&[int_ft.clone(), str_ft.clone()], rows, rows);
            for row in 0..rows {
                chk.append_int64(0, row as i64);
                chk.append_bytes(1, if row % 3 == 1 { &long } else { b"ab" });
            }
            get_group_key(&NoColumns, &chk, &mut keys, &items).unwrap();
            assert_eq!(keys.len(), rows);
            for row in 0..rows {
                let text: &[u8] = if row % 3 == 1 { &long } else { b"ab" };
                let mut expected = vec![VARINT_FLAG, (row * 2) as u8, COMPACT_BYTES_FLAG, (text.len() * 2) as u8];
                expected.extend_from_slice(text);
                assert_eq!(keys.key(row), expected, "row {row} of {rows}");
            }
            assert_eq!(keys.key_caps, caps);
            assert_eq!(get_group_key_mem_usage(&keys), (caps.iter().sum::<usize>() + 24 * slices) as i64);
        }
    }
    /// Go `GetGroupKey`: `HashGroupKey`'s `ErrTruncated` for a quotient, which
    /// holds more fraction digits than it shows, is one warning for the
    /// column. Every row keeps its own key.
    #[test]
    fn quotient_group_keys_warn_once_and_stay_distinct() {
        use tidb_datatype::{Datum, Decimal};
        struct Warnings(std::cell::RefCell<Vec<u16>>);
        impl Columns for Warnings {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn truncate_level(&self) -> tidb_exprctx::ErrorLevel {
                tidb_exprctx::ErrorLevel::Warn
            }
            fn append_warning(&self, code: u16, _: &str) {
                self.0.borrow_mut().push(code);
            }
        }
        let mut field = FieldType::new(FieldTypeCode::NewDecimal);
        field.set_flen(24);
        field.set_decimal(14);
        let mut chk = Chunk::new(std::slice::from_ref(&field), 5, 5);
        for dividend in 1..=5 {
            let value = Decimal::parse_mysql(&format!("{dividend}.0000000000")).0;
            let value = value.decimal_div(&Decimal::parse_mysql("7.0000000000").0, 4).unwrap();
            chk.append_datum(0, &Datum::Decimal(value));
        }
        let mut column = Column::new(1, field);
        column.index = 0;
        let warnings = Warnings(Default::default());
        let mut keys = GroupKeys::new();
        get_group_key(&warnings, &chk, &mut keys, &[Expression::Column(column)]).unwrap();
        let distinct: std::collections::HashSet<_> = (0..5).map(|row| keys.key(row).to_vec()).collect();
        assert_eq!(distinct.len(), 5);
        assert_eq!(*warnings.0.borrow(), [1265]);
    }
}
