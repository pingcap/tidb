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
    pub(crate) give_back_ch: Option<crossbeam_channel::Sender<Chunk>>,
}

/// Go's deferred `recover()` and `recoveryHashAgg`: a worker's panic (a
/// tracker's kill among them) becomes an error on `output`, and the worker's
/// remaining deferred work still runs.
pub(crate) fn recover_hash_agg(
    output: &crossbeam_channel::Sender<AfFinalResult>,
    body: impl FnOnce(),
) {
    if let Err(error) = tidb_driver_error::panic_recovery::recover_worker_panic(|| {
        body();
        Ok(())
    }) {
        tracing::warn!(?error, "parallel hash aggregation panicked");
        let _ = output.send(AfFinalResult {
            chk: None,
            err: Some(error),
            give_back_ch: None,
        });
    }
}

/// Go's `[][]byte` group keys, with the capacities Go's appends leave.
#[derive(Clone, Debug)]
pub(crate) struct GroupKeys {
    keys: Vec<Vec<u8>>,
    key_caps: Vec<usize>,
    /// Go `len(groupKey)`.
    len: usize,
    /// Go `cap(groupKey)`.
    cap: usize,
}

impl GroupKeys {
    /// Go `getBuffer`'s `make([][]byte, 0, defaultGroupKeyCap)`.
    pub(crate) fn new() -> Self {
        Self {
            keys: Vec::new(),
            key_caps: Vec::new(),
            len: 0,
            cap: DEFAULT_GROUP_KEY_CAP,
        }
    }

    /// The `i`th key.
    pub(crate) fn key(&self, i: usize) -> &[u8] {
        &self.keys[i]
    }

    /// Go `len(groupKey)`.
    pub(crate) fn len(&self) -> usize {
        self.len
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
    let keys: usize = group_key.key_caps[..group_key.len].iter().sum();
    keys as i64 + DEF_SLICE_SIZE * group_key.cap as i64
}

#[inline]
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

/// Go `append(b, bytes...)`.
fn go_append(key: &mut Vec<u8>, cap: &mut usize, bytes: &[u8]) {
    let new_len = key.len() + bytes.len();
    if new_len > *cap {
        *cap = go_64_next_slice_capacity_for_element(
            new_len,
            *cap,
            1,
            GoSliceElementLayout::NoPointers,
        );
    }
    key.extend_from_slice(bytes);
}

/// Go `codec.reallocBytes(b, n)`: room for `n` more bytes, exactly.
fn go_realloc(key: &[u8], cap: &mut usize, n: usize) {
    let new_size = key.len() + n;
    if *cap < new_size {
        *cap = new_size;
    }
}

/// Appends one item's `HashGroupKey` bytes in Go's append pieces.
fn append_hash_group_key_pieces(
    key: &mut Vec<u8>,
    cap: &mut usize,
    eval_type: EvalType,
    encoded: &[u8],
) -> Result<(), ExecError> {
    let (flag, rest) = encoded
        .split_first()
        .ok_or_else(|| ExecError::internal("an empty group key"))?;
    go_append(key, cap, std::slice::from_ref(flag));
    if *flag == NIL_FLAG {
        return Ok(());
    }
    match eval_type {
        // `EncodeDecimal`: precision and frac, then `WriteBin`'s bytes.
        EvalType::Decimal => {
            let (head, bin) = rest.split_at(2.min(rest.len()));
            go_append(key, cap, head);
            go_append(key, cap, bin);
        }
        // `EncodeCompactBytes`: `reallocBytes(b, MaxVarintLen64+len(data))`,
        // then the varint length and the data.
        EvalType::String => {
            let (data_after, len) = tidb_codec::decode_varint(rest)
                .map_err(|error| ExecError::internal(error.to_string()))?;
            let varint_len = rest.len() - data_after.len();
            go_realloc(key, cap, 10 + len as usize);
            go_append(key, cap, &rest[..varint_len]);
            go_append(key, cap, data_after);
        }
        // `EncodeVarint` / `EncodeFloat` / `EncodeInt` / `EncodeMySQLTime`
        // append once; a JSON document's `HashValue` is appended as one
        // piece.
        _ => go_append(key, cap, rest),
    }
    Ok(())
}

/// Go `GetGroupKey`: each row's key over `group_by_items`, evaluated and
/// encoded one item (one column) at a time.
pub(crate) fn get_group_key(
    ctx: &dyn Columns,
    input: &Chunk,
    group_key: &mut GroupKeys,
    group_by_items: &[Expression],
) -> Result<(), ExecError> {
    let num_rows = input.num_rows();
    let avl_group_key_len = group_key.len.min(num_rows);
    for i in 0..avl_group_key_len {
        group_key.keys[i].clear();
    }
    if num_rows > group_key.keys.len() {
        let add = num_rows - group_key.keys.len();
        group_key.keys.reserve(add);
        group_key.key_caps.reserve(add);
    }
    for i in avl_group_key_len..num_rows {
        // Go `append(groupKey, make([]byte, 0, 10*len(groupByItems)))`.
        if group_key.len + 1 > group_key.cap {
            group_key.cap = go_64_next_slice_capacity_for_element(
                group_key.len + 1,
                group_key.cap,
                24,
                GoSliceElementLayout::PointerBearing,
            );
        }
        let key_cap = 10 * group_by_items.len();
        if i < group_key.keys.len() {
            group_key.keys[i].clear();
            group_key.key_caps[i] = key_cap;
        } else {
            group_key.keys.push(Vec::new());
            group_key.key_caps.push(key_cap);
        }
        group_key.len += 1;
    }
    group_key.len = num_rows;

    let timezone = ctx.time_zone();
    let mut encoded = Vec::new();
    for item in group_by_items {
        let field_type = item
            .static_type()
            .ok_or_else(|| ExecError::internal("HashAgg group expression has no field type"))?;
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
                        for row in 0..num_rows {
                            let phys = sel.map_or(row, |s| s[row]);
                            let (key, cap) =
                                (&mut group_key.keys[row], &mut group_key.key_caps[row]);
                            if has_nulls && col_read.is_null(phys) {
                                go_append(key, cap, &[NIL_FLAG]);
                                continue;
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
                            let varint_len =
                                encode_varint_stack(&mut varint_buf, sort_key.len() as i64);
                            let needed = 1 + varint_len + sort_key.len();
                            if key.capacity() - key.len() < needed {
                                key.reserve_exact(needed);
                            }
                            go_append(key, cap, &[COMPACT_BYTES_FLAG]);
                            go_realloc(key, cap, 10 + sort_key.len());
                            go_append(key, cap, &varint_buf[..varint_len]);
                            go_append(key, cap, &sort_key);
                        }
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
                        let is_unsigned =
                            field_type.is_unsigned() && col_code != FieldTypeCode::Year;
                        let sel = input.sel();
                        for row in 0..num_rows {
                            let phys = sel.map_or(row, |s| s[row]);
                            let (key, cap) =
                                (&mut group_key.keys[row], &mut group_key.key_caps[row]);
                            if has_nulls && col_read.is_null(phys) {
                                go_append(key, cap, &[NIL_FLAG]);
                                continue;
                            }
                            let int_val = if is_unsigned {
                                col_read.get_uint64(phys) as i64
                            } else {
                                col_read.get_int64(phys)
                            };
                            let mut varint_buf = [0u8; 10];
                            let varint_len = encode_varint_stack(&mut varint_buf, int_val);
                            let needed = 1 + varint_len;
                            if key.capacity() - key.len() < needed {
                                key.reserve_exact(needed);
                            }
                            go_append(key, cap, &[VARINT_FLAG]);
                            go_append(key, cap, &varint_buf[..varint_len]);
                        }
                        continue;
                    }
                }
            }
        }

        for row in 0..num_rows {
            let value = item
                .eval(ctx, input.get_row(row))
                .map_err(ExecError::Eval)?;
            encoded.clear();
            tidb_codec::append_hash_group_key_in_timezone(
                &timezone,
                &value,
                &key_type,
                &mut encoded,
            )
            .map_err(|error| ExecError::internal(error.to_string()))?;
            let (key, cap) = (&mut group_key.keys[row], &mut group_key.key_caps[row]);
            append_hash_group_key_pieces(key, cap, eval_type, &encoded)?;
        }
    }
    Ok(())
}

/// Go's `sync.WaitGroup`.
#[derive(Default)]
pub(crate) struct WaitGroup {
    count: std::sync::Mutex<usize>,
    done: std::sync::Condvar,
}

impl WaitGroup {
    pub(crate) fn new(count: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            count: std::sync::Mutex::new(count),
            done: std::sync::Condvar::new(),
        })
    }

    /// Go `Add(1)`.
    pub(crate) fn add(&self) {
        *self
            .count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
    }

    /// Go `Done`.
    pub(crate) fn done(&self) {
        let mut count = self
            .count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *count -= 1;
        if *count == 0 {
            self.done.notify_all();
        }
    }

    /// Go `Wait`.
    pub(crate) fn wait(&self) {
        let mut count = self
            .count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while *count > 0 {
            count = self
                .done
                .wait(count)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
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
            tidb_codec::append_hash_group_key_in_timezone(&tz, &v0, &int_kt, &mut expected)
                .unwrap();
            tidb_codec::append_hash_group_key_in_timezone(&tz, &v1, &str_kt, &mut expected)
                .unwrap();
            assert_eq!(
                fast_keys.key(logical),
                expected.as_slice(),
                "mismatch at logical row {logical}"
            );
        }
    }
}
