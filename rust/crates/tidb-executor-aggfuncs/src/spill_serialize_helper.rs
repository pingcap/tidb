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

//! Go `pkg/executor/aggfuncs/spill_serialize_helper.go`: the bytes a
//! spilled partial result is stored as.

use tidb_chunk::chunk::Chunk;
use tidb_serialization as util;

/// Go `SerializeHelper`: one reused buffer the encodings are written into.
pub struct SerializeHelper {
    buf: Vec<u8>,
}

impl Default for SerializeHelper {
    fn default() -> Self {
        Self::new()
    }
}

impl SerializeHelper {
    /// Go `NewSerializeHelper`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(64),
        }
    }

    /// Encodes one partial result into the reused spill buffer.
    pub(crate) fn encode(&mut self, write: impl FnOnce(&mut Vec<u8>)) -> &[u8] {
        self.buf.clear();
        write(&mut self.buf);
        &self.buf
    }

    /// Writes a spill cell whose header ends with a Go byte-buffer length.
    #[inline]
    pub(crate) fn append_buffer<const N: usize>(
        &mut self,
        chunk: &mut Chunk,
        ordinal: usize,
        mut header: [u8; N],
        value: &[u8],
    ) {
        let length = isize::try_from(value.len()).expect("a spill value fits in isize");
        header[N - size_of::<isize>()..].copy_from_slice(&length.to_ne_bytes());
        if !chunk.try_append_prefixed_bytes(ordinal, &header, value) {
            self.buf.clear();
            self.buf.reserve(N + value.len());
            self.buf.extend_from_slice(&header);
            self.buf.extend_from_slice(value);
            chunk.append_bytes(ordinal, &self.buf);
        }
    }

    // Keep variable-length string writes out of the scalar serializers.
    #[inline(never)]
    pub(crate) fn append_string_partial<const N: usize>(
        &mut self,
        chunk: &mut Chunk,
        ordinal: usize,
        header: [u8; N],
        value: &[u8],
    ) {
        self.append_buffer(chunk, ordinal, header, value);
    }

    /// Go `serializePartialResult4SumFloat64`.
    pub(crate) fn serialize_partial_result_4_sum_float64(
        &mut self,
        value: &crate::func_sum::PartialResult4SumFloat64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_f64(value.val, &mut self.buf);
        util::serialize_i64(value.not_null_row_count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4SumDecimal`.
    pub(crate) fn serialize_partial_result_4_sum_decimal(
        &mut self,
        val: &tidb_datatype::MyDecimal,
        not_null_row_count: i64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_my_decimal(val, &mut self.buf);
        util::serialize_i64(not_null_row_count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4SumInt64`.
    pub(crate) fn serialize_partial_result_4_sum_int64(
        &mut self,
        val: i64,
        not_null_row_count: i64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_i64(val, &mut self.buf);
        util::serialize_i64(not_null_row_count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4SumUint64`.
    pub(crate) fn serialize_partial_result_4_sum_uint64(
        &mut self,
        val: u64,
        not_null_row_count: i64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_u64(val, &mut self.buf);
        util::serialize_i64(not_null_row_count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4AvgDecimal`.
    pub(crate) fn serialize_partial_result_4_avg_decimal(
        &mut self,
        sum: &tidb_datatype::MyDecimal,
        count: i64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_my_decimal(sum, &mut self.buf);
        util::serialize_i64(count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4AvgFloat64`.
    pub(crate) fn serialize_partial_result_4_avg_float64(&mut self, sum: f64, count: i64) -> &[u8] {
        self.buf.clear();
        util::serialize_f64(sum, &mut self.buf);
        util::serialize_i64(count, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4BitFunc`.
    pub(crate) fn serialize_partial_result_4_bit_func(&mut self, value: u64) -> &[u8] {
        self.buf.clear();
        util::serialize_u64(value, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4GroupConcat`
    /// (`serializeBasePartialResult4GroupConcat`): whether a buffer exists,
    /// then its bytes.
    pub(crate) fn serialize_partial_result_4_group_concat(
        &mut self,
        buffer: Option<&[u8]>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(buffer.is_some(), &mut self.buf);
        if let Some(buffer) = buffer {
            util::serialize_bytes_buffer(buffer, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializePartialResult4JsonArrayagg`: each entry's interface
    /// encoding.
    pub(crate) fn serialize_partial_result_4_json_arrayagg(
        &mut self,
        value: &crate::func_json_arrayagg::PartialResult4JsonArrayagg,
    ) -> &[u8] {
        self.buf.clear();
        for value in &value.entries {
            crate::func_json_objectagg::serialize_interface(value, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializePartialResult4JsonObjectAgg`: each key, then its value's
    /// interface encoding.
    pub(crate) fn serialize_partial_result_4_json_object_agg(
        &mut self,
        value: &crate::func_json_objectagg::PartialResult4JsonObjectAgg,
    ) -> &[u8] {
        self.buf.clear();
        for (key, value) in value.entries.iter() {
            util::serialize_string(key, &mut self.buf);
            crate::func_json_objectagg::serialize_interface(value, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializeInt64Set`: the count, then each value.
    pub(crate) fn serialize_int64_set(
        &mut self,
        len: usize,
        values: impl Iterator<Item = i64>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_int(len as isize, &mut self.buf);
        for val in values {
            util::serialize_i64(val, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializeFloat64Set`.
    pub(crate) fn serialize_float64_set(
        &mut self,
        len: usize,
        values: impl Iterator<Item = f64>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_int(len as isize, &mut self.buf);
        for val in values {
            util::serialize_f64(val, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializeStringSet`.
    pub(crate) fn serialize_string_set<'a>(
        &mut self,
        len: usize,
        values: impl Iterator<Item = &'a tidb_goruntime::GoString>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_int(len as isize, &mut self.buf);
        for val in values {
            util::serialize_string(val, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializePartialResult4AvgDistinctDecimal` /
    /// `serializePartialResult4SumDistinctDecimal`: the count, then each
    /// key and its decimal.
    pub(crate) fn serialize_string_decimal_map<'a>(
        &mut self,
        len: usize,
        entries: impl Iterator<Item = (&'a tidb_goruntime::GoString, &'a tidb_datatype::MyDecimal)>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_int(len as isize, &mut self.buf);
        for (key, val) in entries {
            util::serialize_string(key, &mut self.buf);
            util::serialize_my_decimal(val, &mut self.buf);
        }
        &self.buf
    }

    /// Go `serializePartialResult4VarPopFloat64`.
    pub(crate) fn serialize_partial_result_4_var_pop_float64(
        &mut self,
        value: &crate::func_varpop::PartialResult4VarPopFloat64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_i64(value.count, &mut self.buf);
        util::serialize_f64(value.sum, &mut self.buf);
        util::serialize_f64(value.variance, &mut self.buf);
        &self.buf
    }

    /// Go `serializePartialResult4GroupConcatDistinct`: the count, then each
    /// key and its value.
    pub(crate) fn serialize_partial_result_4_group_concat_distinct<'a>(
        &mut self,
        len: usize,
        entries: impl Iterator<Item = (&'a tidb_goruntime::GoString, &'a tidb_goruntime::GoString)>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_int(len as isize, &mut self.buf);
        for (key, val) in entries {
            util::serialize_string(key, &mut self.buf);
            util::serialize_string(val, &mut self.buf);
        }
        &self.buf
    }
}
