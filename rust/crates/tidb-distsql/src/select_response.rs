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

//! Go `selectResult.fetchRespWithIntermediateResults` over the coprocessor's
//! response channel: one owned response at a time decoded into rows and
//! chunks, response warnings appended, the source error returned, and the
//! response closed after consumption.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use prost::bytes::{Buf, Bytes};
use tidb_chunk::chunk::Chunk as DecodedChunk;
use tidb_chunk::codec::Codec as ChunkCodec;
use tidb_chunk::codec::Decoder as ChunkDecoder;
use tidb_codec::ChunkValueDecoder;
use tidb_datatype::{Datum, FieldType, SessionTimeZone};
use tidb_proto::{Chunk as ResponseChunk, EncodeType, ExecutorExecutionSummary, SelectResponse};

use crate::chunk_decode::{decode_chunk, decode_select_response, ChunkDecodeError, RawChunk};
use crate::distsql_runtime::{SelectResultMetadata};
use crate::select_result_stats::{DistSqlStats, SelectResultRuntimeStats};
use tidb_kv::LimiterWaitStats;
use crate::query_runtime::QueryResponse;
use tidb_kv::QueryResponseError;
use tidb_kv::ResponseRuntimeStats;
use tidb_kv::storage::StorageError;
use crate::select_iter::SelectResultRow;
use crate::Warning;
use crate::WarningCollector;

use tidb_copr::response_channel::*;

/// A response's error as its select result's.
fn response_channel_error(error: QueryResponseError) -> ResponseChannelError {
    match error {
        QueryResponseError::Pending => ResponseChannelError::Pending,
        QueryResponseError::Source(message) => ResponseChannelError::Source(message),
        QueryResponseError::Sql { code, message } => ResponseChannelError::Sql { code, message },
        QueryResponseError::Cancelled => ResponseChannelError::Cancelled,
    }
}

enum SelectResponseSource {
    Channel(ResponseChannel<prost::bytes::Bytes>),
    Query(Box<dyn QueryResponse + Send>),
}

impl SelectResponseSource {
    fn cop_info(&self) -> Option<tidb_kv::CopInfo> {
        match self {
            Self::Channel(_) => None,
            Self::Query(source) => source.cop_info(),
        }
    }

    fn limiter_wait_stats(&self) -> LimiterWaitStats {
        match self {
            Self::Channel(_) => LimiterWaitStats::default(),
            Self::Query(source) => source.limiter_wait_stats(),
        }
    }

    fn take_failed_response_stats(&mut self) -> Option<Box<ResponseRuntimeStats>> {
        match self {
            Self::Channel(_) => None,
            Self::Query(source) => source.take_failed_response_stats(),
        }
    }

    fn collect_unconsumed_cop_runtime_stats(&mut self) -> Vec<Box<ResponseRuntimeStats>> {
        match self {
            Self::Channel(_) => Vec::new(),
            Self::Query(source) => source.collect_unconsumed_cop_runtime_stats(),
        }
    }

    /// Go `selectResult.mppReportsDirectly()`; `None` is Go's nil func.
    fn reports_execution_summaries_directly(&self) -> Option<bool> {
        match self {
            Self::Channel(_) => None,
            Self::Query(source) => source.reports_execution_summaries_directly(),
        }
    }

    fn next_event(
        &mut self,
        required_rows: usize,
    ) -> Result<Option<ResponseChannelEvent<prost::bytes::Bytes>>, ResponseChannelError> {
        match self {
            Self::Channel(source) => Ok(source.next_event()),
            Self::Query(source) => match source.next_with_required_rows(required_rows) {
                Ok(Some(subset)) => Ok(Some(match subset.runtime {
                    Some(runtime_stats) => ResponseChannelEvent::ResultWithRuntime {
                        result: subset.data,
                        runtime_stats,
                    },
                    None => ResponseChannelEvent::Result(subset.data),
                })),
                Ok(None) => Ok(Some(ResponseChannelEvent::Closed)),
                Err(error) => Err(response_channel_error(error)),
            },
        }
    }

    /// Go `selectResult.closeImpl`'s `r.resp.Close()`.
    fn close(&mut self) -> Result<(), ResponseChannelError> {
        match self {
            Self::Channel(source) => {
                source.close();
                Ok(())
            }
            Self::Query(source) => source.close().map_err(response_channel_error),
        }
    }

    fn push_result(&mut self, bytes: prost::bytes::Bytes) -> Result<(), ResponseChannelError> {
        match self {
            Self::Channel(source) => source.push_result(bytes),
            Self::Query(_) => Err(ResponseChannelError::Unsupported(
                ResponseChannelUnsupported::TransportOwnedResponseMutation,
            )),
        }
    }

    fn finish(&mut self) -> Result<(), ResponseChannelError> {
        match self {
            Self::Channel(source) => source.finish(),
            Self::Query(_) => Err(ResponseChannelError::Unsupported(
                ResponseChannelUnsupported::TransportOwnedResponseMutation,
            )),
        }
    }
}

/// Go `selectResult` over a coprocessor response channel: the decoded row
/// iterator a raw channel converts into.
pub trait SelectResult {
    /// Converts this raw response source into the sole decoded row iterator.
    ///
    /// Consuming `self` makes the Go `selectResult` invalidation rule a Rust
    /// ownership invariant: raw reads, a second conversion, and direct close
    /// cannot race the returned iterator. The iterator itself owns final close.
    fn into_select_iter(
        self,
        final_field_types: Vec<FieldType>,
        intermediate_output_types: Vec<Vec<FieldType>>,
        warnings: WarningCollector,
    ) -> SelectResponseIter;

    /// Converts this source with the statement location used to recover
    /// `TIMESTAMP` values from TiKV's UTC packed representation.
    fn into_select_iter_in_timezone(
        self,
        final_field_types: Vec<FieldType>,
        intermediate_output_types: Vec<Vec<FieldType>>,
        time_zone: SessionTimeZone,
        warnings: WarningCollector,
    ) -> SelectResponseIter;
}

impl SelectResult for ResponseChannel<prost::bytes::Bytes> {
    /// Converts this raw response source into the sole decoded row iterator.
    ///
    /// Consuming `self` makes the Go `selectResult` invalidation rule a Rust
    /// ownership invariant: raw reads, a second conversion, and direct close
    /// cannot race the returned iterator. The iterator itself owns final close.
    fn into_select_iter(
        self,
        final_field_types: Vec<FieldType>,
        intermediate_output_types: Vec<Vec<FieldType>>,
        warnings: WarningCollector,
    ) -> SelectResponseIter {
        self.into_select_iter_in_timezone(
            final_field_types,
            intermediate_output_types,
            SessionTimeZone::utc(),
            warnings,
        )
    }

    /// Converts this source with the statement location used to recover
    /// `TIMESTAMP` values from TiKV's UTC packed representation.
    fn into_select_iter_in_timezone(
        self,
        final_field_types: Vec<FieldType>,
        intermediate_output_types: Vec<Vec<FieldType>>,
        time_zone: SessionTimeZone,
        warnings: WarningCollector,
    ) -> SelectResponseIter {
        SelectResponseIter {
            source: SelectResponseSource::Channel(self),
            final_field_types: Arc::from(final_field_types),
            intermediate_output_types: intermediate_output_types
                .into_iter()
                .map(Arc::from)
                .collect(),
            time_zone,
            warnings,
            channels: Vec::new(),
            reusable_chunks: Vec::new(),
            result_metadata: None,
            dist_sql_stats: None,
            stats: None,
            partial_count: 0,
            last_fetch: Duration::ZERO,
            total_fetch: Duration::ZERO,
            close_once: false,
            memory_tracker: None,
            closed: false,
            close_err: Ok(()),
        }
    }
}

/// Connected decoder and reverse-priority iterator for raw select responses.
///
/// Each channel owns its chunk decoding and row consumption.
/// The final channel is consumed first, followed by
/// intermediate channels from highest to lowest index, exactly like Go's
/// `selectResultIter.Next`.
pub struct SelectResponseIter {
    source: SelectResponseSource,
    final_field_types: Arc<[FieldType]>,
    intermediate_output_types: Vec<Arc<[FieldType]>>,
    time_zone: SessionTimeZone,
    warnings: WarningCollector,
    channels: Vec<SelectResponseChannel>,
    /// Go `selectResult.respChunkDecoder` survives `fetchResp` calls. Keep
    /// each channel's decoder intermediate chunk after that channel is
    /// consumed, so a later response decodes into the same columns.
    reusable_chunks: Vec<Option<DecodedChunk>>,
    result_metadata: Option<SelectResultMetadata>,
    /// Go `selectResult.ctx`'s statistics, `None` when the statement collects
    /// no execution info.
    dist_sql_stats: Option<Arc<DistSqlStats>>,
    /// Go `selectResult.stats`.
    stats: Option<Box<SelectResultRuntimeStats>>,
    /// Go `selectResult.partialCount`: number of partial results.
    partial_count: u64,
    /// How long the last `source.next_event` took, which Go adds to
    /// `ExecDetails.CopTime` for the response it produced.
    last_fetch: Duration,
    /// Go `selectResult.fetchDuration`: the sum of every fetch.
    total_fetch: Duration,
    /// Go `closeOnce`: whether `closeImpl` ran.
    close_once: bool,
    /// Go `selectResult.memTracker` and the bytes of the response it holds
    /// (`selectRespSize`).
    memory_tracker: Option<(Arc<tidb_memory::Tracker>, i64)>,
    closed: bool,
    /// Go `selectResult.closeErr`.
    close_err: Result<(), ResponseChannelError>,
}

/// What one Go `selectResult.fetchResp` found.
enum Fetched {
    /// A response, now in the channels.
    Response,
    /// The stream's end (Go's nil `selectResp`).
    Ended,
    /// Nothing yet, from a source that is still being filled.
    Pending,
}

#[derive(Debug)]
struct SelectResponseChannel {
    channel_index: usize,
    raw_encode_type: Option<i32>,
    chunks: Vec<ResponseChunk>,
    field_types: Arc<[FieldType]>,
    /// Go `selectResult.respChunkDecoder`, whose intermediate chunk outlives
    /// the response so a later TypeChunk reuses its column allocations.
    decoder: ChunkDecoder,
    time_zone: SessionTimeZone,
    next_chunk_index: usize,
    decoded: Option<DecodedChannel>,
}

#[derive(Debug)]
enum DecodedChannel {
    /// Unread TypeDefault bytes, after checking the chunk's envelope.
    DefaultRows {
        bytes: Bytes,
        decoder: ChunkValueDecoder,
    },
    Rows(VecDeque<Vec<Datum>>),
    /// A TypeChunk image the channel's decoder holds. The row API takes the
    /// decoder's remaining rows once (Go `ReuseIntermChk`) and walks them.
    TypeChunk {
        rows: Option<(DecodedChunk, usize)>,
    },
}

impl DecodedChannel {
    fn next_row(
        &mut self,
        decoder: &mut ChunkDecoder,
        channel_index: usize,
        field_types: &[FieldType],
        time_zone: &SessionTimeZone,
    ) -> Result<Option<SelectResultRow<Vec<Datum>>>, ResponseChannelError> {
        match self {
            Self::DefaultRows { bytes, .. } => {
                let raw = RawChunk {
                    encode_type: EncodeType::TypeDefault,
                    rows_data: bytes,
                    rows: Vec::new(),
                };
                let mut rows: VecDeque<_> = raw
                    .decode_default_datums_in_timezone(field_types, time_zone)
                    .map_err(map_chunk_error)?
                    .into();
                let first = rows
                    .pop_front()
                    .map(|row| SelectResultRow::new(channel_index, row));
                *self = Self::Rows(rows);
                Ok(first)
            }
            Self::Rows(rows) => Ok(rows
                .pop_front()
                .map(|row| SelectResultRow::new(channel_index, row))),
            Self::TypeChunk { rows } => {
                let (chunk, next_row_index) = rows.get_or_insert_with(|| {
                    let mut chunk = DecodedChunk::new_empty_chunk(field_types);
                    if !decoder.is_finished() {
                        decoder.reuse_interm_chk(&mut chunk);
                    }
                    (chunk, 0)
                });
                if *next_row_index >= chunk.num_rows() {
                    return Ok(None);
                }
                let row = chunk
                    .get_row(*next_row_index)
                    .try_get_datum_row(field_types)
                    .map_err(|error| ResponseChannelError::RowDecode(error.to_string()))?;
                *next_row_index += 1;
                Ok(Some(SelectResultRow::new(channel_index, row)))
            }
        }
    }

    fn close(&mut self) {
        if let Self::Rows(rows) = self {
            rows.clear();
        }
    }

    /// Go `selectResult.readRowsData` and `readFromChunk`: append to the
    /// required row count or transfer a full typed chunk.
    ///
    /// `true` means `output` is ready to return. `false` means this decoded
    /// channel is exhausted and the caller may continue with the next chunk.
    fn fill_chunk(
        &mut self,
        decoder: &mut ChunkDecoder,
        output: &mut DecodedChunk,
        required_rows: usize,
        field_types: &[FieldType],
        time_zone: &SessionTimeZone,
    ) -> Result<bool, ResponseChannelError> {
        match self {
            Self::DefaultRows { bytes, decoder: value_decoder } => {
                if field_types.is_empty() {
                    return Err(map_chunk_error(ChunkDecodeError::DefaultCodec(
                        tidb_codec::CodecError::InvalidEncoding(
                            "nonempty default chunk has no fields",
                        ),
                    )));
                }
                let start_rows = output.num_rows();
                let mut remaining = bytes.as_ref();
                while output.num_rows() < required_rows && !remaining.is_empty() {
                    for (column, field_type) in field_types.iter().enumerate() {
                        match value_decoder.decode_one(
                            remaining,
                            output,
                            column,
                            field_type,
                            Some(time_zone),
                        ) {
                            Ok(rest) => remaining = rest,
                            Err(error) => {
                                output.truncate_to(start_rows);
                                return Err(map_chunk_error(ChunkDecodeError::DefaultCodec(error)));
                            }
                        }
                    }
                }
                let consumed = bytes.len() - remaining.len();
                bytes.advance(consumed);
                Ok(output.num_rows() >= required_rows)
            }
            Self::Rows(rows) => {
                while output.num_rows() < required_rows {
                    let Some(row) = rows.pop_front() else {
                        return Ok(false);
                    };
                    for (column, value) in row.iter().enumerate() {
                        output.append_datum(column, value);
                    }
                }
                Ok(true)
            }
            Self::TypeChunk { rows } => {
                debug_assert!(rows.is_none(), "a channel is read by rows or by chunks, not both");
                if decoder.is_finished() {
                    return Ok(false);
                }
                // Go: a response chunk holding more than 0.8 x RequiredRows
                // is swapped in whole (`ReuseIntermChk`) when the output is
                // still empty; otherwise its rows are appended (`Decode`).
                let reuse_threshold = required_rows.saturating_mul(4) / 5;
                if decoder.remained_rows() > reuse_threshold {
                    if output.num_rows() != 0 {
                        return Ok(true);
                    }
                    decoder.reuse_interm_chk(output);
                    return Ok(true);
                }
                decoder.decode_with_required_rows(output, required_rows);
                Ok(output.num_rows() >= required_rows)
            }
        }
    }
}

/// Go `selectRespError`, and the response iterator's own errors: what reading
/// a select result fails with.
#[must_use]
pub fn select_response_error(error: ResponseChannelError) -> StorageError {
    match error {
        // Go `selectRespError`: a `tidb_max_keys_read` stop is the error TiDB
        // raises itself; any other `SelectResponse` error is
        // `ClassTiKV.Synthesize`d. The iterator's own error is returned as is.
        ResponseChannelError::SelectResponse { code, .. }
            if code == i32::from(tidb_errno::errcode::ErrMaxKeysReadExceeded) =>
        {
            StorageError::Sql(tidb_terror::MysqlError::from_terror(
                &tidb_exeerrors::ERR_MAX_KEYS_READ_EXCEEDED.gen_with_stack_by_args(&[]),
            ))
        }
        ResponseChannelError::SelectResponse { code, message } => {
            StorageError::Sql(tidb_dbterror::ErrClass::synthesize_tikv(code as u16, message))
        }
        ResponseChannelError::Sql { code, message } => {
            StorageError::Sql(tidb_dbterror::ErrClass::response_iterator_error(code, message))
        }
        other => StorageError::Backend(other.to_string()),
    }
}

impl SelectResponseChannel {
    fn recycle_decoded(&mut self) {
        self.decoded = None;
    }

    fn decode_next_chunk(&mut self) -> Result<(), ResponseChannelError> {
        let Some(chunk) = self.chunks.get(self.next_chunk_index) else {
            return Ok(());
        };
        let decoded = decode_channel(self.raw_encode_type, chunk, &mut self.decoder)?;
        self.next_chunk_index += 1;
        self.decoded = Some(decoded);
        Ok(())
    }

    fn next_row(&mut self) -> Result<Option<SelectResultRow<Vec<Datum>>>, ResponseChannelError> {
        loop {
            if self.decoded.is_some() {
                if let Some(row) = self
                    .decoded
                    .as_mut()
                    .expect("decoded channel is present")
                    .next_row(
                        &mut self.decoder,
                        self.channel_index,
                        &self.field_types,
                        &self.time_zone,
                    )?
                {
                    return Ok(Some(row));
                }
                self.recycle_decoded();
            }
            if self.next_chunk_index == self.chunks.len() {
                return Ok(None);
            }
            self.decode_next_chunk()?;
        }
    }

    fn close(&mut self) {
        if let Some(decoded) = &mut self.decoded {
            decoded.close();
        }
        self.chunks.clear();
    }

    fn fill_chunk(
        &mut self,
        output: &mut DecodedChunk,
        required_rows: usize,
    ) -> Result<bool, ResponseChannelError> {
        loop {
            if self.decoded.is_some() {
                if self
                    .decoded
                    .as_mut()
                    .expect("decoded channel is present")
                    .fill_chunk(
                        &mut self.decoder,
                        output,
                        required_rows,
                        &self.field_types,
                        &self.time_zone,
                    )?
                {
                    return Ok(true);
                }
                self.recycle_decoded();
            }
            if self.next_chunk_index == self.chunks.len() {
                return Ok(false);
            }
            self.decode_next_chunk()?;
        }
    }
}

impl SelectResponseIter {
    /// Go `GetSelectResultConcurrency`: the workers the response's iterator
    /// reads with, `None` for one that is not a coprocessor's.
    #[must_use]
    pub fn cop_info(&self) -> Option<tidb_kv::CopInfo> {
        self.source.cop_info()
    }

    fn recycle_channel(&mut self, channel: SelectResponseChannel) {
        if let Some(reusable_chunk) = self.reusable_chunks.get_mut(channel.channel_index) {
            *reusable_chunk = Some(channel.decoder.into_intermediate_chunk());
        }
    }

    fn pop_last_channel(&mut self) {
        if let Some(channel) = self.channels.pop() {
            self.recycle_channel(channel);
        }
    }

    fn clear_channels(&mut self) {
        while let Some(channel) = self.channels.pop() {
            self.recycle_channel(channel);
        }
    }

    /// Go `distsql.Select`'s result over `response`, decoding rows of
    /// `final_field_types`.
    pub fn from_query_response(
        response: Box<dyn QueryResponse + Send>,
        final_field_types: Vec<FieldType>,
        intermediate_output_types: Vec<Vec<FieldType>>,
        time_zone: SessionTimeZone,
        warnings: WarningCollector,
        result_metadata: SelectResultMetadata,
    ) -> Self {
        Self {
            source: SelectResponseSource::Query(response),
            final_field_types: Arc::from(final_field_types),
            intermediate_output_types: intermediate_output_types
                .into_iter()
                .map(Arc::from)
                .collect(),
            time_zone,
            warnings,
            channels: Vec::new(),
            reusable_chunks: Vec::new(),
            result_metadata: Some(result_metadata),
            dist_sql_stats: None,
            stats: None,
            partial_count: 0,
            last_fetch: Duration::ZERO,
            total_fetch: Duration::ZERO,
            close_once: false,
            memory_tracker: None,
            closed: false,
            close_err: Ok(()),
        }
    }

    /// Returns the next decoded row or `None` after the response source closes.
    pub fn next_row(
        &mut self,
    ) -> Result<Option<SelectResultRow<Vec<Datum>>>, ResponseChannelError> {
        self.next_row_with_required_rows(1)
    }

    /// Returns the immutable field metadata owner for a decoded response
    /// channel. Go's `selectResult` retains this metadata across result
    /// batches; callers that keep a chunk-backed batch can therefore clone
    /// the `Arc` instead of materializing another `Vec<FieldType>`.
    #[must_use]
    pub fn field_types_shared_for_channel(&self, channel_index: usize) -> Option<Arc<[FieldType]>> {
        self.channels
            .iter()
            .find(|channel| channel.channel_index == channel_index)
            .map(|channel| Arc::clone(&channel.field_types))
            .or_else(|| {
                if channel_index == self.intermediate_output_types.len() {
                    Some(Arc::clone(&self.final_field_types))
                } else {
                    self.intermediate_output_types
                        .get(channel_index)
                        .map(Arc::clone)
                }
            })
    }

    /// Returns the next decoded row while forwarding the caller's remaining
    /// row budget to the raw response owner when another response must be
    /// pulled. A zero budget consumes nothing.
    pub fn next_row_with_required_rows(
        &mut self,
        required_rows: usize,
    ) -> Result<Option<SelectResultRow<Vec<Datum>>>, ResponseChannelError> {
        if required_rows == 0 {
            return Ok(None);
        }
        if self.closed {
            return Ok(None);
        }
        loop {
            while let Some(channel) = self.channels.last_mut() {
                match channel.next_row()? {
                    Some(row) => return Ok(Some(SelectResultRow::new(row.channel_index, row.row))),
                    None => {
                        self.pop_last_channel();
                    }
                }
            }

            match self.fetch_resp(required_rows)? {
                Fetched::Response => {}
                Fetched::Ended => return Ok(None),
                Fetched::Pending => return Err(ResponseChannelError::Pending),
            }
        }
    }

    /// Returns the next decoded response batch while preserving the same
    /// reverse channel priority and response lifecycle as [`Self::next_row`].
    /// TypeChunk responses can transfer their decoded chunk directly.
    /// TypeDefault responses append values to the output chunk in row order.
    pub fn next_chunk_with_required_rows(
        &mut self,
        required_rows: usize,
    ) -> Result<Option<SelectResultRow<DecodedChunk>>, ResponseChannelError> {
        self.next_chunk_reusing(required_rows, &mut None)
    }

    /// Go `selectResult.Next(ctx, chk)` / `readFromChunk`: decodes the next
    /// rows INTO the caller's `chk`, which keeps its own columns -- and so
    /// its capacity -- unless a response chunk holds more than 0.8 x
    /// `required_rows` rows, which `ReuseIntermChk` swaps in instead.
    /// Answers whether the response had rows left to decode.
    pub fn fill_chunk_with_required_rows(
        &mut self,
        required_rows: usize,
        chk: &mut DecodedChunk,
    ) -> Result<bool, ResponseChannelError> {
        chk.reset();
        let mut reuse = Some(std::mem::take(chk));
        let next = self.next_chunk_reusing(required_rows, &mut reuse);
        match next {
            Ok(Some(row)) => {
                *chk = row.row;
                Ok(true)
            }
            other => {
                *chk = reuse.take().expect("an unused caller chunk is handed back");
                other.map(|_| false)
            }
        }
    }

    /// [`Self::next_chunk_with_required_rows`], whose output is `reuse`'s
    /// chunk when there is one; that chunk goes back to `reuse` if it is left
    /// empty.
    fn next_chunk_reusing(
        &mut self,
        required_rows: usize,
        reuse: &mut Option<DecodedChunk>,
    ) -> Result<Option<SelectResultRow<DecodedChunk>>, ResponseChannelError> {
        if required_rows == 0 {
            return Ok(None);
        }
        if self.closed {
            return Ok(None);
        }
        let mut output: Option<SelectResultRow<DecodedChunk>> = None;
        let mut output_reused = false;
        match self.fill_output(required_rows, reuse, &mut output, &mut output_reused) {
            Ok(()) => Ok(output),
            Err(error) => {
                // Go's `chk` is the caller's whatever `Next` answers: an
                // error after decoded rows leaves them in it.
                if output_reused {
                    *reuse = output.map(|output| output.row);
                }
                Err(error)
            }
        }
    }

    /// [`Self::next_chunk_reusing`]'s fetch-and-decode loop: `output` is its
    /// answer, and holds `reuse`'s chunk while `output_reused`.
    fn fill_output(
        &mut self,
        required_rows: usize,
        reuse: &mut Option<DecodedChunk>,
        output: &mut Option<SelectResultRow<DecodedChunk>>,
        output_reused: &mut bool,
    ) -> Result<(), ResponseChannelError> {
        loop {
            while let Some(channel_index) =
                self.channels.last().map(|channel| channel.channel_index)
            {
                if output
                    .as_ref()
                    .is_some_and(|chunk| chunk.channel_index != channel_index)
                {
                    return Ok(());
                }
                let output_chunk = output.get_or_insert_with(|| {
                    let field_types = &self
                        .channels
                        .last()
                        .expect("the channel index was just read")
                        .field_types;
                    // No preallocated column data: the usual outcome below is
                    // Go's `ReuseIntermChk` swap, after which the decoder
                    // points these columns at the response payload and drops
                    // any buffer they came with (a `required_rows`-sized
                    // jemalloc extent per column, faulted in and freed per
                    // chunk); the append path grows its columns on demand.
                    let reused = reuse.take();
                    *output_reused = reused.is_some();
                    SelectResultRow::new(
                        channel_index,
                        reused.unwrap_or_else(|| DecodedChunk::new(field_types, 0, required_rows)),
                    )
                });
                let ready = self
                    .channels
                    .last_mut()
                    .expect("the channel index was just read")
                    .fill_chunk(&mut output_chunk.row, required_rows)?;
                if ready {
                    return Ok(());
                }
                self.pop_last_channel();
                let output_is_empty = output_chunk.row.num_rows() == 0;
                if output_is_empty {
                    let output = output.take();
                    if std::mem::take(output_reused) {
                        *reuse = output.map(|output| output.row);
                    }
                }
            }

            match self.fetch_resp(required_rows)? {
                Fetched::Response => {}
                Fetched::Ended => return Ok(()),
                Fetched::Pending => {
                    return output
                        .as_ref()
                        .map_or(Err(ResponseChannelError::Pending), |_| Ok(()))
                }
            }
        }
    }

    /// Go `selectResult.fetchRespWithIntermediateResults`: reads the next
    /// response into the channels. Its error is the statement's, and closes
    /// the select result.
    fn fetch_resp(&mut self, required_rows: usize) -> Result<Fetched, ResponseChannelError> {
        loop {
            let fetch_started = std::time::Instant::now();
            let fetched = self.source.next_event(required_rows);
            self.last_fetch = fetch_started.elapsed();
            self.total_fetch += self.last_fetch;
            let installed = match fetched {
                Ok(Some(ResponseChannelEvent::Result(bytes))) => self.install_encoded_response(bytes, None),
                Ok(Some(ResponseChannelEvent::ResultWithRuntime { result, runtime_stats })) => {
                    self.install_encoded_response(result, Some(&runtime_stats))
                }
                Ok(Some(ResponseChannelEvent::Warning(warning))) => {
                    append_warning(&self.warnings, warning);
                    continue;
                }
                Ok(Some(ResponseChannelEvent::Error(message))) => Err(ResponseChannelError::Source(message)),
                Ok(Some(ResponseChannelEvent::Closed)) => {
                    // The ended stream releases its response; `Close`
                    // registers the select result.
                    self.release_response_memory();
                    self.closed = true;
                    self.record_copr_cache_hit_ratio();
                    // The final round of fetch.
                    if let Some(metadata) = &self.result_metadata {
                        tidb_metrics::distsql::distsql_query(
                            metadata.label,
                            metadata.sql_type.unwrap_or_default(),
                            metadata.paging,
                        )
                        .observe(self.total_fetch.as_secs_f64());
                    }
                    return Ok(Fetched::Ended);
                }
                Ok(None) | Err(ResponseChannelError::Pending) => return Ok(Fetched::Pending),
                Err(error) => {
                    // The response beside the error (e.g.
                    // ErrMaxKeysReadExceeded) is not decoded, so it has no
                    // execution summaries for per-operator stats.
                    if let (Some(cop_stats), Some(ctx)) =
                        (self.source.take_failed_response_stats(), &self.dist_sql_stats)
                    {
                        ctx.merge_cop_exec_details(&cop_stats, self.last_fetch);
                        ctx.merge_read_pool_task_details(cop_stats.read_pool_task_details.as_ref());
                    }
                    Err(error)
                }
            };
            return match installed {
                Ok(()) => Ok(Fetched::Response),
                Err(error) => {
                    self.record_copr_cache_hit_ratio();
                    let _ = self.close();
                    Err(error)
                }
            };
        }
    }

    /// Go `fetchRespWithIntermediateResults`' deferred telemetry.
    fn record_copr_cache_hit_ratio(&self) {
        if let Some(ctx) = &self.dist_sql_stats {
            ctx.record_copr_cache_hit_ratio(self.stats.as_deref());
        }
    }

    /// Go `selectResult.close`: closes the underlying response source and
    /// drops pending decoded rows, once; every call answers that close's
    /// error (`closeErr`).
    ///
    /// # Errors
    /// The response's close error.
    pub fn close(&mut self) -> Result<(), ResponseChannelError> {
        // Go `closeOnce`: also a stream read to its end closes its response.
        if std::mem::replace(&mut self.close_once, true) {
            return self.close_err.clone();
        }
        for channel in &mut self.channels {
            channel.close();
        }
        self.channels.clear();
        self.close_err = self.source.close();
        self.report_select_result_close();
        // Go `closeImpl`: `memConsume(-respSize)`.
        self.release_response_memory();
        self.closed = true;
        self.close_err.clone()
    }

    /// Go `memConsume(-respSize)`: the response this select result held is
    /// released, by `closeImpl` or by the `fetchResp` that finds the stream
    /// ended.
    fn release_response_memory(&mut self) {
        if let Some((tracker, charged)) = self.memory_tracker.as_mut() {
            let _ = tracker.consume(-*charged);
            *charged = 0;
        }
    }

    /// The rest of Go `selectResult.closeImpl` once its response is closed.
    fn report_select_result_close(&mut self) {
        tidb_metrics::distsql::DISTSQL_PARTIAL_NUM.observe(self.partial_count as f64);
        let unconsumed = self.source.collect_unconsumed_cop_runtime_stats();
        let (Some(ctx), Some(metadata)) = (&self.dist_sql_stats, &self.result_metadata) else {
            return;
        };
        let source = &self.source;
        for mut cop_stats in unconsumed {
            cop_stats.resp_time = Duration::ZERO;
            let _ =
                ctx.update_cop_runtime_stats(metadata, &mut self.stats, &|| source.cop_info(), &cop_stats, None);
            ctx.merge_cop_exec_details(&cop_stats, Duration::ZERO);
            ctx.merge_read_pool_task_details(cop_stats.read_pool_task_details.as_ref());
        }
        let Some(root_plan_id) = metadata.root_plan_id.filter(|plan_id| *plan_id > 0) else {
            return;
        };
        let limiter_wait = source.limiter_wait_stats();
        if !limiter_wait.is_zero() {
            SelectResultRuntimeStats::get_or_create(&mut self.stats, metadata, &|| source.cop_info())
                .limiter_wait
                .merge(limiter_wait);
        }
        let Some(mut stats) = self.stats.take() else {
            return;
        };
        if let Some(info) = source.cop_info() {
            stats.build_task_duration = info.build_task_elapsed;
            let (batched, fallback) = (info.store_batched_num, info.store_batched_fallback_num);
            if batched != 0 || fallback != 0 {
                stats.store_batched_num = batched;
                stats.store_batched_fallback_num = fallback;
                tidb_metrics::telemetry::TELEMETRY_STORE_BATCHED_CNT.inc_by(batched as f64);
                tidb_metrics::telemetry::TELEMETRY_STORE_BATCHED_FALLBACK_CNT.inc_by(fallback as f64);
                tidb_metrics::telemetry::TELEMETRY_BATCHED_QUERY_TASK_CNT.inc_by(stats.cop_resp_count() as f64);
            }
        }
        stats.fetch_rsp_duration = self.total_fetch;
        ctx.runtime_stats_coll.register_stats(root_plan_id as i64, stats);
    }

    /// Returns whether close or natural source exhaustion has occurred.
    #[must_use]
    pub const fn is_closed(&self) -> bool {
        self.closed
    }

    /// Go `selectResult.stats`: what this select result recorded so far,
    /// which its close registers on the root plan.
    #[must_use]
    pub fn runtime_stats(&self) -> Option<&SelectResultRuntimeStats> {
        self.stats.as_deref()
    }

    /// Borrows source result metadata retained with this live iterator.
    #[must_use]
    pub const fn result_metadata(&self) -> Option<&SelectResultMetadata> {
        self.result_metadata.as_ref()
    }

    /// Binds the plans this select result reads for (Go
    /// `SelectWithRuntimeStats`' `copPlanIDs` and `rootPlanID`).
    #[must_use]
    pub fn with_result_metadata(mut self, metadata: SelectResultMetadata) -> Self {
        self.result_metadata = Some(metadata);
        self
    }

    /// Binds Go `selectResult.ctx`'s statistics, which record every response
    /// this select result reads.
    #[must_use]
    pub fn with_dist_sql_stats(mut self, stats: Option<Arc<DistSqlStats>>) -> Self {
        self.dist_sql_stats = stats;
        self
    }

    /// Appends a response to the still-open owned source.
    ///
    /// This is the synchronous producer seam until the concrete blocking TiKV
    /// transport owns this iterator. A pending read never closes this seam.
    pub fn push_response(
        &mut self,
        bytes: impl Into<prost::bytes::Bytes>,
    ) -> Result<(), ResponseChannelError> {
        self.source.push_result(bytes.into())
    }

    /// Marks the owned producer seam complete.
    pub fn finish_source(&mut self) -> Result<(), ResponseChannelError> {
        self.source.finish()
    }

    /// Go `selectResult.fetchResp` after the receive.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn install_encoded_response(
        &mut self,
        bytes: prost::bytes::Bytes,
        runtime_stats: Option<&ResponseRuntimeStats>,
    ) -> Result<(), ResponseChannelError> {
        // Go `fetchResp`: release the previous response, charge this one.
        if let Some((tracker, charged)) = self.memory_tracker.as_mut() {
            let size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
            let consumed = tracker.consume(size - *charged);
            *charged = size;
            // Go's `Consume` panics here: the read ends with that error.
            consumed.map_err(|stop| response_channel_error(stop.into()))?;
        }
        let response = decode_select_response(bytes)
            .map_err(|error| ResponseChannelError::Decode(error.to_string()))?;
        self.install_response(response, runtime_stats)
    }

    /// Go `kvReq.MemTracker` of the reader: each response this select result
    /// holds is charged to `tracker` until the next replaces it or Close.
    #[must_use]
    pub fn with_memory_tracker(mut self, tracker: Option<Arc<tidb_memory::Tracker>>) -> Self {
        self.memory_tracker = tracker.map(|tracker| (tracker, 0));
        self
    }

    /// Go `selectResult.updateCopRuntimeStats`.
    fn update_cop_runtime_stats(
        &mut self,
        cop_stats: &ResponseRuntimeStats,
        execution_summaries: Option<&[ExecutorExecutionSummary]>,
    ) -> Result<(), String> {
        let (Some(ctx), Some(metadata)) = (&self.dist_sql_stats, &self.result_metadata) else {
            return Ok(());
        };
        let source = &self.source;
        ctx.update_cop_runtime_stats(metadata, &mut self.stats, &|| source.cop_info(), cop_stats, execution_summaries)
    }

    fn install_response(
        &mut self,
        response: SelectResponse,
        response_runtime_stats: Option<&ResponseRuntimeStats>,
    ) -> Result<(), ResponseChannelError> {
        if let Some(error) = response.error.as_ref() {
            // An error response still carries the stats of the work done
            // before it. Its execution summaries may not match the cop plan,
            // so they are merged as unconsumed stats.
            if let Some(cop_stats) = response_runtime_stats {
                let _ = self.update_cop_runtime_stats(cop_stats, None);
                if let Some(ctx) = &self.dist_sql_stats {
                    ctx.merge_cop_exec_details(cop_stats, self.last_fetch);
                }
            }
            return Err(ResponseChannelError::SelectResponse {
                code: error.code.unwrap_or_default(),
                message: error.msg.clone().unwrap_or_default(),
            });
        }
        if response.intermediate_outputs.len() != self.intermediate_output_types.len() {
            return Err(ResponseChannelError::IntermediateOutputCount {
                expected: self.intermediate_output_types.len(),
                actual: response.intermediate_outputs.len(),
            });
        }
        for warning in &response.warnings {
            self.warnings.append_tikv_warning(
                warning.code.unwrap_or_default(),
                warning.msg.clone().unwrap_or_default(),
            );
        }
        // Go `selectResult.fetchResp`: an MPP gather whose coordinator does
        // not report directly streams its TiFlash summaries here.
        if let (Some(false), Some(ctx), Some(metadata)) = (
            self.source.reports_execution_summaries_directly(),
            &self.dist_sql_stats,
            &self.result_metadata,
        ) {
            let plan_ids: Vec<i64> = metadata.cop_plan_ids.iter().map(|&plan_id| plan_id as i64).collect();
            ctx.runtime_stats_coll.record_tiflash_execution_summaries(&plan_ids, &response.execution_summaries);
        }
        self.partial_count += 1;
        if let Some(cop_stats) = response_runtime_stats {
            self.update_cop_runtime_stats(cop_stats, Some(&response.execution_summaries))
                .map_err(ResponseChannelError::Source)?;
            if let Some(ctx) = &self.dist_sql_stats {
                ctx.merge_cop_exec_details(cop_stats, self.last_fetch);
                ctx.merge_read_pool_task_details(cop_stats.read_pool_task_details.as_ref());
            }
        }

        if self.intermediate_output_types.is_empty() && self.channels.len() == 1 {
            let channel = &mut self.channels[0];
            channel.raw_encode_type = response.encode_type;
            channel.chunks = response.chunks;
            channel.next_chunk_index = 0;
            channel.decoded = None;
            if !channel.chunks.is_empty() {
                self.record_copr_cache_hit_ratio();
            }
            return Ok(());
        }

        self.clear_channels();
        let channel_count = self.intermediate_output_types.len() + 1;
        if self.reusable_chunks.len() != channel_count {
            self.reusable_chunks.resize_with(channel_count, || None);
        }
        for (channel_index, output) in response.intermediate_outputs.into_iter().enumerate() {
            let field_types = Arc::clone(&self.intermediate_output_types[channel_index]);
            let reusable_chunk = self.reusable_chunks[channel_index].take();
            self.channels.push(SelectResponseChannel {
                channel_index,
                raw_encode_type: output.encode_type,
                chunks: output.chunks,
                field_types: Arc::clone(&field_types),
                decoder: response_decoder(reusable_chunk, field_types),
                time_zone: self.time_zone.clone(),
                next_chunk_index: 0,
                decoded: None,
            });
        }
        let final_field_types = Arc::clone(&self.final_field_types);
        let reusable_chunk = self
            .reusable_chunks
            .get_mut(self.intermediate_output_types.len())
            .and_then(Option::take);
        self.channels.push(SelectResponseChannel {
            channel_index: self.intermediate_output_types.len(),
            raw_encode_type: response.encode_type,
            chunks: response.chunks,
            field_types: Arc::clone(&final_field_types),
            decoder: response_decoder(reusable_chunk, final_field_types),
            time_zone: self.time_zone.clone(),
            next_chunk_index: 0,
            decoded: None,
        });
        if self.channels.iter().any(|channel| !channel.chunks.is_empty()) {
            self.record_copr_cache_hit_ratio();
        }
        Ok(())
    }
}

/// Go `chunk.NewDecoder(chunk.NewChunkWithCapacity(fieldTypes, 0), fieldTypes)`,
/// or the decoder over the intermediate chunk a previous response left.
fn response_decoder(reusable_chunk: Option<DecodedChunk>, field_types: Arc<[FieldType]>) -> ChunkDecoder {
    let intermediate = reusable_chunk.unwrap_or_else(|| DecodedChunk::new_empty_chunk(&field_types));
    ChunkDecoder::with_codec(intermediate, ChunkCodec::new_shared(field_types))
}

fn decode_channel(
    raw_encode_type: Option<i32>,
    chunk: &ResponseChunk,
    decoder: &mut ChunkDecoder,
) -> Result<DecodedChannel, ResponseChannelError> {
    let raw_encode_type = raw_encode_type.unwrap_or(EncodeType::TypeDefault as i32);
    let encode_type = EncodeType::try_from(raw_encode_type).map_err(|_| {
        ResponseChannelError::RowDecode(format!("invalid tipb encode type {raw_encode_type}"))
    })?;
    let Some(rows_data) = chunk.rows_data.as_ref().filter(|data| !data.is_empty()) else {
        return Ok(DecodedChannel::Rows(VecDeque::new()));
    };
    decode_chunk(chunk, encode_type).map_err(map_chunk_error)?;
    match encode_type {
        EncodeType::TypeDefault => Ok(DecodedChannel::DefaultRows {
            bytes: rows_data.clone(),
            decoder: ChunkValueDecoder::default(),
        }),
        EncodeType::TypeChunk => {
            // Go `respChunkDecoder.Reset`: the columns share the response
            // payload (`decodeColumn`).
            decoder
                .try_reset_bytes(rows_data)
                .map_err(|error| ResponseChannelError::RowDecode(error.to_string()))?;
            Ok(DecodedChannel::TypeChunk { rows: None })
        }
        EncodeType::TypeChBlock => Err(ResponseChannelError::RowDecode(
            "TypeCHBlock row materialization is not implemented".to_owned(),
        )),
    }
}

fn append_warning(collector: &WarningCollector, warning: Warning) {
    collector.append_owned_warning(warning);
}

fn map_chunk_error(error: ChunkDecodeError) -> ResponseChannelError {
    ResponseChannelError::RowDecode(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::FieldTypeCode;

    fn decoder_over(fields: &[FieldType], source: &DecodedChunk) -> ChunkDecoder {
        let image = prost::bytes::Bytes::from(ChunkCodec::new(fields.to_vec()).encode(source));
        let mut decoder = response_decoder(None, Arc::from(fields.to_vec()));
        decoder.try_reset_bytes(&image).expect("decode response image");
        decoder
    }

    /// Go `pkg/util/chunk/codec.go::ReuseIntermChk` swaps an empty caller
    /// chunk with the decoder's sufficiently large intermediate chunk, so the
    /// decoded rows transfer without copying and the caller's columns become
    /// the intermediate chunk the next response decodes into.
    #[test]
    fn typed_chunk_large_result_reuses_the_empty_output_chunk() {
        let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
        let mut source = DecodedChunk::new_chunk_with_capacity(&fields, 2);
        source.append_int64(0, 11);
        source.append_int64(0, 22);
        let mut decoder = decoder_over(&fields, &source);
        let mut decoded = DecodedChannel::TypeChunk { rows: None };
        let mut output = DecodedChunk::new_chunk_with_capacity(&fields, 1);

        assert!(decoded
            .fill_chunk(&mut decoder, &mut output, 1, &fields, &SessionTimeZone::Local)
            .expect("fill chunk"));
        assert_eq!(output.num_rows(), 2);
        assert_eq!(
            output.get_row(0).get_datum(0, &fields[0]),
            Datum::new_int(11)
        );
        assert_eq!(
            output.get_row(1).get_datum(0, &fields[0]),
            Datum::new_int(22)
        );
        assert!(decoder.is_finished());
        assert_eq!(output.capacity(), 1);
        assert_eq!(decoder.into_intermediate_chunk().num_rows(), 0);
    }

    /// Go `selectResult.readFromChunk` appends a small response through
    /// `Decoder.Decode`, which rounds the rows it takes up to a multiple of
    /// eight: a chunk holding 8 of its 10 required rows takes all 5 rows of
    /// the next response, ending at 13.
    #[test]
    fn typed_chunk_appends_rounded_up_rows_like_go_decode() {
        let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
        let response = |rows: i64| {
            let mut source = DecodedChunk::new_chunk_with_capacity(&fields, rows as usize);
            for value in 0..rows {
                source.append_int64(0, value);
            }
            source
        };
        let mut output = DecodedChunk::new(&fields, 0, 10);
        let mut decoder = decoder_over(&fields, &response(8));
        let mut decoded = DecodedChannel::TypeChunk { rows: None };
        assert!(!decoded
            .fill_chunk(&mut decoder, &mut output, 10, &fields, &SessionTimeZone::Local)
            .expect("fill chunk"));
        assert_eq!(output.num_rows(), 8);
        assert!(!decoded
            .fill_chunk(&mut decoder, &mut output, 10, &fields, &SessionTimeZone::Local)
            .expect("fill chunk"));

        let image = prost::bytes::Bytes::from(ChunkCodec::new(fields.clone()).encode(&response(5)));
        decoder.try_reset_bytes(&image).expect("decode response image");
        assert!(decoded
            .fill_chunk(&mut decoder, &mut output, 10, &fields, &SessionTimeZone::Local)
            .expect("fill chunk"));
        assert_eq!(output.num_rows(), 13);
        assert!(decoder.is_finished());
    }

    /// Go `Decoder.Decode` appends a response's offsets and null bitmap with
    /// one `append` each: four VARCHAR rows decoded into Go's capacity-0
    /// HashAgg input chunk (`chunk.New(fields, 0, maxChunkSize)`) grow it
    /// from 240 to 336 bytes (offsets 5/6, data 7/8, bitmap 1/8), as the Go
    /// probe of `b, count(a) ... GROUP BY b` measured.
    #[test]
    fn typed_chunk_decode_grows_columns_like_go_append() {
        let fields = vec![
            FieldType::new(FieldTypeCode::LongLong),
            FieldType::new(FieldTypeCode::Varchar),
        ];
        let mut source = DecodedChunk::new_chunk_with_capacity(&fields, 4);
        for (count, value) in [(1, "x"), (1, "yy"), (1, "zzz"), (1, "w")] {
            source.append_int64(0, count);
            source.append_string(1, value);
        }
        let mut decoder = decoder_over(&fields, &source);
        let mut decoded = DecodedChannel::TypeChunk { rows: None };
        let mut output = DecodedChunk::new(&fields, 0, 1024);
        assert_eq!(output.memory_usage(), 240);

        assert!(!decoded
            .fill_chunk(&mut decoder, &mut output, 1024, &fields, &SessionTimeZone::Local)
            .expect("fill chunk"));
        assert_eq!(output.num_rows(), 4);
        assert_eq!(output.memory_usage(), 336);
    }

    /// Go `selectRespError`: TiKV stopping at `tidb_max_keys_read` is TiDB's
    /// own error, whatever TiKV calls it; another code keeps TiKV's text.
    #[test]
    fn a_stores_key_limit_stop_is_tidbs_own_error() {
        let answer = |code| {
            let message = "keys read limit".to_owned();
            match select_response_error(ResponseChannelError::SelectResponse { code, message }) {
                StorageError::Sql(error) => (error.code, error.message.to_string()),
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(answer(8274), (8274, "tidb_max_keys_read limit exceeded".to_owned()));
        assert_eq!(answer(1690), (1690, "keys read limit".to_owned()));
    }
}
