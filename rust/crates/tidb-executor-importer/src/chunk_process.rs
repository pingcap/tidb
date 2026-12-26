//! Go `pkg/executor/importer/chunk_process.go` and `engine_process.go`:
//! a chunk's rows read, encoded into KV pairs and delivered to the data and
//! index engine writers, with the chunk's KV checksums.
//!
//! As in Go, encoding and delivery run concurrently, joined by a bounded
//! queue of `maxKVQueueSize` batches.

use std::time::{Duration, Instant};

use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_goruntime::sync::RwLock;
use tidb_goruntime::chan::{Receiver, Sender, bounded};
use tidb_goruntime::select_biased;
use tidb_datatype::Datum;
use tidb_gocontext::Context;
use tidb_lightning_backend::EngineWriter;
use tidb_lightning_metric::Common;
use tidb_lightning_mydump::{CsvError, Parser};
use tidb_lightning_verification::{KvGroupChecksum, KvPair};
use tidb_log::{Field, Logger, Value};

use super::kv_encode::TableKVEncoder;

/// Go `maxKVQueueSize`.
const MAX_KV_QUEUE_SIZE: usize = 32;
/// Go `DefaultMinDeliverBytes`.
pub const DEFAULT_MIN_DELIVER_BYTES: u64 = 96 * 1024;
/// Go `DefaultMinDeliverRowCnt`.
pub const DEFAULT_MIN_DELIVER_ROW_CNT: usize = 4096;

/// Go `Chunk`: one region of a data file, as a subtask carries it.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Chunk {
    /// Go `Path`.
    pub path: String,
    /// Go `FileSize`.
    pub file_size: i64,
    /// Go `Offset`.
    pub offset: i64,
    /// Go `EndOffset`.
    pub end_offset: i64,
    /// Go `PrevRowIDMax`.
    #[serde(rename = "PrevRowIDMax")]
    pub prev_row_id_max: i64,
    /// Go `RowIDMax`.
    #[serde(rename = "RowIDMax")]
    pub row_id_max: i64,
    /// Go `Type`, a `mydump.SourceType`.
    pub r#type: i32,
    /// Go `Compression`, a `mydump.Compression`.
    pub compression: i32,
    /// Go `Timestamp`.
    pub timestamp: i64,
    /// Go `ParquetMeta`.
    pub parquet_meta: tidb_lightning_mydump::ParquetFileMeta,
}

impl Chunk {
    /// Go `GetKey`.
    #[must_use]
    pub fn get_key(&self) -> String {
        format!("{}:{}", self.path, self.offset)
    }

    /// Go `GetSize`: a Parquet chunk's size is its file's.
    #[must_use]
    pub fn get_size(&self) -> i64 {
        if self.r#type == tidb_lightning_mydump::SourceType::Parquet as i32 {
            return self.file_size;
        }
        self.end_offset - self.offset
    }
}

/// A chunk failure: Go's error value, its chain kept (`errors.Annotatef`
/// over `ErrEncodeKV.Wrap(cause)`), so the DXF task error keeps the outer
/// error code and `common.IsRetryableError` sees the cause.
#[derive(Clone, Debug)]
pub struct ChunkError(pub std::sync::Arc<dyn std::error::Error + Send + Sync>);

/// A Go error without a code (`errors.New`).
#[derive(Debug)]
struct TextError(String);

impl std::fmt::Display for TextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TextError {}

impl From<String> for ChunkError {
    fn from(text: String) -> Self {
        Self(std::sync::Arc::new(TextError(text)))
    }
}

impl From<tidb_driver_error::ExecError> for ChunkError {
    /// Go `util.GetRecoverError`'s error.
    fn from(error: tidb_driver_error::ExecError) -> Self {
        match error {
            tidb_driver_error::ExecError::Internal(text) => text.into_owned().into(),
            error => Self(std::sync::Arc::new(tidb_driver_error::DriverError::Exec(error).to_mysql_error())),
        }
    }
}

impl std::fmt::Display for ChunkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Go `common.ErrEncodeKV.Wrap(err).GenWithStackByArgs(file, offset)`.
pub(crate) fn encode_kv_error(
    cause: std::sync::Arc<dyn std::error::Error + Send + Sync>,
    file: &str,
    offset: i64,
) -> tidb_terror::TerrorError {
    tidb_lightning_common::errors::ERR_ENCODE_KV.wrap(cause).gen_with_stack_by_args(&[file.into(), offset.into()])
}

/// Go `encodeReaderFn`: the next row, or `None` when the chunk is done.
pub trait EncodeReader: Send {
    /// Reads the next row.
    fn read_row(&mut self, ctx: &Context) -> Result<Option<(Vec<Datum>, i64, i64, i64)>, ChunkError>;
}

/// Go `parserEncodeReader`: rows of a file chunk up to `end_offset`.
pub struct ParserEncodeReader<'a> {
    /// Go `parser`.
    pub parser: &'a mut (dyn Parser + Send),
    /// Go `endOffset`.
    pub end_offset: i64,
    /// Go `filename`: the chunk key errors name.
    pub filename: String,
}

impl EncodeReader for ParserEncodeReader<'_> {
    fn read_row(&mut self, _ctx: &Context) -> Result<Option<(Vec<Datum>, i64, i64, i64)>, ChunkError> {
        let (read_pos, _) = self.parser.pos();
        if read_pos >= self.end_offset {
            return Ok(None);
        }
        let result = self.parser.read_row();
        let curr_offset = self.parser.scanned_pos().unwrap_or(0);
        match result {
            Ok(()) => {}
            Err(CsvError::Eof) => return Ok(None),
            Err(e) => {
                let cause = std::sync::Arc::new(TextError(e.to_string()));
                return Err(ChunkError(std::sync::Arc::new(encode_kv_error(cause, &self.filename, read_pos))));
            }
        }
        let last = self.parser.last_row();
        Ok(Some((last.row.clone(), last.row_id, curr_offset, read_pos)))
    }
}

/// Go `QueryChunk`: a batch of rows a query source produced.
#[derive(Clone, Debug)]
pub struct QueryChunk {
    /// Go `Rows`.
    pub rows: Vec<Vec<Datum>>,
    /// Go `RowIDOffset`.
    pub row_id_offset: i64,
}

/// Go `queryChunkEncodeReader`. Every worker of an import reads the same
/// channel.
pub struct QueryChunkEncodeReader {
    /// Go `chunkCh`.
    pub chunk_ch: Receiver<QueryChunk>,
    rows: std::vec::IntoIter<Vec<Datum>>,
    row_id: i64,
}

impl QueryChunkEncodeReader {
    /// Go `queryRowEncodeReader`.
    #[must_use]
    pub fn new(chunk_ch: Receiver<QueryChunk>) -> Self {
        Self { chunk_ch, rows: std::vec::IntoIter::default(), row_id: 0 }
    }
}

impl EncodeReader for QueryChunkEncodeReader {
    fn read_row(&mut self, ctx: &Context) -> Result<Option<(Vec<Datum>, i64, i64, i64)>, ChunkError> {
        loop {
            if let Some(row) = self.rows.next() {
                self.row_id += 1;
                return Ok(Some((row, self.row_id, -1, -1)));
            }
            let done = ctx.done();
            select_biased! {
                recv(done) -> _ => return Err(context_error(ctx)),
                recv(self.chunk_ch) -> chunk => match chunk {
                    Ok(chunk) => {
                        self.rows = chunk.rows.into_iter();
                        self.row_id = chunk.row_id_offset;
                    }
                    Err(_) => return Ok(None),
                },
            }
        }
    }
}

/// Go `encodedKVGroupBatch`.
pub struct EncodedKvGroupBatch {
    /// Go `dataKVs`.
    pub data_kvs: Vec<KvPair>,
    /// Index ID to its pairs, in index ID order.
    pub index_kvs: std::collections::BTreeMap<i64, Vec<KvPair>>,
    /// Go `groupChecksum`.
    pub group_checksum: KvGroupChecksum,
}

impl EncodedKvGroupBatch {
    pub(crate) fn new(keyspace: &[u8], count: usize) -> Self {
        Self {
            data_kvs: Vec::with_capacity(count),
            index_kvs: std::collections::BTreeMap::new(),
            group_checksum: KvGroupChecksum::with_keyspace(keyspace),
        }
    }

    /// Go `add`.
    pub(crate) fn add(&mut self, kvs: tidb_lightning_backend_kv::Pairs) -> Result<i64, String> {
        let mut kv_bytes = 0;
        for pair in kvs.pairs {
            kv_bytes += (pair.key.len() + pair.val.len()) as i64;
            if tidb_tablecodec::is_record_key(&pair.key) {
                self.group_checksum.update_one_data_kv(&pair);
                self.data_kvs.push(pair);
            } else {
                let index_id = tidb_tablecodec::table_key::decode_index_id(&pair.key).map_err(|e| format!("{e:?}"))?;
                self.group_checksum.update_one_index_kv(index_id, &pair);
                self.index_kvs.entry(index_id).or_default().push(pair);
            }
        }
        Ok(kv_bytes)
    }
}

/// Go `chunkEncoder`: encodes the rows its reader reads and sends the KVs to
/// the deliver loop.
pub struct ChunkEncoder<'a> {
    /// Go `readFn`.
    reader: Box<dyn EncodeReader + 'a>,
    /// Go `offset`: the chunk's start offset, moved on while encoding (-1 for
    /// a query source).
    offset: i64,
    /// Go `collector`.
    collector: Option<&'a dyn tidb_dxf_execute::Collector>,
    /// Go `chunkName`.
    chunk_name: String,
    /// Go `encoder`.
    encoder: &'a mut TableKVEncoder,
    /// Go `keyspace`.
    keyspace: &'a [u8],
    /// Go `minDeliverBytes`.
    pub min_deliver_bytes: u64,
    /// Go `minDeliverRowCnt`.
    pub min_deliver_row_cnt: usize,
    /// Go `readTotalDur`.
    read_total_dur: Duration,
    /// Go `encodeTotalDur`.
    encode_total_dur: Duration,
    /// Go `groupChecksum`.
    group_checksum: KvGroupChecksum,
}

impl<'a> ChunkEncoder<'a> {
    /// Go `newChunkEncoder`.
    fn new(
        chunk_name: String,
        reader: Box<dyn EncodeReader + 'a>,
        offset: i64,
        collector: Option<&'a dyn tidb_dxf_execute::Collector>,
        encoder: &'a mut TableKVEncoder,
        keyspace: &'a [u8],
    ) -> Self {
        Self {
            reader,
            offset,
            collector,
            chunk_name,
            encoder,
            keyspace,
            min_deliver_bytes: DEFAULT_MIN_DELIVER_BYTES,
            min_deliver_row_cnt: DEFAULT_MIN_DELIVER_ROW_CNT,
            read_total_dur: Duration::ZERO,
            encode_total_dur: Duration::ZERO,
            group_checksum: KvGroupChecksum::with_keyspace(keyspace),
        }
    }

    /// Go `chunkEncoder.encodeLoop`.
    fn encode_loop(&mut self, ctx: &Context, tx: &Sender<EncodedKvGroupBatch>) -> Result<(), ChunkError> {
        let metrics = tidb_lightning_metric::get_common_metric(ctx);
        let mut batch = RowBatch::with_capacity(self.min_deliver_row_cnt);
        let mut row_number = 0usize;
        loop {
            let read_dur_start = Instant::now();
            let Some((row, row_id, end_offset, start_pos)) = self.reader.read_row(ctx)? else { break };
            row_number += 1;
            batch.read_dur += read_dur_start.elapsed();

            let encode_dur_start = Instant::now();
            let kvs = self.encoder.encode(&row, row_id);
            batch.curr_offset = end_offset;
            let kvs = kvs.map_err(|e| {
                let cause: std::sync::Arc<dyn std::error::Error + Send + Sync> = match e {
                    tidb_lightning_backend_kv::EncodeError::Terror(e) => std::sync::Arc::new(e),
                    other => std::sync::Arc::new(TextError(other.to_string())),
                };
                let wrapped = encode_kv_error(cause, &self.chunk_name, start_pos);
                ChunkError(std::sync::Arc::new(tidb_terror::annotate(
                    std::sync::Arc::new(wrapped),
                    format!("when encoding {row_number}-th data row in this chunk"),
                )))
            })?;
            batch.encode_dur += encode_dur_start.elapsed();

            batch.byte_size += tidb_lightning_backend_encode::Row::size(&kvs);
            batch.rows.push(kvs);
            if batch.byte_size >= self.min_deliver_bytes || batch.rows.len() >= self.min_deliver_row_cnt {
                self.record_send_reset(ctx, metrics.as_deref(), tx, &mut batch)?;
            }
        }
        self.record_send_reset(ctx, metrics.as_deref(), tx, &mut batch)
    }

    /// Go `encodeLoop`'s `recordSendReset`.
    fn record_send_reset(
        &mut self,
        ctx: &Context,
        metrics: Option<&Common>,
        tx: &Sender<EncodedKvGroupBatch>,
        batch: &mut RowBatch,
    ) -> Result<(), ChunkError> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        let mut delta = 0;
        if batch.curr_offset >= 0 {
            delta = batch.curr_offset - self.offset;
            self.offset = batch.curr_offset;
            if let Some(metrics) = metrics {
                // With split_file this may exceed the source file's size: the
                // offset is the reader's, which buffers, not the parser's.
                metrics.bytes_counter.with_label_values(&[tidb_lightning_metric::STATE_RESTORED]).inc_by(delta as f64);
            }
        }
        if let Some(c) = self.collector {
            c.accepted(delta);
        }
        let row_count = batch.rows.len();
        if let Some(metrics) = metrics {
            metrics.row_encode_seconds_histogram.observe(batch.encode_dur.as_secs_f64());
            metrics.row_read_seconds_histogram.observe(batch.read_dur.as_secs_f64());
            // The table name does not matter here: these metrics have a
            // task-id label.
            metrics.rows_counter.with_label_values(&[tidb_lightning_metric::STATE_RESTORED, ""]).inc_by(row_count as f64);
        }
        self.encode_total_dur += std::mem::take(&mut batch.encode_dur);
        self.read_total_dur += std::mem::take(&mut batch.read_dur);
        let mut kv_group_batch = EncodedKvGroupBatch::new(self.keyspace, row_count);
        let mut total_kv_bytes = 0;
        for kvs in batch.rows.drain(..) {
            total_kv_bytes += kv_group_batch.add(kvs)?;
        }
        batch.byte_size = 0;
        self.group_checksum.add(&kv_group_batch.group_checksum);
        send_encoded_data(ctx, tx, kv_group_batch)?;
        if let Some(c) = self.collector {
            c.processed(total_kv_bytes, row_count as i64);
        }
        Ok(())
    }

    /// Go `chunkEncoder.summaryFields`.
    fn summary_fields(&self) -> [Field; 3] {
        [
            Field::new("readDur", Value::Duration(self.read_total_dur.as_nanos() as i64)),
            Field::new("encodeDur", Value::Duration(self.encode_total_dur.as_nanos() as i64)),
            Field::new("checksum", self.group_checksum.merged_checksum().marshal_log_object()),
        ]
    }
}

/// Go `encodeLoop`'s state of the rows encoded since the last delivery.
struct RowBatch {
    rows: Vec<tidb_lightning_backend_kv::Pairs>,
    byte_size: u64,
    curr_offset: i64,
    read_dur: Duration,
    encode_dur: Duration,
}

impl RowBatch {
    fn with_capacity(rows: usize) -> Self {
        Self {
            rows: Vec::with_capacity(rows),
            byte_size: 0,
            curr_offset: 0,
            read_dur: Duration::ZERO,
            encode_dur: Duration::ZERO,
        }
    }
}

/// Go `baseChunkProcessor`: a chunk's rows encoded and delivered to the two
/// writers.
pub struct ChunkProcessor<'a> {
    /// Go `sourceType`.
    source_type: &'static str,
    /// Go `enc`.
    pub enc: ChunkEncoder<'a>,
    /// Go `deliver`.
    deliver: DataDeliver<'a>,
    /// Go `logger`.
    logger: Logger,
}

/// What a chunk processor delivers through: Go's `logger`, `diskQuotaLock`,
/// `dataWriter` and `indexWriter` parameters.
pub struct DeliverTo<'a> {
    /// Go `logger`.
    pub logger: &'a Logger,
    /// Go `diskQuotaLock`: held for reading around each delivery, so that the
    /// disk quota check can stop all writes.
    pub disk_quota_lock: &'a RwLock<()>,
    /// Go `dataWriter`.
    pub data_writer: &'a mut dyn EngineWriter,
    /// Go `indexWriter`.
    pub index_writer: &'a mut dyn EngineWriter,
}

impl<'a> DeliverTo<'a> {
    fn deliver(self, logger: &Logger) -> DataDeliver<'a> {
        DataDeliver {
            logger: logger.clone(),
            disk_quota_lock: self.disk_quota_lock,
            data_writer: self.data_writer,
            index_writer: self.index_writer,
            deliver_total_dur: Duration::ZERO,
        }
    }
}

impl<'a> ChunkProcessor<'a> {
    /// Go `NewFileChunkProcessor`.
    pub fn new_file(
        parser: &'a mut (dyn Parser + Send),
        encoder: &'a mut TableKVEncoder,
        keyspace: &'a [u8],
        chunk: &Chunk,
        to: DeliverTo<'a>,
        collector: Option<&'a dyn tidb_dxf_execute::Collector>,
    ) -> Self {
        let key = chunk.get_key();
        let logger =
            to.logger.with_fields(&[Field::string("key", &key), Field::new("chunkSize", Value::I64(chunk.get_size()))]);
        let reader = ParserEncodeReader { parser, end_offset: chunk.end_offset, filename: key.clone() };
        Self {
            source_type: "file",
            enc: ChunkEncoder::new(key, Box::new(reader), chunk.offset, collector, encoder, keyspace),
            deliver: to.deliver(&logger),
            logger,
        }
    }

    /// Go `newQueryChunkProcessor`.
    pub fn new_query(
        chunk_ch: Receiver<QueryChunk>,
        encoder: &'a mut TableKVEncoder,
        keyspace: &'a [u8],
        to: DeliverTo<'a>,
        collector: Option<&'a dyn tidb_dxf_execute::Collector>,
    ) -> Self {
        let chunk_name = "import-from-select";
        let logger = to.logger.with_fields(&[Field::string("key", chunk_name)]);
        let reader = QueryChunkEncodeReader::new(chunk_ch);
        Self {
            source_type: "query",
            enc: ChunkEncoder::new(chunk_name.to_owned(), Box::new(reader), -1, collector, encoder, keyspace),
            deliver: to.deliver(&logger),
            logger,
        }
    }

    /// Go `baseChunkProcessor.Process`: the chunk's KV checksum is added to
    /// `group_checksum`.
    pub fn process(mut self, ctx: &Context, group_checksum: &mut KvGroupChecksum) -> Result<(), ChunkError> {
        let task = tidb_lightning_log::begin_logutil_task(self.logger.clone(), "process chunk");
        let (group, group_ctx) = ErrorGroupWithRecover::with_ctx(ctx, ChunkError::from);
        let (tx, rx) = bounded(MAX_KV_QUEUE_SIZE);
        let (enc, deliver) = (&mut self.enc, &mut self.deliver);
        tidb_goruntime::thread::scope(|scope| {
            let (group, group_ctx) = (&group, &group_ctx);
            scope.spawn(move || group.run(|| deliver.deliver_loop(group_ctx, &rx)));
            // Go `defer p.deliver.encodeDone()`: the loop's end closes the queue.
            group.run(move || enc.encode_loop(group_ctx, &tx));
        });
        let result = group.wait();
        group_checksum.add(&self.enc.group_checksum);

        let mut log_fields = self.enc.summary_fields().to_vec();
        log_fields.push(Field::new("deliverDur", Value::Duration(self.deliver.deliver_total_dur.as_nanos() as i64)));
        log_fields.push(Field::string("type", self.source_type));
        let err = result.as_ref().err().map(|e| e.0.as_ref() as &(dyn std::error::Error + 'static));
        task.end(tidb_log::Level::Error, err, &log_fields);
        if let (Some(metrics), Ok(())) = (tidb_lightning_metric::get_common_metric(ctx), &result) {
            metrics.chunk_counter.with_label_values(&[tidb_lightning_metric::CHUNK_STATE_FINISHED]).inc();
        }
        result
    }
}

/// Go `dataDeliver.sendEncodedData`.
fn send_encoded_data(ctx: &Context, tx: &Sender<EncodedKvGroupBatch>, batch: EncodedKvGroupBatch) -> Result<(), ChunkError> {
    let done = ctx.done();
    select_biased! {
        recv(done) -> _ => Err(context_error(ctx)),
        // The deliver loop is gone: its failure is the group's error.
        send(tx, batch) -> result => result.map_err(|_| {
            ctx.err().map_or_else(|| "deliver loop stopped".to_owned().into(), |e| ChunkError(std::sync::Arc::new(e)))
        }),
    }
}

/// Go `ctx.Err()` of a context that is done.
fn context_error(ctx: &Context) -> ChunkError {
    ChunkError(std::sync::Arc::new(ctx.err().expect("the context signalled cancellation")))
}

/// Go `dataDeliver`.
struct DataDeliver<'a> {
    logger: Logger,
    disk_quota_lock: &'a RwLock<()>,
    data_writer: &'a mut dyn EngineWriter,
    index_writer: &'a mut dyn EngineWriter,
    deliver_total_dur: Duration,
}

impl DataDeliver<'_> {
    /// Go `dataDeliver.deliverLoop`.
    fn deliver_loop(&mut self, ctx: &Context, rx: &Receiver<EncodedKvGroupBatch>) -> Result<(), ChunkError> {
        let metrics = tidb_lightning_metric::get_common_metric(ctx);
        let done = ctx.done();
        loop {
            let batch = select_biased! {
                recv(done) -> _ => return Err(context_error(ctx)),
                recv(rx) -> batch => match batch {
                    Ok(batch) => batch,
                    Err(_) => return Ok(()),
                },
            };
            let _quota = self.disk_quota_lock.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            let start = Instant::now();
            self.data_writer
                .append_rows(ctx, &[], tidb_lightning_backend::Rows::Pairs(batch.data_kvs))
                .map_err(|e| self.write_error("write to data engine failed", e))?;
            self.index_writer
                .append_rows(ctx, &[], tidb_lightning_backend::Rows::Grouped(batch.index_kvs))
                .map_err(|e| self.write_error("write to index engine failed", e))?;
            let deliver_dur = start.elapsed();
            self.deliver_total_dur += deliver_dur;
            if let Some(metrics) = &metrics {
                use tidb_lightning_metric::{BLOCK_DELIVER_KIND_DATA as DATA, BLOCK_DELIVER_KIND_INDEX as INDEX};
                metrics.block_deliver_seconds_histogram.observe(deliver_dur.as_secs_f64());
                let (data_size, index_size) = batch.group_checksum.data_and_index_sum_size();
                let (data_kv_cnt, index_kv_cnt) = batch.group_checksum.data_and_index_sum_kvs();
                let (bytes, pairs) = (&metrics.block_deliver_bytes_histogram, &metrics.block_deliver_kv_pairs_histogram);
                bytes.with_label_values(&[DATA]).observe(data_size as f64);
                pairs.with_label_values(&[DATA]).observe(data_kv_cnt as f64);
                bytes.with_label_values(&[INDEX]).observe(index_size as f64);
                pairs.with_label_values(&[INDEX]).observe(index_kv_cnt as f64);
                metrics
                    .bytes_counter
                    .with_label_values(&[tidb_lightning_metric::STATE_RESTORE_WRITTEN])
                    .inc_by((data_size + index_size) as f64);
            }
        }
    }

    /// Logs a failed write, unless the import was canceled.
    fn write_error(&self, message: &str, error: tidb_lightning_backend::Error) -> ChunkError {
        if !tidb_lightning_log::is_context_canceled_error(Some(&error)) {
            self.logger.error(message, tidb_lightning_log::short_error(Some(&error)).as_slice());
        }
        ChunkError(std::sync::Arc::new(error))
    }
}

/// Go `WriterFactory`: the global-sort writer of an index.
pub type WriterFactory = Box<dyn FnMut(i64) -> Result<tidb_ingestor_simplesst::Writer, String> + Send>;

/// Go `IndexRouteWriter`: with global sort, routes each index KV to its
/// index's writer, made on first use.
pub struct IndexRouteWriter {
    logger: Logger,
    writers: std::collections::HashMap<i64, tidb_ingestor_simplesst::Writer>,
    writer_factory: WriterFactory,
}

impl IndexRouteWriter {
    /// Go `NewIndexRouteWriter`.
    #[must_use]
    pub fn new(logger: Logger, writer_factory: WriterFactory) -> Self {
        Self { logger, writers: std::collections::HashMap::new(), writer_factory }
    }
}

impl EngineWriter for IndexRouteWriter {
    /// Go `AppendRows`: each index's pairs, from `kv.GroupedPairs`, go to
    /// that index's writer.
    fn append_rows(
        &mut self,
        ctx: &Context,
        _: &[String],
        rows: tidb_lightning_backend::Rows,
    ) -> tidb_lightning_backend::Result<()> {
        let tidb_lightning_backend::Rows::Grouped(grouped_kvs) = rows else {
            return Err(tidb_lightning_backend::Error::other(
                "invalid kv pairs type for IndexRouteWriter: *kv.Pairs",
            ));
        };
        for (index_id, kvs) in grouped_kvs {
            for item in kvs {
                let writer = match self.writers.entry(index_id) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert((self.writer_factory)(index_id).map_err(tidb_lightning_backend::Error::other)?)
                    }
                };
                writer
                    .write_row(ctx, &item.key, &item.val)
                    .map_err(tidb_lightning_backend::Error::from_cause)?;
            }
        }
        Ok(())
    }

    fn is_synced(&self) -> bool {
        true
    }

    /// Go `Close`: closes every writer, returning the first failure.
    fn close(&mut self, ctx: &Context) -> tidb_lightning_backend::Result<tidb_lightning_backend::ChunkFlushStatus> {
        let mut first_err = None;
        for writer in self.writers.values_mut() {
            if let Err(e) = writer.close(ctx) {
                self.logger.error("close index writer failed", &[tidb_logutil::zap_error(&e)]);
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(tidb_lightning_backend::Error::from_cause(e)),
            None => Ok(tidb_lightning_backend::ChunkFlushStatus { flushed: true }),
        }
    }
}
