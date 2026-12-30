//! Go `pkg/executor/importer/engine_process.go`: one chunk processed into a
//! pair of engines.

use tidb_gocontext::Context;
use tidb_lightning_backend::{EngineWriter, LocalWriterConfig, OpenedEngine};
use tidb_lightning_verification::KvGroupChecksum;
use tidb_log::Logger;

use super::chunk_process::{Chunk, ChunkError, ChunkProcessor, DataDeliver};
use super::table_import::TableImporter;

/// Go `ProcessChunk`: opens the engines' writers and processes the chunk.
#[allow(clippy::too_many_arguments)]
pub fn process_chunk(
    ctx: &Context,
    chunk: &Chunk,
    ti: &TableImporter,
    data_engine: &OpenedEngine<'_>,
    index_engine: &OpenedEngine<'_>,
    logger: &Logger,
    group_checksum: &mut KvGroupChecksum,
    collector: Option<&dyn tidb_dxf_execute::Collector>,
) -> Result<(), ChunkError> {
    let backend_error = |e| ChunkError(std::sync::Arc::new(e));
    let has_auto_increment_auto_id = {
        let meta = ti.controller.table.read_meta();
        tidb_lightning_common::table_has_auto_row_id(&meta)
            && meta.auto_random_bits == 0
            && meta.shard_row_id_bits == 0
            && meta.get_partition_info().is_none()
    };
    let data_cfg = LocalWriterConfig { is_kv_sorted: has_auto_increment_auto_id, ..LocalWriterConfig::default() };
    let mut data_writer = data_engine.local_writer(ctx, &data_cfg).map_err(backend_error)?;
    let result = index_engine.local_writer(ctx, &LocalWriterConfig::default()).map_err(backend_error).and_then(|mut index_writer| {
        let result = process_chunk_with_writer(
            ctx,
            chunk,
            ti,
            data_writer.as_mut(),
            index_writer.as_mut(),
            logger,
            group_checksum,
            collector,
        );
        if let Err(e) = index_writer.close(ctx) {
            logger.warn("close index writer failed", &[tidb_logutil::zap_error(&e)]);
        }
        result
    });
    if let Err(e) = data_writer.close(ctx) {
        logger.warn("close data writer failed", &[tidb_logutil::zap_error(&e)]);
    }
    result
}

/// Go `ProcessChunkWithWriter`: processes a chunk, writing its KV pairs to
/// the two writers.
#[allow(clippy::too_many_arguments)]
pub fn process_chunk_with_writer(
    ctx: &Context,
    chunk: &Chunk,
    ti: &TableImporter,
    data_writer: &mut dyn EngineWriter,
    index_writer: &mut dyn EngineWriter,
    logger: &Logger,
    group_checksum: &mut KvGroupChecksum,
    collector: Option<&dyn tidb_dxf_execute::Collector>,
) -> Result<(), ChunkError> {
    let mut encoder = ti.get_kv_encoder(chunk)?;
    let deliver = DataDeliver::new(logger, &ti.disk_quota_lock, data_writer, index_writer);
    if ti.controller.plan.data_source_type == "query" {
        let chunk_ch = ti.selected_chunk_ch().ok_or_else(|| "the import has no query source".to_owned())?;
        return ChunkProcessor::new_query(chunk_ch, &mut encoder, ti.get_key_space(), deliver, collector).process(ctx, group_checksum);
    }
    let mut parser = ti.controller.get_parser(ctx, chunk)?;
    ChunkProcessor::new_file(parser.as_mut(), &mut encoder, ti.get_key_space(), chunk, deliver, collector).process(ctx, group_checksum)
}
