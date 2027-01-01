// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `reader.go`: reads the pairs of a key range from many data files.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tidb_driver_error::panic_recovery::{as_std_error, ErrorGroupWithRecover};
use tidb_goruntime::sync::Mutex;
use tidb_lightning_membuf::{Limiter, Reservation};

use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_ingestor_simplesst::{KVPair, KVReader, CONCURRENT_READER_BUFFER_SIZE_PER_CONC, DEFAULT_READ_BUFFER_SIZE};
use tidb_objstore::storeapi::Storage;

use crate::engine::{MemKVsAndBuffers, SMALL_BLOCK_SIZE};
use crate::Result;

/// Go `readAllDataConcThreshold`: a file range needs this many concurrent
/// reader buffers before it is read concurrently.
const READ_ALL_DATA_CONC_THRESHOLD: u64 = 4;

/// Go `readAllData`: reads the pairs in `[start_key, end_key)` of every data
/// file, from `start_offsets[i]` of file `i`, into `output.kvs_per_file`,
/// charging `limiter` for them. On failure the output is emptied.
///
/// # Errors
/// A file could not be read.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_all_data(
    ctx: &Context,
    store: &Arc<dyn Storage>,
    data_files: &[String],
    stats_files: &[String],
    start_key: &[u8],
    end_key: &[u8],
    start_offsets: &[u64],
    estimated_end_offsets: &[u64],
    limiter: &Arc<Limiter>,
    output: &mut MemKVsAndBuffers,
) -> Result<()> {
    let task = tidb_lightning_log::begin_logutil_task(tidb_logutil::bg_logger(), "read all data");
    tidb_log::info(
        "read all data arguments",
        &[
            tidb_log::Field::int("data-file-count", data_files.len() as i64),
            tidb_log::Field::int("stat-file-count", stats_files.len() as i64),
            tidb_log::Field::string("start-key", &hex::encode(start_key)),
            tidb_log::Field::string("end-key", &hex::encode(end_key)),
        ],
    );
    let result = read_all_data_inner(
        ctx,
        store,
        data_files,
        stats_files,
        start_key,
        end_key,
        start_offsets,
        estimated_end_offsets,
        limiter,
        output,
    );
    if result.is_err() {
        *output = MemKVsAndBuffers::default();
    }
    task.end(tidb_log::Level::Error, result.as_ref().err().map(|e| e.as_ref() as &(dyn std::error::Error + 'static)), &[]);
    result
}

#[allow(clippy::too_many_arguments)]
fn read_all_data_inner(
    ctx: &Context,
    store: &Arc<dyn Storage>,
    data_files: &[String],
    stats_files: &[String],
    start_key: &[u8],
    end_key: &[u8],
    start_offsets: &[u64],
    estimated_end_offsets: &[u64],
    limiter: &Arc<Limiter>,
    output: &mut MemKVsAndBuffers,
) -> Result<()> {
    let buf_size = CONCURRENT_READER_BUFFER_SIZE_PER_CONC.load(Ordering::SeqCst) as u64;
    let mut concurrences = vec![1u64; stats_files.len()];
    let mut total_file_size = 0u64;
    for i in 0..stats_files.len() {
        let size = estimated_end_offsets[i].saturating_sub(start_offsets[i]);
        total_file_size += size;
        let expected_conc = size / buf_size + 1;
        // Only a large range is worth the concurrent reader's buffers.
        if expected_conc >= READ_ALL_DATA_CONC_THRESHOLD {
            concurrences[i] = expected_conc;
        }
        if expected_conc > 1 {
            tidb_log::info(
                "found hotspot file in readAllData",
                &[
                    tidb_log::Field::string("filename", &stats_files[i]),
                    tidb_log::Field::int("startOffset", start_offsets[i] as i64),
                    tidb_log::Field::int("endOffset", estimated_end_offsets[i] as i64),
                    tidb_log::Field::int("expectedConc", expected_conc as i64),
                    tidb_log::Field::int("concurrency", concurrences[i] as i64),
                ],
            );
        }
    }
    tidb_log::info(
        "estimated file size of this range group",
        &[tidb_log::Field::string("totalSize", &tidb_config_configtypes::bytes_size(total_file_size as f64))],
    );

    let read_conn = 1000.min(data_files.len());
    let (group, group_ctx) = ErrorGroupWithRecover::with_ctx(ctx, as_std_error);
    let next = AtomicUsize::new(0);
    let shared = Mutex::new(std::mem::take(output));
    tidb_goruntime::thread::scope(|scope| {
        for _ in 0..read_conn {
            scope.spawn(|| {
                group.run(|| {
                    // Go `smallBlockBufPool.NewBuffer()`: one per reading goroutine.
                    let mut reserved = Reservation::new(Arc::clone(limiter), SMALL_BLOCK_SIZE);
                    loop {
                        if let Some(e) = group_ctx.err() {
                            return Err(Box::new(e) as crate::Error);
                        }
                        let i = next.fetch_add(1, Ordering::SeqCst);
                        if i >= data_files.len() {
                            break;
                        }
                        read_one_file(
                            &group_ctx,
                            store,
                            &data_files[i],
                            start_key,
                            end_key,
                            start_offsets[i],
                            concurrences[i],
                            limiter,
                            &mut reserved,
                            &shared,
                        )
                        .map_err(|e| {
                            let message = format!("failed to read file {}", data_files[i]);
                            Box::new(tidb_terror::annotate(Arc::from(e), message)) as crate::Error
                        })?;
                    }
                    shared.lock().unwrap_or_else(std::sync::PoisonError::into_inner).reserved.push(reserved);
                    Ok(())
                });
            });
        }
    });
    *output = shared.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
    group.wait()
}

/// Go `readOneFile`.
#[allow(clippy::too_many_arguments)]
fn read_one_file(
    ctx: &Context,
    store: &Arc<dyn Storage>,
    data_file: &str,
    start_key: &[u8],
    end_key: &[u8],
    start_offset: u64,
    concurrency: u64,
    limiter: &Arc<Limiter>,
    reserved: &mut Reservation,
    output: &Mutex<MemKVsAndBuffers>,
) -> Result<()> {
    let ts = Instant::now();
    let mut rd = KVReader::new(ctx, data_file, store.as_ref(), start_offset, 64 * 1024).map_err(crate::sst)?;
    let result = (|| -> Result<()> {
        if concurrency > 1 {
            rd.enable_concurrent_read(
                Arc::clone(store),
                data_file,
                concurrency as usize,
                CONCURRENT_READER_BUFFER_SIZE_PER_CONC.load(Ordering::SeqCst),
                Some(Arc::clone(limiter)),
            );
            rd.switch_concurrent_mode(true).map_err(crate::sst)?;
        }
        let mut kvs = Vec::with_capacity(1024);
        let (mut size, mut dropped_size) = (0usize, 0usize);
        loop {
            if let Some(e) = ctx.err() {
                return Err(Box::new(e));
            }
            let (k, v) = match rd.next_kv_ref() {
                Ok(kv) => kv,
                Err(e) if e.is_eof() => break,
                Err(e) => return Err(crate::sst(e)),
            };
            if k < start_key {
                dropped_size += k.len() + v.len();
                continue;
            }
            if k >= end_key {
                break;
            }
            reserved.try_add(k.len())?;
            reserved.try_add(v.len())?;
            size += k.len() + v.len();
            kvs.push(KVPair {
                key: k.to_vec(),
                value: v.to_vec(),
            });
        }
        tidb_metrics::globalsort::READ_FROM_CLOUD_STORAGE_DURATION
            .with_label_values(&["read_one_file"])
            .observe(ts.elapsed().as_secs_f64());
        let mut out = output.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        out.kvs_per_file.push(kvs);
        out.size += size;
        out.dropped_size_per_file.push(dropped_size);
        Ok(())
    })();
    let _ = rd.close();
    result
}

/// Go `ReadKVFilesAsync`: the body of its goroutine, which sends the pairs of
/// `files`, in order, and closes the channel when it is done.
///
/// # Errors
/// A file could not be read, or `ctx` ended.
pub fn read_kv_files_async(
    ctx: &Context,
    store: &dyn Storage,
    files: &[String],
    pair_tx: tidb_goruntime::chan::Sender<KVPair>,
) -> Result<()> {
    for file in files {
        // Go `readOneKVFile2Ch`.
        let mut reader = KVReader::new(ctx, file, store, 0, 3 * DEFAULT_READ_BUFFER_SIZE).map_err(crate::sst)?;
        let result = loop {
            let (key, value) = match reader.next_kv() {
                Ok(kv) => kv,
                Err(e) if e.is_eof() => break Ok(()),
                Err(e) => break Err(crate::sst(e)),
            };
            let sent = tidb_goruntime::select! {
                recv(ctx.done()) -> _ => false,
                send(pair_tx, KVPair { key, value }) -> sent => sent.is_ok(),
            };
            if !sent {
                // Receivers leave only when one of them failed, which ends
                // the context.
                break ctx.err().map_or(Ok(()), |e| Err(Box::new(e) as crate::Error));
            }
        };
        let _ = reader.close();
        result?;
    }
    Ok(())
}
