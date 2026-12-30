// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `conflictedkv/deleter.go`: deletes the KVs of conflicted rows from
//! the cluster.

use std::sync::atomic::{AtomicUsize, Ordering};
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use std::sync::Arc;

use tidb_datatype::Datum;
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_dxf_execute::Collector;
use tidb_executor_importer::chunk_process::ChunkError;
use tidb_executor_importer::kv_encode::TableKVEncoder;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_lightning_backend_kv::Pairs;
use tidb_log::Logger;
use tidb_table::tables::TableCommon;
use tidb_kv::kv_storage::Storage;

use crate::handler::{is_retryable, store_call, store_error, BaseHandler, ConflictKVHandler, EncodedRowHandler, StoreError};
use crate::handler::{LazyRefreshedSnapshot, PairReceiver, TrafficRecorder};
use crate::{other, Result};

/// Go `storeOpMinBackoff`, `storeOpMaxBackoff` and `storeOpMaxRetryCnt`:
/// (1+2+4+8)*0.1s + (10-4)*1s = 7.5s.
const STORE_OP_MIN_BACKOFF: i64 = 100_000_000;
const STORE_OP_MAX_BACKOFF: i64 = 1_000_000_000;
const STORE_OP_MAX_RETRY_CNT: usize = 10;

/// Go `BufferedKeySizeLimit`: the key bytes buffered before a delete,
/// within client-go's big transaction limits. A variable for tests.
pub static BUFFERED_KEY_SIZE_LIMIT: AtomicUsize = AtomicUsize::new(2 << 20);
/// Go `BufferedKeyCountLimit`.
pub static BUFFERED_KEY_COUNT_LIMIT: AtomicUsize = AtomicUsize::new(9600);

/// Go `Deleter`'s `EncodedRowHandler` part: gathers the existing keys of
/// each row and sends them to the delete loop in batches.
struct DeleteSink {
    logger: Logger,
    keys_tx: Option<Sender<Vec<Vec<u8>>>>,
    snapshot: LazyRefreshedSnapshot,
    buffered_keys: Vec<Vec<u8>>,
    buf_size: usize,
}

/// Go `Deleter`.
pub struct Deleter {
    handler: ConflictKVHandler<DeleteSink>,
    logger: Logger,
    store: Arc<dyn Storage>,
    traffic_rec: Option<Arc<dyn TrafficRecorder>>,
}

impl Deleter {
    /// Go `NewDeleter`.
    #[must_use]
    pub fn new(
        target_tbl: TableCommon,
        logger: Logger,
        store: Arc<dyn Storage>,
        keyspace: &[u8],
        kv_group: &str,
        encoder: TableKVEncoder,
        progress_collector: Option<Arc<dyn Collector>>,
        traffic_rec: Option<Arc<dyn TrafficRecorder>>,
    ) -> Self {
        let sink = DeleteSink {
            logger: logger.clone(),
            keys_tx: None,
            snapshot: LazyRefreshedSnapshot::new(Arc::clone(&store), traffic_rec.clone()),
            buffered_keys: Vec::new(),
            buf_size: 0,
        };
        // Go `store.GetCodec()`.
        let base = BaseHandler::new(target_tbl, kv_group, keyspace, Some(encoder), progress_collector);
        let handler = ConflictKVHandler::for_kv_group(base, &store, traffic_rec.clone(), None, sink);
        Self { handler, logger, store, traffic_rec }
    }

    /// Go `Run`: the handler and the delete loop, each on its goroutine.
    ///
    /// # Errors
    /// A KV could not be handled or a delete failed.
    pub fn run(mut self, ctx: &Context, rx: &PairReceiver) -> Result<()> {
        let (group, ctx) = ErrorGroupWithRecover::with_ctx(ctx, |error| ChunkError::from(error).0);
        let (tx, keys_rx) = bounded::<Vec<Vec<u8>>>(0);
        self.handler.row_handler.keys_tx = Some(tx);
        let deletes = Deletes { logger: self.logger, store: self.store, traffic_rec: self.traffic_rec };
        let mut handler = self.handler;
        let (group_ref, ctx) = (&group, &ctx);
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(move || group_ref.run(move || deletes.delete_loop(ctx, &keys_rx)));
            // Owning the handler closes its channel when it is done, however
            // it ends.
            scope.spawn(move || {
                group_ref.run(move || {
                    let result = handler.pre_run().and_then(|()| handler.run(ctx, rx));
                    let result = result.and(handler.close(ctx));
                    result.and(handler.row_handler.send_keys_to_delete(ctx))
                });
            });
        });
        group.wait()
    }
}

fn retry<F: FnMut() -> Result<()>>(
    ctx: &Context,
    logger: &Logger,
    mut f: F,
    retryable: fn(&crate::Error) -> bool,
) -> Result<()> {
    let mut backoffer = tidb_backoff::new_exponential(STORE_OP_MIN_BACKOFF, 2.0, STORE_OP_MAX_BACKOFF);
    tidb_dxf_handle::run_with_retry(ctx, STORE_OP_MAX_RETRY_CNT, &mut backoffer, logger, |_| {
        match f() {
            Ok(()) => (true, Ok(())),
            Err(e) => (retryable(&e), Err(e)),
        }
    })
    .map_err(|e| match e {
        tidb_dxf_handle::RetryError::Func(e) => e,
        e => other(e.to_string()),
    })
}

/// Go `Deleter`'s `deleteLoop` with the fields it reads.
struct Deletes {
    logger: Logger,
    store: Arc<dyn Storage>,
    traffic_rec: Option<Arc<dyn TrafficRecorder>>,
}

impl Deletes {
    /// Go `deleteLoop`.
    fn delete_loop(&self, ctx: &Context, keys_rx: &Receiver<Vec<Vec<u8>>>) -> Result<()> {
        while let Ok(keys) = keys_rx.recv() {
            self.delete_keys_with_retry(ctx, &keys)?;
        }
        Ok(())
    }

    /// Go `deleteKeysWithRetry`. The KVs of one row are deleted by one
    /// deleter, but a write conflict is retried anyway, as in Go.
    fn delete_keys_with_retry(&self, ctx: &Context, keys: &[Vec<u8>]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        retry(ctx, &self.logger, || self.delete_buffered_keys(keys), is_retryable)
    }

    /// Go `deleteBufferedKeys`: the keys deleted in one transaction.
    fn delete_buffered_keys(&self, keys: &[Vec<u8>]) -> Result<()> {
        if let Some(rec) = &self.traffic_rec {
            rec.inc_cluster_write_bytes(keys.iter().map(|k| k.len() as u64).sum());
        }
        // Go `deleteKeysWithRetry`'s rule for an error:
        // `kv.IsTxnRetryableError(err) || common.IsRetryableError(err)`.
        let classified = |error: Box<dyn std::error::Error + Send + Sync>| {
            let retryable =
                tidb_kv::is_txn_retryable_error(Some(&*error)) || tidb_lightning_common::is_retryable_error(&*error);
            Arc::new(StoreError { message: error.to_string(), retryable }) as crate::Error
        };
        let mut txn = self.store.begin().map_err(store_error)?;
        for key in keys {
            if let Err(error) = txn.delete(key.clone()) {
                if let Err(rollback_err) = txn.rollback() {
                    self.logger.warn("failed to rollback transaction", &[tidb_logutil::zap_error(&rollback_err)]);
                }
                return Err(classified(error));
            }
        }
        txn.commit(&store_call()).map(|_| ()).map_err(classified)
    }
}

impl EncodedRowHandler for DeleteSink {
    /// Go `HandleEncodedRow`.
    fn handle_encoded_row(&mut self, ctx: &Context, _: &[u8], _: &[Datum], pairs: &Pairs) -> Result<()> {
        self.gather_and_delete_keys_with_retry(ctx, pairs)
    }
}

impl DeleteSink {
    /// Go `gatherAndDeleteKeysWithRetry`.
    fn gather_and_delete_keys_with_retry(&mut self, ctx: &Context, pairs: &Pairs) -> Result<()> {
        let keys: Vec<Vec<u8>> = pairs.pairs.iter().map(|p| p.key.clone()).collect();
        let mut gathered = Vec::new();
        retry(
            ctx,
            &self.logger,
            || {
                gathered = self.snapshot.batch_get(&keys)?;
                Ok(())
            },
            is_retryable,
        )?;
        // Go `gatherKeysToDelete`: only the keys that exist. The KVs of a
        // data KV group or a plain unique index never overlap between two
        // conflicted KVs, and an MV index's KVs of one row go to one
        // deleter, so a stale snapshot is fine.
        for (k, _) in gathered {
            self.buf_size += k.len();
            self.buffered_keys.push(k);
        }
        if self.buf_size >= BUFFERED_KEY_SIZE_LIMIT.load(Ordering::Relaxed)
            || self.buffered_keys.len() >= BUFFERED_KEY_COUNT_LIMIT.load(Ordering::Relaxed)
        {
            return self.send_keys_to_delete(ctx);
        }
        Ok(())
    }

    /// Go `sendKeysToDelete`.
    fn send_keys_to_delete(&mut self, ctx: &Context) -> Result<()> {
        if self.buffered_keys.is_empty() {
            return Ok(());
        }
        if let Some(e) = ctx.err() {
            return Err(Arc::new(e));
        }
        let keys = std::mem::take(&mut self.buffered_keys);
        self.buf_size = 0;
        let tx = self.keys_tx.as_ref().ok_or_else(|| other("deleter is not running"))?;
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => Err(Arc::new(ctx.err().expect("the context is done"))),
            send(tx, keys) -> sent => sent.map_err(|_| other("delete loop exited")),
        }
    }
}
