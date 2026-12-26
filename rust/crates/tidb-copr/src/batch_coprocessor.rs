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

//! Go `pkg/store/copr/batch_coprocessor.go`'s `CopClient.sendBatch` and
//! `batchCopIterator`: a TiFlash request sent as one `BatchCoprocessor`
//! stream per store instead of one coprocessor request per region.
//!
//! The tasks are `buildBatchCopTasksCore`'s ([`crate::batch_cop_tasks`]); a
//! worker per task sends it, rebuilds it when its store cannot be reached,
//! and feeds every response to the iterator's channel.

use std::sync::Arc;
use std::time::Duration;

use tidb_proto::coprocessor;
use tidb_kv::driver::tikv_store::TikvStore;
use tikv_client::tikv::Backoffer;
use tidb_kv::{
    CancelHandle, KvRequestMetadata, MppStoreTask, QueryResponseError,
    QueryResultSubset, TransportRequest,
};
use tikv_client::tikv::{BatchCoprocessorStreamRequest, BatchCoprocessorStreamResponse};

use crate::mpp_client::{
    invalidate_mpp_retry_regions, mpp_setup, on_send_fail_for_batch_regions, send_mpp,
    under_rpc_interceptor, MppTarget, MPP_RECEIVE_TIMEOUT,
};

/// Go `batchCopIterator.respChan`'s capacity.
const RESP_CHAN_SIZE: usize = 2048;

/// Go `handleBatchCopResponse`: the retry regions it invalidates (`idx >= 10`
/// breaks after the eleventh).
const MAX_INVALIDATED_RETRY_REGIONS: usize = 11;

/// A registered storage error as the response carries it.
fn sql_error(error: &tidb_terror::TerrorError) -> QueryResponseError {
    QueryResponseError::Sql {
        code: u16::try_from(error.code().value())
            .expect("registered storage error fits the MySQL protocol"),
        message: error.message().to_owned(),
    }
}

/// Go `batchCopIterator`'s fields its workers read.
struct BatchCopWorker<S: tikv_client::PdClient> {
    /// Go `store`.
    store: TikvStore<S>,
    /// Go `req`.
    req: Arc<KvRequestMetadata>,
    /// Go `ctx`'s values.
    kv_context: tidb_kv::StatementKvContext,
    rpc_interceptor: tidb_kv::RpcInterceptorOption,
    /// Go `ctx`'s `Done`.
    cancellation: Arc<CancelHandle>,
    ctx: tidb_gocontext::Context,
    /// Go `respChan`.
    resp_chan: tokio::sync::mpsc::Sender<Result<QueryResultSubset, QueryResponseError>>,
    /// Go `appendWarning`.
    append_warning: Option<tidb_kv::AppendWarning>,
    /// Go `enableCollectExecutionInfo`: distsql's
    /// `ClientSendOption.EnableCollectExecutionInfo`, the instance config.
    enable_collect_execution_info: bool,
    /// Go `vars`.
    vars: Option<Arc<tikv_client::Variables>>,
}

use crate::batch_cop_tasks::Ranges;

/// Go `buildBatchCopTasksForNonPartitionedTable` (`partition_ids` empty) or
/// `buildBatchCopTasksForPartitionedTable` as the batch coprocessor calls
/// them: not MPP, no continuity balance, Go's `DispatchPolicyInvalid`.
async fn build_batch_cop_tasks<S: tikv_client::PdClient>(
    bo: &mut Backoffer,
    store: &TikvStore<S>,
    req: &KvRequestMetadata,
    ctx: &tidb_gocontext::Context,
    kv_context: &tidb_kv::StatementKvContext,
    ranges_for_each_physical_table: Vec<Ranges>,
    partition_ids: &[i64],
) -> Result<(Vec<MppStoreTask>, Vec<String>), QueryResponseError> {
    crate::batch_cop_tasks::build_batch_cop_tasks(
        bo,
        store,
        ranges_for_each_physical_table,
        partition_ids,
        ctx,
        req.requires_fts,
        false,
        false,
        0,
        tidb_tiflashcompute::DispatchPolicy::Invalid,
        req.tiflash_replica_read,
        kv_context,
    )
    .await
    .map_err(|error| match error.code {
        1105 => QueryResponseError::Source(error.message),
        // Go's terror keeps its code.
        code => QueryResponseError::Sql { code, message: error.to_string() },
    })
}

/// Go `appendWarning(warn)` for each of a task build's warnings.
fn append_warnings(append_warning: Option<&tidb_kv::AppendWarning>, warnings: Vec<String>) {
    if let Some(append_warning) = append_warning {
        warnings.into_iter().for_each(|warning| (append_warning.0)(warning));
    }
}

/// Go `CopClient.sendBatch`.
///
/// # Errors
/// An ordered request. A task build that failed answers Go's
/// `copErrorResponse`.
pub fn send_batch<S: tikv_client::PdClient + 'static>(
    store: &TikvStore<S>,
    request: &TransportRequest,
) -> Result<Box<dyn tidb_kv::Response + Send>, String> {
    let cancellation = Arc::clone(
        request
            .request_cancellation()
            .map_err(|error| format!("{error:?}"))?,
    );
    let req = request
        .shared_metadata_for_send()
        .map_err(|error| format!("{error:?}"))?;
    if req.keep_order || req.desc {
        return Err("batch coprocessor cannot prove keep order or desc property".to_owned());
    }
    let kv_context = request.kv_context().with_txn_start_ts(req.start_ts);
    // Go `ctx`: the request's cancel scope.
    let ctx = cancellation.context();
    let to_native = |ranges: &[tidb_kv::KeyRange]| -> Ranges {
        Ranges::Native(crate::key_ranges::key_ranges_to_proto(
            ranges.iter().map(|range| (range.start_key.as_slice(), range.end_key.as_slice())),
        ))
    };
    let partition_ranges = req.partition_table_ranges();
    let (ranges, partition_ids): (Vec<Ranges>, Vec<i64>) = if partition_ranges.is_empty() {
        // TODO: merge the if branch.
        let first = req
            .key_ranges
            .as_ref()
            .map_or(&[][..], |ranges| ranges.first_partition_ranges());
        (vec![to_native(first)], Vec::new())
    } else {
        // For Partition Table Scan
        partition_ranges
            .iter()
            .map(|pi| (to_native(&pi.key_ranges), pi.id))
            .unzip()
    };
    let mut bo = crate::cop_client::new_backoffer_with_vars(
        cancellation.client().clone(),
        crate::batch_cop_tasks::COP_BUILD_TASK_MAX_BACKOFF,
        request.variables(),
    );
    let build = build_batch_cop_tasks(&mut bo, store, &req, &ctx, &kv_context, ranges, &partition_ids);
    let tasks = store.block_on(async {
        if req.max_execution_time_ms == 0 {
            return Some(build.await);
        }
        // If MaxExecutionTime is set, we need to set the deadline for the whole batch coprocessor request context.
        tokio::time::timeout(Duration::from_millis(req.max_execution_time_ms), build)
            .await
            .ok()
    });
    // Go (cfb54f9e87c): the deadline's cause recovers the statement timeout
    // even when region lookup formatted the cancellation as text.
    let Some(tasks) = tasks else {
        return Ok(tidb_kv::CopErrorResponse::boxed(sql_error(&tidb_exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED)));
    };
    let (tasks, warnings) = match tasks {
        Ok(tasks) => tasks,
        Err(error) => return Ok(tidb_kv::CopErrorResponse::boxed(error)),
    };
    let append_warning = request.append_warning();
    append_warnings(append_warning.as_ref(), warnings);
    let (resp_chan, receiver) = tokio::sync::mpsc::channel(RESP_CHAN_SIZE);
    let start_ts = req.start_ts;
    let worker = Arc::new(BatchCopWorker {
        store: store.clone(),
        req,
        kv_context,
        rpc_interceptor: request.rpc_interceptor(),
        cancellation: Arc::clone(&cancellation),
        ctx,
        resp_chan,
        append_warning,
        enable_collect_execution_info: tidb_config::config_tree::config::get_global_config()
            .instance
            .enable_collect_execution_info
            .load(),
        vars: request.variables(),
    });
    // Go `batchCopIterator.run`: a goroutine per task; the channel closes
    // when the last of them returns.
    let workers = tasks
        .into_iter()
        .map(|task| {
            let worker = Arc::clone(&worker);
            store.runtime().spawn(async move { worker.handle_task(task).await })
        })
        .collect();
    Ok(Box::new(BatchCopIterator {
        store: store.clone(),
        start_ts,
        cancellation,
        vars: request.variables(),
        resp_chan: receiver,
        workers,
        closed: false,
    }))
}

impl<S: tikv_client::PdClient> BatchCopWorker<S> {
    /// The statement's stop, else `error`.
    fn after_stop(&self, error: QueryResponseError) -> QueryResponseError {
        if self.cancellation.is_cancelled() {
            return crate::cop_client::cancelled_error(self.vars.as_deref());
        }
        error
    }

    /// Go `batchCopIterator.handleTask`.
    async fn handle_task(&self, task: MppStoreTask) {
        // Go `backoff.NewBackofferWithVars(ctx, CopNextMaxBackoff, b.vars)`.
        let mut bo_max_sleep = crate::cop_client::COP_NEXT_MAX_BACKOFF;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/store/copr/ReduceCopNextMaxBackoff", |val| {
            if val.bool() {
                bo_max_sleep = 2;
            }
        });
        let mut bo = crate::cop_client::new_backoffer_with_vars(self.cancellation.client().clone(), bo_max_sleep, self.vars.clone());
        let mut tasks = vec![task];
        let mut idx = 0;
        while idx < tasks.len() {
            let ret = crate::cop_store::with_statement_kv_context(
                &self.kv_context,
                under_rpc_interceptor(
                    &self.rpc_interceptor,
                    self.handle_task_once(&mut bo, &tasks[idx]),
                ),
            )
            .await;
            match ret {
                Ok(ret) => tasks.extend(ret),
                Err(error) => {
                    let _ = self.resp_chan.send(Err(self.after_stop(error))).await;
                    break;
                }
            }
            idx += 1;
        }
    }

    /// Go `batchCopIterator.retryBatchCopTask`: Merge all ranges and split
    /// them into tasks again.
    async fn retry_batch_cop_task(
        &self,
        bo: &mut Backoffer,
        task: &MppStoreTask,
    ) -> Result<Vec<MppStoreTask>, QueryResponseError> {
        let sorted = |regions: &[coprocessor::RegionInfo]| -> Ranges {
            let mut ranges: Vec<_> = regions
                .iter()
                .flat_map(|region| &region.ranges)
                .cloned()
                .collect();
            // need to make sure the key ranges is sorted
            ranges.sort_by(|a, b| a.start.cmp(&b.start));
            Ranges::Native(ranges)
        };
        let (ranges, partition_ids): (Vec<Ranges>, Vec<i64>) = if task.partition_table_regions.is_empty() {
            (vec![sorted(&task.regions)], Vec::new())
        } else {
            task.partition_table_regions
                .iter()
                .map(|trs| (sorted(&trs.regions), trs.physical_table_id))
                .unzip()
        };
        build_batch_cop_tasks(
            bo,
            &self.store,
            &self.req,
            &self.ctx,
            &self.kv_context,
            ranges,
            &partition_ids,
        )
        .await
        .map(|(tasks, warnings)| {
            append_warnings(self.append_warning.as_ref(), warnings);
            tasks
        })
    }

    /// Go `batchCopIterator.handleTaskOnce`: the tasks that replace `task`
    /// when its store could not be reached.
    async fn handle_task_once(
        &self,
        bo: &mut Backoffer,
        task: &MppStoreTask,
    ) -> Result<Vec<MppStoreTask>, QueryResponseError> {
        let first_key = task
            .regions
            .first()
            .and_then(|region| region.ranges.first())
            .map_or(&[][..], |range| range.start.as_ref());
        let rg_name = if tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::Relaxed) {
            self.req.resource_group_name.clone()
        } else {
            String::new()
        };
        let mut cop_req = coprocessor::BatchRequest {
            tp: self.req.request_type.raw(),
            start_ts: self.req.start_ts,
            data: self.req.data.clone().unwrap_or_default(),
            schema_ver: self.req.schema_version,
            connection_id: self.req.connection_id,
            connection_alias: self.req.connection_alias.clone(),
            context: Some(tidb_proto::KvrpcContext {
                isolation_level: self.req.isolation_level.raw() as i32,
                priority: self.req.priority.raw() as i32,
                not_fill_cache: self.req.not_fill_cache,
                record_time_stat: true,
                record_scan_stat: true,
                task_id: self.req.task_id,
                resource_control_context: Some(tidb_proto::KvrpcResourceControlContext {
                    resource_group_name: rg_name,
                    ..Default::default()
                }),
                resource_group_tag: self
                    .req
                    .resource_group_tagger
                    .as_ref()
                    .map(|tagger| tagger.encode_tag_with_key(first_key))
                    .unwrap_or_default(),
                // `tikvrpc.NewRequest` fills the process default.
                request_origin: tidb_proto::KvrpcRequestOrigin::TiDb as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        // Go `codecV2.EncodeRequest(CmdBatchCop)`. The task retains its
        // original region ranges for retries.
        let keyspace = self.store.store().keyspace();
        (cop_req.regions, cop_req.table_regions) = match keyspace {
            tikv_client::request::Keyspace::Enable { keyspace_id } => {
                tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, keyspace_id)
                    .map_err(|error| QueryResponseError::Source(error.to_string()))?
                    .encode_batch_coprocessor_regions(&task.regions, &task.partition_table_regions)
            }
            _ => (task.regions.clone(), task.partition_table_regions.clone()),
        };
        let context = cop_req.context.get_or_insert_with(Default::default);
        context.api_version = keyspace.api_version() as i32;
        context.keyspace = keyspace.context_keyspace_id()
            .map(tidb_proto::kvrpcpb::context::Keyspace::KeyspaceId);
        let target = MppTarget::new(&self.store, &task.address, &self.rpc_interceptor);
        // Go `sender.SendReqToAddr(bo, task.ctx, task.regionInfos, req,
        // readTimeoutUltraLong)`.
        let sent = mpp_setup(
            Some(&self.ctx),
            Some(MPP_RECEIVE_TIMEOUT),
            send_mpp::<_, _, BatchCoprocessorStreamResponse>(
                &target.store,
                &target.address,
                target.store_type,
                BatchCoprocessorStreamRequest::new(cop_req),
                MPP_RECEIVE_TIMEOUT,
            ),
        )
        .await;
        match sent {
            Ok(response) => self.handle_streamed_batch_cop_response(bo, response, task).await.map(|()| Vec::new()),
            Err(error) => {
                // E.g. RPC error like "connection refused"? retry the task
                if on_send_fail_for_batch_regions(&self.ctx, bo, &target, task, &error).await {
                    return self.retry_batch_cop_task(bo, task).await;
                }
                // Go `derr.ToTiDBErr(err)`: a canceled send is its own
                // error; an exhausted TiFlash RPC backoff is the server
                // timeout.
                if error.canceled() {
                    return Err(QueryResponseError::Source(error.cause().to_string()));
                }
                Err(sql_error(&tidb_kv::tikv_errors::ERR_TI_FLASH_SERVER_TIMEOUT))
            }
        }
    }

    /// Go `batchCopIterator.handleStreamedBatchCopResponse`.
    async fn handle_streamed_batch_cop_response(
        &self,
        bo: &mut Backoffer,
        mut response: BatchCoprocessorStreamResponse,
        task: &MppStoreTask,
    ) -> Result<(), QueryResponseError> {
        // streaming request returns io.EOF, so the first Response is nil.
        let Some(mut resp) = response.first.take() else {
            return Ok(());
        };
        loop {
            self.handle_batch_cop_response(resp, task, bo).await?;
            let received = mpp_setup(
                Some(&self.ctx),
                None,
                response.message(),
            )
            .await;
            match received {
                Ok(Some(next)) => resp = next,
                Ok(None) => return Ok(()),
                Err(error) => {
                    // Go `bo.Backoff(tikv.BoTiKVRPC(), errors.Errorf("recv
                    // stream response error: %v, task store addr: %s", ...))`.
                    if !crate::mpp_client::mpp_backoff(
                        bo,
                        &self.ctx,
                        tikv_client::retry::BO_TIKV_RPC,
                        format!("recv stream response error: {error}, task store addr: {}", task.address),
                    )
                    .await
                    {
                        return Err(QueryResponseError::Source(error.to_string()));
                    }
                    // No coprocessor.Response for network error, rebuild task based on the last success one.
                    tidb_logutil::bg_logger().info(
                        if matches!(error.cause(), tikv_client::Error::ContextCanceled) {
                            "stream recv timeout"
                        } else {
                            "stream unknown error"
                        },
                        &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
                    );
                    return Err(sql_error(&tidb_kv::tikv_errors::ERR_TI_FLASH_SERVER_TIMEOUT));
                }
            }
        }
    }

    /// Go `batchCopIterator.handleBatchCopResponse`.
    async fn handle_batch_cop_response(
        &self,
        response: coprocessor::BatchResponse,
        task: &MppStoreTask,
        bo: &Backoffer,
    ) -> Result<(), QueryResponseError> {
        if !response.other_error.is_empty() {
            let error = format!("other error: {}", response.other_error);
            tidb_logutil::bg_logger().warn(
                "other error",
                &[
                    tidb_log::Field::new("txnStartTS", tidb_log::Value::U64(self.req.start_ts)),
                    tidb_log::Field::new("storeAddr", tidb_log::Value::Str(task.address.clone())),
                    tidb_log::Field::new("error", tidb_log::Value::Str(error.clone())),
                ],
            );
            return Err(QueryResponseError::Source(error));
        }
        if !response.retry_regions.is_empty() {
            // multiple regions are stale and need to be refreshed
            let stale = response.retry_regions.len().min(MAX_INVALIDATED_RETRY_REGIONS);
            tidb_logutil::bg_logger().info(
                "multiple regions are stale and need to be refreshed",
                &[tidb_log::Field::new("region size", tidb_log::Value::I64(response.retry_regions.len() as i64))],
            );
            invalidate_mpp_retry_regions(&self.store, &response.retry_regions[..stale], stale).await;
            if stale == MAX_INVALIDATED_RETRY_REGIONS {
                tidb_logutil::bg_logger().info("stale regions are too many, so we omit the rest ones", &[]);
            }
            return Ok(());
        }
        // Go `handleCollectExecutionInfo`: under execution-info collection,
        // the backoffer's sleep and the store that answered.
        let mut runtime = tidb_kv::ResponseRuntimeStats::default();
        if self.enable_collect_execution_info {
            runtime.callee_address.clone_from(&task.address);
            runtime.collect_backoff(bo);
        }
        let resp = QueryResultSubset {
            data: response.data,
            runtime: Some(Box::new(runtime)),
        };
        // Go `sendToRespCh`: a closed iterator takes no more.
        self.resp_chan
            .send(Ok(resp))
            .await
            .map_err(|_| QueryResponseError::Cancelled)
    }
}

/// Go `batchCopIterator`.
pub struct BatchCopIterator<S: tikv_client::PdClient> {
    /// Go `store`.
    store: TikvStore<S>,
    /// Go `req.StartTs`.
    start_ts: u64,
    /// Go `ctx`'s `Done`.
    cancellation: Arc<CancelHandle>,
    /// Go `b.vars`.
    vars: Option<Arc<tikv_client::Variables>>,
    /// Go `respChan`: Batch results are stored in respChan.
    resp_chan: tokio::sync::mpsc::Receiver<Result<QueryResultSubset, QueryResponseError>>,
    /// Go `wg`'s goroutines, which `rpcCancel` stops.
    workers: Vec<tokio::task::JoinHandle<()>>,
    /// Go `closed`.
    closed: bool,
}

impl<S: tikv_client::PdClient> BatchCopIterator<S> {
    /// Go `batchCopIterator.recvFromRespCh`: the next response, `None` once
    /// every worker has returned.
    fn recv_from_resp_ch(
        &mut self,
    ) -> Result<Option<Result<QueryResultSubset, QueryResponseError>>, QueryResponseError> {
        let cancellation = &self.cancellation;
        let resp_chan = &mut self.resp_chan;
        let vars = self.vars.as_deref();
        self.store.block_on(async move {
            loop {
                if cancellation.is_cancelled() {
                    return Err(crate::cop_client::cancelled_error(vars));
                }
                tokio::select! {
                    biased;
                    resp = resp_chan.recv() => return Ok(resp),
                    () = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            }
        })
    }

    /// Go `kvStore.CheckVisibility` -> `ToTiDBErr`.
    fn check_visibility(&self) -> Result<(), QueryResponseError> {
        self.store.check_visibility(self.start_ts).map_err(|error| {
            match tidb_store_driver_error::driver_error::to_tidb_err(&error) {
                tidb_store_driver_error::driver_error::ConvertedDriverError::Terror(converted) => {
                    sql_error(&converted)
                }
                _ => QueryResponseError::Source(error.to_string()),
            }
        })
    }
}

impl<S: tikv_client::PdClient> tidb_kv::Response for BatchCopIterator<S> {
    /// Go `batchCopIterator.Next`.
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        if self.closed {
            return Ok(None);
        }
        let received = match self.recv_from_resp_ch() {
            Ok(received) => received,
            Err(error) => {
                self.close()?;
                return Err(error);
            }
        };
        let Some(resp) = received else {
            return Ok(None);
        };
        let resp = resp?;
        self.check_visibility()?;
        // NOTE: The batch coprocessor do not need the order of the result, so the
        // responses are returned as they arrive.
        Ok(Some(resp))
    }

    /// Go `batchCopIterator.Close`: the workers' RPCs are canceled and the
    /// workers waited for.
    fn close(&mut self) -> Result<(), QueryResponseError> {
        if std::mem::replace(&mut self.closed, true) {
            return Ok(());
        }
        self.resp_chan.close();
        let workers = std::mem::take(&mut self.workers);
        for worker in &workers {
            worker.abort();
        }
        self.store.block_on(async move {
            for worker in workers {
                let _ = worker.await;
            }
        });
        Ok(())
    }
}

impl<S: tikv_client::PdClient> Drop for BatchCopIterator<S> {
    fn drop(&mut self) {
        let _ = tidb_kv::Response::close(self);
    }
}
