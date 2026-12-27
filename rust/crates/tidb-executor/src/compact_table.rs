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

//! Go `pkg/executor/compact_table.go`: `ALTER TABLE ... COMPACT`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_ast::{CompactReplicaKind, CompactTableStmt};
use tidb_domain::cluster_topology::ClusterServer;
use tidb_gocontext::Context;
use tidb_hack::GoCaseCompare;
use tidb_kv::tiflash_client::TiFlashClient;
use tidb_log::{Field, Value};
use tikv_client::proto::kvrpcpb::{compact_error, CompactRequest, CompactResponse};
use tikv_client::retry::RetryBackoffer;

use crate::{DriverError, SessionExtendedInfoSchema, StmtContext, TableEntry};

/// Go `compactRequestTimeout`: a single compact request may take at most 1
/// hour.
const COMPACT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60 * 60);
/// Go `compactMaxBackoffSleepMs`: backoff at most 5 seconds for each request.
const COMPACT_MAX_BACKOFF_SLEEP_MS: u64 = 5 * 1000;
/// Go `compactProgressReportInterval`.
const COMPACT_PROGRESS_REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// Go `executorBuilder.buildCompactTable` over the `CompactTable` plan: the
/// replica kind and the partition list are checked.
///
/// # Errors
///
/// A missing table (the preprocessor's 1146), a TiKV replica kind, a session
/// on no TiKV-compatible store, a partition list over an unpartitioned table,
/// or an unknown partition.
pub fn build_compact_table(
    compact: &CompactTableStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &StmtContext,
    client: Option<Arc<dyn TiFlashClient>>,
) -> Result<CompactTableTiFlashExec, DriverError> {
    let (database, name) = tidb_infoschema::split_table_path_pub(&compact.table, current_db)?;
    let Some(entry) = catalog.table_in(database, name) else {
        return Err(DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&name).into()]),
        ));
    };
    if compact.replica_kind == CompactReplicaKind::TiKv {
        return Err(DriverError::unsupported("compact tikv replica is not supported".to_owned()));
    }
    let Some(client) = client else {
        return Err(DriverError::unsupported(
            tidb_kv::tiflash_client::COMPACT_NEEDS_TIKV.to_owned(),
        ));
    };
    let table = match entry {
        TableEntry::Kv(table) => Some(table),
        _ => None,
    };
    let table_name = table.map_or_else(|| name.to_owned(), |table| table.name());
    let partitions: Option<Vec<(String, i64)>> = table.and_then(|table| {
        let meta = table.read_meta();
        let definitions = meta.get_partition_info()?.read().definitions.snapshot();
        Some(definitions.iter().map(|definition| (definition.name.original().to_owned(), definition.id)).collect())
    });
    let mut partition_ids = Vec::new();
    if !compact.partition_names.is_empty() {
        let Some(partitions) = &partitions else {
            return Err(DriverError::unsupported(format!(
                "table:{table_name} is not a partition table, but user specify partition name list:[{}]",
                compact.partition_names.join(" ")
            )));
        };
        for written in &compact.partition_names {
            let Some((_, id)) = partitions.iter().find(|(name, _)| name.go_lower_eq(written)) else {
                return Err(DriverError::from(tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[
                    written.clone().into(),
                    table_name.into(),
                ])));
            };
            partition_ids.push(*id);
        }
        // Go `buildCompactTable`'s partition telemetry.
        ctx.telemetry_info().partition_telemetry().use_compact_table_partition = true;
    }
    Ok(CompactTableTiFlashExec {
        table_name: table_name.to_owned(),
        table_id: table.map_or(0, |table| table.table_id()),
        has_replica: table
            .and_then(|table| table.tiflash_replica())
            .is_some_and(|replica| replica.count != 0),
        all_partition_ids: partitions.map(|partitions| partitions.into_iter().map(|(_, id)| id).collect()),
        partition_ids,
        client,
    })
}

/// Go `CompactTableTiFlashExec`: `ALTER TABLE [NAME] COMPACT TIFLASH REPLICA`.
pub struct CompactTableTiFlashExec {
    table_name: String,
    table_id: i64,
    has_replica: bool,
    /// The partitions of Go `tableInfo.Partition`, `None` for a table without.
    all_partition_ids: Option<Vec<i64>>,
    /// The partitions the statement names.
    partition_ids: Vec<i64>,
    client: Arc<dyn TiFlashClient>,
}

impl CompactTableTiFlashExec {
    /// Go `Next` / `doCompact` over the stores `stores` lists: every TiFlash
    /// store compacts in parallel, each its partitions in series. What a
    /// store fails with is a warning of the statement.
    ///
    /// # Errors
    ///
    /// Listing the stores failed.
    pub fn next(
        self,
        exec_ctx: &Context,
        ctx: &StmtContext,
        stores: impl FnOnce() -> Result<Vec<ClusterServer>, String>,
    ) -> Result<(), DriverError> {
        if !self.has_replica {
            ctx.append_warning_parts(1105, "compact skipped: no tiflash replica in the table");
            return Ok(());
        }
        // We will do a TiFlash compact in this way:
        // For each TiFlash instance (in parallel):   <--- This is called "StoreCompactTask"
        //     For each partition (in series):
        //         Send a series of compact request for this partition.  <--- Handled by "compact_one_physical_table"
        let mut stores = stores().map_err(DriverError::unsupported)?;
        stores.retain(|store| store.server_type == "tiflash");
        // Go `errgroup.WithContext(execCtx)`.
        let (group_ctx, cancel) = Context::with_cancel(exec_ctx);
        let warnings = tidb_goruntime::sync::Mutex::new(Vec::new());
        tidb_goruntime::thread::scope(|scope| {
            for store in &stores {
                let task = StoreCompactTask {
                    ctx: &group_ctx,
                    parent_exec: &self,
                    warnings: &warnings,
                    address: &store.address,
                    start_at: Instant::now(),
                    all_physical_tables: 0,
                    compacted_physical_tables: 0,
                    last_progress_output_at: Instant::now(),
                };
                let cancel = &cancel;
                scope.spawn(move || {
                    if task.work().is_err() {
                        cancel.cancel();
                    }
                });
            }
        });
        // Errors have been turned into warnings, let's simply discard them.
        cancel.cancel();
        for warning in warnings.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner) {
            ctx.append_warning_parts(1105, &warning);
        }
        Ok(())
    }
}

/// Why a store stopped before its last partition; what the user reads of it
/// is a warning already.
enum StopCompact {
    /// This store alone, such as one that is down even after the retries.
    Store,
    /// The other stores as well, such as when the table is compacted already.
    AllStores,
}

/// Go `storeCompactTask`: compacts a logical table described by `parent_exec`
/// in one store.
struct StoreCompactTask<'a> {
    /// Maybe cancelled by other tasks, or the statement is killed.
    ctx: &'a Context,
    parent_exec: &'a CompactTableTiFlashExec,
    warnings: &'a tidb_goruntime::sync::Mutex<Vec<String>>,
    /// Go `targetStore.Address`.
    address: &'a str,
    start_at: Instant,
    // Fields below are used to output the progress in the log.
    all_physical_tables: usize,
    compacted_physical_tables: usize,
    last_progress_output_at: Instant,
}

impl StoreCompactTask<'_> {
    /// Go `work`; its error stops the other stores.
    fn work(mut self) -> Result<(), StopCompact> {
        let exec = self.parent_exec;
        tidb_logutil::bg_logger().info("Begin compacting table in a store", &self.table_fields());
        self.start_at = Instant::now();
        self.last_progress_output_at = self.start_at;
        // There is no need for partition-level concurrency, as TiFlash will
        // limit table compaction one at a time.
        let physical_tables = match &exec.all_partition_ids {
            Some(_) if !exec.partition_ids.is_empty() => exec.partition_ids.clone(),
            Some(all) => all.clone(),
            None => vec![exec.table_id],
        };
        self.all_physical_tables = physical_tables.len();
        for physical_table_id in physical_tables {
            let compacted = self.compact_one_physical_table(physical_table_id);
            self.compacted_physical_tables += 1;
            match compacted {
                Ok(()) => {}
                // Stop remaining partitions when error happens.
                Err(StopCompact::Store) => return Ok(()),
                // Propagate the error to the errgroup, to stop tasks for
                // other stores.
                Err(StopCompact::AllStores) => return Err(StopCompact::AllStores),
            }
        }
        let mut fields = vec![Field::duration("elapsed", self.start_at.elapsed())];
        fields.extend(self.table_fields());
        tidb_logutil::bg_logger().info("Compact table finished in a store", &fields);
        Ok(())
    }

    fn table_fields(&self) -> Vec<Field> {
        let exec = self.parent_exec;
        vec![
            Field::string("table", exec.table_name.as_str()),
            Field::new("table-id", Value::I64(exec.table_id)),
            Field::new("partition-id", Value::Array(exec.partition_ids.iter().copied().map(Value::I64).collect())),
            Field::string("store-address", self.address),
        ]
    }

    /// Go `logFailure`, and the statement's warning: `compact on store ...
    /// failed: {reason}`, which it returns.
    fn fail(&self, reason: &str, fields: impl FnOnce(&str) -> Vec<Field>) {
        let warning = format!("compact on store {} failed: {reason}", self.address);
        let mut all_fields = self.table_fields();
        all_fields.extend(fields(&warning));
        self.warnings.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(warning);
        tidb_logutil::bg_logger().warn("Compact table failed", &all_fields);
    }

    /// Go `logProgressOptionally`: outputs progress every 10 seconds.
    fn log_progress_optionally(&mut self) {
        if self.last_progress_output_at.elapsed() <= COMPACT_PROGRESS_REPORT_INTERVAL {
            return;
        }
        self.last_progress_output_at = Instant::now();
        let ratio = self.compacted_physical_tables as f64 / self.all_physical_tables as f64;
        let mut fields = vec![
            Field::new("compacted-ratio", Value::F64(ratio)),
            Field::duration("elapsed", self.start_at.elapsed()),
        ];
        fields.extend(self.table_fields());
        fields.push(Field::new("all-physical-tables", Value::U64(self.all_physical_tables as u64)));
        fields.push(Field::new("compacted-physical-tables", Value::U64(self.compacted_physical_tables as u64)));
        tidb_logutil::bg_logger().info("Compact table in progress", &fields);
    }

    /// Go `compactOnePhysicalTable`: compacts one physical table in the
    /// TiFlash store, in an incremental way. Network problems are retried
    /// inside. A physical table that is no longer in the store (maybe caused
    /// by DDL) is no error: the remaining partitions are still compacted.
    fn compact_one_physical_table(&mut self, physical_table_id: i64) -> Result<(), StopCompact> {
        let physical_table = || Field::new("physical-table-id", Value::I64(physical_table_id));
        let mut start_key = Vec::new();
        // This loop is to compact incrementally for all data. Each RPC
        // request will only compact a partial of data.
        loop {
            if self.ctx.err().is_some() {
                return Err(StopCompact::AllStores);
            }
            self.log_progress_optionally();
            let request = CompactRequest {
                logical_table_id: self.parent_exec.table_id,
                physical_table_id,
                start_key,
                ..CompactRequest::default()
            };
            let response = match self.send_request_with_retry(&request) {
                Ok(response) => response,
                Err(error) => {
                    // Even after backoff, the request is still failed.., or
                    // the request is cancelled or timed out. For example, the
                    // store is down. Let's simply don't compact other
                    // partitions.
                    let error = error.to_string();
                    self.fail(&error, |_| vec![physical_table(), tidb_logutil::zap_error(&error)]);
                    return Err(StopCompact::Store);
                }
            };
            if let Some(error) = response.error {
                use compact_error::Error;
                let log_warning = |warning: &str| vec![physical_table(), tidb_logutil::zap_error(warning)];
                match &error.error {
                    // TiFlash reported that there are existing compacting for
                    // the same table. We should stop the whole SQL execution,
                    // including compacting requests to other stores, as
                    // repeatedly compacting the same table is a waste of
                    // resource.
                    Some(Error::ErrCompactInProgress(_)) => {
                        self.fail("table is compacting in progress", log_warning);
                        return Err(StopCompact::AllStores);
                    }
                    // The store is already very busy, don't retry and don't
                    // compact other partitions.
                    Some(Error::ErrTooManyPendingTasks(_)) => {
                        self.fail("store is too busy", log_warning);
                        return Err(StopCompact::Store);
                    }
                    // The physical table does not exist, don't retry this
                    // partition, but other partitions should still be
                    // compacted. This may happen when partition or table is
                    // dropped during the long compaction.
                    Some(Error::ErrPhysicalTableNotExist(_)) => {
                        tidb_logutil::bg_logger().info("Compact physical table skipped", &[
                            Field::string("table", self.parent_exec.table_name.as_str()),
                            Field::new("table-id", Value::I64(self.parent_exec.table_id)),
                            Field::string("store-address", self.address),
                            zap_response_error(&error.error),
                        ]);
                        // We don't need to produce any user warnings.
                        return Ok(());
                    }
                    // Others are unexpected errors, don't retry and don't
                    // compact other partitions.
                    Some(Error::ErrInvalidStartKey(_)) | None => {
                        self.fail("internal error (check logs for details)", |_| {
                            vec![physical_table(), zap_response_error(&error.error)]
                        });
                        return Err(StopCompact::Store);
                    }
                }
            }
            if !response.has_remaining {
                return Ok(());
            }
            // Let's send more compact requests, as there are remaining data
            // to compact.
            if response.compacted_end_key.is_empty() {
                // The TiFlash server returned an invalid compacted end key.
                // This is unexpected...
                self.fail("internal error (check logs for details)", |_| {
                    vec![
                        physical_table(),
                        Field::string("compacted-start-key", tidb_goruntime::go_hex::encode_to_string(&response.compacted_start_key)),
                        Field::string("compacted-end-key", ""),
                    ]
                });
                return Err(StopCompact::Store);
            }
            start_key = response.compacted_end_key.into();
        }
    }

    /// Go `sendRequestWithRetry`: sends one compact request to the store,
    /// backing off and trying again when the network fails.
    fn send_request_with_retry(&self, request: &CompactRequest) -> Result<CompactResponse, tikv_client::Error> {
        let mut bo = RetryBackoffer::new(Default::default(), COMPACT_MAX_BACKOFF_SLEEP_MS);
        loop {
            let error = match self.parent_exec.client.compact(
                self.ctx,
                self.address,
                request.clone(),
                COMPACT_REQUEST_TIMEOUT,
            ) {
                Ok(response) => return Ok(response),
                Err(error) => error,
            };
            // The request is timed out, or cancelled because of Killed: no
            // need to retry.
            let stopped = match error.cause() {
                tikv_client::Error::ContextCanceled | tikv_client::Error::ContextDeadlineExceeded => true,
                tikv_client::Error::GrpcAPI(status) => status.code() == tonic::Code::Cancelled,
                _ => false,
            };
            // Go `bo.Backoff(tikv.BoTiFlashRPC(), err)`, which fails once
            // the sleeps exceed their limit.
            let backed_off = !stopped
                && bo
                    .prepare_backoff(tikv_client::retry::BO_TIFLASH_RPC, None, error.to_string())
                    .is_ok_and(|wait| {
                        let slept = !self.ctx.sleep(wait.duration());
                        bo.finish_backoff(wait, slept).is_ok() && slept
                    });
            if !backed_off {
                return Err(error);
            }
        }
    }
}

/// Go `zap.Any("response-error", resp.GetError().GetError())`: the oneof's
/// wrapper as JSON.
fn zap_response_error(error: &Option<compact_error::Error>) -> Field {
    use compact_error::Error;
    let name = match error {
        Some(Error::ErrInvalidStartKey(_)) => "ErrInvalidStartKey",
        Some(Error::ErrPhysicalTableNotExist(_)) => "ErrPhysicalTableNotExist",
        Some(Error::ErrCompactInProgress(_)) => "ErrCompactInProgress",
        Some(Error::ErrTooManyPendingTasks(_)) => "ErrTooManyPendingTasks",
        None => return Field::new("response-error", Value::Reflect("null".to_owned())),
    };
    Field::new("response-error", Value::Reflect(format!("{{\"{name}\":{{}}}}")))
}
