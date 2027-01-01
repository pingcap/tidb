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

//! Go `pkg/ddl/backfilling.go`'s scan and result of one backfill batch.

use tidb_kv::Key;
use tidb_table::tables::KvTableError;

/// What one reorganization batch did (Go `backfillTaskContext`).
#[derive(Debug, Default)]
pub struct ReorgBatch {
    /// Where the next batch starts.
    pub next_key: Vec<u8>,
    /// Whether the range is exhausted.
    pub done: bool,
    /// Rows (or temporary entries) scanned.
    pub scanned: u64,
    /// Entries written.
    pub added: u64,
    /// The bytes of the records the batch read (keys and values), Go's
    /// `UnpackedBytesReceivedKVTotal` for the scan's collector.
    pub read_bytes: u64,
    /// Row keys the batch locks (Go `txn.LockKeys` in the backfill), for the
    /// caller to commit as lock-only mutations with the batch.
    pub locks: Vec<Vec<u8>>,
    /// A column rewrite's per-row warnings (Go `backfillTaskContext.warnings`
    /// and `warningsCount`): each code's first warning and how often it
    /// recurred, for the job's `ReorgMeta`.
    pub warnings: Vec<(u16, String, i64)>,
}

/// Go `logSlowOperations`: a step that took at least `threshold`
/// milliseconds, or `ddl_slow_threshold` when that is 0.
pub fn log_slow_operations(elapsed: std::time::Duration, slow_msg: &str, threshold: u32) {
    let threshold = match threshold {
        0 => tidb_vardef::DDL_SLOW_OPR_THRESHOLD.load(std::sync::atomic::Ordering::Relaxed),
        threshold => threshold,
    };
    if elapsed >= std::time::Duration::from_millis(threshold.into()) {
        tidb_ddl_logutil::ddl_logger().info(
            "slow operations",
            &[
                tidb_log::Field::new("takeTimes", tidb_log::Value::Duration(tidb_execdetails::exec_details::duration_nanos_i64(elapsed))),
                tidb_log::Field::new("msg", tidb_log::Value::Str(slow_msg.to_owned())),
            ],
        );
    }
}

/// The time between two rows Go's snapshot iterations hand their callbacks,
/// logged when slow.
pub(crate) struct SlowIteration {
    slow_msg: &'static str,
    opr_start_time: std::time::Instant,
}

impl SlowIteration {
    pub(crate) fn start(slow_msg: &'static str) -> Self {
        Self { slow_msg, opr_start_time: std::time::Instant::now() }
    }

    /// The iteration reached its next row.
    pub(crate) fn next(&mut self) {
        let opr_end_time = std::time::Instant::now();
        log_slow_operations(opr_end_time - self.opr_start_time, self.slow_msg, 0);
        self.opr_start_time = opr_end_time;
    }
}

/// Go `iterateSnapshotKeys` as every worker's `fetchRowColVals` calls it: at
/// most `batch_cnt` records of `[start, end)`, each with its key and what
/// `read` makes of it, and the batch whose next key (`getNextKey`) and end
/// they decide.
///
/// # Errors
/// A failed read of the store, or of a record by `read`.
pub(crate) fn iterate_snapshot_keys<R>(
    store: &dyn tidb_kv::storage::TableStorage,
    start: &[u8],
    end: &[u8],
    batch_cnt: usize,
    slow_msg: &'static str,
    mut read: impl FnMut(&[u8], &[u8]) -> Result<R, KvTableError>,
) -> Result<(Vec<(Vec<u8>, R)>, ReorgBatch), KvTableError> {
    let mut records: Vec<(Vec<u8>, R)> = Vec::new();
    let mut batch = ReorgBatch::default();
    let mut slow = SlowIteration::start(slow_msg);
    let mut iter = store.iter(Some(&Key::from(start)), Some(&Key::from(end)))?;
    loop {
        if !iter.valid() {
            batch.done = true;
            break;
        }
        slow.next();
        if records.len() >= batch_cnt {
            break;
        }
        let key = iter.key().as_bytes().to_vec();
        if key.as_slice() >= end {
            batch.done = true;
            break;
        }
        batch.read_bytes += (key.len() + iter.value().len()) as u64;
        let record = read(&key, iter.value())?;
        records.push((key, record));
        // Go `kv.NextUntil(it, util.RowKeyPrefixFilter(it.Key()))`: a row is one key.
        iter.next()?;
    }
    iter.close();
    batch.done |= records.is_empty();
    batch.next_key = match records.last() {
        Some((key, _)) if !batch.done => Key::from(key.as_slice()).next().into_bytes(),
        _ => end.to_vec(),
    };
    Ok((records, batch))
}
