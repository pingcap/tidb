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

//! Go `pkg/ddl/backfilling.go`'s result of one backfill batch.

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
