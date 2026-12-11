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

//! `ToTiDBErr` over the GC safe-point check's failure: the SQL error keeps
//! the client error's text, Go's local times included, under TiKV's 9006.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_store_driver_error::driver_error::{to_tidb_err, ConvertedDriverError};

/// Go `ToTiDBErr` -> `ErrTxnAbortedByGC` (9006) with client-go's
/// `TxnStartTSTime` / `TxnSafePointTime`: `oracle.GetTimeFromTS` of each
/// timestamp, printed by `time.Time.String()` in the local zone.
#[test]
fn the_sql_error_carries_gos_local_times() {
    // `AS OF TIMESTAMP '2000-01-01 00:00:00'` under a Pacific-time Go
    // server, and that cluster's txn safe point.
    let (start_ts, safe_point) = (248_175_289_958_400_000, 469_896_279_291_330_560);
    let start_time = tidb_go_time_layout::go_unix_milli_string(946_713_600_000);
    let safe_point_time = tidb_go_time_layout::go_unix_milli_string(1_792_512_051_740);
    let expected = format!(
        "GC life time is shorter than transaction duration, transaction start ts is {start_ts} ({start_time}), txn safe point is {safe_point} ({safe_point_time})"
    );
    let error = tikv_client::Error::TransactionAbortedByGc(
        tikv_client::error::TransactionAbortedByGcError {
            transaction_start_timestamp: start_ts,
            transaction_start_time: tikv_client::oracle::get_time_from_ts(start_ts),
            transaction_safe_point: safe_point,
            transaction_safe_point_time: tikv_client::oracle::get_time_from_ts(safe_point),
        },
    );
    let ConvertedDriverError::Terror(converted) = to_tidb_err(&error) else {
        panic!("a GC-aborted read must use the TiKV error catalog")
    };
    assert_eq!(converted.code().value(), 9006);
    assert_eq!(converted.message(), expected);
}
