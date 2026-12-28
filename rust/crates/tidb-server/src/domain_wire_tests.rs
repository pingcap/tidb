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

//! Wire-level checks of the session API's error verdicts: what the MySQL front
//! end writes (or refuses to write) for an error the domain produced.

#[cfg(test)]
mod tests {
    use crate::connection_writers::error_payload;
    use tidb_ddl::real_tikv_ddl::{cluster_ddl_error, ClusterDdlError};

    /// Go `handleDispatchError` closes the connection for such an error, and
    /// writes nothing.
    #[test]
    fn an_undetermined_cluster_ddl_is_an_undetermined_result() {
        let error = cluster_ddl_error(ClusterDdlError::Undetermined("commit response lost".to_owned()));
        assert!(error.is_result_undetermined());
        assert_eq!(error.message, tidb_terror::ERR_RESULT_UNDETERMINED.message());
    }

    #[test]
    fn commit_backoff_error_is_coded_on_the_wire() {
        let query_error = tidb_store_driver_error::pessimistic_lock_error::backoff_exhausted_to_sql_error(
            tikv_client::retry::BO_STALE_CMD.terminal_error,
            "staleCommand backoffer exhausted",
        );
        let packet = error_payload(&query_error, true);
        assert_eq!(packet[0], 0xff);
        assert_eq!(
            u16::from_le_bytes([packet[1], packet[2]]),
            tidb_errno::errcode::ErrTiKVStaleCommand
        );
        assert!(String::from_utf8_lossy(&packet[9..]).contains("TiKV server reports stale command"));
    }
}
