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
    use tidb_ddl::real_tikv_ddl::{cluster_ddl_error, ClusterDdlError};

    /// Go `handleDispatchError` closes the connection for such an error, and
    /// writes nothing.
    #[test]
    fn an_undetermined_cluster_ddl_is_an_undetermined_result() {
        let error = cluster_ddl_error(ClusterDdlError::Undetermined("commit response lost".to_owned()));
        assert!(error.is_result_undetermined());
        assert_eq!(error.message, tidb_terror::ERR_RESULT_UNDETERMINED.message());
    }

}
