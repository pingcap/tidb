// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `notifier/store.go`: the statements of `tableStore`.

/// Go `tableStore.Insert`'s statement over the bootstrapped notifier table:
/// its arguments are the job id, the sub-job id and the event's JSON.
pub const TABLE_STORE_INSERT: &str = "INSERT INTO mysql.tidb_ddl_notifier \
     (ddl_job_id, sub_job_id, schema_change, processed_by_flag) \
     VALUES (%?, %?, %?, 0)";
