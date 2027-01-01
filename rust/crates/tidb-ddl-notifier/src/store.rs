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

use tidb_sqlescape::SqlArg;

use crate::SchemaChangeEvent;

/// Go `tableStore.Insert`: `execute` runs the statement over the bootstrapped
/// notifier table in the publisher's transaction.
///
/// # Errors
///
/// The event does not encode (through `encode_error`), or `execute`'s error.
pub fn table_store_insert<T, E>(
    ddl_job_id: i64,
    sub_job_id: i64,
    event: &SchemaChangeEvent,
    encode_error: impl FnOnce(serde_json::Error) -> E,
    execute: impl FnOnce(&str, &[SqlArg<'_>]) -> Result<T, E>,
) -> Result<(), E> {
    let event = serde_json::to_vec(event).map_err(encode_error)?;
    let args = [SqlArg::Signed(ddl_job_id), SqlArg::Signed(sub_job_id), SqlArg::bytes(Some(&event))];
    execute(TABLE_STORE_INSERT, &args).map(drop)
}

const TABLE_STORE_INSERT: &str = "INSERT INTO mysql.tidb_ddl_notifier \
     (ddl_job_id, sub_job_id, schema_change, processed_by_flag) \
     VALUES (%?, %?, %?, 0)";
