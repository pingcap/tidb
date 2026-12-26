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

//! Go `pkg/lightning/common`. Ported so far: `storage.go` and
//! `storage_unix.go`, which the DXF node resource reads, and the parts of
//! `errors.go` and `util.go` the KV encoder reads; the package's other files
//! come with their callers.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod errors;
mod util;
pub use util::{
    encode_int_row_id, escape_identifier, get_auto_random_column, retry, skip_read_row_count, table_has_auto_id,
    table_has_auto_row_id, unique_table, write_mysql_identifier, DEFAULT_IMPORTANT_VARIABLES,
    DEFAULT_IMPORT_VARIABLES_TIDB,
};

mod storage;

pub use storage::{get_storage_size, min_free_disk_bytes, same_disk, StorageSize, DISK_CAPACITY_THRESHOLD};

mod retry;
pub use retry::{is_retryable_error, WriteTooSlow};
