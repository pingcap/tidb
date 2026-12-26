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

//! Tests of a stored table over the executor's statement context.

use tidb_datatype::{new_collation_enabled, Datum, FieldType, SessionTimeZone};
use tidb_expr::expression::Expression;
use tidb_kv::storage::{StorageError, TableStorage};
use tidb_kv::Key;
use tidb_table::tables::*;
use tidb_tablecodec::table_key::encode_row_key_with_handle;

mod tests;
mod tests_nonpublic_columns;
mod tests_row_decoder;
