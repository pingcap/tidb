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

//! Batch DML (`tidb_enable_batch_dml`) against Go's answers
//! (`testdata/batch_dml_go.txt`, recorded on Go master).

use super::sql_kit::*;

go_answers! { "batch_dml_go.txt":
    /// Each batch commits by itself, a failure keeps the batches before it,
    /// and the source reads the snapshot the statement started from.
    batch_dml,
    /// Prepared statements, `autocommit = 0`, UPDATE, which never batches,
    /// and temporary tables.
    batch_dml_statements,
    /// A batched DELETE's foreign-key cascades read the transaction they run
    /// in.
    batch_delete_cascade,
    /// Sources that go on reading after their statement's first commits.
    batch_source_reads,
}
