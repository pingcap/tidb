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

//! The ALTER TABLE actions a job changes in one step: Go's `on...` functions
//! of `ddl/table.go`, `ddl/index.go`, `ddl/column.go` and
//! `ddl/engine_attribute.go` (`testdata/fix_a20_go.txt`, each section run on
//! Go master).

use super::sql_kit::{exec_all, go_answers, q, session};
use super::*;

go_answers! { "fix_a20_go.txt":
    /// Go `renameIndexes`: the index a MODIFY COLUMN of the same statement
    /// builds in place of the renamed one takes the new name too.
    a_rename_index_reaches_the_index_a_modify_column_builds,
    /// The same with the RENAME INDEX first.
    a_rename_index_before_the_modify_column,
    /// Go `setIndexVisibility`: also the index a MODIFY COLUMN builds.
    an_index_visibility_beside_a_modify_column,
    /// Go `renameIndexes` and `renameHiddenColumns`.
    a_renamed_index_keeps_its_rows_and_its_hidden_column,
    /// Go `checkAlterTableCharset`: a table charset it already has is a job
    /// when a column has another one.
    a_table_charset_change_looks_at_every_column,
    /// Go `ShardRowID`: `verifyNoOverflowShardBits` before the job.
    shard_row_id_bits_are_checked_before_the_job,
    /// Go `AlterTableEngineAttribute`.
    an_engine_attribute_is_checked,
    /// Go `AlterColumn`, `AlterIndexVisibility`, `RenameIndex`,
    /// `DropForeignKey` and the refusals of a cached table.
    alter_column_default_and_index_visibility,
}

/// Go's `renameIndexes` replaces the first `d` of `_Idx$_d_0`, the one in the
/// prefix, and does not find `aBC` in a name built from `Abc`; the MODIFY
/// COLUMN then waits for its index for ever. Rust renames the index's part of
/// the name only.
#[test]
fn a_rename_index_that_go_loses_reaches_the_modify_column() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(
        &mut tk,
        &[
            "create table t (a int, b int, index d(a), index Abc(b))",
            "insert into t values (1, 10), (2, 20)",
            "alter table t rename index d to j, modify column a char(10)",
            "alter table t rename index aBC to K, modify column b char(10)",
            "admin check table t",
        ],
    );
    let create = q(&mut tk, "show create table t").remove(0).remove(1);
    assert!(create.contains("KEY `j` (`a`),\n  KEY `K` (`b`)\n"), "{create}");
    assert_eq!(q(&mut tk, "select b from t use index (j) where a = '2'"), [["20"]]);
    assert_eq!(q(&mut tk, "select a from t use index (k) where b = '10'"), [["1"]]);
}
