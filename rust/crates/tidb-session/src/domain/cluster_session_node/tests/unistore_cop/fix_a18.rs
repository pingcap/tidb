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

//! What `ALTER TABLE` and `RENAME TABLE` answer: Go's `executor.AlterTable`
//! and the methods it calls (`testdata/fix_a18_go.txt`, each section run on Go
//! master).

use super::sql_kit::go_answers;

go_answers! { "fix_a18_go.txt":
    /// Go `alterTable`'s option loop: the options before a refused one stay.
    each_option_of_alter_table_is_its_own_job,
    /// Go `alterTable` counts on from `MaxForeignKeyID`.
    alter_table_names_an_anonymous_foreign_key,
    /// Go `fillMultiSchemaInfo` and `checkMultiSchemaInfo`.
    what_a_multi_schema_change_refuses,
    /// Go `OrderByColumns`, `AlterColumn`, `AlterIndexVisibility`,
    /// `RenameIndex`, `RenameColumn`, `AlterTableCache`, `RenameTable`, ...
    the_small_alter_table_methods_answer_like_go,
    /// Go `AddTablePartitions`, `ReorganizePartitions`,
    /// `hashPartitionManagement`, `ExchangeTablePartition`, ...
    the_partition_methods_answer_like_go,
    /// Go `createIndex`, `CreatePrimaryKey`, `dropIndex`, `AddColumn`,
    /// `DropColumn`, `ModifyColumn` and `ChangeColumn`.
    the_index_and_column_methods_check_in_gos_order,
}
