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

//! The schema diffs each action stores, Go's `updateSchemaVersion`
//! (`ddl/schema_version.go`), as Go master stored them
//! (`testdata/schema_diffs_go.txt`).

use super::sql_kit::go_answers;

go_answers! { "schema_diffs_go.txt":
    /// The table actions: `updateSchemaVersion` with one table.
    the_schema_diffs_of_tables,
    /// `SetSchemaDiffForCreateView`.
    the_schema_diffs_of_views_and_sequences,
    /// The database actions.
    the_schema_diffs_of_databases,
    /// `SetSchemaDiffForExchangeTablePartition`, `…TruncateTablePartition`,
    /// `…DropTablePartition`, `…ReorganizePartition` and `…PartitionModify`.
    the_schema_diffs_of_partitions,
    /// The same with a global index.
    the_schema_diffs_of_partitions_with_global_indexes,
    /// The placement actions, and `SetSchemaDiffForTruncateTable`.
    the_schema_diffs_of_placement,
    /// `SetSchemaDiffForRenameTable`, `…RenameTables` and `…CreateTable`, with
    /// the related tables of the foreign keys.
    the_schema_diffs_of_foreign_keys,
    /// `SetSchemaDiffForRecoverTable` and `…RecoverSchema`.
    the_schema_diffs_of_recovery,
    /// The materialized view actions.
    the_schema_diffs_of_materialized_views,
    /// Resource groups, masking policies, checks and table options.
    the_schema_diffs_of_other_objects,
}
