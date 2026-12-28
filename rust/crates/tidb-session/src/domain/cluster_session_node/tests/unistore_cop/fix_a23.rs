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

//! Partitioning is built and checked in the order of Go's
//! `buildTablePartitionInfo`, `checkTableInfoValidWithStmt`,
//! `BuildAddedPartitionInfo` and `CheckAndUpdateAddedPartitionDefinitions`,
//! and its values are stored as Go stores them (`testdata/fix_a23_go.txt`,
//! each section run on Go master).

use super::sql_kit::go_answers;

go_answers! { "fix_a23_go.txt":
    /// Go `buildTablePartitionInfo` checks each definition alone; the list is
    /// checked after the generated columns and the required primary key.
    a_new_partitioned_table_is_checked_in_gos_order,
    /// Go `AddTablePartitions`, `ReorganizePartitions`, `CoalescePartitions`.
    added_and_reorganized_partitions_are_checked_in_gos_order,
    /// Go `AlterTablePartitioning`, whose definition list the owner checks.
    a_repartitioned_table_is_checked_in_gos_order,
    /// Go `generatePartValuesWithTp` and the folding of the list checks.
    partition_values_are_stored_as_go_stores_them,
}
