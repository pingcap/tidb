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

//! CREATE TABLE judges a statement in the order of Go's
//! `BuildTableInfoWithStmt`: the columns and their constraints, then the
//! indexes, then the table's options; and the names and refusals of CHECK
//! constraints and expression indexes; ALTER TABLE ... ADD COLUMN likewise
//! (`testdata/fix_a22_go.txt`, each section
//! run on Go master).

use super::sql_kit::go_answers;

go_answers! { "fix_a22_go.txt":
    /// Go `buildColumnsAndConstraints` and `BuildTableInfo`.
    constraints_are_judged_in_the_order_they_are_written,
    /// Go `BuildTableInfoWithStmt`: `handleTableOptions`,
    /// `setTableAutoRandomBits` and the rest come last.
    table_options_are_read_after_the_columns_and_the_constraints,
    /// Go `processAndCheckDefaultValueAndColumn`.
    a_columns_checks_run_in_order,
    /// Go `expression.WithTableInfo` over the visible columns.
    an_expression_never_reads_an_expression_indexs_hidden_column,
    /// Go `checkConstraintNames` and `CreateCheckConstraint`.
    the_names_of_check_constraints,
    /// Go quotes `v.String()` (lower case), or `v.Name` and `OrigColName()`
    /// (as written) for a hidden column, the table of `WithTableInfo` and
    /// `DEFAULT(col)`.
    an_unknown_column_is_quoted_as_go_quotes_it,
    /// Go `checkAndCreateNewColumn` and `CreateNewColumn`.
    a_new_column_is_checked_in_gos_order,
    /// Go `handleTableName` under `inSequenceFunction`.
    a_statement_resolves_the_sequences_it_names,
}
