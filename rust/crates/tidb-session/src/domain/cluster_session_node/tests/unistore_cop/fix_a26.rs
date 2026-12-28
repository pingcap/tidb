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

//! What the `information_schema` readers list and in which order, and what
//! they say of a column, beside Go's `memtableRetriever`.

use super::sql_kit::go_answers;

go_answers! { "fix_a26_go.txt":
    /// Go `InfoSchemaBaseExtractor.ListSchemasAndTables`: the schemas by
    /// lower-case name and the tables of each as the infoschema holds them;
    /// the names alone come from the version-2 name index, last name first.
    information_schema_lists_in_gos_order,
    /// Go `setDataFromTableConstraints` prints `mysql.PrimaryKeyName`.
    the_primary_constraint_is_named_as_stored,
    /// Go `table.NewColDesc` for SHOW COLUMNS and `COLUMNS`: a view's column
    /// keeps its stored flags under its planned type, a computed TIMESTAMP
    /// default is evaluated, and a view that no longer resolves warns.
    columns_describes_a_view_and_a_computed_default,
    /// A session's temporary table hides the stored one from a lookup by
    /// name, not from a listing of the schema.
    a_temporary_table_among_the_listed_ones,
}
