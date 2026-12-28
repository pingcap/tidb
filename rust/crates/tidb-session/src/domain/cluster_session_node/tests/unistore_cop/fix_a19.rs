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

//! What creating and dropping a schema, a table, a view, a sequence and a
//! placement policy answer: the methods of Go's `executor`
//! (`testdata/fix_a19_go.txt`, each section run on Go master).

use super::sql_kit::go_answers;

go_answers! { "fix_a19_go.txt":
    /// Go `CreateTable`: `BuildTableInfoWithStmt` once, under the schema's
    /// charset and after the schema is found.
    a_table_is_built_once_under_its_databases_charset,
    /// Go `CreateView`, `CreateSequence` and `AlterSequence`.
    views_and_sequences_are_created_like_go,
    /// Go `dropTableObject` and `DropSchema`.
    what_a_drop_answers,
    /// Go `CreateSchema`, `AlterSchema` and the placement policy methods.
    schemas_and_placement_policies_answer_like_go,
}
