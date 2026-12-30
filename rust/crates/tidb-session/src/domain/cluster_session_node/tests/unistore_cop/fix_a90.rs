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

//! Index hints under static partition pruning, recorded from Go into
//! `testdata/fix_a90_go.txt`: Go matches the hints again for every partition,
//! by the table's own name and without `NO_INDEX_LOOKUP_PUSHDOWN`, warns once
//! more for each, and names the unknown partitions of every table's hints.

use super::sql_kit::go_answers;

go_answers! { "fix_a90_go.txt":
    partition_index_hints,
}
