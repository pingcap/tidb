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

//! `VALUES(col)` over a name its scope does not have, or has twice
//! (`testdata/fix_a41_go.txt`, run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a41_go.txt":
    values_names_the_field_list_in_every_clause,
}
