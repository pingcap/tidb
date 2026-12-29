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

//! An index over a virtual column that reads `DEFAULT(column)`, against the
//! answers a Go TiDB recorded in `testdata/fix_a60_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a60_go.txt":
    index_over_a_virtual_column_with_a_default,
    admin_check_of_a_multi_valued_index_over_a_default,
}
