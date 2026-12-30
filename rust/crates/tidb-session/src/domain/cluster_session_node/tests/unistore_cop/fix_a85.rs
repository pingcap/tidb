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

//! A union scan reads the transaction's buffered rows as its parent asks for
//! them (Go `memTableReader.getMemRowsIter` and `memIndexReader.getMemRowsIter`),
//! recorded from Go into `testdata/fix_a85_go.txt`.

use super::sql_kit::go_answers;

go_answers! { "fix_a85_go.txt":
    a_limit_reads_only_the_buffered_rows_it_needs,
    a_global_index_lookup_finds_the_buffered_row_of_a_year_key,
}
