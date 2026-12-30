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

//! Three builtins that read their arguments as Go strings, recorded from Go
//! into `testdata/fix_a89_go.txt`: a binary literal cast to a vector is text,
//! `LPAD`/`RPAD` make at most `flen` bytes, and a JSON path, a `JSON_SEARCH`
//! escape or a regular expression that is not UTF-8 is refused as Go does.

use super::sql_kit::go_answers;

go_answers! { "fix_a89_go.txt":
    a_hex_literal_is_vector_text,
    padding_stops_at_the_widest_result,
    text_that_is_not_utf_8,
}
