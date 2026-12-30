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

//! `GETPARAM()` in a prepared statement reads the execution's parameters (Go
//! `builtinGetParamStringSig` over `ParamValues.GetParamValue`), recorded from
//! Go into `testdata/fix_a83_go.txt`.

use super::sql_kit::go_answers;

go_answers! { "fix_a83_go.txt":
    test_get_param_in_a_prepared_statement,
}
