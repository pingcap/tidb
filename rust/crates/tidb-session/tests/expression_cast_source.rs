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

//! Go `tests/integrationtest/t/expression/cast.test`.

use crate::support::testkit::*;

/// Go `TestCastTimeAsYear`: `builtinCastDurationAsIntSig` with a YEAR result
/// type converts through `Duration.ConvertToYear` -- the TIME mixed into the
/// current date -- whether the cast is folded at plan time or stored.
#[test]
fn test_cast_time_as_year() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (y year)");
    tk.must_exec("insert into t values (cast('14:15' as time))");
    tk.must_query("select 1 from t where y = YEAR(CURDATE())")
        .check(["1"]);
    tk.must_query("select cast(cast('14:15' as time) as year) = YEAR(CURDATE())")
        .check(["1"]);
}
