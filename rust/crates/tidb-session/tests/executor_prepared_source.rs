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

//! Go `tests/integrationtest/t/executor/prepared.test`.

use crate::support::testkit::*;

/// Go issue 28087: an IN over a BIT column with binary-literal parameters.
/// The first parameter disables the plan cache and is materialized; the rest
/// stay parameters whose CURRENT type (a binary string) the IN's INT cast
/// reads (Go `WrapWithCastAsInt`'s `expr.GetType(evalCtx)`).
#[test]
fn test_issue_28087_bit_in_binary_literal_parameters() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE IDT_26207 (col1 bit(1))");
    tk.must_exec("insert into  IDT_26207 values(0x0), (0x1)");
    tk.must_exec("prepare stmt from 'select hex(t1.col1) from IDT_26207 as t1 left join IDT_26207 as t2 on t1.col1 = t2.col1 where t1.col1 in (?, ?, ?)'");
    tk.must_exec("set @a=0x01, @b=0x01, @c=0x01");
    tk.must_query("execute stmt using @a,@b,@c").check(["1"]);
    tk.must_exec("set @a=0x00, @b=0x00, @c=0x01");
    tk.must_query("execute stmt using @a,@b,@c")
        .sort()
        .check(["0", "1"]);
}
