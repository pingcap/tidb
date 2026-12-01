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

//! Go `pkg/executor/test/cte/cte_test.go` (`TestCTEPanic`), on the mock
//! store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestCTEPanic`.
#[test]
fn test_cte_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    tk.must_exec("create table t1(c1 int)");
    tk.must_exec("insert into t1 values(1), (2), (3)");

    let fp_path_prefix = "github.com/pingcap/tidb/pkg/executor/";
    for fp in ["testCTESeedPanic", "testCTERecursivePanic"] {
        let _fp = tidb_failpoint::enable_for_test(&format!("{fp_path_prefix}{fp}"), &format!(r#"panic("{fp}")"#));
        let err = tk
            .must_exec_to_err("with recursive cte1 as (select c1 from t1 union all select c1 + 1 from cte1 where c1 < 5) select t_alias_1.c1 from cte1 as t_alias_1 inner join cte1 as t_alias_2 on t_alias_1.c1 = t_alias_2.c1 order by c1")
            .to_string();
        assert!(err.contains(fp), "{err}");
    }
}
