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

package issuetest

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
)

// TestSkewDistinctAggConstantArg guards against an unchecked *Column assertion
// when the skew-distinct-agg rewrite decomposes a distinct aggregate whose
// argument is a constant (e.g. count(distinct 1)).
func TestSkewDistinctAggConstantArg(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_opt_skew_distinct_agg=1")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("insert into t values (1, 10), (2, 10), (3, 20)")
	tk.MustQuery("select b, count(distinct 1) from t group by b order by b").
		Check(testkit.Rows("10 1", "20 1"))
	tk.MustQuery("select b, sum(distinct 2) from t group by b order by b").
		Check(testkit.Rows("10 2", "20 2"))
}
