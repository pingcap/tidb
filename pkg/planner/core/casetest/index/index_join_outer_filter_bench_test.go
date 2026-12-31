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

package index

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
)

// Benchmarks for planning an index join whose outer side carries an IN list on the join key. Constant
// propagation copies the list to the probe side, and every probe-side plan the optimizer enumerates checks
// that copy against the outer filter before dropping it. The probe table has several indexes that lead with
// the join key, so many probe-side plans are enumerated. The HashJoin variants plan the same statement
// without that check, as the baseline for what the statement costs to parse and plan anyway.

func benchIndexJoinOuterInList(b *testing.B, hint string, inListSize int) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table bo (a int, b int, v int, primary key (a, b) clustered)")
	tk.MustExec(`create table bi (a int, b int, c int, d int, e int, f int, primary key (a, b, c) clustered,
		key k1 (b, a), key k2 (b, d), key k3 (b, e), key k4 (b, f), key k5 (b, d, e), key k6 (b, a, f))`)
	var sb strings.Builder
	fmt.Fprintf(&sb, "explain format='brief' select /*+ %s(bi) */ * from bo join bi on bi.a = bo.a and bi.b = bo.b where bo.b in (", hint)
	for i := range inListSize {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "%d", i)
	}
	sb.WriteString(")")
	query := sb.String()
	tk.MustQuery(query) // warm up
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tk.MustQuery(query)
	}
}

func BenchmarkIndexJoinOuterInList(b *testing.B) {
	for _, size := range []int{10, 100, 1000, 10000} {
		b.Run(fmt.Sprintf("IndexJoin/in=%d", size), func(b *testing.B) {
			benchIndexJoinOuterInList(b, "inl_join", size)
		})
		b.Run(fmt.Sprintf("HashJoin/in=%d", size), func(b *testing.B) {
			benchIndexJoinOuterInList(b, "hash_join", size)
		})
	}
}
