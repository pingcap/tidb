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

package hashjoin

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

func BenchmarkOneLineJoinTPCCSQLPreparedExecution(b *testing.B) {
	for _, mode := range []struct {
		name    string
		disable bool
	}{
		{name: "OneLineJoin"},
		{name: "HashJoin", disable: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			tk := setupTPCCOneLineJoin(b)
			if mode.disable {
				testfailpoint.Enable(b, disableOneLineJoinFailpoint, "return(true)")
			}
			tk.MustHavePlan(tpccOneLineJoinQuery, mode.name)
			tk.MustExec("set tidb_enable_prepared_plan_cache=1")
			tk.MustExec("set @w_id = 321, @d_id = 1, @c_id = 2439")
			tk.MustExec("prepare one_line_join_stmt from '" + tpccOneLineJoinPreparedQuery + "'")
			execSQL := "execute one_line_join_stmt using @w_id, @d_id, @c_id"
			tk.MustQuery(execSQL).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))
			require.False(b, tk.Session().GetSessionVars().FoundInPlanCache)
			tk.MustQuery(execSQL)
			require.True(b, tk.Session().GetSessionVars().FoundInPlanCache)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tk.MustQuery(execSQL)
				if !tk.Session().GetSessionVars().FoundInPlanCache {
					b.Fatal("prepared plan cache was not hit")
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkOneLineJoinTPCCPreparedStatementAPI(b *testing.B) {
	for _, mode := range []struct {
		name    string
		disable bool
	}{
		{name: "OneLineJoin"},
		{name: "HashJoin", disable: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			tk := setupTPCCOneLineJoin(b)
			if mode.disable {
				testfailpoint.Enable(b, disableOneLineJoinFailpoint, "return(true)")
			}
			tk.MustHavePlan(tpccOneLineJoinQuery, mode.name)
			tk.MustExec("set tidb_enable_prepared_plan_cache=1")

			ctx := b.Context()
			stmtID, _, _, err := tk.Session().PrepareStmt(tpccOneLineJoinPreparedQuery)
			require.NoError(b, err)
			defer func() {
				require.NoError(b, tk.Session().DropPreparedStmt(stmtID))
			}()
			params := expression.Args2Expressions4Test(321, 1, 2439)

			rows, err := executePreparedAndDrain(ctx, tk, stmtID, params)
			require.NoError(b, err)
			require.Equal(b, 1, rows)
			require.False(b, tk.Session().GetSessionVars().FoundInPlanCache)
			rows, err = executePreparedAndDrain(ctx, tk, stmtID, params)
			require.NoError(b, err)
			require.Equal(b, 1, rows)
			require.True(b, tk.Session().GetSessionVars().FoundInPlanCache)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := executePreparedAndDrain(ctx, tk, stmtID, params)
				if err != nil {
					b.Fatal(err)
				}
				if rows != 1 {
					b.Fatalf("execute prepared rows = %d, want 1", rows)
				}
				if !tk.Session().GetSessionVars().FoundInPlanCache {
					b.Fatal("prepared plan cache was not hit")
				}
			}
			b.StopTimer()
		})
	}
}

func executePreparedAndDrain(
	ctx context.Context,
	tk *testkit.TestKit,
	stmtID uint32,
	params []expression.Expression,
) (int, error) {
	rs, err := tk.Session().ExecutePreparedStmt(ctx, stmtID, params)
	if err != nil {
		return 0, err
	}
	return drainRecordSet(ctx, rs)
}

func drainRecordSet(ctx context.Context, rs sqlexec.RecordSet) (int, error) {
	if rs == nil {
		return 0, nil
	}

	rows := 0
	req := rs.NewChunk(nil)
	for {
		err := rs.Next(ctx, req)
		if err != nil {
			_ = rs.Close()
			return 0, err
		}
		if req.NumRows() == 0 {
			return rows, rs.Close()
		}
		rows += req.NumRows()
	}
}
