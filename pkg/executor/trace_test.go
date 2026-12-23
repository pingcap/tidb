// Copyright 2018 PingCAP, Inc.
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

package executor_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestTraceExec(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	testSQL := `create table trace (id int PRIMARY KEY AUTO_INCREMENT, c1 int, c2 int, c3 int default 1);`
	tk.MustExec(testSQL)
	tk.MustExec("trace insert into trace (c1, c2, c3) values (1, 2, 3)")
	rows := tk.MustQuery("trace select * from trace where id = 0;").Rows()
	require.GreaterOrEqual(t, len(rows), 1)

	// +---------------------------+-----------------+------------+
	// | operation                 | snapshotTS      | duration   |
	// +---------------------------+-----------------+------------+
	// | session.getTxnFuture      | 22:08:38.247834 | 78.909µs   |
	// |   ├─session.Execute       | 22:08:38.247829 | 1.478487ms |
	// |   ├─session.ParseSQL      | 22:08:38.248457 | 71.159µs   |
	// |   ├─executor.Compile      | 22:08:38.248578 | 45.329µs   |
	// |   ├─session.runStmt       | 22:08:38.248661 | 75.13µs    |
	// |   ├─session.CommitTxn     | 22:08:38.248699 | 13.213µs   |
	// |   └─recordSet.Next        | 22:08:38.249340 | 155.317µs  |
	// +---------------------------+-----------------+------------+
	rows = tk.MustQuery("trace format='row' select * from trace where id = 0;").Rows()
	require.Greater(t, len(rows), 1)
	require.True(t, rowsOrdered(rows))

	rows = tk.MustQuery("trace format='row' delete from trace where id = 0").Rows()
	require.Greater(t, len(rows), 1)
	require.True(t, rowsOrdered(rows))

	rows = tk.MustQuery("trace format='row' analyze table trace").Rows()
	require.Greater(t, len(rows), 1)
	require.True(t, rowsOrdered(rows))

	tk.MustExec("trace format='log' insert into trace (c1, c2, c3) values (1, 2, 3)")
	rows = tk.MustQuery("trace format='log' select * from trace where id = 0;").Rows()
	require.GreaterOrEqual(t, len(rows), 1)
}

func rowsOrdered(rows [][]any) bool {
	for idx := range rows {
		if _, ok := rows[idx][1].(string); !ok {
			return false
		}
		if idx == 0 {
			continue
		}
		if rows[idx-1][1].(string) > rows[idx][1].(string) {
			return false
		}
	}
	return true
}

func TestTracePlanDeprecated(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("use test")
	root.MustExec("create table trace_src(n bigint)")
	root.MustExec("insert into trace_src values (424242)")
	root.MustExec("create table trace_probe(id bigint)")
	root.MustExec("insert into trace_probe values (0)")
	root.MustExec("create masking policy p on trace_src(n) as mask_null(n) restrict on (INSERT_INTO_SELECT, UPDATE_SELECT, DELETE_SELECT, CTAS) enable")
	root.MustExec("create user 'trace_reader'@'%'")
	root.MustExec("grant select on test.trace_src to 'trace_reader'@'%'")
	root.MustExec("grant select on test.trace_probe to 'trace_reader'@'%'")

	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "trace_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	reader.MustExec("set session tidb_enable_non_prepared_plan_cache = 0")
	reader.MustExec("set session tidb_opt_enable_non_eval_scalar_subquery = off")
	reader.MustExec("set session tidb_opt_fix_control = ''")
	reader.MustQuery("select n from trace_src").Check(testkit.Rows("<nil>"))

	for _, tk := range []*testkit.TestKit{root, reader} {
		for _, prefix := range []string{"trace plan ", "trace plan target='estimation' ", "trace plan target='debug' "} {
			require.EqualError(t, tk.QueryToErr(prefix+"select 1"), "this feature has been deprecated")
			require.EqualError(t, tk.QueryToErr(prefix+"select id from trace_probe where id + 0 = (select max(n) from trace_src)"), "this feature has been deprecated")
			tk.MustExec("set @trace_plan_side_effect = 0")
			require.EqualError(t, tk.QueryToErr(prefix+"select (select @trace_plan_side_effect := 1)"), "this feature has been deprecated")
			tk.MustQuery("select @trace_plan_side_effect").Check(testkit.Rows("0"))
		}
	}
}
