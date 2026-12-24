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

	// SET_VAR hints only affect the traced statement, see issue #74681.
	tk.MustExec("create session binding for select c2 from trace where c2 = 1 using select /*+ SET_VAR(tidb_max_keys_read=999) */ c2 from trace where c2 = 1")
	for _, sql := range []string{
		"trace format='row' select /*+ SET_VAR(tidb_max_keys_read=999) */ * from trace",
		"trace format='json' select /*+ SET_VAR(tidb_max_keys_read=999) */ * from trace",
		"trace format='log' select /*+ SET_VAR(tidb_max_keys_read=999) */ * from trace",
		// The traced statement fails after the hint has been applied.
		"trace select /*+ SET_VAR(tidb_max_keys_read=999) */ no_such_column from trace",
		// The hint comes from a binding.
		"trace select c2 from trace where c2 = 1",
	} {
		t.Run(sql, func(t *testing.T) {
			tk := testkit.NewTestKitWithSession(t, store, tk.Session())
			tk.MustExec("set @@session.tidb_max_keys_read = 7")
			tk.MustQuery(sql)
			tk.MustQuery("select @@session.tidb_max_keys_read").Check(testkit.Rows("7"))
		})
	}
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
