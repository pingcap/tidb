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
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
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

func TestTraceMaskingPolicy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("use test")
	root.MustExec("create table trace_source (id int primary key, c varchar(20))")
	root.MustExec("create table trace_destination (c varchar(20))")
	root.MustExec("insert into trace_source values (314159, 'sample')")
	root.MustExec("create masking policy trace_mask on trace_source(c) as mask_full(c) restrict on (insert_into_select) enable")
	root.MustExec("create user 'trace_reader'@'%'")
	root.MustExec("grant select on test.trace_source to 'trace_reader'@'%'")
	root.MustExec("grant select, insert on test.trace_destination to 'trace_reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "trace_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	reader.Session().GetSessionVars().EnableRedactLog = "OFF"

	t.Run("masked child rows", func(t *testing.T) {
		var values []string
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/observeTraceChildRows", func(rows *chunk.Chunk) {
			for i := range rows.NumRows() {
				values = append(values, rows.GetRow(i).GetString(0))
			}
		})
		for _, tc := range []struct{ predicate, operator string }{
			{"where id = 314159", "Point_Get"},
			{"where id between 314159 and 314161", "TableRangeScan"},
		} {
			sql := "select c from trace_source " + tc.predicate
			require.Contains(t, fmt.Sprint(reader.MustQuery("explain "+sql).Rows()), tc.operator)
			values = nil
			reader.MustQuery("trace " + sql)
			require.Equal(t, []string{"XXXXXX"}, values, sql)
		}
	})

	t.Run("restricted copy", func(t *testing.T) {
		const copySQL = "insert into trace_destination select c from trace_source"
		reader.MustGetErrCode(copySQL, errno.ErrAccessDeniedToMaskedColumn)
		for _, trace := range []struct {
			prefix string
			column int
			event  string
		}{
			{"trace ", 0, fmt.Sprintf("execute with error(%d)", errno.ErrAccessDeniedToMaskedColumn)},
			{"trace format='log' ", 1, fmt.Sprintf("execute with error(%d):", errno.ErrAccessDeniedToMaskedColumn)},
		} {
			rows := reader.MustQuery(trace.prefix + copySQL).Rows()
			require.True(t, traceContainsEvent(rows, trace.column, trace.event), "missing denial in %s", trace.prefix)
			reader.MustQuery("select c from trace_destination").Check(testkit.Rows())
		}
	})

	t.Run("scan range redaction", func(t *testing.T) {
		const sql = "trace format='log' select c from trace_source where id between 314159 and 314161"
		rows := reader.MustQuery(sql).Rows()
		require.True(t, traceContainsEvent(rows, 1, "table scan table: trace_source, range: [[?,?]]"))
		for _, row := range rows {
			event := row[1].(string)
			if strings.HasPrefix(event, "table scan table: trace_source, range:") {
				require.NotContains(t, event, "314159")
				require.NotContains(t, event, "314161")
			}
		}
	})
}

func traceContainsEvent(rows [][]any, column int, event string) bool {
	for _, row := range rows {
		if strings.Contains(row[column].(string), event) {
			return true
		}
	}
	return false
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
