// Copyright 2023 PingCAP, Inc.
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

package sortexec_test

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/internal/testutil"
	"github.com/pingcap/tidb/pkg/executor/sortexec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

// Test is successful if there is no hang
func executeInFailpoint(t *testing.T, exe *sortexec.SortExec, hardLimit int64, tracker *memory.Tracker) {
	tmpCtx := context.Background()
	err := exe.Open(tmpCtx)
	require.NoError(t, err)

	once := sync.Once{}
	chk := exec.NewFirstChunk(exe)
	for i := 0; i >= 0; i++ {
		err := exe.Next(tmpCtx, chk)
		if err != nil {
			once.Do(func() {
				err = exe.Close()
				require.Equal(t, nil, err)
			})
			break
		}
		if chk.NumRows() == 0 {
			break
		}

		if i == 10 && hardLimit > 0 {
			// Trigger the spill
			tracker.Consume(hardLimit)
			tracker.Consume(-hardLimit)
		}
	}
	once.Do(func() {
		err = exe.Close()
		require.Equal(t, nil, err)
	})
}

func parallelSortTest(t *testing.T, ctx *mock.Context, exe *sortexec.SortExec, schema *expression.Schema, dataSource *testutil.MockDataSource, sortCase *testutil.SortCase) {
	ctx.GetSessionVars().InitChunkSize = 32
	ctx.GetSessionVars().MaxChunkSize = 32
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)

	if exe == nil {
		exe = buildSortExec(sortCase, dataSource)
	}
	dataSource.PrepareChunks()
	resultChunks := executeSortExecutor(t, exe, true)

	err := exe.Close()
	require.NoError(t, err)
	require.True(t, checkCorrectness(schema, exe, dataSource, resultChunks))
}

func failpointTest(t *testing.T, ctx *mock.Context, exe *sortexec.SortExec, sortCase *testutil.SortCase, dataSource *testutil.MockDataSource) {
	ctx.GetSessionVars().InitChunkSize = 32
	ctx.GetSessionVars().MaxChunkSize = 32
	ctx.GetSessionVars().MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker = memory.NewTracker(memory.LabelForSQLText, -1)
	ctx.GetSessionVars().StmtCtx.MemTracker.AttachTo(ctx.GetSessionVars().MemTracker)
	if exe == nil {
		exe = buildSortExec(sortCase, dataSource)
	}
	dataSource.PrepareChunks()
	executeInFailpoint(t, exe, 0, nil)
}

func TestParallelSort(t *testing.T) {
	ctx := mock.NewContext()
	rowNum := 30000
	nvd := 100 // we have two column and should ensure that nvd*nvd is less than rowNum.
	sortCase := &testutil.SortCase{Rows: rowNum, OrderByIdx: []int{0, 1}, Ndvs: []int{nvd, nvd}, Ctx: ctx}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/SlowSomeWorkers", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/SlowSomeWorkers")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort")

	schema := expression.NewSchema(sortCase.Columns()...)
	dataSource := buildDataSource(sortCase, schema)
	exe := buildSortExec(sortCase, dataSource)
	for range 10 {
		parallelSortTest(t, ctx, nil, schema, dataSource, sortCase)
		parallelSortTest(t, ctx, exe, schema, dataSource, sortCase)
	}
}

func TestFailpoint(t *testing.T) {
	ctx := mock.NewContext()
	ctx.GetSessionVars().ExecutorConcurrency = sortexec.ResultChannelCapacity * 2
	rowNum := 65536
	sortCase := &testutil.SortCase{Rows: rowNum, OrderByIdx: []int{0, 1}, Ndvs: []int{0, 0}, Ctx: ctx}
	schema := expression.NewSchema(sortCase.Columns()...)
	dataSource := buildDataSource(sortCase, schema)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/ParallelSortRandomFail", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/ParallelSortRandomFail")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/SlowSomeWorkers", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/SlowSomeWorkers")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort")

	testNum := 30
	exe := buildSortExec(sortCase, dataSource)
	for range testNum {
		failpointTest(t, ctx, nil, sortCase, dataSource)
		failpointTest(t, ctx, exe, sortCase, dataSource)
	}
}

func TestIssue55344(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_max_chunk_size=32")
	tk.MustExec("set @@tidb_init_chunk_size=1")
	tk.MustExec("drop table if exists t0;")
	tk.MustExec("CREATE TABLE t0(c0 BOOL);")
	tk.MustExec("INSERT INTO mysql.opt_rule_blacklist VALUES('predicate_push_down'),('column_prune');")
	tk.MustExec("ADMIN reload opt_rule_blacklist;")

	// Should not be panic
	tk.MustQuery("SELECT t0.c0 FROM t0 WHERE 0 ORDER BY -646041453 ASC;")

	// Test correctness
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("CREATE TABLE t1(c int);")
	valueNum := 1000
	insertedValues := make([]int, 0, valueNum)
	for range valueNum {
		insertedValues = append(insertedValues, rand.Intn(10000))
	}

	insertSQL := fmt.Sprintf("INSERT INTO t1 values (%d)", insertedValues[0])
	for i := 1; i < valueNum; i++ {
		insertSQL = fmt.Sprintf("%s, (%d)", insertSQL, insertedValues[i])
	}
	insertSQL += ";"

	tk.MustExec(insertSQL)
	sort.Ints(insertedValues)

	expectValue := fmt.Sprintf("%d", insertedValues[0])
	for i := 1; i < valueNum; i++ {
		expectValue = fmt.Sprintf("%s\n%d", expectValue, insertedValues[i])
	}

	result := tk.MustQuery("select c from t1 order by c, -646041453;")
	require.Equal(t, expectValue, result.String())
	result = tk.MustQuery("select c from t1 order by -646041453, c;")
	require.Equal(t, expectValue, result.String())
	result = tk.MustQuery("select c from t1 order by c, -646041453, c+1;")
	require.Equal(t, expectValue, result.String())
	result = tk.MustQuery("select c from t1 order by c+1, -646041453, c;")
	require.Equal(t, expectValue, result.String())

	tk.MustExec("delete from mysql.opt_rule_blacklist where name='column_prune' or name='predicate_push_down';")
	tk.MustExec("ADMIN reload opt_rule_blacklist;")
}

func TestIssue74386(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(5))")
	tk.MustExec("INSERT INTO t VALUES (1, NULL), (2, 'b'), (3, 'b'), (4, 'a')")
	tk.MustExec("INSERT INTO mysql.opt_rule_blacklist VALUES('column_prune');")
	tk.MustExec("ADMIN reload opt_rule_blacklist;")
	defer func() {
		tk.MustExec("delete from mysql.opt_rule_blacklist where name='column_prune';")
		tk.MustExec("ADMIN reload opt_rule_blacklist;")
	}()

	// Sort, constant first.
	tk.MustQuery("SELECT a FROM t ORDER BY NULL, a, id").Check(testkit.Rows("<nil>", "a", "b", "b"))
	// Sort, the Desc flag must stay on id.
	tk.MustQuery("SELECT a, id FROM t ORDER BY a, NULL, id DESC").Check(testkit.Rows("<nil> 1", "a 4", "b 3", "b 2"))
	tk.MustQuery("SELECT a, id FROM t ORDER BY NULL, a DESC, 1, id").Check(testkit.Rows("b 2", "b 3", "a 4", "<nil> 1"))
	// TopN shares the same key layout.
	tk.MustQuery("SELECT a, id FROM t ORDER BY NULL, a, id DESC LIMIT 3").Check(testkit.Rows("<nil> 1", "a 4", "b 3"))
	tk.MustQuery("SELECT a, id FROM t ORDER BY a, NULL, id DESC LIMIT 3").Check(testkit.Rows("<nil> 1", "a 4", "b 3"))
}
