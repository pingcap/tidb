// Copyright 2022 PingCAP, Inc.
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

package ddl_test

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	ingesttestutil "github.com/pingcap/tidb/pkg/ddl/ingest/testutil"
	testddlutil "github.com/pingcap/tidb/pkg/ddl/testutil"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/terror"
	sessiontypes "github.com/pingcap/tidb/pkg/session/types"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

const indexModifyLease = 600 * time.Millisecond

func mockSPFreshBootstrapEndpoint(t *testing.T) string {
	t.Helper()
	endpoint, _, _ := mockSwitchableSPFreshBootstrapEndpoint(t)
	return endpoint
}

func mockCountingSPFreshBootstrapEndpoint(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	endpoint, calls, _ := mockSwitchableSPFreshBootstrapEndpoint(t)
	return endpoint, calls
}

func mockSwitchableSPFreshBootstrapEndpoint(t *testing.T) (string, *atomic.Int64, *atomic.Bool) {
	t.Helper()
	var calls atomic.Int64
	var failBootstrap atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "unexpected SPFresh request method", http.StatusBadRequest)
			return
		}
		fail := false
		switch r.URL.Path {
		case "/spfresh/bootstrap":
			calls.Add(1)
			fail = failBootstrap.Load()
		case "/spfresh/teardown":
		default:
			http.Error(w, "unexpected SPFresh request", http.StatusBadRequest)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if fail {
			http.Error(w, "SPFresh bootstrap failed", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server.URL, &calls, &failBootstrap
}

func disableDistTaskAndFastReorg(t *testing.T) {
	t.Helper()
	prevEnableDistTask := variable.EnableDistTask.Load()
	prevEnableFastReorg := variable.EnableFastReorg.Load()
	variable.EnableDistTask.Store(false)
	variable.EnableFastReorg.Store(false)
	t.Cleanup(func() {
		variable.EnableDistTask.Store(prevEnableDistTask)
		variable.EnableFastReorg.Store(prevEnableFastReorg)
	})
}

func buildCreateTableInfoForBatch(t *testing.T, store kv.Storage, sctx sessionctx.Context, sql string) *model.TableInfo {
	t.Helper()
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	createStmt := stmt.(*ast.CreateTableStmt)
	tbInfo, err := ddl.BuildTableInfoFromAST(ddl.NewMetaBuildContextWithSctx(sctx), createStmt, store)
	require.NoError(t, err)
	return tbInfo
}

func TestAddPrimaryKey1(t *testing.T) {
	testAddIndex(t, testPlain, "create table test_add_index (c1 bigint, c2 bigint, c3 bigint, unique key(c1))", "primary")
}

func TestAddPrimaryKey2(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, key(c1))
			      partition by range (c3) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "primary")
}

func TestAddPrimaryKey3(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, key(c1))
			      partition by hash (c3) partitions 4;`, "primary")
}

func TestAddPrimaryKey4(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, key(c1))
			      partition by range columns (c3) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "primary")
}

func TestAddIndex1(t *testing.T) {
	testAddIndex(t, testPlain,
		"create table test_add_index (c1 bigint, c2 bigint, c3 bigint, primary key(c1))", "")
}

func TestAddIndex1WithShardRowID(t *testing.T) {
	testAddIndex(t, testPartition|testShardRowID,
		"create table test_add_index (c1 bigint, c2 bigint, c3 bigint) SHARD_ROW_ID_BITS = 4 pre_split_regions = 4;", "")
}

func TestAddIndex2(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, primary key(c1))
			      partition by range (c1) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "")
}

func TestAddIndex2WithShardRowID(t *testing.T) {
	testAddIndex(t, testPartition|testShardRowID,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint)
				  SHARD_ROW_ID_BITS = 4 pre_split_regions = 4
			      partition by range (c1) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "")
}

func TestAddIndex3(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, primary key(c1))
			      partition by hash (c1) partitions 4;`, "")
}

func TestAddIndex3WithShardRowID(t *testing.T) {
	testAddIndex(t, testPartition|testShardRowID,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint)
				  SHARD_ROW_ID_BITS = 4 pre_split_regions = 4
			      partition by hash (c1) partitions 4;`, "")
}

func TestAddIndex4(t *testing.T) {
	testAddIndex(t, testPartition,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, primary key(c1))
			      partition by range columns (c1) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "")
}

func TestAddIndex4WithShardRowID(t *testing.T) {
	testAddIndex(t, testPartition|testShardRowID,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint)
				  SHARD_ROW_ID_BITS = 4 pre_split_regions = 4
			      partition by range columns (c1) (
			      partition p0 values less than (3440),
			      partition p1 values less than (61440),
			      partition p2 values less than (122880),
			      partition p3 values less than (204800),
			      partition p4 values less than maxvalue)`, "")
}

func TestAddIndex5(t *testing.T) {
	testAddIndex(t, testClusteredIndex,
		`create table test_add_index (c1 bigint, c2 bigint, c3 bigint, primary key(c2, c3))`, "")
}

type testAddIndexType uint8

const (
	testPlain          testAddIndexType = 1
	testPartition      testAddIndexType = 1 << 1
	testClusteredIndex testAddIndexType = 1 << 2
	testShardRowID     testAddIndexType = 1 << 3
)

func testAddIndex(t *testing.T, tp testAddIndexType, createTableSQL, idxTp string) {
	isTestShardRowID := (testShardRowID & tp) > 0
	// we wrap type on store to implement WithDDLChecker, but shard row ID test will fail at checking the type of store
	// sp, ok := d.store.(kv.SplittableStore)
	// since hard row ID is not in the use case of SchemaTracker(WithDDLChecker) by design, we disable it
	var opts []mockstore.MockTiKVStoreOption
	if !isTestShardRowID {
		opts = append(opts, mockstore.WithDDLChecker())
	}

	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, opts...)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	isTestPartition := (testPartition & tp) > 0
	if isTestShardRowID {
		atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
		tk.MustExec("set global tidb_scatter_region = 'table'")
		defer func() {
			atomic.StoreUint32(&ddl.EnableSplitTableRegion, 0)
			tk.MustExec("set global tidb_scatter_region = ''")
		}()
	}
	if (testClusteredIndex & tp) > 0 {
		tk.Session().GetSessionVars().EnableClusteredIndex = variable.ClusteredIndexDefModeOn
	}
	tk.MustExec("drop table if exists test_add_index")
	tk.MustExec(createTableSQL)

	done := make(chan error, 1)
	start := -10
	num := defaultBatchSize
	// first add some rows
	batchInsert(tk, "test_add_index", start, num)

	// Add some discrete rows.
	maxBatch := 20
	batchCnt := 100
	otherKeys := make([]int, 0, batchCnt*maxBatch)
	// Make sure there are no duplicate keys.
	base := defaultBatchSize * 20
	for i := 1; i < batchCnt; i++ {
		if isTestShardRowID {
			base = i % 4 << 61
		}
		n := base + i*defaultBatchSize + i
		for j := 0; j < rand.Intn(maxBatch); j++ {
			n += j
			sql := fmt.Sprintf("insert into test_add_index values (%d, %d, %d)", n, n, n)
			tk.MustExec(sql)
			otherKeys = append(otherKeys, n)
		}
	}
	// Encounter the value of math.MaxInt64 in middle of
	v := math.MaxInt64 - defaultBatchSize/2
	tk.MustExec(fmt.Sprintf("insert into test_add_index values (%d, %d, %d)", v, v, v))
	otherKeys = append(otherKeys, v)

	addIdxSQL := fmt.Sprintf("alter table test_add_index add %s key c3_index(c3)", idxTp)
	testddlutil.SessionExecInGoroutine(store, "test", addIdxSQL, done)

	deletedKeys := make(map[int]struct{})

	ticker := time.NewTicker(indexModifyLease / 2)
	defer ticker.Stop()
LOOP:
	for {
		select {
		case err := <-done:
			if err == nil {
				break LOOP
			}
			require.NoError(t, err)
		case <-ticker.C:
			// When the server performance is particularly poor,
			// the adding index operation can not be completed.
			// So here is a limit to the number of rows inserted.
			if num > defaultBatchSize*10 {
				break
			}
			step := 5
			// delete some rows, and add some data
			for i := num; i < num+step; i++ {
				n := rand.Intn(num)
				deletedKeys[n] = struct{}{}
				sql := fmt.Sprintf("delete from test_add_index where c1 = %d", n)
				tk.MustExec(sql)
				sql = fmt.Sprintf("insert into test_add_index values (%d, %d, %d)", i, i, i)
				tk.MustExec(sql)
			}
			num += step
		}
	}

	if isTestShardRowID {
		rows := tk.MustQuery("show table test_add_index regions").Rows()
		require.GreaterOrEqual(t, len(rows), 16)
		tk.MustExec("admin check table test_add_index")
		return
	}

	// get exists keys
	keys := make([]int, 0, num)
	for i := start; i < num; i++ {
		if _, ok := deletedKeys[i]; ok {
			continue
		}
		keys = append(keys, i)
	}
	keys = append(keys, otherKeys...)

	// test index key
	expectedRows := make([][]any, 0, len(keys))
	for _, key := range keys {
		expectedRows = append(expectedRows, []any{fmt.Sprintf("%v", key)})
	}
	tk.MustQuery(fmt.Sprintf("select c1 from test_add_index where c3 >= %d order by c1", start)).Check(expectedRows)
	tk.MustExec("admin check table test_add_index")
	if isTestPartition {
		return
	}

	// TODO: Support explain in future.
	// rows := tk.MustQuery("explain select c1 from test_add_index where c3 >= 100").Rows()
	// ay := dumpRows(c, rows)
	// require.Contains(t, fmt.Sprintf("%v", ay), "c3_index")

	// get all row handles
	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	tbl := external.GetTableByName(t, tk, "test", "test_add_index")
	handles := kv.NewHandleMap()
	err := tables.IterRecords(tbl, tk.Session(), tbl.Cols(),
		func(h kv.Handle, data []types.Datum, cols []*table.Column) (bool, error) {
			handles.Set(h, struct{}{})
			return true, nil
		})
	require.NoError(t, err)

	// check in index
	var nidx table.Index
	idxName := "c3_index"
	if len(idxTp) != 0 {
		idxName = "primary"
	}
	for _, tidx := range tbl.Indices() {
		if tidx.Meta().Name.L == idxName {
			nidx = tidx
			break
		}
	}
	// Make sure there is index with name c3_index.
	require.NotNil(t, nidx)
	require.Greater(t, nidx.Meta().ID, int64(0))
	txn, err := tk.Session().Txn(true)
	require.NoError(t, err)
	require.NoError(t, txn.Rollback())

	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	tk.MustExec("admin check table test_add_index")
	tk.MustExec("drop table test_add_index")
}

func TestAddIndexForGeneratedColumn(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(y year NOT NULL DEFAULT '2155')")
	for i := 0; i < 50; i++ {
		tk.MustExec("insert into t values (?)", i)
	}
	tk.MustExec("insert into t values()")
	tk.MustExec("ALTER TABLE t ADD COLUMN y1 year as (y + 2)")

	tbl := external.GetTableByName(t, tk, "test", "t")
	for _, idx := range tbl.Indices() {
		require.False(t, strings.EqualFold(idx.Meta().Name.L, "idx_c2"))
	}

	tk.MustExec("delete from t where y = 2155")
	tk.MustExec("alter table t add index idx_y(y1)")
	tk.MustExec("alter table t drop index idx_y")

	// Fix issue 9311.
	tk.MustExec("drop table if exists gcai_table")
	tk.MustExec("create table gcai_table (id int primary key);")
	tk.MustExec("insert into gcai_table values(1);")
	tk.MustExec("ALTER TABLE gcai_table ADD COLUMN d date DEFAULT '9999-12-31';")
	tk.MustExec("ALTER TABLE gcai_table ADD COLUMN d1 date as (DATE_SUB(d, INTERVAL 31 DAY));")
	tk.MustExec("ALTER TABLE gcai_table ADD INDEX idx(d1);")
	tk.MustQuery("select * from gcai_table").Check(testkit.Rows("1 9999-12-31 9999-11-30"))
	tk.MustQuery("select d1 from gcai_table use index(idx)").Check(testkit.Rows("9999-11-30"))
	tk.MustExec("admin check table gcai_table")
	// The column is PKIsHandle in generated column expression.
	tk.MustExec("ALTER TABLE gcai_table ADD COLUMN id1 int as (id+5);")
	tk.MustExec("ALTER TABLE gcai_table ADD INDEX idx1(id1);")
	tk.MustQuery("select * from gcai_table").Check(testkit.Rows("1 9999-12-31 9999-11-30 6"))
	tk.MustQuery("select id1 from gcai_table use index(idx1)").Check(testkit.Rows("6"))
	tk.MustExec("admin check table gcai_table")
}

func TestAnalyzeStuck(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_add_index_stuck")
	tk.MustExec("create table t_add_index_stuck (c1 int, c2 int, c3 int)")

	for i := 0; i < 10; i++ {
		tk.MustExec("insert into t_add_index_stuck values (?, ?, ?)", i, i, i)
	}

	oldCumulativeTimeout := ddl.DefaultCumulativeTimeout
	defer func() {
		ddl.DefaultCumulativeTimeout = oldCumulativeTimeout
	}()
	ddl.DefaultCumulativeTimeout = 2 * time.Second

	// enable failpoint to simulate analyze stuck
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", func() {
		time.Sleep(ddl.DefaultCumulativeTimeout + 10*time.Second)
	})

	done := make(chan error, 1)
	go func() {
		_, err := tk.Session().Execute(context.Background(), "alter table t_add_index_stuck add index c3_index(c3)")
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10*time.Second + time.Minute):
		t.Fatalf("add index did not finish in expected time")
	}

	tbl := external.GetTableByName(t, tk, "test", "t_add_index_stuck")
	var found bool
	for _, idx := range tbl.Indices() {
		if strings.EqualFold(idx.Meta().Name.L, "c3_index") {
			found = true
			break
		}
	}
	require.True(t, found)

	// verify analyze eventually executes successfully by checking stats_meta
	require.Eventually(t, func() bool {
		rows := tk.MustQuery("show stats_meta where table_name = 't_add_index_stuck'").Rows()
		return len(rows) > 0
	}, time.Minute, 200*time.Millisecond)

	go func() {
		_, err := tk.Session().Execute(context.Background(), "alter table t_add_index_stuck modify column c2 bigint")
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10*time.Second + time.Minute):
		t.Fatalf("modify column did not finish in expected time")
	}

	require.Eventually(t, func() bool {
		rows := tk.MustQuery("show stats_meta where table_name = 't_add_index_stuck'").Rows()
		return len(rows) > 0
	}, time.Minute, 200*time.Millisecond)
}

func TestAnalyzeOwnerResignNoReRun(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomainWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
	tk.MustExec("drop table if exists t_analyze_owner_resign")
	tk.MustExec("create table t_analyze_owner_resign (c1 int, c2 int, key(c2))")
	for i := 0; i < 10; i++ {
		tk.MustExec("insert into t_analyze_owner_resign values (?, ?)", i, i)
	}

	var callCount int32
	var resignedFlag int32

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", func() {
		atomic.AddInt32(&callCount, 1)
	})

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/analyzeTableDone", func(job *model.Job) {
		if atomic.CompareAndSwapInt32(&resignedFlag, 0, 1) {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			// Simulate write-conflict on ddl job table.
			updateSQL := fmt.Sprintf("update mysql.tidb_ddl_job set processing = 0 where job_id = %d", job.ID)
			tk2.MustExec(updateSQL)
			updateSQL = fmt.Sprintf("update mysql.tidb_ddl_job set processing = 1 where job_id = %d", job.ID)
			tk2.MustExec(updateSQL)
		}
	})

	_, err := tk.Session().Execute(context.Background(), "alter table t_analyze_owner_resign add index idx_c2(c2)")
	require.NoError(t, err)
	require.Equal(t, int32(1), atomic.LoadInt32(&callCount), "analyze should not be re-run after owner resigns")
}

// TestAddPrimaryKeyRollback1 is used to test scenarios that will roll back when a duplicate primary key is encountered.
func TestAddPrimaryKeyRollback1(t *testing.T) {
	idxName := "PRIMARY"
	addIdxSQL := "alter table t1 add primary key c3_index (c3);"
	errMsg := "[kv:1062]Duplicate entry '" + strconv.Itoa(defaultBatchSize*2-10) + "' for key 't1.PRIMARY'"
	testAddIndexRollback(t, idxName, addIdxSQL, errMsg, false)
}

// TestAddPrimaryKeyRollback2 is used to test scenarios that will roll back when a null primary key is encountered.
func TestAddPrimaryKeyRollback2(t *testing.T) {
	idxName := "PRIMARY"
	addIdxSQL := "alter table t1 add primary key c3_index (c3);"
	errMsg := "[ddl:1138]Invalid use of NULL value"
	testAddIndexRollback(t, idxName, addIdxSQL, errMsg, true)
}

func TestAddUniqueIndexRollback(t *testing.T) {
	idxName := "c3_index"
	addIdxSQL := "create unique index c3_index on t1 (c3)"
	errMsg := "[kv:1062]Duplicate entry '" + strconv.Itoa(defaultBatchSize*2-10) + "' for key 't1.c3_index'"
	testAddIndexRollback(t, idxName, addIdxSQL, errMsg, false)
}

func testAddIndexRollback(t *testing.T, idxName, addIdxSQL, errMsg string, hasNullValsInKey bool) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (c1 int, c2 int, c3 int, unique key(c1))")
	// defaultBatchSize is equal to ddl.defaultBatchSize
	base := defaultBatchSize * 2
	count := base
	// add some rows
	batchInsert(tk, "t1", 0, count)
	// add some null rows
	if hasNullValsInKey {
		for i := count - 10; i < count; i++ {
			tk.MustExec("insert into t1 values (?, ?, null)", i+10, i)
		}
	} else {
		// add some duplicate rows
		for i := count - 10; i < count; i++ {
			tk.MustExec("insert into t1 values (?, ?, ?)", i+10, i, i)
		}
	}

	done := make(chan error, 1)
	go backgroundExec(store, "test", addIdxSQL, done)

	times := 0
	ticker := time.NewTicker(indexModifyLease / 2)
	defer ticker.Stop()
LOOP:
	for {
		select {
		case err := <-done:
			require.EqualError(t, err, errMsg)
			break LOOP
		case <-ticker.C:
			if times >= 10 {
				break
			}
			step := 5
			// delete some rows, and add some data
			for i := count; i < count+step; i++ {
				n := rand.Intn(count)
				// (2048, 2038, 2038) and (2038, 2038, 2038)
				// Don't delete rows where c1 is 2048 or 2038, otherwise, the entry value in duplicated error message would change.
				if n == defaultBatchSize*2-10 || n == defaultBatchSize*2 {
					continue
				}
				tk.MustExec("delete from t1 where c1 = ?", n)
				tk.MustExec("insert into t1 values (?, ?, ?)", i+10, i, i)
			}
			count += step
			times++
		}
	}

	tbl := external.GetTableByName(t, tk, "test", "t1")
	for _, tidx := range tbl.Indices() {
		require.False(t, strings.EqualFold(tidx.Meta().Name.L, idxName))
	}

	// delete duplicated/null rows, then add index
	for i := base - 10; i < base; i++ {
		tk.MustExec("delete from t1 where c1 = ?", i+10)
	}
	tk.MustExec(addIdxSQL)
	tk.MustExec("drop table t1")
}

func TestAddIndexWithSplitTable(t *testing.T) {
	createSQL := "CREATE TABLE test_add_index(a bigint PRIMARY KEY AUTO_RANDOM(4), b varchar(255), c bigint)"
	stSQL := fmt.Sprintf("SPLIT TABLE test_add_index BETWEEN (%d) AND (%d) REGIONS 16;", math.MinInt64, math.MaxInt64)
	testAddIndexWithSplitTable(t, createSQL, stSQL)
}

func TestAddIndexWithShardRowID(t *testing.T) {
	createSQL := "create table test_add_index(a bigint, b bigint, c bigint) SHARD_ROW_ID_BITS = 4 pre_split_regions = 4;"
	testAddIndexWithSplitTable(t, createSQL, "")
}

func testAddIndexWithSplitTable(t *testing.T, createSQL, splitTableSQL string) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	hasAutoRandomField := len(splitTableSQL) > 0
	if !hasAutoRandomField {
		atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
		tk.MustExec("set global tidb_scatter_region = 'table'")
		defer func() {
			atomic.StoreUint32(&ddl.EnableSplitTableRegion, 0)
			tk.MustExec("set global tidb_scatter_region = ''")
		}()
	}
	tk.MustExec(createSQL)

	batchInsertRows := func(tk *testkit.TestKit, needVal bool, tbl string, start, end int) error {
		dml := fmt.Sprintf("insert into %s values", tbl)
		for i := start; i < end; i++ {
			if needVal {
				dml += fmt.Sprintf("(%d, %d, %d)", i, i, i)
			} else {
				dml += "()"
			}
			if i != end-1 {
				dml += ","
			}
		}
		_, err := tk.Exec(dml)
		return err
	}

	done := make(chan error, 1)
	start := -20
	num := defaultBatchSize
	// Add some discrete rows.
	goCnt := 10
	errCh := make(chan error, goCnt)
	for i := 0; i < goCnt; i++ {
		base := (i % 8) << 60
		go func(b int, eCh chan error) {
			tk1 := testkit.NewTestKit(t, store)
			tk1.MustExec("use test")
			eCh <- batchInsertRows(tk1, !hasAutoRandomField, "test_add_index", base+start, base+num)
		}(base, errCh)
	}
	for i := 0; i < goCnt; i++ {
		err := <-errCh
		require.NoError(t, err)
	}

	if hasAutoRandomField {
		tk.MustQuery(splitTableSQL).Check(testkit.Rows("15 1"))
	}
	tk.MustQuery("select @@session.tidb_wait_split_region_finish").Check(testkit.Rows("1"))
	rows := tk.MustQuery("show table test_add_index regions").Rows()
	require.Len(t, rows, 16)
	addIdxSQL := "alter table test_add_index add index idx(a)"
	testddlutil.SessionExecInGoroutine(store, "test", addIdxSQL, done)

	ticker := time.NewTicker(indexModifyLease / 5)
	defer ticker.Stop()
	num = 0
LOOP:
	for {
		select {
		case err := <-done:
			if err == nil {
				break LOOP
			}
			require.NoError(t, err)
		case <-ticker.C:
			// When the server performance is particularly poor,
			// the adding index operation can not be completed.
			// So here is a limit to the number of rows inserted.
			if num >= 1000 {
				break
			}
			step := 20
			// delete, insert and update some data
			for i := num; i < num+step; i++ {
				sql := fmt.Sprintf("delete from test_add_index where a = %d", i+1)
				tk.MustExec(sql)
				if hasAutoRandomField {
					sql = "insert into test_add_index values ()"
				} else {
					sql = fmt.Sprintf("insert into test_add_index values (%d, %d, %d)", i, i, i)
				}
				tk.MustExec(sql)
				sql = fmt.Sprintf("update test_add_index set b = %d", i*10)
				tk.MustExec(sql)
			}
			num += step
		}
	}

	tk.MustExec("admin check table test_add_index")
}

func TestAddAnonymousIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_anonymous_index (c1 int, c2 int, C3 int)")
	tk.MustExec("alter table t_anonymous_index add index (c1, c2)")
	// for dropping empty index
	err := tk.ExecToErr("alter table t_anonymous_index drop index")
	require.Error(t, err)
	// The index name is c1 when adding index (c1, c2).
	tk.MustExec("alter table t_anonymous_index drop index c1")
	tbl := external.GetTableByName(t, tk, "test", "t_anonymous_index")
	require.Len(t, tbl.Indices(), 0)
	// for adding some indices that the first column name is c1
	tk.MustExec("alter table t_anonymous_index add index (c1)")
	err = tk.ExecToErr("alter table t_anonymous_index add index c1 (c2)")
	require.Error(t, err)
	tbl = external.GetTableByName(t, tk, "test", "t_anonymous_index")
	require.Len(t, tbl.Indices(), 1)
	require.Equal(t, "c1", tbl.Indices()[0].Meta().Name.L)
	// The MySQL will be a warning.
	tk.MustExec("alter table t_anonymous_index add index c1_3 (c1)")
	tk.MustExec("alter table t_anonymous_index add index (c1, c2, C3)")
	// The MySQL will be a warning.
	tk.MustExec("alter table t_anonymous_index add index (c1)")
	tbl = external.GetTableByName(t, tk, "test", "t_anonymous_index")
	require.Len(t, tbl.Indices(), 4)
	tk.MustExec("alter table t_anonymous_index drop index c1")
	tk.MustExec("alter table t_anonymous_index drop index c1_2")
	tk.MustExec("alter table t_anonymous_index drop index c1_3")
	tk.MustExec("alter table t_anonymous_index drop index c1_4")
	// for case-insensitive
	tk.MustExec("alter table t_anonymous_index add index (C3)")
	tk.MustExec("alter table t_anonymous_index drop index c3")
	tk.MustExec("alter table t_anonymous_index add index c3 (C3)")
	tk.MustExec("alter table t_anonymous_index drop index C3")
	// for anonymous index with column name `primary`
	tk.MustExec("create table t_primary (`primary` int, b int, key (`primary`))")
	tbl = external.GetTableByName(t, tk, "test", "t_primary")
	require.Equal(t, "primary_2", tbl.Indices()[0].Meta().Name.L)
	tk.MustExec("alter table t_primary add index (`primary`);")
	tbl = external.GetTableByName(t, tk, "test", "t_primary")
	require.Equal(t, "primary_2", tbl.Indices()[0].Meta().Name.L)
	require.Equal(t, "primary_3", tbl.Indices()[1].Meta().Name.L)
	tk.MustExec("alter table t_primary add primary key(b);")
	tbl = external.GetTableByName(t, tk, "test", "t_primary")
	require.Equal(t, "primary_2", tbl.Indices()[0].Meta().Name.L)
	require.Equal(t, "primary_3", tbl.Indices()[1].Meta().Name.L)
	require.Equal(t, "primary", tbl.Indices()[2].Meta().Name.L)
	tk.MustExec("create table t_primary_2 (`primary` int, key primary_2 (`primary`), key (`primary`))")
	tbl = external.GetTableByName(t, tk, "test", "t_primary_2")
	require.Equal(t, "primary_2", tbl.Indices()[0].Meta().Name.L)
	require.Equal(t, "primary_3", tbl.Indices()[1].Meta().Name.L)
	tk.MustExec("create table t_primary_3 (`primary_2` int, key(`primary_2`), `primary` int, key(`primary`));")
	tbl = external.GetTableByName(t, tk, "test", "t_primary_3")
	require.Equal(t, "primary_2", tbl.Indices()[0].Meta().Name.L)
	require.Equal(t, "primary_3", tbl.Indices()[1].Meta().Name.L)
}

func TestAddIndexWithPK(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tests := []struct {
		name string
		mode variable.ClusteredIndexDefMode
	}{
		{
			"ClusteredIndexDefModeIntOnly",
			variable.ClusteredIndexDefModeIntOnly,
		},
		{
			"ClusteredIndexDefModeOn",
			variable.ClusteredIndexDefModeOn,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tk.Session().GetSessionVars().EnableClusteredIndex = test.mode
			tk.MustExec("drop table if exists test_add_index_with_pk")
			tk.MustExec("create table test_add_index_with_pk(a int not null, b int not null default '0', primary key(a))")
			tk.MustExec("insert into test_add_index_with_pk values(1, 2)")
			tk.MustExec("alter table test_add_index_with_pk add index idx (a)")
			tk.MustQuery("select a from test_add_index_with_pk").Check(testkit.Rows("1"))
			tk.MustExec("insert into test_add_index_with_pk values(2, 2)")
			tk.MustExec("alter table test_add_index_with_pk add index idx1 (a, b)")
			tk.MustQuery("select * from test_add_index_with_pk").Check(testkit.Rows("1 2", "2 2"))
			tk.MustExec("drop table if exists test_add_index_with_pk1")
			tk.MustExec("create table test_add_index_with_pk1(a int not null, b int not null default '0', c int, d int, primary key(c))")
			tk.MustExec("insert into test_add_index_with_pk1 values(1, 1, 1, 1)")
			tk.MustExec("alter table test_add_index_with_pk1 add index idx (c)")
			tk.MustExec("insert into test_add_index_with_pk1 values(2, 2, 2, 2)")
			tk.MustQuery("select * from test_add_index_with_pk1").Check(testkit.Rows("1 1 1 1", "2 2 2 2"))
			tk.MustExec("drop table if exists test_add_index_with_pk2")
			tk.MustExec("create table test_add_index_with_pk2(a int not null, b int not null default '0', c int unsigned, d int, primary key(c))")
			tk.MustExec("insert into test_add_index_with_pk2 values(1, 1, 1, 1)")
			tk.MustExec("alter table test_add_index_with_pk2 add index idx (c)")
			tk.MustExec("insert into test_add_index_with_pk2 values(2, 2, 2, 2)")
			tk.MustQuery("select * from test_add_index_with_pk2").Check(testkit.Rows("1 1 1 1", "2 2 2 2"))
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (a int, b int, c int, primary key(a, b));")
			tk.MustExec("insert into t values (1, 2, 3);")
			tk.MustExec("create index idx on t (a, b);")
		})
	}
}

func TestAddGlobalIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table test_t1 (a int, b int) partition by range (b)" +
		" (partition p0 values less than (10), " +
		"  partition p1 values less than (maxvalue));")
	tk.MustExec("insert test_t1 values (1, 1)")
	tk.MustExec("alter table test_t1 add unique index p_a (a) global")
	tk.MustExec("insert test_t1 values (2, 11)")
	tbl := external.GetTableByName(t, tk, "test", "test_t1")
	tblInfo := tbl.Meta()
	indexInfo := tblInfo.FindIndexByName("p_a")
	require.NotNil(t, indexInfo)
	require.True(t, indexInfo.Global)

	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	txn, err := tk.Session().Txn(true)
	require.NoError(t, err)

	// check row 1
	pid := tblInfo.Partition.Definitions[0].ID
	idxVals := []types.Datum{types.NewDatum(1)}
	rowVals := []types.Datum{types.NewDatum(1), types.NewDatum(1)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)

	// check row 2
	pid = tblInfo.Partition.Definitions[1].ID
	idxVals = []types.Datum{types.NewDatum(2)}
	rowVals = []types.Datum{types.NewDatum(2), types.NewDatum(11)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)
	require.NoError(t, txn.Commit(context.Background()))

	// Test add global Primary Key index
	tk.MustExec("create table test_t2 (a int, b int) partition by range (b)" +
		" (partition p0 values less than (10), " +
		"  partition p1 values less than (maxvalue));")
	tk.MustExec("insert test_t2 values (1, 1)")
	tk.MustExec("alter table test_t2 add primary key (a) nonclustered global")
	tk.MustExec("insert test_t2 values (2, 11)")
	tbl = external.GetTableByName(t, tk, "test", "test_t2")
	tblInfo = tbl.Meta()
	indexInfo = tblInfo.FindIndexByName("primary")
	require.NotNil(t, indexInfo)
	require.True(t, indexInfo.Global)

	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	txn, err = tk.Session().Txn(true)
	require.NoError(t, err)

	// check row 1
	pid = tblInfo.Partition.Definitions[0].ID
	idxVals = []types.Datum{types.NewDatum(1)}
	rowVals = []types.Datum{types.NewDatum(1), types.NewDatum(1)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)

	// check row 2
	pid = tblInfo.Partition.Definitions[1].ID
	idxVals = []types.Datum{types.NewDatum(2)}
	rowVals = []types.Datum{types.NewDatum(2), types.NewDatum(11)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)

	require.NoError(t, txn.Commit(context.Background()))

	// Test add non-unqiue global index
	tk.MustExec("drop table if exists test_t2")
	tk.MustExec("create table test_t2 (a int, b int) partition by range (b)" +
		" (partition p0 values less than (10), " +
		"  partition p1 values less than (maxvalue));")
	tk.MustExec("insert test_t2 values (2, 1)")
	tk.MustExec("alter table test_t2 add key p_a (a) global")
	tk.MustExec("insert test_t2 values (1, 11)")
	tbl = external.GetTableByName(t, tk, "test", "test_t2")
	tblInfo = tbl.Meta()
	indexInfo = tblInfo.FindIndexByName("p_a")
	require.NotNil(t, indexInfo)
	require.True(t, indexInfo.Global)
	require.False(t, indexInfo.Unique)

	require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
	txn, err = tk.Session().Txn(true)
	require.NoError(t, err)

	// check row 1
	pid = tblInfo.Partition.Definitions[0].ID
	idxVals = []types.Datum{types.NewDatum(2)}
	rowVals = []types.Datum{types.NewDatum(2), types.NewDatum(1)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)

	// check row 2
	pid = tblInfo.Partition.Definitions[1].ID
	idxVals = []types.Datum{types.NewDatum(1)}
	rowVals = []types.Datum{types.NewDatum(1), types.NewDatum(11)}
	checkGlobalIndexRow(t, tk.Session(), tblInfo, indexInfo, pid, idxVals, rowVals)

	require.NoError(t, txn.Commit(context.Background()))

	// `sanity_check.go` will check the del_range numbers are correct or not.
	// normal index
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int) partition by hash(b) partitions 64")
	tk.MustExec("alter table t add unique index idx(a) global")

	// meets duplicate
	tk.MustExec("drop table t")
	tk.MustExec("create table t(a int, b int) partition by hash(b) partitions 64")
	tk.MustExec("insert into t values (1, 2), (1, 3)")
	// Duplicate
	tk.MustContainErrMsg("alter table t add unique index idx(a) global", "[kv:1062]Duplicate entry '1' for key 't.idx'")

	// with multi schema change
	tk.MustExec("drop table t")
	tk.MustExec("create table t(a int, b int) partition by hash(b) partitions 64")
	tk.MustExec("alter table t add unique index idx(a) global, add index idx1(b)")
}

// checkGlobalIndexRow reads one record from global index and check. Only support int handle.
func checkGlobalIndexRow(
	t *testing.T,
	ctx sessionctx.Context,
	tblInfo *model.TableInfo,
	indexInfo *model.IndexInfo,
	pid int64,
	idxVals []types.Datum,
	rowVals []types.Datum,
) {
	require.NoError(t, sessiontxn.NewTxn(context.Background(), ctx))
	txn, err := ctx.Txn(true)
	require.NoError(t, err)
	sc := ctx.GetSessionVars().StmtCtx

	tblColMap := make(map[int64]*types.FieldType, len(tblInfo.Columns))
	for _, col := range tblInfo.Columns {
		tblColMap[col.ID] = &(col.FieldType)
	}

	// Check local index entry does not exist.
	localPrefix := tablecodec.EncodeTableIndexPrefix(pid, indexInfo.ID)
	it, err := txn.Iter(localPrefix, nil)
	require.NoError(t, err)
	// no local index entry.
	require.False(t, it.Valid() && it.Key().HasPrefix(localPrefix))
	it.Close()

	// Check global index entry.
	encodedValue, err := codec.EncodeKey(sc.TimeZone(), nil, idxVals...)
	require.NoError(t, err)
	key := tablecodec.EncodeIndexSeekKey(tblInfo.ID, indexInfo.ID, encodedValue)
	require.NoError(t, err)
	var value []byte
	if indexInfo.Unique {
		value, err = txn.Get(context.Background(), key)
	} else {
		var iter kv.Iterator
		iter, err = txn.Iter(key, key.PrefixNext())
		require.NoError(t, err)
		require.True(t, iter.Valid())
		key = iter.Key()
		value = iter.Value()
	}
	require.NoError(t, err)
	idxColInfos := tables.BuildRowcodecColInfoForIndexColumns(indexInfo, tblInfo)
	colVals, err := tablecodec.DecodeIndexKV(key, value, len(indexInfo.Columns), tablecodec.HandleDefault, idxColInfos)
	require.NoError(t, err)
	require.Len(t, colVals, len(idxVals)+2)
	for i, val := range idxVals {
		_, d, err := codec.DecodeOne(colVals[i])
		require.NoError(t, err)
		require.Equal(t, val, d)
	}
	_, d, err := codec.DecodeOne(colVals[len(idxVals)+1]) // pid
	require.NoError(t, err)
	require.Equal(t, pid, d.GetInt64())

	_, d, err = codec.DecodeOne(colVals[len(idxVals)]) // handle
	require.NoError(t, err)
	h := kv.IntHandle(d.GetInt64())
	rowKey := tablecodec.EncodeRowKey(pid, h.Encoded())
	rowValue, err := txn.Get(context.Background(), rowKey)
	require.NoError(t, err)
	rowValueDatums, err := tablecodec.DecodeRowToDatumMap(rowValue, tblColMap, time.UTC)
	require.NoError(t, err)
	require.NotNil(t, rowValueDatums)
	for i, val := range rowVals {
		require.Equal(t, val, rowValueDatums[tblInfo.Columns[i].ID])
	}
}

func TestDropIndexes(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	// drop multiple indexes
	createSQL := "create table test_drop_indexes (id int, c1 int, c2 int, primary key(id) nonclustered, key i1(c1), key i2(c2));"
	dropIdxSQL := "alter table test_drop_indexes drop index i1, drop index i2;"
	idxNames := []string{"i1", "i2"}
	testDropIndexes(t, store, createSQL, dropIdxSQL, idxNames)

	createSQL = "create table test_drop_indexes (id int, c1 int, c2 int, primary key(id) nonclustered, unique key i1(c1), key i2(c2));"
	dropIdxSQL = "alter table test_drop_indexes drop primary key, drop index i1;"
	idxNames = []string{"primary", "i1"}
	testDropIndexes(t, store, createSQL, dropIdxSQL, idxNames)

	createSQL = "create table test_drop_indexes (uuid varchar(32), c1 int, c2 int, primary key(uuid) nonclustered, unique key i1(c1), key i2(c2));"
	dropIdxSQL = "alter table test_drop_indexes drop primary key, drop index i1, drop index i2;"
	idxNames = []string{"primary", "i1", "i2"}
	testDropIndexes(t, store, createSQL, dropIdxSQL, idxNames)

	testDropIndexesIfExists(t, store)
	testDropIndexesFromPartitionedTable(t, store)
}

func testDropIndexes(t *testing.T, store kv.Storage, createSQL, dropIdxSQL string, idxNames []string) {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists test_drop_indexes")
	tk.MustExec(createSQL)
	done := make(chan error, 1)

	num := 100
	// add some rows
	for i := 0; i < num; i++ {
		tk.MustExec("insert into test_drop_indexes values (?, ?, ?)", i, i, i)
	}
	idxIDs := make([]int64, 0, 3)
	for _, idxName := range idxNames {
		idxIDs = append(idxIDs, external.GetIndexID(t, tk, "test", "test_drop_indexes", idxName))
	}
	testddlutil.SessionExecInGoroutine(store, "test", dropIdxSQL, done)

	ticker := time.NewTicker(indexModifyLease / 2)
	defer ticker.Stop()
LOOP:
	for {
		select {
		case err := <-done:
			if err == nil {
				break LOOP
			}
			require.NoError(t, err)
		case <-ticker.C:
			step := 5
			// delete some rows, and add some data
			for i := num; i < num+step; i++ {
				n := rand.Intn(num)
				tk.MustExec("update test_drop_indexes set c2 = 1 where c1 = ?", n)
				tk.MustExec("insert into test_drop_indexes values (?, ?, ?)", i, i, i)
			}
			num += step
		}
	}
}

func testDropIndexesIfExists(t *testing.T, store kv.Storage) {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists test_drop_indexes_if_exists;")
	tk.MustExec("create table test_drop_indexes_if_exists (id int, c1 int, c2 int, primary key(id), key i1(c1), key i2(c2));")

	// Drop different indexes.
	tk.MustGetErrMsg(
		"alter table test_drop_indexes_if_exists drop index i1, drop index i3;",
		"[ddl:1091]index i3 doesn't exist",
	)
	tk.MustExec("alter table test_drop_indexes_if_exists drop index i1, drop index if exists i3;")
	tk.MustQuery("show warnings;").Check(testkit.RowsWithSep("|", "Note|1091|index i3 doesn't exist"))

	// Verify the impact of deletion order when dropping duplicate indexes.
	tk.MustGetErrCode(
		"alter table test_drop_indexes_if_exists drop index i2, drop index i2;",
		errno.ErrUnsupportedDDLOperation,
	)
	tk.MustGetErrCode(
		"alter table test_drop_indexes_if_exists drop index if exists i2, drop index i2;",
		errno.ErrUnsupportedDDLOperation,
	)
	tk.MustGetErrCode(
		"alter table test_drop_indexes_if_exists drop index i2, drop index if exists i2;",
		errno.ErrUnsupportedDDLOperation,
	)
}

func testDropIndexesFromPartitionedTable(t *testing.T, store kv.Storage) {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists test_drop_indexes_from_partitioned_table;")
	tk.MustExec(`
		create table test_drop_indexes_from_partitioned_table (id int, c1 int, c2 int, primary key(id), key i1(c1), key i2(c2))
		partition by range(id) (partition p0 values less than (6), partition p1 values less than maxvalue);
	`)
	for i := 0; i < 20; i++ {
		tk.MustExec("insert into test_drop_indexes_from_partitioned_table values (?, ?, ?)", i, i, i)
	}
	tk.MustExec("alter table test_drop_indexes_from_partitioned_table drop index i1, drop index if exists i2;")
	tk.MustExec("alter table test_drop_indexes_from_partitioned_table add index i1(c1)")
	tk.MustGetErrCode("alter table test_drop_indexes_from_partitioned_table drop index i1, drop index if exists i1;",
		errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table test_drop_indexes_from_partitioned_table drop column c1, drop column c2;")
	tk.MustExec("alter table test_drop_indexes_from_partitioned_table add column c1 int")
	tk.MustGetErrCode("alter table test_drop_indexes_from_partitioned_table drop column c1, drop column if exists c1;",
		errno.ErrUnsupportedDDLOperation)
}

func TestDropPrimaryKey(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	idxName := "primary"
	createSQL := "create table test_drop_index (c1 int, c2 int, c3 int, unique key(c1), primary key(c3) nonclustered)"
	dropIdxSQL := "alter table test_drop_index drop primary key;"
	testDropIndex(t, store, createSQL, dropIdxSQL, idxName)
}

func TestDropIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	idxName := "c3_index"
	createSQL := "create table test_drop_index (c1 int, c2 int, c3 int, unique key(c1), key c3_index(c3))"
	dropIdxSQL := "alter table test_drop_index drop index c3_index;"
	testDropIndex(t, store, createSQL, dropIdxSQL, idxName)
}

func testDropIndex(t *testing.T, store kv.Storage, createSQL, dropIdxSQL, idxName string) {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists test_drop_index")
	tk.MustExec(createSQL)
	done := make(chan error, 1)
	tk.MustExec("delete from test_drop_index")

	num := 100
	// add some rows
	for i := 0; i < num; i++ {
		tk.MustExec("insert into test_drop_index values (?, ?, ?)", i, i, i)
	}
	testddlutil.SessionExecInGoroutine(store, "test", dropIdxSQL, done)

	ticker := time.NewTicker(indexModifyLease / 2)
	defer ticker.Stop()
LOOP:
	for {
		select {
		case err := <-done:
			if err == nil {
				break LOOP
			}
			require.NoError(t, err)
		case <-ticker.C:
			step := 5
			// delete some rows, and add some data
			for i := num; i < num+step; i++ {
				n := rand.Intn(num)
				tk.MustExec("update test_drop_index set c2 = 1 where c1 = ?", n)
				tk.MustExec("insert into test_drop_index values (?, ?, ?)", i, i, i)
			}
			num += step
		}
	}

	rows := tk.MustQuery("explain select c1 from test_drop_index where c3 >= 0")
	require.NotContains(t, fmt.Sprintf("%v", rows), idxName)

	tk.MustExec("drop table test_drop_index")
}

func TestAnonymousIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t")
	tk.MustExec("create table t(bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb int, b int)")
	tk.MustExec("alter table t add index bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb(b)")
	tk.MustExec("alter table t add index (bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb)")
	rows := tk.MustQuery("show index from t where key_name='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'").Rows()
	require.Len(t, rows, 1)
	rows = tk.MustQuery("show index from t where key_name='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb_2'").Rows()
	require.Len(t, rows, 1)
}

func TestAddIndexWithDupIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, indexModifyLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	err1 := dbterror.ErrDupKeyName.GenWithStack("index already exist %s", "idx")
	err2 := dbterror.ErrDupKeyName.GenWithStack("index already exist %s; "+
		"a background job is trying to add the same index, "+
		"please check by `ADMIN SHOW DDL JOBS`", "idx")

	// When there is already an duplicate index, show error message.
	tk.MustExec("create table test_add_index_with_dup (a int, key idx (a))")
	err := tk.ExecToErr("alter table test_add_index_with_dup add index idx (a)")
	require.ErrorIs(t, err, errors.Cause(err1))

	// When there is another session adding duplicate index with state other than
	// StatePublic, show explicit error message.
	tbl := external.GetTableByName(t, tk, "test", "test_add_index_with_dup")
	indexInfo := tbl.Meta().FindIndexByName("idx")
	indexInfo.State = model.StateNone
	err = tk.ExecToErr("alter table test_add_index_with_dup add index idx (a)")
	require.ErrorIs(t, err, errors.Cause(err2))
}

func TestAddIndexUniqueFailOnDuplicate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a bigint primary key clustered, b int);")
	// The subtask execution order is not guaranteed in distributed reorg. We need to disable it first.
	tk.MustExec("set @@global.tidb_enable_dist_task = 0;")
	tk.MustExec("set @@tidb_ddl_reorg_worker_cnt = 1;")
	for i := 1; i <= 12; i++ {
		tk.MustExec("insert into t values (?, ?)", i, i)
	}
	tk.MustExec("insert into t values (0, 1);") // Insert a duplicate key.
	tk.MustQuery("split table t by (0), (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12);").Check(testkit.Rows("13 1"))
	ddl.ResultCounterForTest = &atomic.Int32{}
	tk.MustGetErrCode("alter table t add unique index idx (b);", errno.ErrDupEntry)
	require.Less(t, int(ddl.ResultCounterForTest.Load()), 6)
	ddl.ResultCounterForTest = nil
}

func getJobsBySQL(se sessiontypes.Session, tbl, condition string) ([]*model.Job, error) {
	rs, err := se.Execute(context.Background(), fmt.Sprintf("select job_meta from mysql.%s %s", tbl, condition))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(rs) != 1 {
		return nil, errors.New("row cnt is wrong")
	}
	var rows []chunk.Row
	defer terror.Call(rs[0].Close)
	if rows, err = sqlexec.DrainRecordSet(context.Background(), rs[0], 8); err != nil {
		return nil, errors.Trace(err)
	}
	jobs := make([]*model.Job, 0, 16)
	for _, row := range rows {
		jobBinary := row.GetBytes(0)
		job := model.Job{}
		err := job.Decode(jobBinary)
		if err != nil {
			return nil, errors.Trace(err)
		}
		jobs = append(jobs, &job)
	}
	return jobs, nil
}

func TestAddIndexWithAnalyze(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	// add index
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
	tk.MustExec("create table t(a int NOT NULL DEFAULT 10, b int, index idx_b(b))")
	for i := range 50 {
		tk.MustExec("insert into t values (?, ?)", i, i)
	}
	tk.MustExec("ALTER TABLE t ADD index idx(a)")
	tk.MustQuery("select * from t use index(idx) where a >1")
	tk.MustQuery("select * from t use index(idx_b) where b >1")
	// get meta elements
	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	aInfo := tbl.Meta().FindPublicColumnByName("a")
	require.NotNil(t, aInfo)
	bInfo := tbl.Meta().FindPublicColumnByName("b")
	require.NotNil(t, bInfo)
	idxInfo := tbl.Meta().FindIndexByName("idx")
	require.NotNil(t, idxInfo)
	idxBInfo := tbl.Meta().FindIndexByName("idx_b")
	require.NotNil(t, idxBInfo)
	// check the stats handle
	statsTable, ok := dom.StatsHandle().StatsCache.Get(tbl.Meta().ID)
	require.True(t, ok)
	// check the stats element is analyzed
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(aInfo.ID, false))
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idxInfo.ID, true))
	require.NotNil(t, statsTable.HistColl.GetCol(aInfo.ID))
	require.NotNil(t, statsTable.HistColl.GetIdx(idxInfo.ID))
	colAStatsVer := statsTable.HistColl.GetCol(aInfo.ID).Histogram.LastUpdateVersion
	indexAStatsVer := statsTable.HistColl.GetIdx(idxInfo.ID).Histogram.LastUpdateVersion
	require.Equal(t, colAStatsVer, indexAStatsVer)
	// for other columns and indexes, they are also analyzed.
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(bInfo.ID, false))
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idxBInfo.ID, true))
	require.NotNil(t, statsTable.HistColl.GetCol(bInfo.ID))
	require.NotNil(t, statsTable.HistColl.GetIdx(idxBInfo.ID))
	colBStatsVer := statsTable.HistColl.GetCol(bInfo.ID).Histogram.LastUpdateVersion
	indexBStatsVer := statsTable.HistColl.GetIdx(idxBInfo.ID).Histogram.LastUpdateVersion
	require.Equal(t, colBStatsVer, indexBStatsVer)
	require.Equal(t, indexAStatsVer, indexBStatsVer)

	// test alter column
	tk.MustExec("ALTER TABLE t modify column a varchar(10)")
	tk.MustQuery("select * from t use index(idx) where a >1")
	tk.MustQuery("select * from t use index(idx_b) where b >1")
	// reload the schema info
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	aInfo = tbl.Meta().FindPublicColumnByName("a")
	require.NotNil(t, aInfo)
	idxInfo = tbl.Meta().FindIndexByName("idx")
	require.NotNil(t, idxInfo)
	// check the stats handle
	statsTable, ok = dom.StatsHandle().StatsCache.Get(tbl.Meta().ID)
	require.True(t, ok)
	// check the stats element is analyzed
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(aInfo.ID, false))
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idxInfo.ID, true))
	require.NotNil(t, statsTable.HistColl.GetCol(aInfo.ID))
	require.NotNil(t, statsTable.HistColl.GetIdx(idxInfo.ID))
	colAStatsVer2 := statsTable.HistColl.GetCol(aInfo.ID).Histogram.LastUpdateVersion
	indexAStatsVer2 := statsTable.HistColl.GetIdx(idxInfo.ID).Histogram.LastUpdateVersion
	require.Equal(t, colAStatsVer2, indexAStatsVer2)
	// colsAStatsVer2 is not same as colAStatsVer
	require.True(t, colAStatsVer != colAStatsVer2)
	// for other columns and indexes, they are also analyzed.
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(bInfo.ID, false))
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idxBInfo.ID, true))
	require.NotNil(t, statsTable.HistColl.GetCol(bInfo.ID))
	require.NotNil(t, statsTable.HistColl.GetIdx(idxBInfo.ID))
	colBStatsVer2 := statsTable.HistColl.GetCol(bInfo.ID).Histogram.LastUpdateVersion
	indexBStatsVer2 := statsTable.HistColl.GetIdx(idxBInfo.ID).Histogram.LastUpdateVersion
	require.Equal(t, colAStatsVer2, colBStatsVer2)
	require.Equal(t, indexAStatsVer2, indexBStatsVer2)
	// colsAStatsVer2 is not same as colAStatsVer
	require.True(t, colBStatsVer != colBStatsVer2)

	// for partition table, add index with analyze should be banned.
	tk.MustExec("CREATE TABLE pt(id INT NOT NULL, stu_id INT NOT NULL) " +
		"PARTITION BY RANGE (stu_id) (PARTITION p0 VALUES LESS THAN (25),PARTITION p1 VALUES LESS THAN (51))")
	for i := range 50 {
		tk.MustExec("insert into pt values (?,?)", i, i)
	}
	tk.MustExec("analyze table pt all columns")
	// reload the schema info
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("pt"))
	require.NoError(t, err)
	idInfo := tbl.Meta().FindPublicColumnByName("id")
	require.NotNil(t, idInfo)
	// check the stats handle
	statsTable, ok = dom.StatsHandle().StatsCache.Get(tbl.Meta().ID)
	require.True(t, ok)
	// column is analyzed from last time.
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idInfo.ID, false))
	require.NotNil(t, statsTable.HistColl.GetCol(idInfo.ID))
	idColStatsVer := statsTable.HistColl.GetCol(idInfo.ID).Histogram.LastUpdateVersion

	tk.MustExec("ALTER TABLE pt ADD index idx(id)")
	tk.MustQuery("select * from pt use index(idx) where id >1")
	// reload the schema info
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("pt"))
	require.NoError(t, err)
	idInfo = tbl.Meta().FindPublicColumnByName("id")
	require.NotNil(t, idInfo)
	idxInfo = tbl.Meta().FindIndexByName("idx")
	require.NotNil(t, idxInfo)

	// check the stats handle
	statsTable, ok = dom.StatsHandle().StatsCache.Get(tbl.Meta().ID)
	require.True(t, ok)
	// column is analyzed from last time.
	require.True(t, statsTable.ColAndIdxExistenceMap.Has(idInfo.ID, false))
	// index is not analyzed.
	require.False(t, statsTable.ColAndIdxExistenceMap.Has(idInfo.ID, true))
	// column analyze time is same as before.
	require.NotNil(t, statsTable.HistColl.GetCol(idInfo.ID))
	idColStatsVer2 := statsTable.HistColl.GetCol(idInfo.ID).Histogram.LastUpdateVersion
	// assert that column id is analyzed from
	require.Equal(t, idColStatsVer, idColStatsVer2)

	// modify column for partitioned table.
	tk.MustExec("ALTER TABLE pt modify column id varchar(10)")

	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1( id int, a int, b int, index idx(id, a));")
	tk.MustExec("insert into t1 values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, 5);")
	tk.MustExec("analyze table t1 all columns with 1 topn, 10 buckets;")
	tk.MustExec(" ALTER TABLE t1 ADD INDEX idx_a(a), ADD INDEX idx_b(b);")
	tk.MustQuery("explain select * from t1 where a = 1;").CheckContain("TableFullScan")
}

func TestCreateTableWithVectorIndex(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarReplicaAvailability", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarReplicaAvailability")
		require.NoError(t, err)
	}()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockBootstrapInlineSPFreshIndexes", `return(true)`)
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})
	defer restore()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendMgr(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	checkCreateTableWithVectorIdx := func(replicaCnt uint64) {
		tk.MustExec("create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW, vector index((VEC_L2_DISTANCE(b))));")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
		require.NoError(t, err)
		require.Equal(t, replicaCnt, tbl.Meta().TiFlashReplica.Count)
		indexes := tbl.Meta().Indices
		require.Equal(t, 2, len(indexes))
		require.Equal(t, pmodel.IndexTypeVector, indexes[0].Tp)
		require.Equal(t, model.DistanceMetricCosine, indexes[0].VectorInfo.DistanceMetric)
		require.Equal(t, "vector_index", tbl.Meta().Indices[0].Name.O)
		require.Equal(t, "vector_index_2", tbl.Meta().Indices[1].Name.O)
		tk.MustExec("insert into t values (1, '[1,2.1,3.3]');")
		tk.MustQuery("select * from t;").Check(testkit.Rows("1 [1,2.1,3.3]"))
		tk.MustExec("create view v as select * from t;")
		tk.MustQuery("select * from v;").Check(testkit.Rows("1 [1,2.1,3.3]"))
		tk.MustExec(`DROP TABLE t`)
	}

	// test TiFlash store count is 0
	replicas, err := infoschema.GetTiFlashStoreCount(tk.Session().GetStore())
	require.NoError(t, err)
	require.Equal(t, uint64(0), replicas)
	tk.MustContainErrMsg("create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW);",
		"columnar store (TiFlash) must be deployed in the cluster in order to use columnar index")

	// SPFresh vector index is a non-columnar index, so it should work without TiFlash.
	tk.MustExec("create table t_spfresh(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING SPFresh);")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_spfresh"))
	require.NoError(t, err)
	require.Nil(t, tbl.Meta().TiFlashReplica)
	require.Equal(t, 1, len(tbl.Meta().Indices))
	require.Equal(t, pmodel.IndexTypeSPFresh, tbl.Meta().Indices[0].Tp)
	require.NotNil(t, tbl.Meta().Indices[0].VectorInfo)
	require.Equal(t, model.VectorIndexKindSPFresh, tbl.Meta().Indices[0].VectorInfo.Kind)
	require.False(t, tbl.Meta().Indices[0].IsColumnarIndex())
	tk.MustExec("drop table t_spfresh")

	// test TiFlash store count is 2
	store, dom = testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk = testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	checkCreateTableWithVectorIdx(1)

	// test unsupported table types
	tk.MustContainErrMsg("create temporary table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW)",
		"`set TiFlash replica` is unsupported on temporary tables.")
	// global and local temporary table using different way to handle, so we have two test cases.
	tk.MustContainErrMsg("create global temporary table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW) on commit delete rows;",
		"`set TiFlash replica` is unsupported on temporary tables.")
	tk.MustContainErrMsg("create table pt(id bigint, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW) "+
		"partition by range(id) (partition p0 values less than (20), partition p1 values less than (100));",
		"Unsupported add columnar index: partition table is currently not supported")
	tk.MustContainErrMsg("create table t(a int, b vector(3), c char(210) CHARACTER SET gbk COLLATE gbk_bin, vector index((VEC_COSINE_DISTANCE(b))) USING HNSW);",
		"Unsupported `set TiFlash replica` settings for table contains gbk charset")
	tk.MustContainErrMsg("create table mysql.t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW);",
		"Unsupported `set TiFlash replica` settings for system table and memory table")
	tk.MustContainErrMsg("create table information_schema.t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW);",
		"Unsupported `set TiFlash replica` settings for system table and memory table")

	// a vector index with invisible
	tk.MustContainErrMsg("create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW INVISIBLE)",
		"INVISIBLE can not be used in VECTOR INDEX")
}

func TestSPFreshVectorIndexRequiresRemoteBackend(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()

	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustContainErrMsg("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;",
		"SPFresh vector index requires remote backend")
}

func TestMultiSchemaAddSPFreshVectorIndexRejectsOtherAddIndexes(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, c int, v vector(3), v2 vector(3));")
	createTableJobID := tk.MustQuery("admin show ddl jobs 1").Rows()[0][0].(string)

	requireLatestDDLJob := func(jobID, jobType string) {
		row := tk.MustQuery("admin show ddl jobs 1").Rows()[0]
		require.Equal(t, jobID, row[0])
		require.Equal(t, jobType, row[3])
	}

	const errMsg = "SPFresh vector index cannot be added together with other ADD INDEX clauses"
	tk.MustContainErrMsg(`
		alter table t
			add vector index idx_vec((VEC_L2_DISTANCE(v))) USING SPFresh,
			add index idx_c(c);
	`, errMsg)
	requireLatestDDLJob(createTableJobID, "create table")

	tk.MustContainErrMsg(`
		alter table t
			add index idx_c(c),
			add vector index idx_vec((VEC_L2_DISTANCE(v))) USING SPFresh;
	`, errMsg)
	requireLatestDDLJob(createTableJobID, "create table")

	tk.MustContainErrMsg(`
		alter table t
			add vector index idx_vec((VEC_L2_DISTANCE(v))) USING SPFresh,
			add vector index idx_vec2((VEC_L2_DISTANCE(v2))) USING SPFresh;
	`, errMsg)
	requireLatestDDLJob(createTableJobID, "create table")
}

func TestCreateSPFreshVectorIndexRequiresRemoteBackend(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustContainErrMsg("create vector index idx on t ((VEC_COSINE_DISTANCE(b))) USING SPFresh;",
		"SPFresh vector index requires remote backend")
}

func TestSPFreshVectorIndexRejectsPartitionedTables(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const errMsg = "SPFresh vector index does not support partitioned tables"
	tk.MustContainErrMsg(`create table t_inline(
		a int,
		b vector(3),
		vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh
	) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (maxvalue)
	);`, errMsg)

	tk.MustExec(`create table t_alter(
		a int,
		b vector(3)
	) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (maxvalue)
	);`)
	tk.MustContainErrMsg("alter table t_alter add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;", errMsg)

	tk.MustExec(`create table t_create(
		a int,
		b vector(3)
	) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (maxvalue)
	);`)
	tk.MustContainErrMsg("create vector index idx on t_create ((VEC_COSINE_DISTANCE(b))) USING SPFresh;", errMsg)

	tk.MustExec("create table t_repartition(a int, b vector(3));")
	tk.MustExec("alter table t_repartition add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")
	tk.MustContainErrMsg(`alter table t_repartition partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (maxvalue)
	);`, errMsg)
}

func TestVectorIndexDistanceFunctionArgsValidation(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustContainErrMsg("alter table t add vector index idx((VEC_COSINE_DISTANCE())) USING SPFresh;",
		"a vector distance function must have exactly one argument")
	tk.MustContainErrMsg("alter table t add vector index idx((VEC_COSINE_DISTANCE(b, '[1,2,3]'))) USING SPFresh;",
		"a vector distance function must have exactly one argument")
	tk.MustContainErrMsg("alter table t add vector index idx((VEC_COSINE_DISTANCE(a, '[1,2,3]'))) USING SPFresh;",
		"vector index can only be added on a vector column")
}

func TestSPFreshVectorIndexRejectsInvalidColumnAndMetric(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector, c vector(3));")

	cases := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "alter_non_fixed_dimension",
			sql:     "alter table t add vector index idx_unfixed((VEC_COSINE_DISTANCE(b))) USING SPFresh;",
			wantErr: "vector index can only be defined on fixed-dimension vector columns",
		},
		{
			name:    "create_non_fixed_dimension",
			sql:     "create vector index idx_unfixed_create on t ((VEC_COSINE_DISTANCE(b))) USING SPFresh;",
			wantErr: "vector index can only be defined on fixed-dimension vector columns",
		},
		{
			name:    "non_vector_column",
			sql:     "alter table t add vector index idx_nonvec((VEC_COSINE_DISTANCE(a))) USING SPFresh;",
			wantErr: "vector index can only be added on a vector column",
		},
		{
			name:    "unsupported_metric",
			sql:     "alter table t add vector index idx_l1((VEC_L1_DISTANCE(c))) USING SPFresh;",
			wantErr: "currently only VEC_L2_DISTANCE, VEC_COSINE_DISTANCE and VEC_NEGATIVE_INNER_PRODUCT is supported in SPFresh vector index",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tk.MustContainErrMsg(tc.sql, tc.wantErr)
		})
	}
}

func TestAddSPFreshVectorIndexIsNotColumnar(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")

	tbl := external.GetTableByName(t, tk, "test", "t")
	require.Nil(t, tbl.Meta().TiFlashReplica)
	require.Len(t, tbl.Meta().Indices, 1)
	require.Equal(t, pmodel.IndexTypeSPFresh, tbl.Meta().Indices[0].Tp)
	require.NotNil(t, tbl.Meta().Indices[0].VectorInfo)
	require.Equal(t, model.VectorIndexKindSPFresh, tbl.Meta().Indices[0].VectorInfo.Kind)
	require.False(t, tbl.Meta().Indices[0].IsColumnarIndex())
}

func TestModifyVectorColumnToNotNullWithSPFreshIndex(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b vector(3) default null)")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")
	tk.MustExec("insert into t values (1, '[1,2.1,3.3]'), (2, '[2,3.1,4.3]')")

	tk.MustQuery("select 1 from t where b is null limit 1").Check(testkit.Rows())
	tk.MustExec("alter table t modify column b vector(3) not null")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) NOT NULL,\n" +
		"  `b` vector(3) NOT NULL,\n" +
		"  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */,\n" +
		"  VECTOR INDEX `idx`((VEC_COSINE_DISTANCE(`b`))) USING SPFRESH\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestDropVectorColumnWithSPFreshIndexRejected(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b vector(3))")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")

	tk.MustContainErrMsg("alter table t drop column b", "can't drop column b with SPFresh index covered now")
}

func TestModifyVectorColumnDimensionWithSPFreshIndexRejected(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b vector(3) default null)")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")

	tk.MustContainErrMsg("alter table t modify column b vector(2)", "[ddl:8200]Unsupported modify column: column has SPFresh index, drop SPFresh index first")
}

func TestTruncateTableSPFreshBootstrapBeforeSchemaPublish(t *testing.T) {
	spfreshBootstrapURL, bootstrapCalls, failBootstrap := mockSwitchableSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	waitTime := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(waitTime)

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	limit := variable.GetDDLErrorCountLimit()
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 1")
	require.NoError(t, ddlutil.LoadDDLVars(tk.Session()))
	defer tk.MustExec(fmt.Sprintf("set @@global.tidb_ddl_error_count_limit = %d", limit))
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b vector(3))")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")
	oldTableID := external.GetTableByName(t, tk, "test", "t").Meta().ID
	bootstrapCalls.Store(0)
	failBootstrap.Store(true)

	err := tk.ExecToErr("truncate table t")
	require.Error(t, err)
	require.Contains(t, err.Error(), "SPFresh bootstrap failed")
	require.Greater(t, bootstrapCalls.Load(), int64(0))
	require.Equal(t, oldTableID, external.GetTableByName(t, tk, "test", "t").Meta().ID)
}

func TestCreateTableWithForeignKeySPFreshBootstrapBeforeSchemaPublish(t *testing.T) {
	spfreshBootstrapURL, bootstrapCalls, failBootstrap := mockSwitchableSPFreshBootstrapEndpoint(t)
	failBootstrap.Store(true)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	waitTime := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(waitTime)

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	limit := variable.GetDDLErrorCountLimit()
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 0")
	require.NoError(t, ddlutil.LoadDDLVars(tk.Session()))
	defer tk.MustExec(fmt.Sprintf("set @@global.tidb_ddl_error_count_limit = %d", limit))
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create table parent(id int primary key)")

	err := tk.ExecToErr(`create table child(
		id int primary key,
		parent_id int,
		embedding vector(3),
		foreign key(parent_id) references parent(id),
		vector index idx_embedding((VEC_COSINE_DISTANCE(embedding))) USING SPFresh
	)`)
	require.ErrorContains(t, err, "SPFresh bootstrap failed")
	require.Greater(t, bootstrapCalls.Load(), int64(0))

	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
	if !infoschema.ErrTableNotExists.Equal(err) {
		require.NoError(t, err)
		require.NotEqual(t, model.StatePublic, tbl.Meta().State)
	}
}

func TestBatchCreateTableSPFreshBootstrapBeforeSchemaPublish(t *testing.T) {
	spfreshBootstrapURL, bootstrapCalls, failBootstrap := mockSwitchableSPFreshBootstrapEndpoint(t)
	failBootstrap.Store(true)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	waitTime := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(waitTime)

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	limit := variable.GetDDLErrorCountLimit()
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 0")
	require.NoError(t, ddlutil.LoadDDLVars(tk.Session()))
	defer tk.MustExec(fmt.Sprintf("set @@global.tidb_ddl_error_count_limit = %d", limit))
	tk.MustExec("use test")

	infos := []*model.TableInfo{
		buildCreateTableInfoForBatch(t, store, tk.Session(), "create table t_plain(a int)"),
		buildCreateTableInfoForBatch(t, store, tk.Session(), `create table t_spfresh(
			a int,
			embedding vector(3),
			vector index idx_embedding((VEC_COSINE_DISTANCE(embedding))) USING SPFresh
		)`),
	}
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	err := dom.DDLExecutor().BatchCreateTableWithInfo(tk.Session(), pmodel.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError))
	require.ErrorContains(t, err, "SPFresh bootstrap failed")
	require.Greater(t, bootstrapCalls.Load(), int64(0))

	for _, tblName := range []string{"t_plain", "t_spfresh"} {
		_, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(tblName))
		require.True(t, infoschema.ErrTableNotExists.Equal(err), "%s became visible after failed SPFresh bootstrap: %v", tblName, err)
	}
}

func TestAddSPFreshVectorIndexAllowsDMLOnBackfilledRows(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})
	defer restore()

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendMgr(t, store)()
	tk := testkit.NewTestKit(t, store)
	disableDistTaskAndFastReorg(t)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_txn_assertion_level='STRICT'")
	tk.MustExec("create table t(a int primary key, b vector(3))")
	tk.MustExec("insert into t values (1, '[1,2,3]'), (2, '[4,5,6]')")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh")

	tk.MustExec("update t set b='[7,8,9]' where a=1")
	tk.MustExec("delete from t where a=2")
	tk.MustQuery("select a, b from t").Check(testkit.Rows("1 [7,8,9]"))
}

func TestCreateSPFreshVectorIndexWithRemoteBackendConfig(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustExec("create vector index idx on t ((VEC_COSINE_DISTANCE(b))) USING SPFresh;")

	tbl := external.GetTableByName(t, tk, "test", "t")
	require.Nil(t, tbl.Meta().TiFlashReplica)
	require.Len(t, tbl.Meta().Indices, 1)
	require.Equal(t, pmodel.IndexTypeSPFresh, tbl.Meta().Indices[0].Tp)
	require.NotNil(t, tbl.Meta().Indices[0].VectorInfo)
	require.Equal(t, model.VectorIndexKindSPFresh, tbl.Meta().Indices[0].VectorInfo.Kind)
	require.False(t, tbl.Meta().Indices[0].IsColumnarIndex())
}

func TestSPFreshVectorIndexParamMetadata(t *testing.T) {
	spfreshBootstrapURL, bootstrapCalls := mockCountingSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	assertConfig := func(tableName, indexName string, searchBeamSize uint32, oversampleFactor float64, readOnly *bool) {
		t.Helper()
		tbl := external.GetTableByName(t, tk, "test", tableName)
		idx := tbl.Meta().FindIndexByName(indexName)
		require.NotNil(t, idx)
		require.NotNil(t, idx.VectorInfo)
		cfg := idx.VectorInfo.SearchConfig
		require.NotNil(t, cfg)
		require.Equal(t, searchBeamSize, cfg.SearchBeamSize)
		require.Equal(t, oversampleFactor, cfg.OversampleFactor)
		if readOnly == nil {
			require.Nil(t, cfg.ReadOnly)
		} else {
			require.NotNil(t, cfg.ReadOnly)
			require.Equal(t, *readOnly, *cfg.ReadOnly)
		}
	}
	boolPtr := func(v bool) *bool { return &v }

	tk.MustExec(`create table t_inline(
		a int,
		b vector(3),
		vector index idx((vec_l2_distance(b))) using spfresh
			vector_index_param "read_only=true, search_beam_size=64, oversample_factor=1.25"
	)`)
	assertConfig("t_inline", "idx", 64, 1.25, boolPtr(true))
	rows := tk.MustQuery("show create table t_inline").Rows()
	require.Contains(t, rows[0][1].(string), "USING SPFRESH VECTOR_INDEX_PARAM 'search_beam_size=64,oversample_factor=1.25,read_only=true'")

	tk.MustExec("create table t_alter(a int, b vector(3))")
	tk.MustExec(`alter table t_alter add vector index idx((vec_cosine_distance(b))) using spfresh
		vector_index_param "search_beam_size=32"`)
	assertConfig("t_alter", "idx", 32, 0, nil)
	tk.MustExec("create index idx_vec on t_alter(a)")
	tk.MustExec(`alter table t_alter alter index idx set vector_index_param "search_beam_size=48"`)
	assertConfig("t_alter", "idx", 48, 0, nil)
	tbl := external.GetTableByName(t, tk, "test", "t_alter")
	idx := tbl.Meta().FindIndexByName("idx_vec")
	require.NotNil(t, idx)
	require.Nil(t, idx.VectorInfo)

	tk.MustExec("create table t_create_idx(a int, b vector(3))")
	tk.MustExec(`create vector index idx using spfresh on t_create_idx ((vec_l2_distance(b)))
		vector_index_param "read_only=true"`)
	assertConfig("t_create_idx", "idx", 0, 0, boolPtr(true))

	bootstrapCallsBeforeAlter := bootstrapCalls.Load()
	tk.MustExec(`alter table t_inline alter index idx set vector_index_param "oversample_factor=2,read_only=false"`)
	assertConfig("t_inline", "idx", 0, 2, boolPtr(false))
	require.Equal(t, bootstrapCallsBeforeAlter, bootstrapCalls.Load())
	rows = tk.MustQuery("show create table t_inline").Rows()
	require.Contains(t, rows[0][1].(string), "USING SPFRESH VECTOR_INDEX_PARAM 'oversample_factor=2,read_only=false'")

	bootstrapCallsBeforeClear := bootstrapCalls.Load()
	tk.MustExec(`alter table t_inline alter index idx set vector_index_param ""`)
	require.Equal(t, bootstrapCallsBeforeClear, bootstrapCalls.Load())
	tbl = external.GetTableByName(t, tk, "test", "t_inline")
	idx = tbl.Meta().FindIndexByName("idx")
	require.NotNil(t, idx)
	require.NotNil(t, idx.VectorInfo)
	require.Nil(t, idx.VectorInfo.SearchConfig)
	rows = tk.MustQuery("show create table t_inline").Rows()
	createSQL := rows[0][1].(string)
	require.Contains(t, createSQL, "USING SPFRESH")
	require.NotContains(t, createSQL, "VECTOR_INDEX_PARAM")
	tk.MustExec(strings.Replace(createSQL, "CREATE TABLE `t_inline`", "CREATE TABLE `t_inline_roundtrip`", 1))
	tbl = external.GetTableByName(t, tk, "test", "t_inline_roundtrip")
	idx = tbl.Meta().FindIndexByName("idx")
	require.NotNil(t, idx)
	require.Equal(t, pmodel.IndexTypeSPFresh, idx.Tp)
	require.NotNil(t, idx.VectorInfo)
	require.Equal(t, model.VectorIndexKindSPFresh, idx.VectorInfo.Kind)
	require.Nil(t, idx.VectorInfo.SearchConfig)

	tk.MustContainErrMsg(`create table t_hnsw(a int, b vector(3),
		vector index idx((vec_l2_distance(b))) using hnsw vector_index_param "search_beam_size=1")`,
		"VECTOR_INDEX_PARAM can be only used in SPFresh VECTOR INDEX")
	tk.MustContainErrMsg(`create index bad_param on t_alter(a) vector_index_param "search_beam_size=1"`,
		"VECTOR_INDEX_PARAM can be only used in SPFresh VECTOR INDEX")
	tk.MustContainErrMsg(`alter table t_alter alter index bad_param set vector_index_param "search_beam_size=1"`,
		"Key 'bad_param' doesn't exist in table 't_alter'")
	tk.MustExec("create index normal_idx on t_alter(a)")
	tk.MustContainErrMsg(`alter table t_alter alter index normal_idx set vector_index_param "search_beam_size=1"`,
		"VECTOR_INDEX_PARAM can be only set on SPFresh vector index")
	tk.MustContainErrMsg(`alter table t_alter alter index idx set vector_index_param "base_beam_size=1"`,
		`unknown VECTOR_INDEX_PARAM key "base_beam_size"`)
}

func TestCreateSPFreshVectorIndexSupportsInnerProductDistance(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustExec("create vector index idx_ip on t ((VEC_NEGATIVE_INNER_PRODUCT(b))) USING SPFresh;")

	tbl := external.GetTableByName(t, tk, "test", "t")
	require.Nil(t, tbl.Meta().TiFlashReplica)
	require.Len(t, tbl.Meta().Indices, 1)
	idx := tbl.Meta().Indices[0]
	require.Equal(t, pmodel.IndexTypeSPFresh, idx.Tp)
	require.NotNil(t, idx.VectorInfo)
	require.Equal(t, model.VectorIndexKindSPFresh, idx.VectorInfo.Kind)
	require.Equal(t, model.DistanceMetricInnerProduct, idx.VectorInfo.DistanceMetric)
	require.False(t, idx.IsColumnarIndex())
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` vector(3) DEFAULT NULL,\n" +
		"  VECTOR INDEX `idx_ip`((VEC_NEGATIVE_INNER_PRODUCT(`b`))) USING SPFRESH\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestHNSWVectorIndexRejectsInnerProductDistance(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustExec("alter table t set tiflash replica 2 location labels 'a','b';")

	const hnswDistanceErr = "currently only VEC_L2_DISTANCE and VEC_COSINE_DISTANCE is supported in HNSW vector index"
	tk.MustContainErrMsg("alter table t add vector index idx_ip((VEC_NEGATIVE_INNER_PRODUCT(b))) USING HNSW;", hnswDistanceErr)
	tk.MustContainErrMsg("create vector index idx_ip USING HNSW on t ((VEC_NEGATIVE_INNER_PRODUCT(b)));", hnswDistanceErr)
}

func TestAddSPFreshVectorIndexWritesHandleVectorPayload(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	defer ingesttestutil.InjectMockBackendCtx(t, store)()
	tk := testkit.NewTestKit(t, store)
	disableDistTaskAndFastReorg(t)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, b vector(3));")
	tk.MustExec("insert into t values (42, '[1,2,3]');")
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING SPFresh;")

	snap := store.GetSnapshot(kv.MaxVersion)
	got, err := snap.Get(context.Background(), kv.IntHandle(42).Encoded())
	require.NoError(t, err)

	vec, err := types.ParseVectorFloat32("[1,2,3]")
	require.NoError(t, err)
	require.Equal(t, vec.ZeroCopySerialize()[4:], got)
}

func TestCreateTableWithVectorIndexDefaultsToColumnarWithRemoteBackendConfig(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustContainErrMsg("create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))));",
		"columnar store (TiFlash) must be deployed in the cluster in order to use columnar index")
}

func TestCreateVectorIndexDefaultsToColumnarWithRemoteBackendConfig(t *testing.T) {
	spfreshBootstrapURL := mockSPFreshBootstrapEndpoint(t)
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{spfreshBootstrapURL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b vector(3));")
	tk.MustContainErrMsg("create vector index idx on t ((VEC_COSINE_DISTANCE(b)));",
		"Unsupported add columnar index: columnar replica must exist to create vector index")
}

func TestVectorColumnWithIndex(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarReplicaAvailability", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarReplicaAvailability")
		require.NoError(t, err)
	}()

	store, _ := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`CREATE TABLE t(c INT)`)
	tk.MustGetErrMsg(`ALTER TABLE t ADD INDEX idx (c) USING HNSW`, "[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX")
	tk.MustGetErrMsg(`CREATE INDEX idx USING HNSW ON t (c)`, "[ddl:8200]'USING HNSW' can be only used for VECTOR INDEX")
	tk.MustExec(`DROP TABLE t`)

	tk.MustExec(`CREATE TABLE t(c VECTOR(5))`)
	tk.MustGetErrMsg(`CREATE INDEX idx ON t (c)`, "[ddl:8200]Unsupported add columnar index: vector column only support add vector index")
	tk.MustGetErrMsg(`ALTER TABLE t ADD VECTOR INDEX idx ((VEC_COSINE_DISTANCE(c))) USING BTREE`, "[ddl:8200]'USING BTREE' is not supported for VECTOR INDEX")
	tk.MustGetErrMsg(`CREATE VECTOR INDEX idx USING BTREE ON t ((VEC_COSINE_DISTANCE(c)))`, "[ddl:8200]'USING BTREE' is not supported for VECTOR INDEX")
	tk.MustExec(`DROP TABLE t`)
}

func TestAddVectorIndexSimple(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, pt;")

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	// test for errors
	// for partition table
	tk.MustExec(`create table pt(
	 a int,
	 b vector,
	 c int)
	 PARTITION BY RANGE ( a ) (
	 PARTITION p0 VALUES LESS THAN (6),
		PARTITION p1 VALUES LESS THAN (11),
		PARTITION p2 VALUES LESS THAN (21)
	 );`)
	tk.MustContainErrMsg("alter table pt add vector index idx((vec_cosine_distance(b))) USING HNSW;",
		"Unsupported add columnar index: partition table is currently not supported")
	// for TiFlash replica
	tk.MustExec("create table t (a int, b vector, c vector(3), d vector(4));")
	tk.MustContainErrMsg("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING HNSW COMMENT 'b comment';",
		"Unsupported add columnar index: columnar replica must exist to create vector index.")
	tk.MustContainErrMsg("create vector index idx USING HNSW on t ((vec_cosine_distance(b))) COMMENT 'b comment';",
		"Unsupported add columnar index: columnar replica must exist to create vector index")
	tk.MustExec("alter table t set tiflash replica 2 location labels 'a','b';")
	tk.MustContainErrMsg("alter table t add key idx(a) USING HNSW;",
		"'USING HNSW' can be only used for VECTOR INDEX")
	tk.MustContainErrMsg("create index idx USING HNSW on t (a);",
		"'USING HNSW' can be only used for VECTOR INDEX")
	// for a wrong column
	tk.MustContainErrMsg("alter table t add vector index ((vec_cosine_distance(n))) USING HNSW;", "[schema:1054]Unknown column 'n' in 't'")
	tk.MustContainErrMsg("create vector index idx USING HNSW on t ((vec_cosine_distance(n)));", "[schema:1054]Unknown column 'n' in 't'")
	// for expression index to vector column
	tk.MustContainErrMsg("alter table t add index ((c + 1));", "vector column only support add vector index")
	// for wrong functions
	tk.MustGetErrCode("alter table t add vector index ((vec_cosine_distance(a))) USING HNSW;", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t add vector index ((vec_cosine_distance(a,'[1,2.1,3.3]'))) USING HNSW;",
		"[ddl:8200]Unsupported add columnar index: vector index can only be added on a vector column")
	tk.MustGetErrCode("alter table t add vector index ((vec_l1_distance(b))) USING HNSW;", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add vector index ((vec_negative_inner_product(b))) USING HNSW;", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add vector index ((lower(b))) USING HNSW;", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("create vector index vector_index USING HNSW on t ((vec_cosine_distance(a)));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("create vector index vector_index USING HNSW on t ((vec_cosine_distance(a,'[1,2.1,3.3]')));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("create vector index vector_index USING HNSW on t ((vec_l1_distance(b)));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("create vector index vector_index USING HNSW on t ((vec_negative_inner_product(b)));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("create vector index vector_index USING HNSW on t ((lower(b)));", errno.ErrUnsupportedDDLOperation)

	// for duplicated index name
	tk.MustExec("alter table t add key idx(a);")
	tk.MustGetErrCode("alter table t add vector index idx((vec_cosine_distance(c))) USING HNSW;", errno.ErrDupKeyName)
	tk.MustGetErrCode("create vector index idx USING HNSW on t ((vec_cosine_distance(b)));", errno.ErrDupKeyName)
	// for duplicated function
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`)
	tk.MustContainErrMsg("alter table t add vector index vecIdx((vec_cosine_distance(b))) USING HNSW;",
		"Unsupported add columnar index: vector index can only be defined on fixed-dimension vector columns")
	tk.MustContainErrMsg("create vector index vecIdx USING HNSW on t ((vec_cosine_distance(b)));",
		"Unsupported add columnar index: vector index can only be defined on fixed-dimension vector columns")
	tk.MustExec("alter table t add vector index vecIdx((vec_cosine_distance(c))) USING HNSW;")
	tk.MustGetErrCode("alter table t add vector index vecIdx1((vec_cosine_distance(c))) USING HNSW;", errno.ErrDupKeyName)
	tk.MustGetErrCode("create vector index vecIdx1 USING HNSW on t ((vec_cosine_distance(c)));", errno.ErrDupKeyName)
	tk.MustExec("alter table t add vector index vecIdx1((vec_cosine_distance(d))) USING HNSW;")
	tk.MustExec("alter table t add vector index vecIdx2((vec_l2_distance(c))) USING HNSW;")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n  `a` int(11) DEFAULT NULL,\n  `b` vector DEFAULT NULL,\n  `c` vector(3) DEFAULT NULL,\n  `d` vector(4) DEFAULT NULL,\n  KEY `idx` (`a`),\n  VECTOR INDEX `vecIdx`((VEC_COSINE_DISTANCE(`c`))),\n  VECTOR INDEX `vecIdx1`((VEC_COSINE_DISTANCE(`d`))),\n  VECTOR INDEX `vecIdx2`((VEC_L2_DISTANCE(`c`)))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	// for "if not exists"
	tk.MustExec("alter table t drop index vecIdx2")
	tk.MustExec("alter table t add vector index if not exists idx((vec_l2_distance(c))) USING HNSW;")
	warnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.GreaterOrEqual(t, len(warnings), 1)
	lastWarn := warnings[len(warnings)-1]
	require.Truef(t, terror.ErrorEqual(dbterror.ErrDupKeyName, lastWarn.Err), "err %v", lastWarn.Err)
	require.Equal(t, contextutil.WarnLevelNote, lastWarn.Level)
	tk.MustContainErrMsg("alter table t add vector index if not exists idx((vec_cosine_distance(c))) USING HNSW;",
		"[ddl:1061]vector index 'vecIdx' with vec_cosine_distance already exist on column c")

	// normal test cases
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b vector(3));")
	tk.MustExec("alter table t set tiflash replica 2 location labels 'a','b';")
	tk.MustExec("insert into t values (1, '[1,2.1,3.3]');")
	tk.MustQuery("SELECT * FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE table_name = 't'").Check(testkit.Rows())

	tbl, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	indexes := tbl.Meta().Indices
	require.Equal(t, 0, len(indexes))
	tk.MustExec("alter table t add vector index idx((VEC_COSINE_DISTANCE(b))) USING HNSW COMMENT 'b comment';")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	indexes = tbl.Meta().Indices
	require.Equal(t, 1, len(indexes))
	require.Equal(t, pmodel.IndexTypeVector, indexes[0].Tp)
	require.Equal(t, model.DistanceMetricCosine, indexes[0].VectorInfo.DistanceMetric)
	// test row count
	jobs, err := getJobsBySQL(tk.Session(), "tidb_ddl_history", "order by job_id desc limit 1")
	require.NoError(t, err)
	require.Equal(t, 1, len(jobs))
	require.Equal(t, model.ActionAddColumnarIndex, jobs[0].Type)
	require.Equal(t, int64(1), jobs[0].RowCount)

	tk.MustQuery("select * from t;").Check(testkit.Rows("1 [1,2.1,3.3]"))
	tk.MustExec("admin check table t")
	tk.MustExec("admin check index t idx")
	tk.MustContainErrMsg("admin cleanup index t idx", "columnar index `idx` is not supported for cleanup index")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` vector(3) DEFAULT NULL,\n" +
		"  VECTOR INDEX `idx`((VEC_COSINE_DISTANCE(`b`))) COMMENT 'b comment'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// test multi-schema change for unsupported operations
	tk.MustContainErrMsg("alter table t drop column b;",
		"can't drop column b with Columnar Index covered now")
	tk.MustContainErrMsg("alter table t add index idx2(a), add vector index idx3((vec_l2_distance(b))) USING HNSW COMMENT 'b comment'",
		"Unsupported multi schema change for add columnar index")

	// test alter index visibility
	tk.MustContainErrMsg("alter table t alter index idx invisible", "Unsupported set columnar index as invisible")
	query := "select distinct index_name, is_visible from information_schema.statistics where table_schema = 'test' and table_name = 't' order by index_name"
	tk.MustQuery(query).Check(testkit.Rows("idx YES"))
	tk.MustExec("alter table t alter index idx visible")

	// test modify/change column with a vector index
	tk.MustContainErrMsg("alter table t modify column b vector(2)", "[ddl:8200]Unsupported modify column: column has columnar index, drop columnar index first")
	tk.MustExec("alter table t modify column b vector(3) not null")

	// test rename index
	tk.MustExec("alter table t rename index idx to vecIdx")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	indexes1 := tbl.Meta().Indices
	require.Equal(t, 1, len(indexes1))
	require.Equal(t, indexes[0].Tp, indexes1[0].Tp)
	require.Equal(t, indexes[0].VectorInfo.DistanceMetric, indexes1[0].VectorInfo.DistanceMetric)

	// test drop a vector index
	tk.MustExec("alter table t drop index vecIdx;")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	indexes = tbl.Meta().Indices
	require.Equal(t, 0, len(indexes))
	gcCnt := tk.MustQuery("select count(*) from mysql.gc_delete_range").Rows()[0][0]
	require.Equal(t, "0", gcCnt)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 [1,2.1,3.3]"))
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` vector(3) NOT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// test create a vector index with same name
	tk.MustExec("create vector index idx on t ((VEC_COSINE_DISTANCE(b))) USING HNSW COMMENT 'b comment';")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	indexes = tbl.Meta().Indices
	require.Equal(t, 1, len(indexes))
	require.Equal(t, pmodel.IndexTypeVector, indexes[0].Tp)
	require.Equal(t, model.DistanceMetricCosine, indexes[0].VectorInfo.DistanceMetric)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 [1,2.1,3.3]"))
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` vector(3) NOT NULL,\n" +
		"  VECTOR INDEX `idx`((VEC_COSINE_DISTANCE(`b`))) COMMENT 'b comment'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// test multi-schema change for dropping indexes
	tk.MustExec("alter table t add index idx2(a)")
	tk.MustExec("alter table t drop index idx, drop index idx2")
	tk.MustQuery("show create table t").Check(testkit.Rows("t CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` vector(3) NOT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 [1,2.1,3.3]"))
	tk.MustExec("admin check table t")

	// test anonymous index
	tk.MustExec("alter table t add vector index ((vec_l2_distance(b))) USING HNSW;")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 1, len(tbl.Meta().Indices))
	idx := tbl.Meta().Indices[0]
	require.Equal(t, "vector_index", idx.Name.O)
	require.Equal(t, pmodel.IndexTypeVector, idx.Tp)
	require.Equal(t, model.DistanceMetricL2, idx.VectorInfo.DistanceMetric)
	tk.MustExec("alter table t add key vector_index_2(a);")
	tk.MustExec("alter table t add vector index ((VEC_COSINE_DISTANCE(b))) USING HNSW;")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, 3, len(tbl.Meta().Indices))
	require.Equal(t, "vector_index_2", tbl.Meta().Indices[1].Name.O)
	require.Equal(t, true, tbl.Meta().Indices[1].VectorInfo == nil)
	require.Equal(t, "vector_index_3", tbl.Meta().Indices[2].Name.O)
	require.Equal(t, false, tbl.Meta().Indices[2].VectorInfo == nil)
}

func TestAddVectorIndexRollback(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomainWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	limit := variable.GetDDLErrorCountLimit()
	variable.SetDDLErrorCountLimit(5)
	defer func() {
		variable.SetDDLErrorCountLimit(limit)
	}()

	// mock TiFlash replicas
	tk.MustExec("create table t1 (c1 int, b vector, c vector(3), unique key(c1));")
	tk.MustExec("alter table t1 set tiflash replica 2 location labels 'a','b';")

	tk.MustExec("insert into t1 values (1, '[1,6.6]', '[1,8.88,9.99]'), (2, '[2,6.6]', '[2,8.88,9.99]'), (3, '[3,6.6]', '[3,8.88,9.99]'), (4, '[4,6.6]', '[4,8.88,9.99]')")
	ddl.SetWaitTimeWhenErrorOccurred(100 * time.Millisecond)
	addIdxSQL := "alter table t1 add vector index v_idx((VEC_COSINE_DISTANCE(c))) USING HNSW COMMENT 'b comment';"

	// Check whether the reorg information is cleaned up, and check the rollback info.
	checkRollbackInfo := func(expectState model.JobState) {
		jobs, err := getJobsBySQL(tk.Session(), "tidb_ddl_history", "order by job_id desc limit 1")
		require.NoError(t, err)
		currJob := jobs[0]
		require.Equal(t, model.ActionAddColumnarIndex, currJob.Type)
		require.Equal(t, expectState, currJob.State)
		// check reorg meta
		element, start, end, physicalID, err := ddl.NewReorgHandlerForTest(testkit.NewTestKit(t, store).Session()).GetDDLReorgHandle(currJob)
		require.True(t, meta.ErrDDLReorgElementNotExist.Equal(err))
		require.Nil(t, element)
		require.Nil(t, start)
		require.Nil(t, end)
		require.Equal(t, int64(0), physicalID)
	}

	// Case1: call SyncTiFlashTableSchema failed to rollback job.
	tk.MustGetErrMsg(addIdxSQL, "[ddl:-1]DDL job rollback, error msg: MockTiFlash is not accessible")
	checkRollbackInfo(model.JobStateRollbackDone)

	// Case2: do 'admin cancel ddl job to rollback job.
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	times := 1
	var checkErr error
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(0)`)
	onJobUpdatedExportedFunc := func(job *model.Job) {
		if checkErr != nil {
			return
		}
		if job.SchemaState == model.StateWriteReorganization {
			if times == 2 {
				time.Sleep(10 * time.Millisecond)
				rs := tk1.MustQuery(fmt.Sprintf("admin cancel ddl jobs %d", job.ID))
				if !strings.Contains(rs.Rows()[0][1].(string), "success") {
					checkErr = errors.New("admin cancel ddl job failed")
				}
			}
			times++
		}
	}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onJobUpdated", onJobUpdatedExportedFunc)

	tk.MustGetErrMsg(addIdxSQL, "[ddl:8214]Cancelled DDL job")
	require.NoError(t, checkErr)
	tk.MustQuery("select count(1) from t1;").Check(testkit.Rows("4"))
	checkRollbackInfo(model.JobStateRollbackDone)

	// Case3: test get error message from tiflash
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/onJobUpdated")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(-1)`)
	tk.MustContainErrMsg(addIdxSQL, "[ddl:9014]TiFlash backfill index failed: mock a check error")
	checkRollbackInfo(model.JobStateRollbackDone)

	// Case4: add a vector index normally.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(4)`)
	tk.MustExec(addIdxSQL)
	checkRollbackInfo(model.JobStateSynced)
	// TODO: add mock TiFlash to make sure the vector index count is equal to row count.
	// tk.MustQuery("select count(1) from t1 use index(v_idx);").Check(testkit.Rows("4"))

	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
}

func TestInsertDuplicateBeforeIndexMerge(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_ddl_enable_fast_reorg = 1")
	tk2.MustExec("set @@global.tidb_enable_dist_task=0")

	tk.MustExec("use test")
	tk2.MustExec("use test")

	// Test issue 57414.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/BeforeBackfillMerge", func() {
		tk2.MustExec("insert ignore into t values (1, 2), (1, 2) on duplicate key update col1 = 0, col2 = 0")
	})

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (col1 int, col2 int, unique index i1(col2) /*T![global_index] GLOBAL */) PARTITION BY HASH (col1) PARTITIONS 2")
	tk.MustExec("alter table t add unique index i2(col1, col2)")
	tk.MustExec("admin check table t")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (col1 int, col2 int, unique index i1(col1, col2)) PARTITION BY HASH (col1) PARTITIONS 2")
	tk.MustExec("alter table t add unique index i2(col2) /*T![global_index] GLOBAL */")
	tk.MustExec("admin check table t")
}
