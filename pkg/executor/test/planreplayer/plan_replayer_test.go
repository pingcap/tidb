// Copyright 2021 PingCAP, Inc.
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

package planreplayer

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/replayer"
	"github.com/stretchr/testify/require"
)

func checkFileName(s string) bool {
	files := []string{
		"config.toml",
		"debug_trace/debug_trace0.json",
		"meta.txt",
		"stats/test.t_dump_single.json",
		"schema/test.t_dump_single.schema.txt",
		"schema/schema_meta.txt",
		"table_tiflash_replica.txt",
		"variables.toml",
		"session_bindings.sql",
		"global_bindings.sql",
		"sql/sql0.sql",
		"explain.txt",
		"statsMem/test.t_dump_single.txt",
		"sql_meta.toml",
	}
	for _, f := range files {
		if strings.Compare(f, s) == 0 {
			return true
		}
	}
	return false
}

type planReplayerPresignStorage struct {
	storeapi.Storage
	url string
}

func (s planReplayerPresignStorage) PresignFile(context.Context, string, time.Duration) (string, error) {
	return s.url, nil
}

func requirePlanReplayerFileToken(t *testing.T, rows [][]any) string {
	require.Len(t, rows, 1)
	require.Len(t, rows[0], 2)
	require.Equal(t, "File token", rows[0][0])
	token, ok := rows[0][1].(string)
	require.True(t, ok)
	require.NotEmpty(t, token)
	return token
}

func hasTiFlashTask(rows [][]any) bool {
	for _, row := range rows {
		if len(row) > 2 && strings.Contains(fmt.Sprint(row[2]), "tiflash") {
			return true
		}
	}
	return false
}

func requireZipFileContains(t *testing.T, content []byte, fileName, expected string) {
	reader, err := zip.NewReader(bytes.NewReader(content), int64(len(content)))
	require.NoError(t, err)
	for _, file := range reader.File {
		if file.Name != fileName {
			continue
		}
		r, err := file.Open()
		require.NoError(t, err)
		data, err := io.ReadAll(r)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		require.Contains(t, string(data), expected)
		return
	}
	require.FailNowf(t, "missing file in zip", "file %s not found", fileName)
}

func TestPlanReplayer(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idx_a(a))")
	tk.MustExec("alter table t set tiflash replica 1")
	tk.MustQuery("plan replayer dump explain select * from t where a=10")
	tk.MustQuery("plan replayer dump explain select /*+ read_from_storage(tiflash[t]) */ * from t")

	tk.MustExec("create table t1 (a int)")
	tk.MustExec("create table t2 (a int)")
	tk.MustExec("create definer=`root`@`127.0.0.1` view v1 as select * from t1")
	tk.MustExec("create definer=`root`@`127.0.0.1` view v2 as select * from v1")
	tk.MustQuery("plan replayer dump explain with tmp as (select a from t1 group by t1.a) select * from tmp, t2 where t2.a=tmp.a;")
	tk.MustQuery("plan replayer dump explain select * from t1 where t1.a > (with cte1 as (select 1) select count(1) from cte1);")
	tk.MustQuery("plan replayer dump explain select * from v1")
	tk.MustQuery("plan replayer dump explain select * from v2")
	require.True(t, len(tk.Session().GetSessionVars().LastPlanReplayerToken) > 0)

	// Keep accepting the legacy syntax, but reject its execution because the
	// historical statistics feature has been removed.
	tk.MustGetErrMsg("plan replayer dump with stats as of timestamp '2023-06-28 12:34:00' explain select * from t where a=10",
		"WITH STATS AS OF TIMESTAMP is no longer supported because the historical statistics feature has been removed; remove the clause to dump the current statistics")

	// clear the status table and assert
	tk.MustExec("delete from mysql.plan_replayer_status")
	tk.MustQuery("plan replayer dump explain select * from v2")
	token := tk.Session().GetSessionVars().LastPlanReplayerToken
	rows := tk.MustQuery(fmt.Sprintf("select * from mysql.plan_replayer_status where token = '%v'", token)).Rows()
	require.Len(t, rows, 1)
}

func TestPlanReplayerLoadTiFlashPlanWithHypoReplica(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	const mockTiFlashStoreCount = "github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"
	require.NoError(t, failpoint.Enable(mockTiFlashStoreCount, `return(true)`))
	defer func() {
		_ = failpoint.Disable(mockTiFlashStoreCount)
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_load_tiflash(a int, b int, index idx_a(a))")
	tk.MustExec("alter table t_load_tiflash set tiflash replica 1")
	testkit.SetTiFlashReplica(t, dom, "test", "t_load_tiflash")
	res := tk.MustQuery("plan replayer dump explain select /*+ read_from_storage(tiflash[t_load_tiflash]) */ * from t_load_tiflash")
	tiflashFileName := requirePlanReplayerFileToken(t, res.Rows())
	filePath := filepath.Join(replayer.GetPlanReplayerDirName(), tiflashFileName)

	fileReader, err := storage.Open(ctx, filePath, nil)
	require.NoError(t, err)
	content, err := io.ReadAll(fileReader)
	require.NoError(t, err)
	require.NoError(t, fileReader.Close())
	requireZipFileContains(t, content, "explain.txt", "tiflash")

	require.NoError(t, failpoint.Disable(mockTiFlashStoreCount))
	loadStore := testkit.CreateMockStore(t)
	loadTK := testkit.NewTestKit(t, loadStore)
	loadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", strings.ReplaceAll(filepath.Join(tempDir, filePath), "'", "''")))
	// TestKit executes the SQL marker; clientConn normally completes the local-file
	// transfer and calls Update, so feed the dumped bytes directly here.
	loadInfo, ok := loadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer loadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, loadInfo.Update(content))

	loadTK.MustExec("use test")
	rows := loadTK.MustQuery("explain select /*+ read_from_storage(tiflash[t_load_tiflash]) */ * from t_load_tiflash").Rows()
	require.True(t, hasTiFlashTask(rows), rows)
}

func TestPlanReplayerCaptureSEM(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	originSEM := config.GetGlobalConfig().Security.EnableSEM
	defer func() {
		config.GetGlobalConfig().Security.EnableSEM = originSEM
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("plan replayer capture '123' '123';")
	tk.MustExec("create table t(id int)")
	tk.MustQuery("plan replayer dump explain select * from t")
	tk.MustQuery("select count(*) from mysql.plan_replayer_status").Check(testkit.Rows("1"))
}

func TestPlanReplayerCapture(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("plan replayer capture '123' '123';")
	tk.MustQuery("select sql_digest, plan_digest from mysql.plan_replayer_task;").Check(testkit.Rows("123 123"))
	tk.MustGetErrMsg("plan replayer capture '123' '123';", "plan replayer capture task already exists")
	tk.MustExec("plan replayer capture remove '123' '123'")
	tk.MustQuery("select count(*) from mysql.plan_replayer_task;").Check(testkit.Rows("0"))
	tk.MustExec("create table t(id int)")
	tk.MustExec("prepare stmt from 'update t set id = ?  where id = ? + 1';")
	tk.MustExec("SET @number = 5;")
	tk.MustExec("execute stmt using @number,@number")
	_, sqlDigest := tk.Session().GetSessionVars().StmtCtx.SQLDigest()
	_, planDigest := tk.Session().GetSessionVars().StmtCtx.GetPlanDigest()
	tk.MustExec("SET @@tidb_enable_plan_replayer_capture = ON;")
	tk.MustExec(fmt.Sprintf("plan replayer capture '%v' '%v'", sqlDigest.String(), planDigest.String()))
	err := dom.GetPlanReplayerHandle().CollectPlanReplayerTask()
	require.NoError(t, err)
	tk.MustExec("execute stmt using @number,@number")
	task := dom.GetPlanReplayerHandle().DrainTask()
	require.NotNil(t, task)

	statsSQL := "select * from t where id = 1"
	normalSQL := "select count(*) from t where id = 2"
	tk.MustQuery(statsSQL)
	_, statsSQLDigest := tk.Session().GetSessionVars().StmtCtx.SQLDigest()
	_, statsPlanDigest := tk.Session().GetSessionVars().StmtCtx.GetPlanDigest()

	tk.MustQuery(normalSQL)
	_, normalSQLDigest := tk.Session().GetSessionVars().StmtCtx.SQLDigest()
	_, normalPlanDigest := tk.Session().GetSessionVars().StmtCtx.GetPlanDigest()

	tk.MustExec(fmt.Sprintf("plan replayer capture '%v' '%v'", statsSQLDigest.String(), statsPlanDigest.String()))
	tk.MustExec(fmt.Sprintf("plan replayer capture '%v' '%v'", normalSQLDigest.String(), normalPlanDigest.String()))
	err = dom.GetPlanReplayerHandle().CollectPlanReplayerTask()
	require.NoError(t, err)

	statsStmt, err := tk.Session().Parse(context.Background(), statsSQL)
	require.NoError(t, err)
	statsCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnStatsForegroundPriority)
	rs, err := tk.Session().ExecuteStmt(statsCtx, statsStmt[0])
	require.NoError(t, err)
	tk.ResultSetToResultWithCtx(statsCtx, rs, statsSQL).Check(testkit.Rows())

	tk.MustQuery(normalSQL)
	task = dom.GetPlanReplayerHandle().DrainTask()
	require.Equal(t, normalSQLDigest.String(), task.SQLDigest)
}

func TestPlanReplayerContinuesCapture(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("set @@global.tidb_enable_plan_replayer_continuous_capture='ON'")

	prHandle := dom.GetPlanReplayerHandle()
	tk.MustExec("delete from mysql.plan_replayer_status;")
	tk.MustExec("use test")
	tk.MustExec("create table t(id int);")
	tk.MustExec("set @@tidb_enable_plan_replayer_continuous_capture = 'ON'")
	tk.MustQuery("select * from t;")
	task := prHandle.DrainTask()
	require.NotNil(t, task)
	worker := prHandle.GetWorker()
	success := worker.HandleTask(task)
	require.True(t, success)
	tk.MustQuery("select count(*) from mysql.plan_replayer_status").Check(testkit.Rows("1"))
}

func TestPlanReplayerDumpSingle(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	dir := t.TempDir()
	logFile := filepath.Join(dir, "tidb.log")
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Log.File.Filename = logFile
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_dump_single")
	tk.MustExec("create table t_dump_single(a int)")
	res := tk.MustQuery("plan replayer dump explain select * from t_dump_single")
	fileName := requirePlanReplayerFileToken(t, res.Rows())

	filePath := filepath.Join(replayer.GetPlanReplayerDirName(), fileName)
	fileReader, err := storage.Open(ctx, filePath, nil)
	require.NoError(t, err)
	defer fileReader.Close()

	content, err := io.ReadAll(fileReader)
	require.NoError(t, err)

	readerAt := bytes.NewReader(content)
	reader, err := zip.NewReader(readerAt, int64(len(content)))
	require.NoError(t, err)
	for _, file := range reader.File {
		require.True(t, checkFileName(file.Name), file.Name)
	}
}

func TestExplainExploreReplayer(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_explain_explore_replayer(a int, b int, key(a))")
	tk.MustExec("insert into t_explain_explore_replayer values (1, 1), (2, 2), (3, 1)")
	tk.MustExec("analyze table t_explain_explore_replayer")
	tk.MustExec("create global binding using select * from test.t_explain_explore_replayer where b=1")
	res := tk.MustQuery("plan replayer dump explain select * from test.t_explain_explore_replayer where b=1")
	fileName := requirePlanReplayerFileToken(t, res.Rows())

	loadStore := testkit.CreateMockStore(t)
	loadTK := testkit.NewTestKit(t, loadStore)
	replayerPath := filepath.Join(tempDir, replayer.GetPlanReplayerDirName(), fileName)
	replayerPath = strings.ReplaceAll(replayerPath, "'", "''")
	for range 2 {
		rows := loadTK.MustQuery(fmt.Sprintf("explain explore replayer '%s'", replayerPath)).Rows()
		require.NotEmpty(t, rows)
		for _, row := range rows {
			require.NotEmpty(t, row[3])
		}
	}
}

func TestPlanReplayerDumpPresignedURLOutput(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	const presignedURL = "https://example.com/replayer.zip?X-Amz-Expires=3600&X-Amz-Signature=test"
	extstore.SetGlobalExtStorageForTest(planReplayerPresignStorage{
		Storage: storage,
		url:     presignedURL,
	})
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_presign(a int)")
	tk.MustQuery("plan replayer dump explain select * from t_presign").Check(testkit.RowsWithSep("|",
		"Download URL|"+presignedURL,
		"Expires in|1h0m0s",
		"Browser|Open the Download URL directly before it expires",
		"curl|curl -L '"+presignedURL+"' -o plan_replayer.zip",
		"Note|If the URL expires, rerun PLAN REPLAYER DUMP to get a new one",
	))
	require.Equal(t, presignedURL, tk.Session().GetSessionVars().LastPlanReplayerToken)
}

func TestPlanReplayerDumpMultipleError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int)")

	// empty statement list should return error
	tk.MustContainErrMsg("plan replayer dump explain ()", "[parser:1064]")

	// one error statement
	tk.MustContainErrMsg("plan replayer dump explain ('select x om t')", "[parser:1064]")

	// multiple error statements
	tk.MustContainErrMsg("plan replayer dump explain ('select x from t', 'select y om t')", "[parser:1064]")
}

func TestPlanReplayerDumpMultiple(t *testing.T) {
	const numStmts = 50
	const numTables = 5
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Prepare multiple databases and tables for multi-SQL dump.
	dbs := []string{"test", "test_multi_db1", "test_multi_db2", "test_multi_db3", "test_multi_db4"}
	for _, db := range dbs {
		tk.MustExec(fmt.Sprintf("create database if not exists %s", db))
	}
	for _, db := range dbs {
		tk.MustExec("use " + db)
		for i := 1; i <= numTables; i++ {
			tableName := fmt.Sprintf("t_dump_multi_%d", i)
			tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
			tk.MustExec(fmt.Sprintf("create table %s(a int, b int)", tableName))
			tk.MustExec(fmt.Sprintf("insert into %s values (1, 1)", tableName))
			tk.MustExec(fmt.Sprintf("insert into %s values (2, 2)", tableName))
			tk.MustExec(fmt.Sprintf("insert into %s values (3, 3)", tableName))
			tk.MustExec(fmt.Sprintf("insert into %s values (4, 4)", tableName))
			tk.MustExec(fmt.Sprintf("insert into %s values (5, 5)", tableName))
			tk.MustExec(fmt.Sprintf("analyze table %s", tableName))
		}
	}
	tk.MustExec("use test")

	// Build multiple SQL statements using the tables across multiple databases with fully
	// qualified names (db.table) so the plan replayer extractor finds them regardless
	// of current DB / schema sync.
	stmts := make([]string, numStmts)
	pairMod := len(dbs) * numTables
	for i := 0; i < numStmts; i++ {
		// Make sure every (db, table) pair is covered at least once.
		pairIdx := i % pairMod
		db := dbs[pairIdx/numTables]
		tbl := (pairIdx % numTables) + 1
		switch i % 4 {
		case 0:
			stmts[i] = fmt.Sprintf("'select * from %s.t_dump_multi_%d'", db, tbl)
		case 1:
			stmts[i] = fmt.Sprintf("'select * from %s.t_dump_multi_%d where a=1'", db, tbl)
		case 2:
			stmts[i] = fmt.Sprintf("'select * from %s.t_dump_multi_%d where b>0'", db, tbl)
		default:
			// join two tables, potentially across databases
			t2 := (tbl % numTables) + 1
			otherDB := dbs[(i+1)%len(dbs)]
			stmts[i] = fmt.Sprintf("'select * from %s.t_dump_multi_%d, %s.t_dump_multi_%d where %s.t_dump_multi_%d.a=%s.t_dump_multi_%d.a'",
				db, tbl, otherDB, t2, db, tbl, otherDB, t2)
		}
	}
	sqlCmd := "plan replayer dump explain (" + strings.Join(stmts, ", ") + ")"
	res := tk.MustQuery(sqlCmd)
	fileName := requirePlanReplayerFileToken(t, res.Rows())

	filePath := filepath.Join(replayer.GetPlanReplayerDirName(), fileName)
	fileReader, err := storage.Open(ctx, filePath, nil)
	require.NoError(t, err)
	defer fileReader.Close()

	content, err := io.ReadAll(fileReader)
	require.NoError(t, err)

	readerAt := bytes.NewReader(content)
	zr, err := zip.NewReader(readerAt, int64(len(content)))
	require.NoError(t, err)

	names := make(map[string]struct{})
	for _, f := range zr.File {
		names[f.Name] = struct{}{}
	}
	for i := 0; i < numStmts; i++ {
		require.Contains(t, names, fmt.Sprintf("sql/sql%d.sql", i))
		require.Contains(t, names, fmt.Sprintf("explain/explain%d.txt", i))
	}
	require.NotContains(t, names, "explain.txt") // single explain.txt is not used for multi-SQL

	// Check stats and schema files for all tables in all databases
	for _, db := range dbs {
		for i := 1; i <= numTables; i++ {
			tableName := fmt.Sprintf("t_dump_multi_%d", i)
			statsName := fmt.Sprintf("stats/%s.%s.json", db, tableName)
			schemaName := fmt.Sprintf("schema/%s.%s.schema.txt", db, tableName)
			require.Contains(t, names, statsName, "missing stats file for db=%s table=%s (expected %s)", db, tableName, statsName)
			require.Contains(t, names, schemaName, "missing schema file for db=%s table=%s (expected %s)", db, tableName, schemaName)
		}
	}
}

func TestPlanReplayerLoadIgnoresLowResolutionTSO(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_load_low_res_tso(a int, b int, index idx_a(a))")
	// The dumping session reads with a low resolution TSO, so the dumped
	// variables.toml carries tidb_low_resolution_tso = "ON".
	tk.MustExec("set @@tidb_low_resolution_tso = 1")
	res := tk.MustQuery("plan replayer dump explain select * from t_load_low_res_tso where a = 1")
	fileName := requirePlanReplayerFileToken(t, res.Rows())
	filePath := filepath.Join(replayer.GetPlanReplayerDirName(), fileName)

	fileReader, err := storage.Open(ctx, filePath, nil)
	require.NoError(t, err)
	content, err := io.ReadAll(fileReader)
	require.NoError(t, err)
	require.NoError(t, fileReader.Close())
	requireZipFileContains(t, content, "variables.toml", `tidb_low_resolution_tso = "ON"`)

	// Loading applies the dumped variables before creating the schema. DDL is
	// rejected under tidb_low_resolution_tso, so the variable must be ignored or
	// the load fails on `use` with "Unknown database".
	loadStore := testkit.CreateMockStore(t)
	loadTK := testkit.NewTestKit(t, loadStore)
	loadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", strings.ReplaceAll(filepath.Join(tempDir, filePath), "'", "''")))
	loadInfo, ok := loadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer loadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, loadInfo.Update(content))

	loadTK.MustQuery("select @@tidb_low_resolution_tso").Check(testkit.Rows("0"))
	loadTK.MustExec("use test")
	loadTK.MustQuery("select count(*) from information_schema.tables where table_schema = 'test' and table_name = 't_load_low_res_tso'").Check(testkit.Rows("1"))
	loadTK.MustQuery("explain format='brief' select * from t_load_low_res_tso where a = 1").CheckContain("idx_a")
}

func TestPlanReplayerLoadReportsCreateDatabaseError(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("schema/bad_db.t.schema.txt")
	require.NoError(t, err)
	_, err = w.Write([]byte("create database if not exists bad_db; use bad_db; create table t(a int);"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("plan replayer load 'bad_db.zip'")
	loadInfo, ok := tk.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer tk.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	// The zip has no variables.toml, so the loading session keeps its own
	// settings. DDL is rejected under tidb_low_resolution_tso.
	tk.MustExec("set @@tidb_low_resolution_tso = 1")
	err = loadInfo.Update(buf.Bytes())
	require.Error(t, err)
	// The create-database failure itself is reported, not the follow-on
	// "Unknown database" from the `use` statement.
	require.ErrorContains(t, err, "plan replayer: failed to create database")
	require.ErrorContains(t, err, "tidb_low_resolution_tso")
	require.NotContains(t, err.Error(), "Unknown database")
}

func TestPlanReplayerDumpExplainExecute(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_replayer_exec(a varchar(32), b int, c int, index idx_ab(a, b))")
	tk.MustExec("insert into t_replayer_exec values ('k1', 5, 100), ('k1', 15, 200), ('k2', 20, 300)")
	tk.MustExec("analyze table t_replayer_exec")

	// Prepare a query containing both a literal '?' string and bound parameters.
	tk.MustExec(`prepare stmt_sel from 'select ''?'' as lit, a, b from t_replayer_exec where a = ? and b >= ?'`)
	tk.MustExec("set @a = 'k1', @b = 10")

	readDumpZip := func(query string) ([]byte, string) {
		res := tk.MustQuery(query)
		fileName := requirePlanReplayerFileToken(t, res.Rows())
		filePath := filepath.Join(replayer.GetPlanReplayerDirName(), fileName)
		fileReader, err := storage.Open(ctx, filePath, nil)
		require.NoError(t, err)
		content, err := io.ReadAll(fileReader)
		require.NoError(t, err)
		require.NoError(t, fileReader.Close())
		return content, filePath
	}

	readZipFiles := func(content []byte) map[string]string {
		reader, err := zip.NewReader(bytes.NewReader(content), int64(len(content)))
		require.NoError(t, err)
		files := make(map[string]string, len(reader.File))
		for _, f := range reader.File {
			r, err := f.Open()
			require.NoError(t, err)
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			files[f.Name] = string(data)
		}
		return files
	}

	// 1. EXPLAIN EXECUTE with parameters: must dump table schema, stats, and standalone SQL.
	content, filePath := readDumpZip("plan replayer dump explain execute stmt_sel using @a, @b")
	files := readZipFiles(content)
	require.Contains(t, files, "schema/test.t_replayer_exec.schema.txt")
	require.Contains(t, files, "stats/test.t_replayer_exec.json")
	require.Contains(t, files, "sql/sql0.sql")
	sqlText := files["sql/sql0.sql"]
	require.NotContains(t, strings.ToUpper(sqlText), "EXECUTE")
	require.Contains(t, sqlText, "'?'")
	require.Contains(t, sqlText, "'k1'")
	require.Contains(t, sqlText, "10")
	require.Contains(t, files["explain.txt"], "idx_ab")

	// Replay the archive in a completely fresh cluster without the prepared stmt or user vars.
	loadStore := testkit.CreateMockStore(t)
	loadTK := testkit.NewTestKit(t, loadStore)
	replayerPath := strings.ReplaceAll(filepath.Join(tempDir, filePath), "'", "''")
	exploreRows := loadTK.MustQuery(fmt.Sprintf("explain explore replayer '%s'", replayerPath)).Rows()
	require.NotEmpty(t, exploreRows)
	for _, row := range exploreRows {
		require.NotEmpty(t, row[3])
	}

	// 2. EXPLAIN ANALYZE EXECUTE with parameters.
	analyzeContent, _ := readDumpZip("plan replayer dump explain analyze execute stmt_sel using @a, @b")
	analyzeFiles := readZipFiles(analyzeContent)
	require.Contains(t, analyzeFiles, "schema/test.t_replayer_exec.schema.txt")
	require.Contains(t, analyzeFiles, "stats/test.t_replayer_exec.json")
	require.NotContains(t, strings.ToUpper(analyzeFiles["sql/sql0.sql"]), "EXECUTE")
	require.Contains(t, analyzeFiles["explain.txt"], "idx_ab")

	// 3. Prepared query without USING parameters, plus special literal escaping (quotes, backslash, NULL).
	tk.MustExec("prepare stmt_np from 'select count(*) from t_replayer_exec'")
	npContent, _ := readDumpZip("plan replayer dump explain execute stmt_np")
	npFiles := readZipFiles(npContent)
	require.Contains(t, npFiles, "schema/test.t_replayer_exec.schema.txt")
	require.Contains(t, npFiles, "stats/test.t_replayer_exec.json")
	require.NotContains(t, strings.ToUpper(npFiles["sql/sql0.sql"]), "EXECUTE")

	tk.MustExec(`insert into t_replayer_exec values ('a''b\\c', 77, 777)`)
	tk.MustExec(`prepare stmt_esc from 'select a, b, c from t_replayer_exec where a = ? and (? is null or b = ?)'`)
	tk.MustExec(`set @esc = 'a''b\\c', @nil = null`)
	escContent, _ := readDumpZip("plan replayer dump explain execute stmt_esc using @esc, @nil, @nil")
	escFiles := readZipFiles(escContent)
	require.Contains(t, escFiles, "schema/test.t_replayer_exec.schema.txt")
	require.Contains(t, escFiles["sql/sql0.sql"], "NULL")
	tk.MustQuery(escFiles["sql/sql0.sql"]).Check(testkit.Rows("a'b\\c 77 777"))

	// 4. SQL mode preservation: NO_BACKSLASH_ESCAPES round-trip and ANSI_QUOTES toggled after PREPARE.
	origMode := tk.MustQuery("select @@session.sql_mode").Rows()[0][0].(string)
	defer tk.MustExec("set session sql_mode = ?", origMode)

	tk.MustExec("set session sql_mode = 'NO_BACKSLASH_ESCAPES'")
	tk.MustExec(`prepare stmt_nbe from 'select ''x\y'' as lit, a, b from t_replayer_exec where a = ?'`)
	tk.MustExec(`set @nbe_val = 'a''b\c'`)
	nbeContent, nbePath := readDumpZip("plan replayer dump explain execute stmt_nbe using @nbe_val")
	nbeFiles := readZipFiles(nbeContent)
	tk.MustQuery(nbeFiles["sql/sql0.sql"]).Check(testkit.Rows("x\\y a'b\\c 77"))
	nbeLoadStore := testkit.CreateMockStore(t)
	nbeLoadTK := testkit.NewTestKit(t, nbeLoadStore)
	nbeReplayerPath := strings.ReplaceAll(filepath.Join(tempDir, nbePath), "'", "''")
	nbeLoadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", nbeReplayerPath))
	nbeLoadInfo, ok := nbeLoadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer nbeLoadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, nbeLoadInfo.Update(nbeContent))
	nbeLoadTK.MustQuery("select @@session.sql_mode").Check(testkit.Rows("NO_BACKSLASH_ESCAPES"))
	nbeExplainRows := nbeLoadTK.MustQuery("explain " + nbeFiles["sql/sql0.sql"]).Rows()
	var nbePlanBuf strings.Builder
	for _, row := range nbeExplainRows {
		nbePlanBuf.WriteString(fmt.Sprintln(row...))
	}
	require.Contains(t, nbePlanBuf.String(), `x\y`)
	require.Contains(t, nbePlanBuf.String(), `["a'b\\c","a'b\\c"]`)

	tk.MustExec("set session sql_mode = ?", origMode)
	tk.MustExec(`prepare stmt_ansi_np from 'select "hello" as lit from t_replayer_exec where a = "k2"'`)
	tk.MustExec(`prepare stmt_ansi_p from 'select "hello" as lit, b from t_replayer_exec where a = ?'`)
	tk.MustExec("set session sql_mode = 'ANSI_QUOTES'")
	tk.MustExec("set @k2 = 'k2'")
	ansiNPContent, _ := readDumpZip("plan replayer dump explain execute stmt_ansi_np")
	ansiNPFiles := readZipFiles(ansiNPContent)
	tk.MustQuery(ansiNPFiles["sql/sql0.sql"]).Check(testkit.Rows("hello"))
	ansiPContent, _ := readDumpZip("plan replayer dump explain execute stmt_ansi_p using @k2")
	ansiPFiles := readZipFiles(ansiPContent)
	tk.MustQuery(ansiPFiles["sql/sql0.sql"]).Check(testkit.Rows("hello 20"))

	tk.MustExec("set session sql_mode = ?", origMode)
	tk.MustExec("delete from t_replayer_exec where b = 77")

	tk.MustExec("prepare stmt_limit_offset from 'select b from t_replayer_exec order by b limit ? offset ?'")
	tk.MustExec("set @lim_cnt = 2, @lim_off = 1")
	loContent, _ := readDumpZip("plan replayer dump explain execute stmt_limit_offset using @lim_cnt, @lim_off")
	loFiles := readZipFiles(loContent)
	tk.MustQuery(loFiles["sql/sql0.sql"]).Check(testkit.Rows("15", "20"))

	tk.MustExec("prepare stmt_gby_alias from 'select ? as grp_c, count(*) from t_replayer_exec group by grp_c'")
	tk.MustExec("set @gby_val = 3")
	gbyContent, _ := readDumpZip("plan replayer dump explain execute stmt_gby_alias using @gby_val")
	gbyFiles := readZipFiles(gbyContent)
	tk.MustQuery(gbyFiles["sql/sql0.sql"]).Check(testkit.Rows("3 3"))

	tk.MustExec("prepare stmt_utf8_ascii from 'select ''é'' as lit, charset(_latin1 ''é'') as cs, ? as p'")
	tk.MustExec("set @utf8_p = 'ü'")
	tk.MustExec("set names ascii")
	utf8Content, _ := readDumpZip("plan replayer dump explain execute stmt_utf8_ascii using @utf8_p")
	utf8Files := readZipFiles(utf8Content)
	require.NotContains(t, utf8Files, "errors.txt")
	require.NotEmpty(t, utf8Files["explain.txt"])
	tk.MustQuery(utf8Files["sql/sql0.sql"]).Check(testkit.Rows("é latin1 ü"))
	tk.MustExec("set names utf8mb4")

	// 5. Cross-database USE switch after PREPARE: preserve resolved DB, explicit DB, and ANALYZE write target.
	tk.MustExec("create database replayer_db1")
	tk.MustExec("create database replayer_db2")
	tk.MustExec("create database replayer_db_explicit")
	defer func() {
		tk.MustExec("drop database if exists replayer_db1")
		tk.MustExec("drop database if exists replayer_db2")
		tk.MustExec("drop database if exists replayer_db_explicit")
	}()
	tk.MustExec("create table replayer_db1.t_switch(id int primary key, v varchar(32))")
	tk.MustExec("insert into replayer_db1.t_switch values (1, 'from_db1')")
	tk.MustExec("create table replayer_db2.t_switch(id int primary key, v varchar(32))")
	tk.MustExec("insert into replayer_db2.t_switch values (1, 'from_db2')")
	tk.MustExec("create table replayer_db_explicit.t_exp(id int primary key, tag varchar(32))")
	tk.MustExec("insert into replayer_db_explicit.t_exp values (1, 'exp_tag')")

	tk.MustExec("use replayer_db1")
	tk.MustExec("prepare stmt_db_sel from 'select s.v, e.tag from t_switch s join replayer_db_explicit.t_exp e on s.id = e.id where s.id = ?'")
	tk.MustExec("prepare stmt_db_upd from 'update t_switch set v = ? where id = ?'")

	tk.MustExec("use replayer_db2")
	tk.MustExec("set @id1 = 1, @upd_v = 'updated_db1'")
	dbSelContent, _ := readDumpZip("plan replayer dump explain execute stmt_db_sel using @id1")
	dbSelFiles := readZipFiles(dbSelContent)
	require.Contains(t, dbSelFiles, "schema/replayer_db1.t_switch.schema.txt")
	require.Contains(t, dbSelFiles, "schema/replayer_db_explicit.t_exp.schema.txt")
	require.NotContains(t, dbSelFiles, "schema/replayer_db2.t_switch.schema.txt")
	tk.MustQuery(dbSelFiles["sql/sql0.sql"]).Check(testkit.Rows("from_db1 exp_tag"))

	dbUpdContent, _ := readDumpZip("plan replayer dump explain analyze execute stmt_db_upd using @upd_v, @id1")
	dbUpdFiles := readZipFiles(dbUpdContent)
	require.NotContains(t, dbUpdFiles, "errors.txt")
	require.Contains(t, dbUpdFiles, "schema/replayer_db1.t_switch.schema.txt")
	require.NotContains(t, dbUpdFiles, "schema/replayer_db2.t_switch.schema.txt")
	tk.MustQuery("select v from replayer_db1.t_switch where id = 1").Check(testkit.Rows("updated_db1"))
	tk.MustQuery("select v from replayer_db2.t_switch where id = 1").Check(testkit.Rows("from_db2"))
	tk.MustExec("use test")

	// 5b. Preserve prepared literal collation through dumpExplain and replay without promoting coercibility.
	origConnCharset := tk.MustQuery("select @@session.character_set_connection").Rows()[0][0].(string)
	origConnCollation := tk.MustQuery("select @@session.collation_connection").Rows()[0][0].(string)
	defer func() {
		tk.MustExec("set session character_set_connection = ?", origConnCharset)
		tk.MustExec("set session collation_connection = ?", origConnCollation)
	}()
	tk.MustExec("create table t_coll_replayer(id int primary key, s varchar(16) collate utf8mb4_general_ci, v int, index idx_s(s))")
	tk.MustExec("insert into t_coll_replayer values (1, 'A', 10)")
	tk.MustExec("set session collation_connection = 'utf8mb4_bin'")
	tk.MustExec(`prepare stmt_coll_upd from "update t_coll_replayer set v = v + 1 where 'a' = 'A'"`)
	tk.MustExec(`prepare stmt_coll_col from "select id from t_coll_replayer where s = 'a' and 'a' = 'A'"`)
	tk.MustExec(`prepare stmt_coll_only_col from "select id from t_coll_replayer where s = 'a'"`)
	tk.MustExec("set session collation_connection = 'utf8mb4_general_ci'")

	collUpdContent, collUpdPath := readDumpZip("plan replayer dump explain analyze execute stmt_coll_upd")
	collUpdFiles := readZipFiles(collUpdContent)
	require.NotContains(t, collUpdFiles, "errors.txt")
	// Prepared under utf8mb4_bin: 'a' = 'A' is false, so ANALYZE must not update the row.
	tk.MustQuery("select v from t_coll_replayer where id = 1").Check(testkit.Rows("10"))
	// Session collation_connection must remain runtime utf8mb4_general_ci in both session and variables.toml.
	tk.MustQuery("select @@session.collation_connection").Check(testkit.Rows("utf8mb4_general_ci"))
	require.Contains(t, collUpdFiles["variables.toml"], `collation_connection = "utf8mb4_general_ci"`)

	// Replay in a fresh cluster keeps runtime collation_connection and preserves 'a' = 'A' as false via dumped SQL.
	collLoadStore := testkit.CreateMockStore(t)
	collLoadTK := testkit.NewTestKit(t, collLoadStore)
	collReplayerPath := strings.ReplaceAll(filepath.Join(tempDir, collUpdPath), "'", "''")
	collLoadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", collReplayerPath))
	collLoadInfo, ok := collLoadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer collLoadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, collLoadInfo.Update(collUpdContent))
	collLoadTK.MustQuery("select @@session.collation_connection").Check(testkit.Rows("utf8mb4_general_ci"))
	collLoadTK.MustExec("insert into test.t_coll_replayer values (1, 'A', 10)")
	collLoadTK.MustExec(collUpdFiles["sql/sql0.sql"])
	collLoadTK.MustQuery("select v from test.t_coll_replayer where id = 1").Check(testkit.Rows("10"))

	// Coercibility relative to utf8mb4_general_ci column must remain coercible (column collation wins, idx_s usable).
	collColContent, _ := readDumpZip("plan replayer dump explain execute stmt_coll_col")
	collColFiles := readZipFiles(collColContent)
	require.NotContains(t, collColFiles, "errors.txt")
	require.Contains(t, collColFiles["explain.txt"], "TableDual")
	collOnlyColContent, _ := readDumpZip("plan replayer dump explain execute stmt_coll_only_col")
	collOnlyColFiles := readZipFiles(collOnlyColContent)
	require.NotContains(t, collOnlyColFiles, "errors.txt")
	require.NotContains(t, strings.ToUpper(collOnlyColFiles["sql/sql0.sql"]), "COLLATE")
	require.Contains(t, collOnlyColFiles["explain.txt"], "idx_s")

	// Also verify switching from utf8mb4_general_ci (at PREPARE) to utf8mb4_bin (at DUMP):
	// column index idx_s must still be used and explicit _utf8mb4 introducer preserved.
	tk.MustExec("set session collation_connection = 'utf8mb4_general_ci'")
	tk.MustExec(`prepare stmt_coll_ci from "select id from t_coll_replayer where s = 'a' and 'a' = 'A' and _utf8mb4 'a' != 'A'"`)
	tk.MustExec("set session collation_connection = 'utf8mb4_bin'")
	collCIContent, collCIPath := readDumpZip("plan replayer dump explain analyze execute stmt_coll_ci")
	collCIFiles := readZipFiles(collCIContent)
	require.NotContains(t, collCIFiles, "errors.txt")
	require.Contains(t, collCIFiles["explain.txt"], "idx_s")
	require.Contains(t, collCIFiles["variables.toml"], `collation_connection = "utf8mb4_bin"`)
	// Replay keeps runtime collation_connection and evaluates dumped SQL identically.
	collCILoadStore := testkit.CreateMockStore(t)
	collCILoadTK := testkit.NewTestKit(t, collCILoadStore)
	collCIReplayerPath := strings.ReplaceAll(filepath.Join(tempDir, collCIPath), "'", "''")
	collCILoadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", collCIReplayerPath))
	collCILoadInfo, ok := collCILoadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer collCILoadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, collCILoadInfo.Update(collCIContent))
	collCILoadTK.MustQuery("select @@session.collation_connection").Check(testkit.Rows("utf8mb4_bin"))
	collCILoadTK.MustExec("insert into test.t_coll_replayer values (1, 'A', 10)")
	collCILoadTK.MustQuery(collCIFiles["sql/sql0.sql"]).Check(testkit.Rows("1"))

	tk.MustExec("set session character_set_connection = ?", origConnCharset)
	tk.MustExec("set session collation_connection = ?", origConnCollation)

	// 5b-2. Runtime @@session.collation_connection must not be overridden during dump,
	// while prepared literal collations still hold in both dump and replay.
	tk.MustExec("set session collation_connection = 'utf8mb4_bin'")
	tk.MustExec(`prepare stmt_sysvar_coll from "update t_coll_replayer set v = v + 1 where @@session.collation_connection = 'utf8mb4_bin'"`)
	tk.MustExec(`prepare stmt_sysvar_sel from "select @@session.collation_connection, 'a' = 'A'"`)
	tk.MustExec("set session collation_connection = 'utf8mb4_general_ci'")
	sysVarUpdContent, _ := readDumpZip("plan replayer dump explain analyze execute stmt_sysvar_coll")
	sysVarUpdFiles := readZipFiles(sysVarUpdContent)
	require.NotContains(t, sysVarUpdFiles, "errors.txt")
	tk.MustQuery("select v from t_coll_replayer where id = 1").Check(testkit.Rows("10"))
	require.Contains(t, sysVarUpdFiles["variables.toml"], `collation_connection = "utf8mb4_general_ci"`)
	sysVarSelContent, sysVarSelPath := readDumpZip("plan replayer dump explain execute stmt_sysvar_sel")
	sysVarSelFiles := readZipFiles(sysVarSelContent)
	require.NotContains(t, sysVarSelFiles, "errors.txt")
	tk.MustQuery("execute stmt_sysvar_sel").Check(testkit.Rows("utf8mb4_general_ci 0"))
	tk.MustQuery(sysVarSelFiles["sql/sql0.sql"]).Check(testkit.Rows("utf8mb4_general_ci 0"))
	sysVarLoadStore := testkit.CreateMockStore(t)
	sysVarLoadTK := testkit.NewTestKit(t, sysVarLoadStore)
	sysVarReplayerPath := strings.ReplaceAll(filepath.Join(tempDir, sysVarSelPath), "'", "''")
	sysVarLoadTK.MustExec(fmt.Sprintf("plan replayer load '%s'", sysVarReplayerPath))
	sysVarLoadInfo, ok := sysVarLoadTK.Session().Value(executor.PlanReplayerLoadVarKey).(*executor.PlanReplayerLoadInfo)
	require.True(t, ok)
	defer sysVarLoadTK.Session().ClearValue(executor.PlanReplayerLoadVarKey)
	require.NoError(t, sysVarLoadInfo.Update(sysVarSelContent))
	sysVarLoadTK.MustQuery(sysVarSelFiles["sql/sql0.sql"]).Check(testkit.Rows("utf8mb4_general_ci 0"))

	// 5b-3. Preserve USING parameter collation in non-column expressions without promoting coercibility on column comparisons.
	tk.MustExec("set session collation_connection = 'utf8mb4_bin'")
	tk.MustExec(`prepare stmt_param_coll_only from "select collation(?)"`)
	tk.MustExec(`prepare stmt_param_coll_mixed from "select collation(?), id from t_coll_replayer where s = ?"`)
	tk.MustExec("set session collation_connection = 'utf8mb4_general_ci'")
	tk.MustExec("set @p_ci = 'a'")
	tk.MustExec("set session collation_connection = 'utf8mb4_bin'")
	tk.MustExec("set @p_bin = 'a'")
	tk.MustQuery("execute stmt_param_coll_only using @p_ci").Check(testkit.Rows("utf8mb4_general_ci"))
	paramOnlyContent, _ := readDumpZip("plan replayer dump explain execute stmt_param_coll_only using @p_ci")
	paramOnlyFiles := readZipFiles(paramOnlyContent)
	require.NotContains(t, paramOnlyFiles, "errors.txt")
	tk.MustQuery(paramOnlyFiles["sql/sql0.sql"]).Check(testkit.Rows("utf8mb4_general_ci"))
	paramMixedContent, _ := readDumpZip("plan replayer dump explain execute stmt_param_coll_mixed using @p_ci, @p_bin")
	paramMixedFiles := readZipFiles(paramMixedContent)
	require.NotContains(t, paramMixedFiles, "errors.txt")
	require.Contains(t, paramMixedFiles["explain.txt"], "idx_s")
	tk.MustQuery("execute stmt_param_coll_mixed using @p_ci, @p_bin").Check(testkit.Rows("utf8mb4_general_ci 1"))
	tk.MustQuery(paramMixedFiles["sql/sql0.sql"]).Check(testkit.Rows("utf8mb4_general_ci 1"))

	tk.MustExec("set session character_set_connection = ?", origConnCharset)
	tk.MustExec("set session collation_connection = ?", origConnCollation)

	// 5c. Preserve temporal parameter types and precision while keeping string parameters as strings.
	tk.MustExec("prepare stmt_temporal from 'select ? + 0, ? + 0, ? + 0, ? + 0'")
	tk.MustExec("set @p_dt = cast('2020-01-02 03:04:05' as datetime), @p_dt6 = cast('2020-01-02 03:04:05.123456' as datetime(6)), @p_date = cast('2020-01-02' as date), @p_str = '2020-01-02 03:04:05'")
	tempContent, _ := readDumpZip("plan replayer dump explain execute stmt_temporal using @p_dt, @p_dt6, @p_date, @p_str")
	tempFiles := readZipFiles(tempContent)
	require.NotContains(t, tempFiles, "errors.txt")
	tk.MustQuery(tempFiles["sql/sql0.sql"]).Check(testkit.Rows("20200102030405 20200102030405.123456 20200102 2020"))

	// 6. Error cases: missing stmt, wrong param count, non-explainable prepared stmt.
	require.Error(t, tk.ExecToErr("plan replayer dump explain execute no_such_stmt"))
	require.Error(t, tk.ExecToErr("plan replayer dump explain execute stmt_sel using @a"))
	tk.MustExec("prepare stmt_set from 'set @x = 99'")
	require.Error(t, tk.ExecToErr("plan replayer dump explain execute stmt_set"))
	// Original prepared statement remains intact and reusable after dump.
	tk.MustQuery("execute stmt_sel using @a, @b").Check(testkit.Rows("? k1 15"))
}
