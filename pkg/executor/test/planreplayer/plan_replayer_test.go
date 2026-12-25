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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/parser/auth"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/replayer"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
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

func TestPlanReplayerSecurity(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("create user replay")
	root.MustExec("create table test.replay_stats(a int)")
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "replay", Hostname: "%"}, nil, nil, nil))
	info := &executor.PlanReplayerLoadInfo{Ctx: tk.Session()}
	archive := func(t *testing.T, entries ...string) []byte {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for i := 0; i < len(entries); i += 2 {
			w, err := zw.Create(entries[i])
			require.NoError(t, err)
			_, err = io.WriteString(w, entries[i+1])
			require.NoError(t, err)
		}
		require.NoError(t, zw.Close())
		return buf.Bytes()
	}

	t.Run("direct update checks privileges before any changes", func(t *testing.T) {
		root.MustExec("set global tidb_enable_auto_analyze=on")
		tk.MustExec("set @@sql_select_limit=42")
		err := info.Update(archive(t, "variables.toml", `sql_select_limit = "43"`))
		require.ErrorContains(t, err, "SYSTEM_VARIABLES_ADMIN")
		tk.MustQuery("select @@sql_select_limit").Check(testkit.Rows("42"))
		root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("1"))
	})

	root.MustExec("grant SYSTEM_VARIABLES_ADMIN on *.* to replay")
	t.Run("SEM protects the global write", func(t *testing.T) {
		require.NoError(t, semv2.EnableBy(&semv2.Config{
			Version: "1.0", TiDBVersion: "v0.0.0",
			RestrictedVariables: []semv2.VariableRestriction{{Name: vardef.TiDBEnableAutoAnalyze, Readonly: true}},
		}))
		t.Cleanup(semv2.Disable)
		require.ErrorContains(t, info.Update(archive(t, "variables.toml", "")), "RESTRICTED_VARIABLES_ADMIN")
		require.ErrorContains(t, tk.ExecToErr("plan replayer load 'empty.zip'"), "RESTRICTED_VARIABLES_ADMIN")
		require.Nil(t, tk.Session().Value(executor.PlanReplayerLoadVarKey))
	})
	t.Run("server file requires FILE", func(t *testing.T) {
		// Empty inputs have no archive to open and fail before reaching the loader.
		require.ErrorContains(t, tk.QueryToErr("explain explore replayer ''"), "target SQL is empty")
		_, err := plannercore.LoadPlanReplayerForExplainExplore(tk.Session(), "missing.zip", nil)
		require.ErrorContains(t, err, "FILE")
	})
	t.Run("schema and stats authorization precede global changes", func(t *testing.T) {
		for _, data := range [][]byte{
			archive(t, "schema/x.t.schema.txt", "create database replay_denied;"),
			archive(t, "stats/x.json", `{"database_name":"test","table_name":"replay_stats","version":1}`),
		} {
			root.MustExec("set global tidb_enable_auto_analyze=on")
			require.Error(t, info.Update(data))
			root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("1"))
		}
	})
	t.Run("no statistics keeps auto analyze enabled", func(t *testing.T) {
		root.MustExec("set global tidb_enable_auto_analyze=on")
		require.NoError(t, info.Update(archive(t, "variables.toml", "")))
		require.NoError(t, info.Update(archive(t, "stats/t.json", "null")))
		root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("1"))
	})
	t.Run("only matching partition stats disable auto analyze", func(t *testing.T) {
		root := testkit.NewTestKit(t, store)
		root.MustExec("create table test.replay_part(a int) partition by hash(a) partitions 2")
		root.MustExec("grant select, insert on test.replay_part to replay")
		tk.MustExec("use test")
		root.MustExec("set global tidb_enable_auto_analyze=on")
		for _, parts := range []string{`{}`, `{"other":{}}`, `{"p0":null}`, `{"global":null}`} {
			require.NoError(t, info.Update(archive(t, "stats/p.json", `{"database_name":"test","table_name":"replay_part","partitions":`+parts+`}`)))
			root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("1"))
		}
	})
	t.Run("later denial keeps earlier statistics protected", func(t *testing.T) {
		root := testkit.NewTestKit(t, store)
		root.MustExec("create table test.replay_first(a int)")
		root.MustExec("grant select, insert on test.replay_first to replay")
		tk.MustExec("use test")
		root.MustExec("set global tidb_enable_auto_analyze=on")
		err := info.Update(archive(t,
			"stats/first.json", `{"database_name":"test","table_name":"replay_first","count":42,"version":1}`,
			"stats/denied.json", `{"database_name":"test","table_name":"replay_stats","version":1}`))
		require.ErrorContains(t, err, "SELECT")
		root.MustQuery("select count from mysql.stats_meta where table_id = (select tidb_table_id from information_schema.tables where table_schema='test' and table_name='replay_first')").Check(testkit.Rows("42"))
		root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("0"))
	})
	t.Run("SEM blocks server archives", func(t *testing.T) {
		semv1.Enable()
		t.Cleanup(semv1.Disable)
		require.ErrorContains(t, root.ExecToErr("explain explore replayer 'test.zip'"), "EXPLAIN EXPLORE REPLAYER")
	})
	t.Run("SEM local import rule", func(t *testing.T) {
		require.NoError(t, semv2.EnableBy(&semv2.Config{Version: "1.0", TiDBVersion: "v0.0.0", RestrictedSQL: semv2.SQLRestriction{Rule: []string{"import_from_local"}}}))
		t.Cleanup(semv2.Disable)
		require.ErrorContains(t, tk.ExecToErr("explain explore replayer 'test.zip'"), "security enhanced mode")
	})
	t.Run("archive variable permissions", func(t *testing.T) {
		tk := testkit.NewTestKitWithSession(t, store, tk.Session())
		const name = "replay_restricted"
		variable.RegisterSysVar(&variable.SysVar{
			Scope: vardef.ScopeSession, Name: name, Value: "1", Type: vardef.TypeInt, MaxValue: 100,
			RequireDynamicPrivileges: func(bool, bool) []string { return []string{"BACKUP_ADMIN"} },
		})
		t.Cleanup(func() { variable.UnregisterSysVar(name) })
		tk.MustExec("set tidb_enable_async_commit=on")
		require.NoError(t, semv2.EnableBy(&semv2.Config{
			Version: "1.0", TiDBVersion: "v0.0.0",
			RestrictedVariables: []semv2.VariableRestriction{{Name: vardef.TiDBEnableAsyncCommit, Readonly: true}},
		}))
		t.Cleanup(semv2.Disable)
		require.NoError(t, info.Update(archive(t, "variables.toml", `replay_restricted = "2"
TIDB_ENABLE_ASYNC_COMMIT = "OFF"
TIDB_MAX_DIST_TASK_NODES = "2"
sql_select_limit = "45"`, "schema/test.t.schema.txt", "set @replay_nested=1")))
		warnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
		require.NotEmpty(t, warnings)
		msg := warnings[len(warnings)-1].Err.Error()
		require.Contains(t, msg, name)
		require.Contains(t, msg, vardef.TiDBEnableAsyncCommit)
		if kerneltype.IsNextGen() {
			require.Contains(t, msg, vardef.TiDBMaxDistTaskNodes)
		}
		tk.MustQuery("select @@replay_restricted, @@tidb_enable_async_commit, @@sql_select_limit").Check(testkit.Rows("1 1 45"))
	})
	t.Run("server file containment", func(t *testing.T) {
		base := t.TempDir()
		alias := filepath.Join(t.TempDir(), "alias")
		require.NoError(t, os.Symlink(base, alias))
		storage, err := extstore.NewExtStorage(context.Background(), "file://"+alias, "")
		require.NoError(t, err)
		extstore.SetGlobalExtStorageForTest(storage)
		t.Cleanup(func() {
			extstore.SetGlobalExtStorageForTest(nil)
			storage.Close()
		})
		dir := filepath.Join(base, replayer.GetPlanReplayerDirName())
		require.NoError(t, os.MkdirAll(dir, 0700))
		outside := filepath.Join(base, "outside.zip")
		require.NoError(t, os.WriteFile(outside, archive(t, "sql/sql0.sql", "select 1"), 0600))
		link := filepath.Join(dir, "link.zip")
		require.NoError(t, os.Symlink(outside, link))
		bad := filepath.Join(dir, "bad.zip")
		require.NoError(t, os.WriteFile(bad, []byte("invalid"), 0600))
		large := filepath.Join(dir, "large.zip")
		f, err := os.Create(large)
		require.NoError(t, err)
		// A valid ZIP at the end of a sparse file distinguishes the size
		// check from a parse failure without allocating a large buffer.
		_, err = f.Seek(256<<20, io.SeekStart)
		require.NoError(t, err)
		_, err = f.Write(archive(t, "sql/sql0.sql", "select 1"))
		require.NoError(t, err)
		require.NoError(t, f.Close())
		expanded := filepath.Join(dir, "expanded.zip")
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for _, name := range []string{"a", "b"} {
			_, err = zw.CreateRaw(&zip.FileHeader{Name: name, UncompressedSize64: (256 << 20) + 1})
			require.NoError(t, err)
		}
		require.NoError(t, zw.Close())
		require.NoError(t, os.WriteFile(expanded, buf.Bytes(), 0600))
		require.ErrorContains(t, info.Update(buf.Bytes()), "expanded")
		corrupt := filepath.Join(dir, "corrupt.zip")
		data := archive(t, "sql/sql0.sql", "select 1")
		data[0] = 0
		require.NoError(t, os.WriteFile(corrupt, data, 0600))
		for file, expected := range map[string]string{"empty.zip": "target SQL is empty", "missing-sql.zip": "target SQL file sql/sql0.sql not found"} {
			entry := "sql/sql0.sql"
			if file == "missing-sql.zip" {
				entry = "other"
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, file), archive(t, entry, ""), 0600))
			_, err := plannercore.LoadPlanReplayerForExplainExplore(root.Session(), file, nil)
			require.ErrorContains(t, err, expected)
		}
		t.Run("corrupt restore entries", func(t *testing.T) {
			for _, entry := range []string{"schema/x.schema.txt", "variables.toml", "stats/x.json"} {
				data := archive(t, entry, "x", "sql/sql0.sql", "select 1")
				data[0] = 0 // Corrupt only the first local header.
				require.NoError(t, os.WriteFile(filepath.Join(dir, "restore.zip"), data, 0600))
				_, err := plannercore.LoadPlanReplayerForExplainExplore(root.Session(), "restore.zip", func(string) error { return nil })
				require.EqualError(t, err, "plan replayer: cannot load server archive")
			}
		})
		t.Run("reject target before DDL", func(t *testing.T) {
			data := archive(t, "sql/sql0.sql", "select 1", "schema/x.schema.txt", "create database replay_side_effect;")
			require.NoError(t, os.WriteFile(filepath.Join(dir, "target.zip"), data, 0600))
			_, err := plannercore.LoadPlanReplayerForExplainExplore(root.Session(), "target.zip", func(string) error { return fmt.Errorf("target denied") })
			require.EqualError(t, err, "target denied")
			testkit.NewTestKit(t, store).MustQuery("select schema_name from information_schema.schemata where schema_name='replay_side_effect'").Check(testkit.Rows())
		})
		valid := filepath.Join(dir, "valid.zip")
		require.NoError(t, os.WriteFile(valid, archive(t, "sql/sql0.sql", "select 1"), 0600))
		canonical, err := filepath.EvalSymlinks(valid)
		require.NoError(t, err)
		for _, path := range []string{"valid.zip", canonical} {
			sql, err := plannercore.LoadPlanReplayerForExplainExplore(root.Session(), path, func(string) error { return nil })
			require.NoError(t, err)
			require.Equal(t, "select 1", sql)
		}
		require.NoError(t, os.WriteFile(filepath.Join(dir, "denied.zip"), archive(t, "sql/sql0.sql", "select * from test.replay_stats", "stats/t.json", "null"), 0600))
		root.MustExec("grant FILE on *.* to replay")
		root.MustExec("set global tidb_enable_auto_analyze=on")
		require.ErrorContains(t, tk.QueryToErr("explain explore replayer 'denied.zip'"), "SELECT")
		root.MustQuery("select @@global.tidb_enable_auto_analyze").Check(testkit.Rows("1"))
		root.MustExec("grant select on test.replay_stats to replay")
		require.ErrorContains(t, info.Update(archive(t, "stats/other.json", `{"database_name":"test","table_name":"replay_stats","version":1}`)), "INSERT")
		for _, path := range []string{outside, "link.zip", "bad.zip", "corrupt.zip", "large.zip", "expanded.zip", dir, "missing.zip", dir + "/../outside.zip", "../valid.zip"} {
			_, err := plannercore.LoadPlanReplayerForExplainExplore(root.Session(), path, nil)
			require.EqualError(t, err, "plan replayer: cannot load server archive", path)
		}
	})
}
