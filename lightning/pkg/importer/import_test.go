// Copyright 2019 PingCAP, Inc.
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

package importer

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/version/build"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/checkpoints"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/errormanager"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	tmock "github.com/pingcap/tidb/pkg/util/mock"
	router "github.com/pingcap/tidb/pkg/util/table-router"
	"github.com/stretchr/testify/require"
	tikvconfig "github.com/tikv/client-go/v2/config"
)

func TestNewTableRestore(t *testing.T) {
	testCases := []struct {
		name       string
		createStmt string
	}{
		{"t1", "CREATE TABLE `t1` (`c1` varchar(5) NOT NULL)"},
		// {"t2", "CREATE TABLE `t2` (`c1` varchar(30000) NOT NULL)"}, // no longer able to create this kind of table.
		{"t3", "CREATE TABLE `t3-a` (`c1-a` varchar(5) NOT NULL)"},
	}

	p := parser.New()
	se := tmock.NewContext()

	dbInfo := &checkpoints.TidbDBInfo{Name: "mockdb", Tables: map[string]*checkpoints.TidbTableInfo{}}
	for i, tc := range testCases {
		node, err := p.ParseOneStmt(tc.createStmt, "utf8mb4", "utf8mb4_bin")
		require.NoError(t, err)
		tableInfo, err := ddl.MockTableInfo(se, node.(*ast.CreateTableStmt), int64(i+1))
		require.NoError(t, err)
		tableInfo.State = model.StatePublic

		dbInfo.Tables[tc.name] = &checkpoints.TidbTableInfo{
			Name: tc.name,
			DB:   dbInfo.Name,
			Core: tableInfo,
		}
	}

	for _, tc := range testCases {
		tableInfo := dbInfo.Tables[tc.name]
		tableName := common.UniqueTable("mockdb", tableInfo.Name)
		tr, err := NewTableImporter(tableName, nil, dbInfo, tableInfo, &checkpoints.TableCheckpoint{}, nil, nil, nil, log.L())
		require.NotNil(t, tr)
		require.NoError(t, err)
	}
}

func TestNewTableRestoreFailure(t *testing.T) {
	tableInfo := &checkpoints.TidbTableInfo{
		Name: "failure",
		DB:   "mockdb",
		Core: &model.TableInfo{},
	}
	dbInfo := &checkpoints.TidbDBInfo{Name: "mockdb", Tables: map[string]*checkpoints.TidbTableInfo{
		"failure": tableInfo,
	}}
	tableName := common.UniqueTable("mockdb", "failure")

	_, err := NewTableImporter(tableName, nil, dbInfo, tableInfo, &checkpoints.TableCheckpoint{}, nil, nil, nil, log.L())
	require.Regexp(t, `failed to tables\.TableFromMeta.*`, err.Error())
}

func TestErrorSummaries(t *testing.T) {
	logger, buffer := log.MakeTestLogger()

	es := makeErrorSummaries(logger)
	es.record("first", errors.New("a1 error"), checkpoints.CheckpointStatusAnalyzed)
	es.record("second", errors.New("b2 error"), checkpoints.CheckpointStatusAllWritten)
	es.emitLog()

	lines := buffer.Lines()
	sort.Strings(lines[1:])
	require.Equal(t, []string{
		`{"$lvl":"ERROR","$msg":"tables failed to be imported","count":2}`,
		`{"$lvl":"ERROR","$msg":"-","table":"first","status":"analyzed","error":"a1 error"}`,
		`{"$lvl":"ERROR","$msg":"-","table":"second","status":"written","error":"b2 error"}`,
	}, lines)
}

func TestVerifyCheckpoint(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cpdb, err := checkpoints.NewFileCheckpointsDB(ctx, filepath.Join(dir, "cp.pb"))
	require.NoError(t, err)
	defer cpdb.Close()
	actualReleaseVersion := build.ReleaseVersion
	defer func() {
		build.ReleaseVersion = actualReleaseVersion
	}()

	taskCp, err := cpdb.TaskCheckpoint(ctx)
	require.NoError(t, err)
	require.Nil(t, taskCp)

	newCfg := func() *config.Config {
		cfg := config.NewConfig()
		cfg.Mydumper.SourceDir = "/data"
		cfg.TaskID = 123
		cfg.TiDB.Port = 4000
		cfg.TiDB.PdAddr = "127.0.0.1:2379"
		cfg.TikvImporter.Backend = config.BackendTiDB
		cfg.TikvImporter.SortedKVDir = "/tmp/sorted-kv"

		return cfg
	}

	err = cpdb.Initialize(ctx, newCfg(), map[string]*checkpoints.TidbDBInfo{})
	require.NoError(t, err)

	adjustFuncs := map[string]func(cfg *config.Config){
		"tikv-importer.backend": func(cfg *config.Config) {
			cfg.TikvImporter.Backend = config.BackendLocal
		},
		"mydumper.data-source-dir": func(cfg *config.Config) {
			cfg.Mydumper.SourceDir = "/tmp/test"
		},
		"version": func(cfg *config.Config) {
			build.ReleaseVersion = "some newer version"
		},
	}

	// default mode, will return error
	taskCp, err = cpdb.TaskCheckpoint(ctx)
	require.NoError(t, err)
	for conf, fn := range adjustFuncs {
		cfg := newCfg()
		fn(cfg)
		err := verifyCheckpoint(cfg, taskCp)
		require.Error(t, err)
		if conf == "version" {
			build.ReleaseVersion = actualReleaseVersion
			require.Regexp(t, "lightning version is 'some newer version', but checkpoint was created at '"+actualReleaseVersion+"'.*", err.Error())
		} else {
			require.Regexp(t, fmt.Sprintf("config '%s' value '.*' different from checkpoint value .*", conf), err.Error())
		}
	}

	// changing TiDB IP is OK
	cfg := newCfg()
	cfg.TiDB.Host = "192.168.0.1"
	err = verifyCheckpoint(cfg, taskCp)
	require.NoError(t, err)

	for conf, fn := range adjustFuncs {
		if conf == "tikv-importer.backend" {
			continue
		}
		cfg := newCfg()
		cfg.App.CheckRequirements = false
		fn(cfg)
		err := cpdb.Initialize(context.Background(), cfg, map[string]*checkpoints.TidbDBInfo{})
		require.NoError(t, err)
	}
}

// failMetaMgrBuilder mocks meta manager init failure
type failMetaMgrBuilder struct {
	metaMgrBuilder
}

func (b failMetaMgrBuilder) Init(context.Context) error {
	return errors.New("mock init meta failure")
}

type panicCheckpointDB struct {
	checkpoints.DB
}

func (cp panicCheckpointDB) Initialize(context.Context, *config.Config, map[string]*checkpoints.TidbDBInfo) error {
	panic("should not reach here")
}

func TestPreCheckFailed(t *testing.T) {
	cfg := config.NewConfig()
	cfg.TikvImporter.Backend = config.BackendTiDB
	cfg.App.CheckRequirements = false

	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	targetInfoGetter := &TargetInfoGetterImpl{
		cfg: cfg,
		db:  db,
	}
	preInfoGetter := &PreImportInfoGetterImpl{
		cfg:              cfg,
		targetInfoGetter: targetInfoGetter,
		dbMetas:          make([]*mydump.MDDatabaseMeta, 0),
	}
	cpdb := panicCheckpointDB{}
	theCheckBuilder := NewPrecheckItemBuilder(cfg, make([]*mydump.MDDatabaseMeta, 0), preInfoGetter, cpdb, nil)
	ctl := &Controller{
		cfg:                 cfg,
		saveCpCh:            make(chan saveCp),
		checkpointsDB:       cpdb,
		metaMgrBuilder:      failMetaMgrBuilder{},
		checkTemplate:       NewSimpleTemplate(),
		db:                  db,
		errorMgr:            errormanager.New(nil, cfg, log.L()),
		preInfoGetter:       preInfoGetter,
		precheckItemBuilder: theCheckBuilder,
	}

	mock.ExpectQuery("SHOW VARIABLES WHERE Variable_name IN .*").
		WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("tidb_row_format_version", "2"))
	// precheck failed, will not do init checkpoint.
	err = ctl.Run(context.Background())
	require.Regexp(t, ".*mock init meta failure", err.Error())
	require.NoError(t, mock.ExpectationsWereMet())

	// clear the sys variable cache
	preInfoGetter.sysVarsCache = nil
	mock.ExpectQuery("SHOW VARIABLES WHERE Variable_name IN .*").
		WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("tidb_row_format_version", "2"))
	ctl.saveCpCh = make(chan saveCp)
	// precheck failed, will not do init checkpoint.
	err1 := ctl.Run(context.Background())
	require.Equal(t, err.Error(), err1.Error())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAddExtendDataForCheckpoint(t *testing.T) {
	cfg := config.NewConfig()

	cfg.Mydumper.SourceID = "mysql-01"
	cfg.Routes = []*router.TableRule{
		{
			TableExtractor: &router.TableExtractor{
				TargetColumn: "c_table",
				TableRegexp:  "t(.*)",
			},
			SchemaExtractor: &router.SchemaExtractor{
				TargetColumn: "c_schema",
				SchemaRegexp: "test_(.*)",
			},
			SourceExtractor: &router.SourceExtractor{
				TargetColumn: "c_source",
				SourceRegexp: "mysql-(.*)",
			},
			SchemaPattern: "test_*",
			TablePattern:  "t*",
			TargetSchema:  "test",
			TargetTable:   "t",
		},
	}

	cp := &checkpoints.TableCheckpoint{
		Engines: map[int32]*checkpoints.EngineCheckpoint{
			-1: {
				Status: checkpoints.CheckpointStatusLoaded,
				Chunks: []*checkpoints.ChunkCheckpoint{},
			},
			0: {
				Status: checkpoints.CheckpointStatusImported,
				Chunks: []*checkpoints.ChunkCheckpoint{{
					FileMeta: mydump.SourceFileMeta{
						Path: "tmp/test_1.t1.000000000.sql",
					},
				}, {
					FileMeta: mydump.SourceFileMeta{
						Path: "./test/tmp/test_1.t2.000000000.sql",
					},
				}, {
					FileMeta: mydump.SourceFileMeta{
						Path: "test_2.t3.000000000.sql",
					},
				}},
			},
		},
	}
	require.NoError(t, addExtendDataForCheckpoint(context.Background(), cfg, cp))
	expectExtendCols := []string{"c_table", "c_schema", "c_source"}
	expectedExtendVals := [][]string{
		{"1", "1", "01"},
		{"2", "1", "01"},
		{"3", "2", "01"},
	}
	chunks := cp.Engines[0].Chunks
	require.Len(t, chunks, 3)
	for i, chunk := range chunks {
		require.Equal(t, expectExtendCols, chunk.FileMeta.ExtendData.Columns)
		require.Equal(t, expectedExtendVals[i], chunk.FileMeta.ExtendData.Values)
	}
}

func TestFilterColumns(t *testing.T) {
	p := parser.New()
	se := tmock.NewContext()

	testCases := []struct {
		columnNames    []string
		extendData     mydump.ExtendColumnData
		ignoreColsMap  map[string]struct{}
		createTableSQL string

		expectedFilteredColumns []string
		expectedExtendValues    []string
	}{
		{
			[]string{"a", "b"},
			mydump.ExtendColumnData{},
			nil,
			"CREATE TABLE t (a int primary key, b int)",
			[]string{"a", "b"},
			[]string{},
		},
		{
			[]string{},
			mydump.ExtendColumnData{},
			nil,
			"CREATE TABLE t (a int primary key, b int)",
			[]string{},
			[]string{},
		},
		{
			columnNames: []string{"a", "b"},
			extendData: mydump.ExtendColumnData{
				Columns: []string{"c_source", "c_schema", "c_table"},
				Values:  []string{"01", "1", "1"},
			},
			createTableSQL:          "CREATE TABLE t (a int primary key, b int, c_source varchar(11), c_schema varchar(11), c_table varchar(11))",
			expectedFilteredColumns: []string{"a", "b", "c_source", "c_schema", "c_table"},
			expectedExtendValues:    []string{"01", "1", "1"},
		},
		{
			columnNames: []string{},
			extendData: mydump.ExtendColumnData{
				Columns: []string{"c_source", "c_schema", "c_table"},
				Values:  []string{"01", "1", "1"},
			},
			createTableSQL:          "CREATE TABLE t (a int primary key, b int, c_source varchar(11), c_schema varchar(11), c_table varchar(11))",
			expectedFilteredColumns: []string{"a", "b", "c_source", "c_schema", "c_table"},
			expectedExtendValues:    []string{"01", "1", "1"},
		},
		{
			[]string{"a", "b"},
			mydump.ExtendColumnData{},
			map[string]struct{}{"a": {}},
			"CREATE TABLE t (a int primary key, b int)",
			[]string{"b"},
			[]string{},
		},
		{
			[]string{},
			mydump.ExtendColumnData{},
			map[string]struct{}{"a": {}},
			"CREATE TABLE t (a int primary key, b int)",
			[]string{"b"},
			[]string{},
		},
		{
			columnNames: []string{"a", "b"},
			extendData: mydump.ExtendColumnData{
				Columns: []string{"c_source", "c_schema", "c_table"},
				Values:  []string{"01", "1", "1"},
			},
			ignoreColsMap:           map[string]struct{}{"a": {}},
			createTableSQL:          "CREATE TABLE t (a int primary key, b int, c_source varchar(11), c_schema varchar(11), c_table varchar(11))",
			expectedFilteredColumns: []string{"b", "c_source", "c_schema", "c_table"},
			expectedExtendValues:    []string{"01", "1", "1"},
		},
	}
	for i, tc := range testCases {
		t.Logf("test case #%d", i)
		node, err := p.ParseOneStmt(tc.createTableSQL, "utf8mb4", "utf8mb4_bin")
		require.NoError(t, err)
		tableInfo, err := ddl.MockTableInfo(se, node.(*ast.CreateTableStmt), int64(i+1))
		require.NoError(t, err)
		tableInfo.State = model.StatePublic

		expectedDatums := make([]types.Datum, 0, len(tc.expectedExtendValues))
		for _, expectedValue := range tc.expectedExtendValues {
			expectedDatums = append(expectedDatums, types.NewStringDatum(expectedValue))
		}

		filteredColumns, extendDatums := filterColumns(tc.columnNames, tc.extendData, tc.ignoreColsMap, tableInfo)
		require.Equal(t, tc.expectedFilteredColumns, filteredColumns)
		require.Equal(t, expectedDatums, extendDatums)
	}
}

func TestInitGlobalConfig(t *testing.T) {
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCA)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCert)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLKey)
	initGlobalConfig(tikvconfig.Security{})
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCA)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCert)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLKey)

	initGlobalConfig(tikvconfig.Security{
		ClusterSSLCA: "ca",
	})
	require.NotEmpty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCA)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCert)
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLKey)

	initGlobalConfig(tikvconfig.Security{})
	initGlobalConfig(tikvconfig.Security{
		ClusterSSLCert: "cert",
		ClusterSSLKey:  "key",
	})
	require.Empty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCA)
	require.NotEmpty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLCert)
	require.NotEmpty(t, tikvconfig.GetGlobalConfig().Security.ClusterSSLKey)
}

func TestVerifyLocalFiles(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tableOne := "`db`.`table_one`"
	tableTwo := "`db`.`table_two`"
	targetTables := map[string][]int32{
		tableOne: {0, 1},
		tableTwo: {0},
	}

	for tableName, engineIDs := range targetTables {
		for _, engineID := range engineIDs {
			_, engineUUID := backend.MakeUUID(tableName, int64(engineID))
			require.NoError(t, os.Mkdir(filepath.Join(dir, engineUUID.String()), 0o755))
		}
	}
	require.NoError(t, verifyLocalFiles(ctx, targetTables, dir))

	_, missingUUID := backend.MakeUUID(tableOne, 1)
	require.NoError(t, os.RemoveAll(filepath.Join(dir, missingUUID.String())))
	err := verifyLocalFiles(ctx, targetTables, dir)
	require.Error(t, err)
	require.ErrorContains(t, err, "`db`.`table_one` (engine 1)")

	require.NoError(t, verifyLocalFiles(ctx, nil, dir))
}

// holdPoolConns opens n distinct physical connections and releases them, so the resulting
// number of idle connections is min(n, configured MaxIdleConns).
func holdPoolConns(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	// MaxOpenConns of the pool under test must be above n, otherwise the n-th acquisition
	// blocks forever; the bounded context turns that mistake into a failure, not a hang.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conns := make([]*sql.Conn, 0, n)
	for range n {
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		conns = append(conns, conn)
	}
	for _, conn := range conns {
		require.NoError(t, conn.Close())
	}
}

// TestRaiseMaxIdleConnsForSchemaStage checks that the schema stage borrows the shared pool
// with the limit it needs and gives back exactly the limit the pool owner declared, in both
// directions: when the stage concurrency is higher than the declared limit, and when it is
// lower (the stage must not lower the owner's configuration). The declared limits are
// deliberately neither Go's default 2 nor GOMAXPROCS, so recomputing a default or restoring
// a literal fails these assertions.
func TestRaiseMaxIdleConnsForSchemaStage(t *testing.T) {
	testCases := []struct {
		name              string
		declaredMaxIdle   int
		schemaConcurrency int
	}{
		{
			name:              "stage concurrency higher than declared limit",
			declaredMaxIdle:   7,
			schemaConcurrency: 20,
		},
		{
			name:              "stage concurrency lower than declared limit",
			declaredMaxIdle:   40,
			schemaConcurrency: 4,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, _, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() {
				// sqlmock requires an explicit ExpectClose for a clean close; the pool state
				// is all this test cares about.
				_ = db.Close()
			})

			const maxOpenConns = 64
			db.SetMaxOpenConns(maxOpenConns)

			declared := tc.declaredMaxIdle
			rc := &Controller{}
			rc.takeDBMaxIdleConns(&declared)
			rc.db = db
			raised := max(tc.schemaConcurrency+1, tc.declaredMaxIdle)

			restore := rc.raiseMaxIdleConnsForSchemaStage(tc.schemaConcurrency)
			holdPoolConns(t, db, raised)
			require.Equal(t, raised, db.Stats().Idle, "the schema stage must run with its raised limit")

			restore()
			holdPoolConns(t, db, raised)
			require.Equal(t, tc.declaredMaxIdle, db.Stats().Idle,
				"the declared limit must be restored, not a default")
			require.Equal(t, maxOpenConns, db.Stats().MaxOpenConnections, "MaxOpenConns must stay unchanged")
		})
	}
}

// TestRaiseMaxIdleConnsForSchemaStageLeavesUndeclaredPoolUntouched covers a caller-supplied
// pool whose owner did not declare the idle limit: the importer does not own that
// configuration and must not raise a value it could never restore.
func TestRaiseMaxIdleConnsForSchemaStageLeavesUndeclaredPoolUntouched(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() {
		// sqlmock requires an explicit ExpectClose for a clean close; the pool state is all
		// this test cares about.
		_ = db.Close()
	})
	// simulate a caller-managed pool with settings the importer must not change
	const callerMaxIdle = 5
	const callerMaxOpen = 64
	db.SetMaxIdleConns(callerMaxIdle)
	db.SetMaxOpenConns(callerMaxOpen)

	rc := &Controller{}
	rc.takeDBMaxIdleConns(nil)
	rc.db = db
	restore := rc.raiseMaxIdleConnsForSchemaStage(20)
	defer restore()

	holdPoolConns(t, db, 30)
	require.Equal(t, callerMaxIdle, db.Stats().Idle, "the stage must not change a pool it does not own")

	restore()
	holdPoolConns(t, db, 30)
	require.Equal(t, callerMaxIdle, db.Stats().Idle)
	require.Equal(t, callerMaxOpen, db.Stats().MaxOpenConnections)
}

// TestSchemaStageRestoresPoolOnFailure mirrors the deferred restore in restoreSchema: when
// the schema stage fails, the pool must still go back to the declared limit, otherwise the
// following import stage would keep running with the schema-stage limit.
func TestSchemaStageRestoresPoolOnFailure(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() {
		// sqlmock requires an explicit ExpectClose for a clean close; the pool state is all
		// this test cares about.
		_ = db.Close()
	})

	const declaredMaxIdle = 7
	declared := declaredMaxIdle
	rc := &Controller{}
	rc.takeDBMaxIdleConns(&declared)
	rc.db = db

	runSchemaStage := func() error {
		restore := rc.raiseMaxIdleConnsForSchemaStage(20)
		defer restore()
		holdPoolConns(t, db, 21)
		require.Equal(t, 21, db.Stats().Idle)
		return errors.New("schema import failed")
	}
	require.Error(t, runSchemaStage())

	holdPoolConns(t, db, 21)
	require.Equal(t, declaredMaxIdle, db.Stats().Idle, "a failed stage must restore the declared limit")
}

// TestTakeDBMaxIdleConnsCopiesDeclaredValue checks that the Controller owns the value it
// restores: mutating the caller's variable after construction must not change what the
// schema stage gives back, and a nil declaration must stay nil (pool not owned).
func TestTakeDBMaxIdleConnsCopiesDeclaredValue(t *testing.T) {
	declared := 7
	rc := &Controller{}
	rc.takeDBMaxIdleConns(&declared)
	require.NotNil(t, rc.dbMaxIdleConns)
	require.Equal(t, 7, *rc.dbMaxIdleConns)

	// the caller reuses its variable; the Controller must keep the declared snapshot
	declared = 99
	require.Equal(t, 7, *rc.dbMaxIdleConns)

	rc.takeDBMaxIdleConns(nil)
	require.Nil(t, rc.dbMaxIdleConns, "an undeclared pool must stay undeclared")
}
