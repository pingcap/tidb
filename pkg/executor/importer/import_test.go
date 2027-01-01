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

package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/user"
	"path"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/docker/go-units"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/dumpformat/parquetfile"
	"github.com/pingcap/tidb/pkg/dumpformat/testutils"
	"github.com/pingcap/tidb/pkg/expression"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
	tikvutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/zap"
)

type keyspaceOnlyStore struct {
	tidbkv.Storage
}

func (keyspaceOnlyStore) GetKeyspace() string {
	return ""
}

func TestInitDefaultOptions(t *testing.T) {
	plan := &Plan{
		DataSourceType: DataSourceTypeQuery,
	}
	plan.initDefaultOptions(context.Background(), 10, nil)
	require.Equal(t, 2, plan.ThreadCnt)

	plan = &Plan{
		DataSourceType: DataSourceTypeFile,
	}
	vardef.CloudStorageURI.Store("s3://bucket")
	t.Cleanup(func() {
		vardef.CloudStorageURI.Store("")
	})
	plan.initDefaultOptions(context.Background(), 1, nil)
	require.Equal(t, config.ByteSize(0), plan.DiskQuota)
	require.Equal(t, config.OpLevelRequired, plan.Checksum)
	require.Equal(t, 1, plan.ThreadCnt)
	require.Equal(t, unlimitedWriteSpeed, plan.MaxWriteSpeed)
	require.Equal(t, false, plan.SplitFile)
	require.Equal(t, int64(100), plan.MaxRecordedErrors)
	require.Equal(t, OnDupKeyModeError, plan.OnDupKey)
	require.Equal(t, false, plan.Detached)
	require.Equal(t, "utf8mb4", *plan.Charset)
	require.Equal(t, false, plan.DisableTiKVImportMode)
	if kerneltype.IsNextGen() {
		require.Equal(t, config.DefaultBatchSize, plan.MaxEngineSize)
	} else {
		require.Equal(t, config.ByteSize(defaultMaxEngineSize), plan.MaxEngineSize)
	}

	require.Equal(t, "s3://bucket/dxf/", plan.CloudStorageURI)

	plan.initDefaultOptions(context.Background(), 10, nil)
	require.Equal(t, 5, plan.ThreadCnt)
}

func TestInitDataStoreWithoutSource(t *testing.T) {
	ctx := context.Background()
	// A query import has no source path, and only opens the global sort store.
	for _, uri := range []string{"", "noop://sort"} {
		controller := &LoadDataController{Plan: &Plan{CloudStorageURI: uri}}
		require.NoError(t, controller.InitDataStore(ctx))
		require.Nil(t, controller.dataStore)
		require.Equal(t, uri != "", controller.globalSortStore != nil)
		controller.Close()
	}
	// A failed source store does not leak the global sort store.
	for _, source := range []string{"s3://source/%zz", "unsupported://source/file"} {
		controller := &LoadDataController{Plan: &Plan{CloudStorageURI: "noop://sort", Path: source}}
		require.Error(t, controller.InitDataStore(ctx))
		require.Nil(t, controller.globalSortStore)
		require.Nil(t, controller.dataStore)
		controller.Close()
	}
}

func TestPlanUseNewCollate(t *testing.T) {
	plan := &Plan{}
	require.True(t, plan.GetUseNewCollateOrDefault(true))
	require.False(t, plan.GetUseNewCollateOrDefault(false))

	plan.setUseNewCollate(false)
	require.False(t, plan.GetUseNewCollateOrDefault(true))

	data, err := json.Marshal(plan)
	require.NoError(t, err)
	require.Contains(t, string(data), `"use_new_collate":false`)

	var decoded Plan
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.False(t, decoded.GetUseNewCollateOrDefault(true))

	decoded.setUseNewCollate(true)
	require.True(t, decoded.GetUseNewCollateOrDefault(false))
}

// for negative case see TestImportIntoOptionsNegativeCase
func TestInitOptionsPositiveCase(t *testing.T) {
	sctx := mock.NewContext()
	defer sctx.Close()
	ctx := tikvutil.WithInternalSourceType(context.Background(), tidbkv.InternalImportInto)

	convertOptions := func(inOptions []*ast.LoadDataOpt) []*ImportOption {
		options := []*ImportOption{}
		for _, opt := range inOptions {
			loadDataOpt := ImportOption{Name: opt.Name}
			if opt.Value != nil {
				value, err := plannerutil.RewriteAstExprWithPlanCtx(sctx, opt.Value, nil, nil, false)
				require.NoError(t, err)
				loadDataOpt.Value = value.(*expression.Constant)
			}
			options = append(options, &loadDataOpt)
		}
		return options
	}

	sqlTemplate := "import into t from '/file.csv' with %s"
	p := parser.New()
	sql := fmt.Sprintf(sqlTemplate, characterSetOption+"='utf8', "+
		fieldsTerminatedByOption+"='aaa', "+
		fieldsEnclosedByOption+"='|', "+
		fieldsEscapedByOption+"='', "+
		fieldsDefinedNullByOption+"='N', "+
		linesTerminatedByOption+"='END', "+
		skipRowsOption+"=1, "+
		diskQuotaOption+"='100gib', "+
		checksumTableOption+"='optional', "+
		threadOption+"=100000, "+
		maxWriteSpeedOption+"='200mib', "+
		splitFileOption+", "+
		recordErrorsOption+"=123, "+
		detachedOption+", "+
		disableTiKVImportModeOption+", "+
		maxEngineSizeOption+"='100gib', "+
		disablePrecheckOption,
	)
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, sql)
	plan := &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql)
	require.Equal(t, "utf8", *plan.Charset, sql)
	require.Equal(t, "aaa", plan.FieldsTerminatedBy, sql)
	require.Equal(t, "|", plan.FieldsEnclosedBy, sql)
	require.Equal(t, "", plan.FieldsEscapedBy, sql)
	require.Equal(t, []string{"N"}, plan.FieldNullDef, sql)
	require.Equal(t, "END", plan.LinesTerminatedBy, sql)
	require.Equal(t, uint64(1), plan.IgnoreLines, sql)
	require.Equal(t, config.ByteSize(100<<30), plan.DiskQuota, sql)
	require.Equal(t, config.OpLevelOptional, plan.Checksum, sql)
	require.Equal(t, OnDupKeyModeError, plan.OnDupKey, sql)
	require.Equal(t, runtime.GOMAXPROCS(0), plan.ThreadCnt, sql) // it's adjusted to the number of CPUs
	require.Equal(t, config.ByteSize(200<<20), plan.MaxWriteSpeed, sql)
	require.True(t, plan.SplitFile, sql)
	require.Equal(t, int64(123), plan.MaxRecordedErrors, sql)
	require.True(t, plan.Detached, sql)
	require.True(t, plan.DisableTiKVImportMode, sql)
	require.Equal(t, config.ByteSize(100<<30), plan.MaxEngineSize, sql)
	require.Empty(t, plan.CloudStorageURI, sql)
	require.True(t, plan.DisablePrecheck, sql)

	// set cloud storage uri
	vardef.CloudStorageURI.Store("s3://bucket/path")
	t.Cleanup(func() {
		vardef.CloudStorageURI.Store("")
	})
	sqlCapture := sql + ", " + onDupKeyOption + "='capture'"
	stmt, err = p.ParseOneStmt(sqlCapture, "", "")
	require.NoError(t, err, sqlCapture)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sqlCapture)
	require.Equal(t, "s3://bucket/path/dxf/", plan.CloudStorageURI, sqlCapture)
	require.Equal(t, OnDupKeyModeCapture, plan.OnDupKey, sqlCapture)

	// override cloud storage uri using option
	sql2 := sql + ", " + cloudStorageURIOption + "='s3://bucket/path2'"
	stmt, err = p.ParseOneStmt(sql2, "", "")
	require.NoError(t, err, sql2)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql2)
	require.Equal(t, "s3://bucket/path2", plan.CloudStorageURI, sql2)
	// override with gs
	sql3 := sql + ", " + cloudStorageURIOption + "='gs://bucket/path2'"
	stmt, err = p.ParseOneStmt(sql3, "", "")
	require.NoError(t, err, sql3)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql3)
	require.Equal(t, "gs://bucket/path2", plan.CloudStorageURI, sql3)
	// override with azure
	sql3a := sql + ", " + cloudStorageURIOption + "='azure://container/path2'"
	stmt, err = p.ParseOneStmt(sql3a, "", "")
	require.NoError(t, err, sql3a)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql3a)
	require.Equal(t, "azure://container/path2", plan.CloudStorageURI, sql3a)
	sql3b := sql + ", " + cloudStorageURIOption + "='azblob://container/path3'"
	stmt, err = p.ParseOneStmt(sql3b, "", "")
	require.NoError(t, err, sql3b)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql3b)
	require.Equal(t, "azblob://container/path3", plan.CloudStorageURI, sql3b)
	// override with empty string, force use local sort
	sql4 := sql + ", " + cloudStorageURIOption + "=''"
	stmt, err = p.ParseOneStmt(sql4, "", "")
	require.NoError(t, err, sql4)
	plan = &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql4)
	require.Equal(t, "", plan.CloudStorageURI, sql4)
}

func TestInitOptionsDisallowOnDuplicateKeyWithLocalSort(t *testing.T) {
	sctx := mock.NewContext()
	defer sctx.Close()
	ctx := tikvutil.WithInternalSourceType(context.Background(), tidbkv.InternalImportInto)

	convertOptions := func(inOptions []*ast.LoadDataOpt) []*ImportOption {
		options := []*ImportOption{}
		for _, opt := range inOptions {
			loadDataOpt := ImportOption{Name: opt.Name}
			if opt.Value != nil {
				value, err := plannerutil.RewriteAstExprWithPlanCtx(sctx, opt.Value, nil, nil, false)
				require.NoError(t, err)
				loadDataOpt.Value = value.(*expression.Constant)
			}
			options = append(options, &loadDataOpt)
		}
		return options
	}

	sql := "import into t from '/file.csv' with on_duplicate_key='capture'"
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	vardef.CloudStorageURI.Store("")
	plan := &Plan{Format: DataFormatCSV}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.ErrorIs(t, err, exeerrors.ErrLoadDataUnsupportedOption)
	require.ErrorContains(t, err, onDupKeyOption)
	require.ErrorContains(t, err, "local sort")
}

func TestInitOptionsFromQueryPositiveCase(t *testing.T) {
	sctx := mock.NewContext()
	defer sctx.Close()
	ctx := tikvutil.WithInternalSourceType(context.Background(), tidbkv.InternalImportInto)

	convertOptions := func(inOptions []*ast.LoadDataOpt) []*ImportOption {
		options := []*ImportOption{}
		for _, opt := range inOptions {
			loadDataOpt := ImportOption{Name: opt.Name}
			if opt.Value != nil {
				value, err := plannerutil.RewriteAstExprWithPlanCtx(sctx, opt.Value, nil, nil, false)
				require.NoError(t, err)
				loadDataOpt.Value = value.(*expression.Constant)
			}
			options = append(options, &loadDataOpt)
		}
		return options
	}

	p := parser.New()

	// all allowed options for import from query: thread, disable_precheck, disk_quota
	sql := "import into t from select * from t2 with " +
		threadOption + "=4, " +
		disablePrecheckOption + ", " +
		diskQuotaOption + "='100gib'"
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, sql)
	plan := &Plan{DataSourceType: DataSourceTypeQuery}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql)
	require.Equal(t, 4, plan.ThreadCnt, sql)
	require.True(t, plan.DisablePrecheck, sql)
	require.Equal(t, config.ByteSize(100<<30), plan.DiskQuota, sql)

	// disk_quota alone should work
	sql = "import into t from select * from t2 with " + diskQuotaOption + "='50gib'"
	stmt, err = p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, sql)
	plan = &Plan{DataSourceType: DataSourceTypeQuery}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.NoError(t, err, sql)
	require.Equal(t, config.ByteSize(50<<30), plan.DiskQuota, sql)
}

func TestInitOptionsFromQueryNegativeCase(t *testing.T) {
	sctx := mock.NewContext()
	defer sctx.Close()
	ctx := tikvutil.WithInternalSourceType(context.Background(), tidbkv.InternalImportInto)

	convertOptions := func(inOptions []*ast.LoadDataOpt) []*ImportOption {
		options := []*ImportOption{}
		for _, opt := range inOptions {
			loadDataOpt := ImportOption{Name: opt.Name}
			if opt.Value != nil {
				value, err := plannerutil.RewriteAstExprWithPlanCtx(sctx, opt.Value, nil, nil, false)
				require.NoError(t, err)
				loadDataOpt.Value = value.(*expression.Constant)
			}
			options = append(options, &loadDataOpt)
		}
		return options
	}

	p := parser.New()

	// options not allowed for import from query
	disallowedOptions := []string{
		characterSetOption + "='utf8'",
		fieldsTerminatedByOption + "='aaa'",
		fieldsEnclosedByOption + "='|'",
		fieldsEscapedByOption + "='\\\\'",
		fieldsDefinedNullByOption + "='N'",
		linesTerminatedByOption + "='\\n'",
		skipRowsOption + "=1",
		splitFileOption,
		checksumTableOption + "='optional'",
		maxWriteSpeedOption + "='200mib'",
		recordErrorsOption + "=123",
		detachedOption,
		disableTiKVImportModeOption,
		maxEngineSizeOption + "='100gib'",
		cloudStorageURIOption + "='s3://bucket/path'",
	}
	for _, opt := range disallowedOptions {
		sql := "import into t from select * from t2 with " + opt
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err, sql)
		plan := &Plan{DataSourceType: DataSourceTypeQuery}
		err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
		require.ErrorIs(t, err, exeerrors.ErrLoadDataUnsupportedOption, sql)
	}

	// invalid disk_quota values for query source
	invalidDiskQuotaCases := []string{
		diskQuotaOption + "='aa'",
		diskQuotaOption + "='220MiBxxx'",
		diskQuotaOption + "=1",
		diskQuotaOption + "=false",
	}
	for _, opt := range invalidDiskQuotaCases {
		sql := "import into t from select * from t2 with " + opt
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err, sql)
		plan := &Plan{DataSourceType: DataSourceTypeQuery}
		err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
		require.Error(t, err, sql)
	}

	// duplicate options
	sql := "import into t from select * from t2 with " + diskQuotaOption + "='100gib', " + diskQuotaOption + "='200gib'"
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, sql)
	plan := &Plan{DataSourceType: DataSourceTypeQuery}
	err = plan.initOptions(ctx, sctx, convertOptions(stmt.(*ast.ImportIntoStmt).Options))
	require.ErrorIs(t, err, exeerrors.ErrDuplicateOption, sql)
}

func TestAdjustOptions(t *testing.T) {
	plan := &Plan{
		DiskQuota:      1,
		ThreadCnt:      100000000,
		MaxWriteSpeed:  10,
		DataSourceType: DataSourceTypeFile,
	}
	plan.adjustOptions(16)
	require.Equal(t, 16, plan.ThreadCnt)
	require.Equal(t, config.ByteSize(10), plan.MaxWriteSpeed) // not adjusted
	require.False(t, plan.DisableTiKVImportMode)

	plan.ThreadCnt = 100000000
	plan.DataSourceType = DataSourceTypeQuery
	plan.adjustOptions(16)
	require.Equal(t, 32, plan.ThreadCnt)
	require.False(t, plan.DisableTiKVImportMode)

	plan.CloudStorageURI = "s3://bucket/path"
	plan.adjustOptions(16)
	require.True(t, plan.DisableTiKVImportMode)
}

func TestGetConflictHandlingMode(t *testing.T) {
	plan := &Plan{}
	require.Equal(t, OnDupKeyModeError, plan.GetOnDupKeyMode())

	plan.OnDupKey = OnDupKeyModeCapture
	require.Equal(t, OnDupKeyModeCapture, plan.GetOnDupKeyMode())

	plan.OnDupKey = OnDupKeyModeError
	require.Equal(t, OnDupKeyModeError, plan.GetOnDupKeyMode())
}

func TestAdjustDiskQuota(t *testing.T) {
	err := failpoint.Enable("github.com/pingcap/tidb/pkg/lightning/common/GetStorageSize", "return(2048)")
	require.NoError(t, err)
	defer func() {
		_ = failpoint.Disable("github.com/pingcap/tidb/pkg/lightning/common/GetStorageSize")
	}()
	d := t.TempDir()
	require.Equal(t, int64(1638), adjustDiskQuota(0, d, logutil.BgLogger()))
	require.Equal(t, int64(1), adjustDiskQuota(1, d, logutil.BgLogger()))
	require.Equal(t, int64(1638), adjustDiskQuota(2000, d, logutil.BgLogger()))
}

func TestASTArgsFromStmt(t *testing.T) {
	stmt := "IMPORT INTO tb (a, é) FROM 'gs://test-load/test.tsv';"
	stmtNode, err := parser.New().ParseOneStmt(stmt, "latin1", "latin1_bin")
	require.NoError(t, err)
	text := stmtNode.Text()
	require.Equal(t, stmt, text)
	astArgs, err := ASTArgsFromStmt(text)
	require.NoError(t, err)
	importIntoStmt := stmtNode.(*ast.ImportIntoStmt)
	require.Equal(t, astArgs.ColumnAssignments, importIntoStmt.ColumnAssignments)
	require.Equal(t, astArgs.ColumnsAndUserVars, importIntoStmt.ColumnsAndUserVars)
}

func urlEqual(t *testing.T, expected, actual string) {
	urlExpected, err := url.Parse(expected)
	require.NoError(t, err)
	urlGot, err := url.Parse(actual)
	require.NoError(t, err)
	// order of query parameters might change
	require.Equal(t, urlExpected.Query(), urlGot.Query())
	urlExpected.RawQuery, urlGot.RawQuery = "", ""
	require.Equal(t, urlExpected.String(), urlGot.String())
}

func TestInitParameters(t *testing.T) {
	// test redacted
	p := &Plan{
		Format: DataFormatCSV,
		Path:   "azure://bucket/path?account-name=test-account&sas-token=111111",
	}
	require.NoError(t, p.initParameters(&Input{
		Options: []*ImportOption{
			{
				Name: cloudStorageURIOption,
				Value: &expression.Constant{
					Value: types.NewStringDatum("azblob://this-is-for-storage/path?account-name=test-account&sas_token=bbbbbb"),
				},
			},
		},
	}))
	urlEqual(t, "azure://bucket/path?account-name=test-account&sas-token=xxxxxx", p.Parameters.FileLocation)
	require.Len(t, p.Parameters.Options, 1)
	urlEqual(t, "azblob://this-is-for-storage/path?account-name=test-account&sas_token=xxxxxx",
		p.Parameters.Options[cloudStorageURIOption].(string))

	// test other options
	require.NoError(t, p.initParameters(&Input{
		Options: []*ImportOption{
			{
				Name: detachedOption,
			},
			{
				Name: threadOption,
				Value: &expression.Constant{
					Value: types.NewIntDatum(3),
				},
			},
		},
	}))
	require.Len(t, p.Parameters.Options, 2)
	require.Contains(t, p.Parameters.Options, detachedOption)
	require.Equal(t, "3", p.Parameters.Options[threadOption])
}

func TestGetLocalBackendCfg(t *testing.T) {
	c := &LoadDataController{
		Plan: &Plan{},
	}
	cfg := c.getLocalBackendCfg("", "http://1.1.1.1:1234", "/tmp")
	require.Equal(t, "http://1.1.1.1:1234", cfg.PDAddr)
	require.Equal(t, "/tmp", cfg.LocalStoreDir)
	require.True(t, cfg.DisableAutomaticCompactions)
	require.Zero(t, cfg.RaftKV2SwitchModeDuration)

	c.Plan.IsRaftKV2 = true
	cfg = c.getLocalBackendCfg("", "http://1.1.1.1:1234", "/tmp")
	require.Greater(t, cfg.RaftKV2SwitchModeDuration, time.Duration(0))
	require.Equal(t, config.DefaultSwitchTiKVModeInterval, cfg.RaftKV2SwitchModeDuration)
}

func newParquetPlanAndControllerForTest(ctx context.Context, t *testing.T, sctx *mock.Context) (*Plan, *LoadDataController, error) {
	t.Helper()
	sctx.Store = keyspaceOnlyStore{}

	node, err := parser.New().ParseOneStmt("create table t(a timestamp)", "", "")
	require.NoError(t, err)
	tblInfo, err := ddl.MockTableInfo(sctx, node.(*ast.CreateTableStmt), 1)
	require.NoError(t, err)
	tblInfo.State = model.StatePublic
	table := tables.MockTableFromMeta(tblInfo)

	fileName := filepath.Join(t.TempDir(), "data.parquet")
	require.NoError(t, os.WriteFile(fileName, nil, 0o644))
	format := DataFormatParquet
	plan, err := NewImportPlanFromInput(ctx, sctx, &Input{
		DBName:         "test",
		DBID:           1,
		TableInfo:      tblInfo,
		Path:           fileName,
		Format:         &format,
		DataSourceType: DataSourceTypeFile,
	})
	require.NoError(t, err)

	controller, err := NewLoadDataController(plan, table, &ASTArgs{})
	return plan, controller, err
}

func TestImportPlanParquetLocation(t *testing.T) {
	ctx := context.Background()

	t.Run("import_plan_parquet_location", func(t *testing.T) {
		sctx := mock.NewContext()
		defer sctx.Close()
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)
		sctx.GetSessionVars().TimeZone = asiaShanghai
		sctx.GetSessionVars().StmtCtx.SetTimeZone(asiaShanghai)

		plan, controller, err := newParquetPlanAndControllerForTest(ctx, t, sctx)
		require.NoError(t, err)
		require.Equal(t, "Asia/Shanghai", plan.LocationID)
		require.NotNil(t, controller.ParquetLocation())
		require.Equal(t, "Asia/Shanghai", controller.ParquetLocation().String())

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/importer/skipEstimateCompressionForParquet", "return(true)")
		require.NoError(t, controller.InitDataFiles(ctx))
		require.Len(t, controller.dataFiles, 1)
		require.Same(t, controller.ParquetLocation(), controller.dataFiles[0].ParquetMeta.Loc)
	})

	t.Run("import_plan_parquet_fixed_offset_location", func(t *testing.T) {
		sctx := mock.NewContext()
		defer sctx.Close()
		require.NoError(t, sctx.GetSessionVars().SetSystemVar(vardef.TimeZone, "+08:00"))

		plan, controller, err := newParquetPlanAndControllerForTest(ctx, t, sctx)
		require.NoError(t, err)
		require.Equal(t, "+08:00", plan.LocationID)
		require.NotNil(t, controller.ParquetLocation())
		_, offset := time.Now().In(controller.ParquetLocation()).Zone()
		require.Equal(t, 8*3600, offset)

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/importer/skipEstimateCompressionForParquet", "return(true)")
		require.NoError(t, controller.InitDataFiles(ctx))
		require.Len(t, controller.dataFiles, 1)
		require.Same(t, controller.ParquetLocation(), controller.dataFiles[0].ParquetMeta.Loc)
	})

	t.Run("import_plan_parquet_named_fixed_zone_location_is_rejected", func(t *testing.T) {
		sctx := mock.NewContext()
		defer sctx.Close()
		loc := time.FixedZone("UTC+8", 8*3600)
		sctx.GetSessionVars().TimeZone = loc
		sctx.GetSessionVars().StmtCtx.SetTimeZone(loc)

		plan, controller, err := newParquetPlanAndControllerForTest(ctx, t, sctx)
		require.Equal(t, "UTC+8", plan.LocationID)
		require.Nil(t, controller)
		require.ErrorContains(t, err, "invalid location UTC+8")
	})

	t.Run("import_plan_parquet_unnamed_fixed_zone_location", func(t *testing.T) {
		sctx := mock.NewContext()
		defer sctx.Close()
		loc := time.FixedZone("", -6*3600)
		sctx.GetSessionVars().TimeZone = loc
		sctx.GetSessionVars().StmtCtx.SetTimeZone(loc)

		plan, controller, err := newParquetPlanAndControllerForTest(ctx, t, sctx)
		require.NoError(t, err)
		require.Equal(t, "-06:00", plan.LocationID)
		require.NotNil(t, controller.ParquetLocation())
		_, offset := time.Now().In(controller.ParquetLocation()).Zone()
		require.Equal(t, -6*3600, offset)
	})

	t.Run("legacy_import_task_meta_without_location_id_uses_utc", func(t *testing.T) {
		sctx := mock.NewContext()
		defer sctx.Close()
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)
		sctx.GetSessionVars().TimeZone = asiaShanghai
		sctx.GetSessionVars().StmtCtx.SetTimeZone(asiaShanghai)

		plan, controller, err := newParquetPlanAndControllerForTest(ctx, t, sctx)
		require.NoError(t, err)
		taskMetaBytes, err := json.Marshal(struct {
			Plan *Plan
		}{
			Plan: plan,
		})
		require.NoError(t, err)

		var taskMeta map[string]any
		require.NoError(t, json.Unmarshal(taskMetaBytes, &taskMeta))
		planMeta, ok := taskMeta["Plan"].(map[string]any)
		require.True(t, ok)
		delete(planMeta, "LocationID")
		legacyTaskMetaBytes, err := json.Marshal(taskMeta)
		require.NoError(t, err)

		var legacyTaskMeta struct {
			Plan Plan
		}
		require.NoError(t, json.Unmarshal(legacyTaskMetaBytes, &legacyTaskMeta))
		require.Empty(t, legacyTaskMeta.Plan.LocationID)

		legacyController, err := NewLoadDataController(&legacyTaskMeta.Plan, controller.Table, &ASTArgs{})
		require.NoError(t, err)
		require.Same(t, time.UTC, legacyController.ParquetLocation())

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/importer/skipEstimateCompressionForParquet", "return(true)")
		require.NoError(t, legacyController.InitDataFiles(ctx))
		require.Len(t, legacyController.dataFiles, 1)
		require.Same(t, time.UTC, legacyController.dataFiles[0].ParquetMeta.Loc)
	})
}

func TestEstimateFormatSizeExpansionRatio(t *testing.T) {
	ctx := context.Background()

	t.Run("row oriented format uses identity ratio", func(t *testing.T) {
		ratio, err := estimateFormatSizeExpansionRatio(ctx, "data.csv", 1024, mydump.SourceTypeCSV, nil)
		require.NoError(t, err)
		require.Equal(t, 1.0, ratio)
	})

	t.Run("parquet ratio is clamped to physical file size", func(t *testing.T) {
		dir := t.TempDir()
		const fileName = "tiny.parquet"
		columns := []testutils.ParquetColumn{
			{
				Name:      "id",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.None,
				Gen: func(numRows int) (any, []int16) {
					data := make([]int64, numRows)
					defLevels := make([]int16, numRows)
					for i := range numRows {
						data[i] = int64(i)
						defLevels[i] = 1
					}
					return data, defLevels
				},
			},
		}
		require.NoError(t, testutils.WriteParquetFile(dir, fileName, columns, 1))

		store, err := objstore.NewLocalStorage(dir)
		require.NoError(t, err)
		stat, err := os.Stat(filepath.Join(dir, fileName))
		require.NoError(t, err)
		rows, rowSize, err := parquetfile.SampleStatisticsFromParquet(ctx, fileName, store)
		require.NoError(t, err)
		require.Less(t, rowSize*float64(rows), float64(stat.Size()))

		ratio, err := estimateFormatSizeExpansionRatio(ctx, fileName, stat.Size(), mydump.SourceTypeParquet, store)
		require.NoError(t, err)
		require.Equal(t, 1.0, ratio)
	})
}

func TestInitCompressedFiles(t *testing.T) {
	username, err := user.Current()
	require.NoError(t, err)
	if username.Name == "root" {
		t.Skip("it cannot run as root")
	}
	ctx := context.Background()

	t.Run("real size is at least compressed file size", func(t *testing.T) {
		tempDir := t.TempDir()
		content := []byte("small file whose sampled compression ratio is below one")
		fileName := filepath.Join(tempDir, "small.csv.gz")
		require.NoError(t, os.WriteFile(fileName, content, 0o644))

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/lightning/mydump/SampleFileCompressPercentage", `return(50)`)
		c := LoadDataController{
			Plan: &Plan{
				Format:         DataFormatCSV,
				InImportInto:   true,
				Charset:        &defaultCharacterSet,
				LineFieldsInfo: newDefaultLineFieldsInfo(),
				FieldNullDef:   defaultFieldNullDef,
				Parameters:     &ImportParameters{},
			},
			logger: zap.NewExample(),
		}

		c.Path = filepath.Join(tempDir, "*.gz")
		require.NoError(t, c.InitDataFiles(ctx))
		require.Len(t, c.dataFiles, 1)
		require.Equal(t, int64(len(content)), c.dataFiles[0].FileSize)
		require.Equal(t, c.dataFiles[0].FileSize, c.dataFiles[0].RealSize)
		require.Equal(t, c.TotalFileSize, c.TotalRealSize)
	})

	tempDir := t.TempDir()

	for i := range 2048 {
		fileName := filepath.Join(tempDir, fmt.Sprintf("test_%d.csv.gz", i))
		require.NoError(t, os.WriteFile(fileName, []byte{}, 0o644))
	}

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/lightning/mydump/SampleFileCompressPercentage", `return(250)`)
	c := LoadDataController{
		Plan: &Plan{
			Format:         DataFormatCSV,
			InImportInto:   true,
			Charset:        &defaultCharacterSet,
			LineFieldsInfo: newDefaultLineFieldsInfo(),
			FieldNullDef:   defaultFieldNullDef,
			Parameters:     &ImportParameters{},
		},
		logger: zap.NewExample(),
	}

	c.Path = filepath.Join(tempDir, "*.gz")
	require.NoError(t, c.InitDataFiles(ctx))
}

func TestSupportedSuffixForServerDisk(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("nextgen doesn't support import from server disk")
	}
	username, err := user.Current()
	require.NoError(t, err)
	if username.Name == "root" {
		t.Skip("it cannot run as root")
	}
	tempDir := t.TempDir()
	ctx := context.Background()

	fileName := filepath.Join(tempDir, "test.csv")
	require.NoError(t, os.WriteFile(fileName, []byte{}, 0o644))
	fileName2 := filepath.Join(tempDir, "test.csv.gz")
	require.NoError(t, os.WriteFile(fileName2, []byte{}, 0o644))
	c := LoadDataController{
		Plan: &Plan{
			Format:         DataFormatCSV,
			InImportInto:   true,
			Charset:        &defaultCharacterSet,
			LineFieldsInfo: newDefaultLineFieldsInfo(),
			FieldNullDef:   defaultFieldNullDef,
			Parameters:     &ImportParameters{},
		},
		logger: zap.NewExample(),
	}
	// no suffix
	c.Path = filepath.Join(tempDir, "test")
	require.ErrorIs(t, c.InitDataFiles(ctx), exeerrors.ErrLoadDataInvalidURI)
	// unknown suffix
	c.Path = filepath.Join(tempDir, "test.abc")
	require.ErrorIs(t, c.InitDataFiles(ctx), exeerrors.ErrLoadDataInvalidURI)
	c.Path = fileName
	require.NoError(t, c.InitDataFiles(ctx))
	c.Path = fileName2
	require.NoError(t, c.InitDataFiles(ctx))

	var allData []string
	for i := range 3 {
		fileName := fmt.Sprintf("server-%d.csv", i)
		var content []byte
		rowCnt := 2
		for j := range rowCnt {
			content = append(content, fmt.Appendf(nil, "%d,test-%d\n", i*rowCnt+j, i*rowCnt+j)...)
			allData = append(allData, fmt.Sprintf("%d test-%d", i*rowCnt+j, i*rowCnt+j))
		}
		require.NoError(t, os.WriteFile(path.Join(tempDir, fileName), content, 0o644))
	}
	// directory without permission
	require.NoError(t, os.MkdirAll(path.Join(tempDir, "no-perm"), 0o700))
	require.NoError(t, os.WriteFile(path.Join(tempDir, "no-perm", "no-perm.csv"), []byte("1,1"), 0o644))
	require.NoError(t, os.Chmod(path.Join(tempDir, "no-perm"), 0o000))
	t.Cleanup(func() {
		// make sure TempDir RemoveAll cleanup works
		_ = os.Chmod(path.Join(tempDir, "no-perm"), 0o700)
	})
	// file without permission
	require.NoError(t, os.WriteFile(path.Join(tempDir, "no-perm.csv"), []byte("1,1"), 0o644))
	require.NoError(t, os.Chmod(path.Join(tempDir, "no-perm.csv"), 0o000))

	// relative path
	c.Path = "~/file.csv"
	err2 := c.InitDataFiles(ctx)
	require.ErrorIs(t, err2, exeerrors.ErrLoadDataInvalidURI)
	require.ErrorContains(t, err2, "URI of data source is invalid")
	// non-exist parent directory
	c.Path = "/path/to/non/exists/file.csv"
	err = c.InitDataFiles(ctx)
	require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI)
	require.ErrorContains(t, err, "no such file or directory")
	// without permission to parent dir
	c.Path = path.Join(tempDir, "no-perm", "no-perm.csv")
	err = c.InitDataFiles(ctx)
	require.ErrorIs(t, err, exeerrors.ErrLoadDataCantRead)
	require.ErrorContains(t, err, "permission denied")
	// file not exists
	c.Path = path.Join(tempDir, "not-exists.csv")
	err = c.InitDataFiles(ctx)
	require.ErrorIs(t, err, exeerrors.ErrLoadDataCantRead)
	require.ErrorContains(t, err, "no such file or directory")
	// file without permission
	c.Path = path.Join(tempDir, "no-perm.csv")
	err = c.InitDataFiles(ctx)
	require.ErrorIs(t, err, exeerrors.ErrLoadDataCantRead)
	require.ErrorContains(t, err, "permission denied")
	// we don't have read access to 'no-perm' directory, so walk-dir fails
	c.Path = path.Join(tempDir, "server-*.csv")
	err = c.InitDataFiles(ctx)
	require.ErrorIs(t, err, exeerrors.ErrLoadDataCantRead)
	require.ErrorContains(t, err, "permission denied")
	// grant read access to 'no-perm' directory, should ok now.
	require.NoError(t, os.Chmod(path.Join(tempDir, "no-perm"), 0o400))
	c.Path = path.Join(tempDir, "server-*.csv")
	require.NoError(t, c.InitDataFiles(ctx))
	// test glob matching pattern [12]
	err = os.WriteFile(path.Join(tempDir, "glob-1.csv"), []byte("1,1"), 0o644)
	require.NoError(t, err)
	err = os.WriteFile(path.Join(tempDir, "glob-2.csv"), []byte("2,2"), 0o644)
	require.NoError(t, err)
	err = os.WriteFile(path.Join(tempDir, "glob-3.csv"), []byte("3,3"), 0o644)
	require.NoError(t, err)
	c.Path = path.Join(tempDir, "glob-[12].csv")
	require.NoError(t, c.InitDataFiles(ctx))
	gotPath := make([]string, 0, len(c.dataFiles))
	for _, f := range c.dataFiles {
		gotPath = append(gotPath, f.Path)
	}
	require.ElementsMatch(t, []string{"glob-1.csv", "glob-2.csv"}, gotPath)
	// test glob matching pattern [2-3]
	c.Path = path.Join(tempDir, "glob-[2-3].csv")
	require.NoError(t, c.InitDataFiles(ctx))
	gotPath = make([]string, 0, len(c.dataFiles))
	for _, f := range c.dataFiles {
		gotPath = append(gotPath, f.Path)
	}
	require.ElementsMatch(t, []string{"glob-2.csv", "glob-3.csv"}, gotPath)

	testcases := []struct {
		fileNames    []string
		expectFormat string
	}{
		{
			expectFormat: DataFormatCSV,
			fileNames:    []string{"file1.CSV", "file1.csv.gz", "file1.csv.gz", "file1.CSV.GZIP", "file1.CSV.gzip", "file1.csv.zstd", "file1.csv.zst", "file1.csv.snappy"},
		},
		{
			expectFormat: DataFormatSQL,
			fileNames:    []string{"file2.SQL", "file2.sql.gz", "file2.SQL.GZIP", "file2.sql.zstd", "file2.sql.zstd", "file2.sql.zst", "file2.sql.zst", "file2.sql.snappy"},
		},
		{
			expectFormat: DataFormatParquet,
			fileNames:    []string{"file3.PARQUET", "file3.parquet.gz", "file3.PARQUET.GZIP", "file3.parquet.zstd", "file3.parquet.zst", "file3.parquet.snappy", "file3.parquet.snappy"},
		},
	}

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/importer/skipEstimateCompressionForParquet", "return(true)")
	for _, testcase := range testcases {
		for _, fileName := range testcase.fileNames {
			c.Format = DataFormatAuto
			c.Path = path.Join(tempDir, fileName)
			err = os.WriteFile(c.Path, []byte{}, 0o644)
			require.NoError(t, err)
			require.NoError(t, c.InitDataFiles(ctx))
			require.Equal(t, testcase.expectFormat, c.Format)
		}
	}
}

func TestParseFileType(t *testing.T) {
	testCases := []struct {
		name     string
		path     string
		expected string
	}{
		// Basic file extensions
		{name: "sql extension", path: "test.sql", expected: DataFormatSQL},
		{name: "parquet extension", path: "data.parquet", expected: DataFormatParquet},
		{name: "csv extension", path: "file.csv", expected: DataFormatCSV},
		{name: "no extension", path: "noext", expected: DataFormatCSV},
		// Single compression extension
		{name: "sql with gz", path: "test.sql.gz", expected: DataFormatSQL},
		{name: "parquet with zstd", path: "data.parquet.zst", expected: DataFormatParquet},
		{name: "csv with snappy", path: "file.csv.snappy", expected: DataFormatCSV},
		// Edge cases after removing compression
		{name: "only compression extension", path: "file.gz", expected: DataFormatCSV},
		{name: "non-recognized extension after compression", path: "document.txt.gz", expected: DataFormatCSV},
		// Case insensitivity
		{name: "uppercase extension", path: "TEST.SQL.GZ", expected: DataFormatSQL},
		{name: "mixed case extension", path: "file.PARQUET.zst", expected: DataFormatParquet},
		// Multiple dots in filename
		{name: "multiple dots in name", path: "backup.file.sql.gz", expected: DataFormatSQL},
		{name: "hidden file with compression", path: ".hidden.sql.gz", expected: DataFormatSQL},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			actual := parseFileType(tc.path)
			require.Equal(t, tc.expected, actual)
		})
	}

	t.Run("unsupported parser format returns unsupported-format error", func(t *testing.T) {
		tmpDir := t.TempDir()
		filePath := filepath.Join(tmpDir, "data.txt")
		require.NoError(t, os.WriteFile(filePath, []byte("1\n"), 0o644))

		_, err := newLoadDataParser(
			context.Background(),
			zap.NewNop(),
			"unsupported",
			0,
			nil,
			&config.CSVConfig{},
			nil,
			nil,
			LoadDataReaderInfo{
				Opener: func(context.Context) (io.ReadSeekCloser, error) {
					return os.Open(filePath)
				},
			},
		)
		require.True(t, exeerrors.ErrLoadDataUnsupportedFormat.Equal(err))
		require.False(t, exeerrors.ErrLoadDataWrongFormatConfig.Equal(err))
	})
}

func TestCSVParserBinaryCharset(t *testing.T) {
	ctx := context.Background()
	node, err := parser.New().ParseOneStmt(`create table t (id int, img blob, sig varbinary(8),
		fixed binary(8), bits bit(16), txt varchar(32) character set utf8mb4 collate utf8mb4_bin)`, "", "")
	require.NoError(t, err)
	tblInfo, err := ddl.MockTableInfo(mock.NewContext(), node.(*ast.CreateTableStmt), 1)
	require.NoError(t, err)
	tblInfo.State = model.StatePublic
	tbl := tables.MockTableFromMeta(tblInfo)
	for _, tc := range []struct {
		charset, raw, text, decoded string
	}{
		{"latin1", "\xa9J\x8f\xe5\xcc\xb1", "\xe9", "é"},
		{"gbk", "\x89PNG\x1a", "\xd6\xd0\xce\xc4", "中文"},
		{"gb18030", "\x81\x30\x81\x30", "\x81\x30\x81\x30", "\u0080"},
	} {
		for _, reordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reordered=%t", tc.charset, reordered), func(t *testing.T) {
				columns := ""
				data := fmt.Sprintf("1,%s,%s,%s,\xff\xfe,%s\n", tc.raw, tc.raw, tc.raw, tc.text)
				expected := []string{"1", tc.raw, tc.raw, tc.raw, "\xff\xfe", tc.decoded}
				binary := []bool{false, true, true, true, true, false}
				if reordered {
					columns = "(img,@text,bits,fixed,sig,id)"
					data = fmt.Sprintf("%s,%s,\xff\xfe,%s,%s,1\n", tc.raw, tc.text, tc.raw, tc.raw)
					expected = []string{tc.raw, tc.decoded, "\xff\xfe", tc.raw, tc.raw, "1"}
					binary = []bool{true, false, true, true, true, false}
				}
				args, err := ASTArgsFromStmt("import into t " + columns + " from '/tmp/binary.csv'")
				require.NoError(t, err)
				ctrl, err := NewLoadDataController(&Plan{
					Format: DataFormatCSV, Charset: &tc.charset, InImportInto: true,
					LineFieldsInfo: newDefaultLineFieldsInfo(),
				}, tbl, args)
				require.NoError(t, err)
				ctrl.dataStore = &trackingStorage{reader: newTrackingReader(data)}
				chunk := &Chunk{Path: "binary.csv", Type: mydump.SourceTypeCSV, FileSize: int64(len(data))}
				sampler, err := newKVSizeSampler(ctrl.buildKVSizeSampleConfig(), tbl,
					&trackingStorage{reader: newTrackingReader(data)}, nil, zap.NewNop())
				require.NoError(t, err)
				for name, getParser := range map[string]func(context.Context, *Chunk) (mydump.Parser, error){
					"import": ctrl.getParser, "sampler": sampler.getParser,
				} {
					t.Run(name, func(t *testing.T) {
						p, err := getParser(ctx, chunk)
						require.NoError(t, err)
						defer p.Close()
						require.NoError(t, p.ReadRow())
						row := p.LastRow().Row
						require.Len(t, row, len(expected))
						for i := range expected {
							require.Equal(t, expected[i], row[i].GetString())
							if binary[i] {
								require.Equal(t, "binary", row[i].Collation())
							}
						}
					})
				}
			})
		}
	}
}

func TestGetDefMaxEngineSize(t *testing.T) {
	if kerneltype.IsClassic() {
		require.Equal(t, config.ByteSize(500*units.GiB), getDefMaxEngineSize())
	} else {
		require.Equal(t, config.ByteSize(100*units.GiB), getDefMaxEngineSize())
	}
}

func TestImportPlanFromInput(t *testing.T) {
	// The thread count is clamped to the CPU count, so pin it.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/util/cpu/mockNumCpu", "return(4)")
	ctx := context.Background()
	sctx := mock.NewContext()
	defer sctx.Close()
	sctx.Store = keyspaceOnlyStore{}
	tblInfo := &model.TableInfo{ID: 42, Name: ast.NewCIStr("t"), State: model.StatePublic}
	format := DataFormatCSV
	value := &expression.Constant{Value: types.NewIntDatum(2), RetType: types.NewFieldType(mysql.TypeLonglong)}
	for _, sourceType := range []DataSourceType{DataSourceTypeFile, DataSourceTypeQuery} {
		t.Run(sourceType.String(), func(t *testing.T) {
			plan, err := NewImportPlanFromInput(ctx, sctx, &Input{
				DBName: "test", DBID: 7, TableInfo: tblInfo,
				Path: filepath.Join(t.TempDir(), "data.csv"), Format: &format, DataSourceType: sourceType,
				Options: []*ImportOption{{Name: threadOption, Value: value}},
			})
			require.NoError(t, err)
			require.Same(t, tblInfo, plan.TableInfo)
			require.Same(t, tblInfo, plan.DesiredTableInfo)
			require.Equal(t, sourceType, plan.DataSourceType)
			require.Equal(t, 2, plan.ThreadCnt)
			require.Equal(t, "2", plan.Parameters.Options[threadOption])
		})
	}
	_, err := NewImportPlanFromInput(ctx, sctx, nil)
	require.ErrorContains(t, err, "target table metadata")
}

func TestPlanMetadataCompatibility(t *testing.T) {
	// Task metadata is persisted, so moving the embedded format type must not
	// change its flattened JSON layout.
	const legacy = `{"DBName":"db","DBID":7,"FieldsTerminatedBy":",","LinesTerminatedBy":"\n","DataSourceType":"query","OnDupKey":"error"}`
	var p Plan
	require.NoError(t, json.Unmarshal([]byte(legacy), &p))
	require.Equal(t, ",", p.FieldsTerminatedBy)
	require.Equal(t, "\n", p.LinesTerminatedBy)
	encoded, err := json.Marshal(p)
	require.NoError(t, err)
	var actual, expected map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &actual))
	require.NoError(t, json.Unmarshal([]byte(legacy), &expected))
	for key, value := range expected {
		require.JSONEq(t, string(value), string(actual[key]), key)
	}
	require.NotContains(t, actual, "LineFieldsInfo")
}

func TestMatchDataSourceGlob(t *testing.T) {
	// [.-0] covers '/', so it must not select objects in subdirectories.
	require.True(t, matchDataSourceGlob("data/p[.-0]x.csv", "data/p0x.csv"))
	require.False(t, matchDataSourceGlob("data/p[.-0]x.csv", "data/p/x.csv"))
	require.True(t, matchDataSourceGlob("data/p[0-9]x.csv", "data/p0x.csv"))
	require.True(t, matchDataSourceGlob("data/*.csv", "data/a.csv"))
	require.False(t, matchDataSourceGlob("data/*.csv", "data/sub/a.csv"))
	require.True(t, matchDataSourceGlob("*.csv", "a.csv"))
	// a '/' inside a class is not a path separator.
	require.True(t, matchDataSourceGlob("data/[a/b]x.csv", "data/ax.csv"))
	require.False(t, matchDataSourceGlob("data/[a/b]x.csv", "data//x.csv"))
	require.False(t, matchDataSourceGlob("data/[a/b]x.csv", "data/a/x.csv"))
	require.False(t, matchDataSourceGlob("data/[^a]x.csv", "data/p/x.csv"))
	require.True(t, matchDataSourceGlob(`data/[\]/]x.csv`, "data/]x.csv"))
	require.True(t, matchDataSourceGlob("data/sub/*.csv", "data/sub/a.csv"))
}
