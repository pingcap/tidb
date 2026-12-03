// Copyright 2015 PingCAP, Inc.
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

package ddl

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/jobsubmit"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/testargsv1"
	distsqlctx "github.com/pingcap/tidb/pkg/distsql/context"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
	"github.com/pingcap/tidb/pkg/util/generic"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestJobStepStateRestore(t *testing.T) {
	job := &model.Job{
		SchemaState: model.StateWriteReorganization,
		BinlogInfo:  &model.HistoryInfo{SchemaVersion: 1},
		ResumeReason: &model.JobResumeReason{
			Type: model.JobResumeReasonKVDiskFull,
		},
		MultiSchemaInfo: &model.MultiSchemaInfo{SubJobs: []*model.SubJob{{
			Type: model.ActionAddColumn, State: model.JobStateRunning, SchemaState: model.StateWriteReorganization,
		}}},
		ReorgMeta: &model.DDLReorgMeta{},
	}
	restoreAll, _ := snapshotJobStepState(job)
	job.SchemaState = model.StatePublic
	job.BinlogInfo.SchemaVersion = 2
	job.BinlogInfo.TableInfo = &model.TableInfo{ID: 99}
	job.ResumeReason = nil
	job.LastSchemaVersion = 2
	job.MultiSchemaInfo.SubJobs[0].State = model.JobStateDone
	job.MultiSchemaInfo.SubJobs[0].SchemaState = model.StatePublic
	job.State = model.JobStateCancelling
	job.Error = toTError(dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("retry"))
	job.ErrorCount = 1
	job.ReorgMeta.UseCloudStorage = true
	restoreAll(job.Error)
	require.Equal(t, model.StateWriteReorganization, job.SchemaState)
	require.EqualValues(t, 1, job.BinlogInfo.SchemaVersion)
	require.Nil(t, job.BinlogInfo.TableInfo)
	require.True(t, job.HasResumeReason(model.JobResumeReasonKVDiskFull))
	require.Zero(t, job.LastSchemaVersion)
	require.Equal(t, model.JobStateRunning, job.MultiSchemaInfo.SubJobs[0].State)
	require.Equal(t, model.StateWriteReorganization, job.MultiSchemaInfo.SubJobs[0].SchemaState)
	require.Equal(t, model.JobStateCancelling, job.State)
	require.ErrorContains(t, job.Error, "retry")
	require.EqualValues(t, 1, job.ErrorCount)
	require.True(t, job.ReorgMeta.UseCloudStorage)
}

func TestDiagnosticModeDisallowsSwitchMDL(t *testing.T) {
	t.Cleanup(diagnosticmode.SetForTest(true))

	d := &ddl{}
	require.ErrorIs(t, d.SwitchMDL(true), diagnosticmode.ErrDDLNotAllowed)
}

// DDLForTest exports for testing.
type DDLForTest interface {
	NewReorgCtx(jobID int64, rowCount int64) *reorgCtx
	GetReorgCtx(jobID int64) *reorgCtx
	RemoveReorgCtx(id int64)
}

// NewReorgCtx exports for testing.
func (d *ddl) NewReorgCtx(jobID int64, rowCount int64) *reorgCtx {
	return d.newReorgCtx(jobID, rowCount)
}

// GetReorgCtx exports for testing.
func (d *ddl) GetReorgCtx(jobID int64) *reorgCtx {
	return d.getReorgCtx(jobID)
}

// RemoveReorgCtx exports for testing.
func (d *ddl) RemoveReorgCtx(id int64) {
	d.removeReorgCtx(id)
}

type ddlJobRUReport struct {
	resourceGroupName string
	tikvRUV2          float64
	tidbRUV2          float64
	tiflashRUV2       float64
}

type ddlJobRUReporter struct {
	reports []ddlJobRUReport
	panic   bool
}

func (*ddlJobRUReporter) ReportConsumption(string, *rmpb.Consumption) {}

func (r *ddlJobRUReporter) ReportRUV2Consumption(
	resourceGroupName string,
	tikvRUV2, tidbRUV2, tiflashRUV2 float64,
) {
	if r.panic {
		panic("reporter panic")
	}
	r.reports = append(r.reports, ddlJobRUReport{
		resourceGroupName: resourceGroupName,
		tikvRUV2:          tikvRUV2,
		tidbRUV2:          tidbRUV2,
		tiflashRUV2:       tiflashRUV2,
	})
}

type ddlJobRUReportingContext struct {
	*mock.Context
	dctx *distsqlctx.DistSQLContext
}

func (c *ddlJobRUReportingContext) GetDistSQLCtx() *distsqlctx.DistSQLContext {
	return c.dctx
}

func TestAccountJobRU(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.RUV2.DDLWeights.TxnKVBytes = 2
	})

	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	sessCtx := mock.NewContext()
	sessCtx.Store = store
	w := worker{tp: generalWorker, sess: sess.NewSession(sessCtx)}

	require.NoError(t, w.sess.Begin(context.Background()))
	discardedTxn, err := w.sess.Txn()
	require.NoError(t, err)
	require.NoError(t, discardedTxn.Set(kv.Key("discarded-key"), []byte("discarded-payload-is-longer")))
	discardedSize := discardedTxn.Size()
	w.sess.Rollback()

	require.NoError(t, w.sess.Begin(context.Background()))
	t.Cleanup(w.sess.Rollback)
	activeTxn, err := w.sess.Txn()
	require.NoError(t, err)
	require.NoError(t, activeTxn.Set(kv.Key("active"), []byte("value")))
	require.NotEqual(t, discardedSize, activeTxn.Size())

	job := &model.Job{RU: 7}
	require.NoError(t, w.accountJobRU(job))
	expectedRU := float64(7)
	if kerneltype.IsNextGen() {
		expectedRU += 2 * float64(activeTxn.Size())
	}
	require.Equal(t, expectedRU, job.RU)

	accountedRU := job.RU
	w.tp = addIdxWorker
	require.NoError(t, w.accountJobRU(job))
	if kerneltype.IsNextGen() {
		accountedRU += 2 * float64(activeTxn.Size())
	}
	require.Equal(t, accountedRU, job.RU)

	w.tp = backgroundWorker
	require.NoError(t, w.accountJobRU(job))
	if kerneltype.IsNextGen() {
		accountedRU += 2 * float64(activeTxn.Size())
	}
	require.Equal(t, accountedRU, job.RU)

	t.Run("reports through the DDL session resource group", func(t *testing.T) {
		reporter := &ddlJobRUReporter{}
		sessCtx := &ddlJobRUReportingContext{
			Context: mock.NewContext(),
			dctx: &distsqlctx.DistSQLContext{
				ResourceGroupName:     resourcegroup.DefaultResourceGroupName,
				RUConsumptionReporter: reporter,
			},
		}
		w := worker{sess: sess.NewSession(sessCtx)}

		w.reportJobRUConsumption(&model.Job{RU: 42})

		require.Equal(t, []ddlJobRUReport{{
			resourceGroupName: resourcegroup.DefaultResourceGroupName,
			tikvRUV2:          42,
			tidbRUV2:          0,
			tiflashRUV2:       0,
		}}, reporter.reports)
	})

	t.Run("reports reorganization jobs through the persisted resource group", func(t *testing.T) {
		reporter := &ddlJobRUReporter{}
		sessCtx := &ddlJobRUReportingContext{
			Context: mock.NewContext(),
			dctx: &distsqlctx.DistSQLContext{
				ResourceGroupName:     resourcegroup.DefaultResourceGroupName,
				RUConsumptionReporter: reporter,
			},
		}
		w := worker{sess: sess.NewSession(sessCtx)}

		w.reportJobRUConsumption(&model.Job{
			RU: 42,
			ReorgMeta: &model.DDLReorgMeta{
				ResourceGroupName: "non-default-group",
			},
		})

		require.Equal(t, []ddlJobRUReport{{
			resourceGroupName: "non-default-group",
			tikvRUV2:          42,
			tidbRUV2:          0,
			tiflashRUV2:       0,
		}}, reporter.reports)
	})

	t.Run("skips invalid reporting contexts", func(t *testing.T) {
		reporter := &ddlJobRUReporter{}
		sessCtx := &ddlJobRUReportingContext{
			Context: mock.NewContext(),
			dctx: &distsqlctx.DistSQLContext{
				RUConsumptionReporter: reporter,
			},
		}
		w := worker{sess: sess.NewSession(sessCtx)}

		w.reportJobRUConsumption(&model.Job{RU: 42})
		sessCtx.dctx = nil
		w.reportJobRUConsumption(&model.Job{RU: 42})

		require.Empty(t, reporter.reports)
	})

	t.Run("propagates reporter panics", func(t *testing.T) {
		reporter := &ddlJobRUReporter{panic: true}
		sessCtx := &ddlJobRUReportingContext{
			Context: mock.NewContext(),
			dctx: &distsqlctx.DistSQLContext{
				ResourceGroupName:     resourcegroup.DefaultResourceGroupName,
				RUConsumptionReporter: reporter,
			},
		}
		w := worker{sess: sess.NewSession(sessCtx)}

		require.Panics(t, func() {
			w.reportJobRUConsumption(&model.Job{RU: 42})
		})
	})
}

func NewJobSubmitterForTest() *JobSubmitter {
	syncMap := generic.NewSyncMap[int64, chan struct{}](8)
	return &JobSubmitter{
		ddlJobDoneChMap: &syncMap,
	}
}

// PruneStorageClassTransitionHistoryForTest exposes history pruning to external tests.
func PruneStorageClassTransitionHistoryForTest(ctx context.Context, se *sess.Session) error {
	return pruneStorageClassTransitionHistory(ctx, se)
}

// PollStorageClassTransitionsForTest runs one owner polling iteration.
func PollStorageClassTransitionsForTest(ctx context.Context, d DDL, se *sess.Session) (bool, error) {
	dd, ok := d.(*ddl)
	if !ok {
		return false, fmt.Errorf("unexpected DDL implementation %T", d)
	}
	return dd.storageClassTransitionManager.poll(ctx, se, false)
}

// ReconcileStorageClassTransitionTopologyForTest exposes topology reconciliation to external tests.
func ReconcileStorageClassTransitionTopologyForTest(
	ctx context.Context,
	se *sess.Session,
	tblInfo *model.TableInfo,
) error {
	operations, err := loadRunningStorageClassTransitionsForTable(ctx, se, tblInfo.ID)
	if err != nil {
		return err
	}
	if len(operations) != 1 {
		return fmt.Errorf("expected one running storage class transition, got %d", len(operations))
	}
	return reconcileStorageClassTransitionTopology(ctx, se, nil, tblInfo, operations[0], operations[0].schemaVersion)
}

func (s *JobSubmitter) DDLJobDoneChMap() *generic.SyncMap[int64, chan struct{}] {
	return s.ddlJobDoneChMap
}

// GenGIDAndInsertJobsWithRetry generates job related global ID and inserts DDL jobs to the DDL job
// table with retry. job id allocation and job insertion are in the same transaction,
// as we want to make sure DDL jobs are inserted in id order, then we can query from
// a min job ID when scheduling DDL jobs to mitigate https://github.com/pingcap/tidb/issues/52905.
// so this function has side effect, it will set table/db/job id of 'jobs'.
func (s *JobSubmitter) GenGIDAndInsertJobsWithRetry(ctx context.Context, ddlSe *sess.Session, jobWs []*JobWrapper) error {
	return jobsubmit.GenGIDAndInsertJobsWithRetry(ctx, ddlSe, jobWrappersToSpecs(jobWs), s.registerJobDoneChannels)
}

func TestGetIntervalFromPolicy(t *testing.T) {
	policy := []time.Duration{
		1 * time.Second,
		2 * time.Second,
	}
	var (
		val     time.Duration
		changed bool
	)

	val, changed = getIntervalFromPolicy(policy, 0)
	require.Equal(t, val, 1*time.Second)
	require.True(t, changed)

	val, changed = getIntervalFromPolicy(policy, 1)
	require.Equal(t, val, 2*time.Second)
	require.True(t, changed)

	val, changed = getIntervalFromPolicy(policy, 2)
	require.Equal(t, val, 2*time.Second)
	require.False(t, changed)

	val, changed = getIntervalFromPolicy(policy, 3)
	require.Equal(t, val, 2*time.Second)
	require.False(t, changed)
}

func colDefStrToColInfo(t *testing.T, str string, ctx *metabuild.Context) *model.ColumnInfo {
	sqlA := "alter table t modify column a " + str
	stmt, err := parser.New().ParseOneStmt(sqlA, "", "")
	require.NoError(t, err)
	colDef := stmt.(*ast.AlterTableStmt).Specs[0].NewColumns[0]
	chs, coll := charset.GetDefaultCharsetAndCollate()
	col, _, err := buildColumnAndConstraint(ctx, 0, colDef, nil, chs, coll)
	require.NoError(t, err)
	return col.ToInfo()
}

func TestModifyColumn(t *testing.T) {
	ctx := NewMetaBuildContextWithSctx(mock.NewContext())
	tests := []struct {
		origin string
		to     string
		err    error
	}{
		{"int", "bigint", nil},
		{"int", "int unsigned", nil},
		{"varchar(10)", "text", nil},
		{"varbinary(10)", "blob", nil},
		{"text", "blob", nil},
		{"varchar(10)", "varchar(8)", nil},
		{"varchar(10)", "varchar(11)", nil},
		{"varchar(10) character set utf8 collate utf8_bin", "varchar(10) character set utf8", nil},
		{"decimal(2,1)", "decimal(3,2)", nil},
		{"decimal(2,1)", "decimal(2,2)", nil},
		{"decimal(2,1)", "decimal(2,1)", nil},
		{"decimal(2,1)", "int", nil},
		{"decimal", "int", nil},
		{"decimal(2,1)", "bigint", nil},
		{"int", "varchar(10) character set gbk", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from binary to gbk")},
		{"varchar(10) character set gbk", "int", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from gbk to binary")},
		{"varchar(10) character set gbk", "varchar(10) character set utf8", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from gbk to utf8")},
		{"varchar(10) character set gbk", "char(10) character set utf8", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from gbk to utf8")},
		{"varchar(10) character set utf8", "char(10) character set gbk", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from utf8 to gbk")},
		{"varchar(10) character set utf8", "varchar(10) character set gbk", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("charset from utf8 to gbk")},
		{"varchar(10) character set gbk collate gbk_bin", "varchar(10) character set gbk collate gbk_chinese_ci", dbterror.ErrUnsupportedModifyCharset.GenWithStackByArgs("change collate from gbk_bin to gbk_chinese_ci")},
		{"varchar(10) character set gbk", "varchar(255) character set gbk", nil},
		{"binary(4)", "char(10)", nil},
		{"varchar(10)", "varchar(10) character set ascii", nil},
		{"varchar(10)", "varchar(8) character set ascii", nil},
		{"char(4) character set utf8mb4", "varchar(10) character set ascii", nil},
		{"date", "bit(8)", dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("change from original type date to bit(8) is currently unsupported yet")},
	}
	for _, tt := range tests {
		colA := colDefStrToColInfo(t, tt.origin, ctx)
		colB := colDefStrToColInfo(t, tt.to, ctx)
		tbl := &model.TableInfo{Columns: []*model.ColumnInfo{colA}}
		_, err := analyzeModifyColumn(tbl, colA, colB)
		if err == nil {
			require.NoErrorf(t, tt.err, "origin:%v, to:%v", tt.origin, tt.to)
		} else {
			require.EqualError(t, err, tt.err.Error())
		}
	}

	t.Run("primaryKeyAndIndexedCollation", func(t *testing.T) {
		newIndexedTable := func(col *model.ColumnInfo) *model.TableInfo {
			col.ID = 1
			col.Offset = 0
			return &model.TableInfo{
				Columns: []*model.ColumnInfo{col},
				Indices: []*model.IndexInfo{{
					ID:      1,
					Name:    ast.NewCIStr("idx_a"),
					Columns: []*model.IndexColumn{{Name: col.Name, Offset: 0, Length: -1}},
				}},
			}
		}

		pkOld := colDefStrToColInfo(t, "int", ctx)
		pkOld.AddFlag(mysql.PriKeyFlag)
		pkNew := colDefStrToColInfo(t, "tinyint", ctx)
		_, err := analyzeModifyColumn(newIndexedTable(pkOld), pkOld, pkNew)
		require.EqualError(t, err, "[ddl:8200]Unsupported modify column: this column has primary key flag")

		pkCharsetOld := colDefStrToColInfo(t, "varchar(10) character set utf8mb4", ctx)
		pkCharsetOld.AddFlag(mysql.PriKeyFlag)
		pkCharsetNew := colDefStrToColInfo(t, "varchar(10) character set ascii", ctx)
		_, err = analyzeModifyColumn(newIndexedTable(pkCharsetOld), pkCharsetOld, pkCharsetNew)
		require.EqualError(t, err, "[ddl:8200]Unsupported modify column: this column has primary key flag")

		pkCollateOld := colDefStrToColInfo(t, "varchar(10) collate utf8_bin", ctx)
		pkCollateOld.AddFlag(mysql.PriKeyFlag)
		pkCollateNew := colDefStrToColInfo(t, "varchar(10) collate utf8_general_ci", ctx)
		_, err = analyzeModifyColumn(newIndexedTable(pkCollateOld), pkCollateOld, pkCollateNew)
		require.EqualError(t, err, "[ddl:8200]Unsupported modify column: this column has primary key flag")

		idxOld := colDefStrToColInfo(t, "varchar(10) collate utf8_bin", ctx)
		idxNew := colDefStrToColInfo(t, "varchar(10) collate utf8_general_ci", ctx)
		idxTbl := newIndexedTable(idxOld)
		change, err := analyzeModifyColumn(idxTbl, idxOld, idxNew)
		require.NoError(t, err)
		require.Equal(t, model.ModifyTypeIndexReorg, change)
		resolved, err := resolveModifyColumnType(idxTbl, idxOld, idxNew, model.ModifyTypeNone, mysql.ModeStrictAllTables)
		require.NoError(t, err)
		require.Equal(t, model.ModifyTypeReorg, resolved)

		textOld := colDefStrToColInfo(t, "text collate utf8_bin", ctx)
		textNew := colDefStrToColInfo(t, "text collate utf8_general_ci", ctx)
		change, err = analyzeModifyColumn(newIndexedTable(textOld), textOld, textNew)
		require.NoError(t, err)
		require.Equal(t, model.ModifyTypeReorg, change)

		reorgOld := colDefStrToColInfo(t, "char(20) collate utf8mb4_bin", ctx)
		reorgNew := colDefStrToColInfo(t, "varchar(10) collate utf8_unicode_ci", ctx)
		_, err = analyzeModifyColumn(newIndexedTable(reorgOld), reorgOld, reorgNew)
		require.NoError(t, err)

		origNewCollate := collate.NewCollationEnabled()
		t.Cleanup(func() { collate.SetNewCollationEnabledForTest(origNewCollate) })

		collate.SetNewCollationEnabledForTest(false)
		oldCollatePKOld := colDefStrToColInfo(t, "char(4) character set utf8", ctx)
		oldCollatePKOld.AddFlag(mysql.PriKeyFlag)
		oldCollatePKNew := colDefStrToColInfo(t, "varchar(8) character set utf8", ctx)
		change, err = analyzeModifyColumn(newIndexedTable(oldCollatePKOld), oldCollatePKOld, oldCollatePKNew)
		require.NoError(t, err)
		require.Equal(t, model.ModifyTypeNoReorg, change)

		collate.SetNewCollationEnabledForTest(true)
		newCollateBinPKOld := colDefStrToColInfo(t, "char(4) character set utf8 collate utf8_bin", ctx)
		newCollateBinPKOld.AddFlag(mysql.PriKeyFlag)
		newCollateBinPKNew := colDefStrToColInfo(t, "varchar(8) character set utf8 collate utf8_bin", ctx)
		_, err = analyzeModifyColumn(newIndexedTable(newCollateBinPKOld), newCollateBinPKOld, newCollateBinPKNew)
		require.EqualError(t, err, "[ddl:8200]Unsupported modify column: this column has primary key flag")

		newCollateCIPKOld := colDefStrToColInfo(t, "char(4) character set utf8 collate utf8_general_ci", ctx)
		newCollateCIPKOld.AddFlag(mysql.PriKeyFlag)
		newCollateCIPKNew := colDefStrToColInfo(t, "varchar(8) character set utf8 collate utf8_general_ci", ctx)
		change, err = analyzeModifyColumn(newIndexedTable(newCollateCIPKOld), newCollateCIPKOld, newCollateCIPKNew)
		require.NoError(t, err)
		require.Equal(t, model.ModifyTypeNoReorg, change)
	})

	t.Run("resolveModifyColumnType", func(t *testing.T) {
		newTable := func(col *model.ColumnInfo, hasIndex, partitioned, hasTiFlash bool) *model.TableInfo {
			col.ID = 1
			col.Offset = 0
			tbl := &model.TableInfo{Columns: []*model.ColumnInfo{col}}
			if hasIndex {
				tbl.Indices = []*model.IndexInfo{{
					ID:      1,
					Name:    ast.NewCIStr("idx_a"),
					Columns: []*model.IndexColumn{{Name: col.Name, Offset: 0, Length: -1}},
				}}
			}
			if partitioned {
				tbl.Partition = &model.PartitionInfo{}
			}
			if hasTiFlash {
				tbl.TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1}
			}
			return tbl
		}

		for _, tc := range []struct {
			name        string
			origin      string
			to          string
			hasIndex    bool
			partitioned bool
			hasTiFlash  bool
			storedType  model.ModifyColumnType
			sqlMode     mysql.SQLMode
			wantInitial model.ModifyColumnType
			wantPostPre model.ModifyColumnType
		}{
			{
				name:        "intWidening",
				origin:      "int",
				to:          "bigint",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeNoReorg,
			},
			{
				name:        "intWideningNullToNotNull",
				origin:      "int",
				to:          "bigint not null",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeNoReorgWithCheck,
			},
			{
				name:        "intNarrowStrict",
				origin:      "bigint",
				to:          "int",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeNoReorgWithCheck,
			},
			{
				name:        "intNarrowNonStrict",
				origin:      "bigint",
				to:          "int",
				sqlMode:     mysql.ModeNone,
				wantInitial: model.ModifyTypeReorg,
			},
			{
				name:        "intNarrowLegacyTypeNull",
				origin:      "bigint",
				to:          "int",
				storedType:  model.ModifyColumnType(mysql.TypeNull),
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeReorg,
			},
			{
				name:        "intNarrowPartitioned",
				origin:      "bigint",
				to:          "int",
				partitioned: true,
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeReorg,
			},
			{
				name:        "intNarrowTiFlash",
				origin:      "bigint",
				to:          "int",
				hasTiFlash:  true,
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeReorg,
			},
			{
				name:        "intSignToggleStatsFallback",
				origin:      "int",
				to:          "int unsigned",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeReorg,
			},
			{
				name:        "varcharToCharPrecheckNoIndex",
				origin:      "varchar(20) collate utf8mb4_bin",
				to:          "char(10) collate utf8mb4_bin",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypePrecheck,
				wantPostPre: model.ModifyTypeNoReorgWithCheck,
			},
			{
				name:        "varcharToCharPrecheckIndexedBin",
				origin:      "varchar(20) collate utf8mb4_bin",
				to:          "char(10) collate utf8mb4_bin",
				hasIndex:    true,
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypePrecheck,
				wantPostPre: model.ModifyTypeIndexReorg,
			},
			{
				name:        "charToVarcharNoIndex",
				origin:      "char(10) collate utf8mb4_bin",
				to:          "varchar(20) collate utf8mb4_bin",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeNoReorg,
			},
			{
				name:        "charToVarcharIndexedBin",
				origin:      "char(10) collate utf8mb4_bin",
				to:          "varchar(20) collate utf8mb4_bin",
				hasIndex:    true,
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeIndexReorg,
			},
			{
				name:        "binaryWideningReorg",
				origin:      "binary(4)",
				to:          "binary(8)",
				sqlMode:     mysql.ModeStrictAllTables,
				wantInitial: model.ModifyTypeReorg,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oldCol := colDefStrToColInfo(t, tc.origin, ctx)
				newCol := colDefStrToColInfo(t, tc.to, ctx)
				tbl := newTable(oldCol, tc.hasIndex, tc.partitioned, tc.hasTiFlash)
				got, err := resolveModifyColumnType(tbl, oldCol, newCol, tc.storedType, tc.sqlMode)
				require.NoError(t, err)
				require.Equal(t, tc.wantInitial, got)
				if tc.wantPostPre != model.ModifyTypeNone {
					post := resolveModifyColumnTypeAfterPrecheck(tbl, oldCol, newCol, got, tc.sqlMode)
					require.Equal(t, tc.wantPostPre, post)
				}
			})
		}
	})
}

func TestProcessModifyColumnOptionsGenerated(t *testing.T) {
	sctx := mock.NewContext()
	require.NoError(t, sctx.GetSessionVars().SetSystemVar(vardef.DefaultWeekFormat, "3"))

	// Test that ProcessModifyColumnOptions sets RestoreWithoutSchemaName | RestoreWithoutTableName
	// when restoring generated column expressions, so table-qualified column references are stripped.
	// This covers the same behavior as create_table.go, add_column.go, etc.
	testCases := []struct {
		alterTableSQL  string
		colName        string
		expectedExpr   string
		expectedStored bool
	}{
		{
			alterTableSQL:  "ALTER TABLE t MODIFY COLUMN b INT GENERATED ALWAYS AS (t.a + 1) STORED",
			colName:        "b",
			expectedExpr:   "`a` + 1",
			expectedStored: true,
		},
		{
			alterTableSQL:  "ALTER TABLE t MODIFY COLUMN c VARCHAR(100) GENERATED ALWAYS AS (LOWER(t.a)) STORED",
			colName:        "c",
			expectedExpr:   "lower(`a`)",
			expectedStored: true,
		},
		{
			alterTableSQL:  "ALTER TABLE t MODIFY COLUMN d INT GENERATED ALWAYS AS (t.a * t.b) VIRTUAL",
			colName:        "d",
			expectedExpr:   "`a` * `b`",
			expectedStored: false,
		},
		{
			alterTableSQL:  "ALTER TABLE t MODIFY COLUMN w INT GENERATED ALWAYS AS (WEEK(t.a)) VIRTUAL",
			colName:        "w",
			expectedExpr:   "week(`a`, 3)",
			expectedStored: false,
		},
	}

	for _, tc := range testCases {
		stmt, err := parser.New().ParseOneStmt(tc.alterTableSQL, "", "")
		require.NoError(t, err)
		alterStmt := stmt.(*ast.AlterTableStmt)
		options := alterStmt.Specs[0].NewColumns[0].Options

		col := &table.Column{
			ColumnInfo: &model.ColumnInfo{
				Name: ast.NewCIStr(tc.colName),
			},
		}

		err = ProcessModifyColumnOptions(sctx, col, options)
		require.NoError(t, err)
		require.Equal(t, tc.expectedExpr, col.GeneratedExprString, "generated expr string mismatch for %q", tc.alterTableSQL)
		require.Equal(t, tc.expectedStored, col.GeneratedStored)
		require.NotNil(t, col.GeneratedExpr)

		var restored strings.Builder
		restoreFlags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase | format.RestoreNameBackQuotes |
			format.RestoreSpacesAroundBinaryOperation | format.RestoreWithoutSchemaName | format.RestoreWithoutTableName
		require.NoError(t, col.GeneratedExpr.Internal().Restore(format.NewRestoreCtx(restoreFlags, &restored)))
		require.Equal(t, col.GeneratedExprString, restored.String())
	}
}

func TestNormalizeGeneratedColumnWeekMode(t *testing.T) {
	parseExpr := func(t *testing.T, sql string) ast.ExprNode {
		t.Helper()
		expr, err := generatedexpr.ParseExpression(sql)
		require.NoError(t, err)
		return expr
	}
	restoreExpr := func(t *testing.T, expr ast.ExprNode) string {
		t.Helper()
		var restored strings.Builder
		flags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase | format.RestoreNameBackQuotes |
			format.RestoreSpacesAroundBinaryOperation
		require.NoError(t, expr.Restore(format.NewRestoreCtx(flags, &restored)))
		return restored.String()
	}

	t.Run("ReusedASTAndIdempotence", func(t *testing.T) {
		expr := parseExpr(t, "week(d)")
		for _, mode := range []string{"0", "3"} {
			ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode(mode))
			normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
			require.NoError(t, err)
			require.NotSame(t, expr, normalized)
			require.Equal(t, "week(`d`, "+mode+")", restoreExpr(t, normalized))
			require.Len(t, expr.(*ast.FuncCallExpr).Args, 1)
			require.Equal(t, "week(`d`)", restoreExpr(t, expr))

			otherCtx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("7"))
			again, err := normalizeGeneratedColumnWeekMode(otherCtx, normalized)
			require.NoError(t, err)
			require.Same(t, normalized, again)
			require.Equal(t, "week(`d`, "+mode+")", restoreExpr(t, again))
		}
	})

	for _, tc := range []struct {
		name      string
		mode      string
		expr      string
		expected  string
		unchanged bool
	}{
		{name: "EmptyMode", expr: "week(d)", expected: "week(`d`, 0)"},
		{name: "NestedOmitted", mode: "3", expr: "abs(week(d)) + week(d)", expected: "abs(week(`d`, 3)) + week(`d`, 3)"},
		{name: "ExplicitOuterMode", mode: "3", expr: "week(d,week(d))", expected: "week(`d`, week(`d`, 3))"},
		{
			name:     "MixedExplicitModes",
			mode:     "3",
			expr:     "week(d) + week(d,null) + week(d,m) + week(d,abs(m)) + week(d,0)",
			expected: "week(`d`, 3) + week(`d`, null) + week(`d`, `m`) + week(`d`, abs(`m`)) + week(`d`, 0)",
		},
		{
			name:      "ExplicitModes",
			mode:      "invalid",
			expr:      "week(d,0) + week(d,3) + week(d,null) + week(d,m) + week(d,abs(m))",
			expected:  "week(`d`, 0) + week(`d`, 3) + week(`d`, null) + week(`d`, `m`) + week(`d`, abs(`m`))",
			unchanged: true,
		},
		{name: "NoWeek", mode: "invalid", expr: "abs(m)", expected: "abs(`m`)", unchanged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr := parseExpr(t, tc.expr)
			before := restoreExpr(t, expr)
			ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode(tc.mode))
			normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
			require.NoError(t, err)
			require.Equal(t, tc.expected, restoreExpr(t, normalized))
			require.Equal(t, before, restoreExpr(t, expr))
			if tc.unchanged {
				require.Same(t, expr, normalized)
			}
		})
	}

	t.Run("QualificationsAndLiteral", func(t *testing.T) {
		expr := parseExpr(t, `concat('it''s\\path', week(db.t.d))`)
		before := restoreExpr(t, expr)
		ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("3"))
		normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
		require.NoError(t, err)
		args := normalized.(*ast.FuncCallExpr).Args
		require.Equal(t, `it's\path`, args[0].(ast.ValueExpr).GetString())
		require.Equal(t, "week(`db`.`t`.`d`, 3)", restoreExpr(t, args[1]))
		require.Equal(t, before, restoreExpr(t, expr))
	})

	t.Run("InvalidMode", func(t *testing.T) {
		ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("invalid"))
		expr := parseExpr(t, "week(d)")
		_, err := normalizeGeneratedColumnWeekMode(ctx, expr)
		require.EqualError(t, err, types.ErrInvalidWeekModeFormat.GenWithStackByArgs("invalid").Error())
		require.Equal(t, "week(`d`)", restoreExpr(t, expr))

		normalized, err := normalizeGeneratedColumnWeekMode(ctx, nil)
		require.NoError(t, err)
		require.Nil(t, normalized)
	})

	t.Run("LiteralTypes", func(t *testing.T) {
		stmt, err := parser.New().ParseOneStmt("select concat('A', week(d), _latin1'B', 'c')", "utf8mb4", "utf8mb4_general_ci")
		require.NoError(t, err)
		expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
		originalArgs := expr.(*ast.FuncCallExpr).Args
		ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("3"))
		normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
		require.NoError(t, err)
		normalizedArgs := normalized.(*ast.FuncCallExpr).Args
		for _, i := range []int{0, 2, 3} {
			require.NotSame(t, originalArgs[i], normalizedArgs[i])
			require.Equal(t, originalArgs[i].GetType(), normalizedArgs[i].GetType())
			normalizedArgs[i].GetType().SetCollate("binary")
			require.NotEqual(t, "binary", originalArgs[i].GetType().GetCollate())
		}
		require.Len(t, originalArgs[1].(*ast.FuncCallExpr).Args, 1)
	})

	t.Run("LiteralValues", func(t *testing.T) {
		expr := parseExpr(t, "concat(week(d), trim(leading null from 'x'), 1.25, x'41')")
		originalArgs := expr.(*ast.FuncCallExpr).Args
		ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("3"))
		normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
		require.NoError(t, err)
		normalizedArgs := normalized.(*ast.FuncCallExpr).Args
		// Restore omits this NULL, and parsing reconstructs it as an implicit space.
		trimArgs := normalizedArgs[1].(*ast.FuncCallExpr).Args
		require.Nil(t, trimArgs[1].(ast.ValueExpr).GetValue())
		require.Nil(t, originalArgs[1].(*ast.FuncCallExpr).Args[1].(ast.ValueExpr).GetValue())
		for _, i := range []int{2, 3} {
			require.Equal(t, originalArgs[i].GetType(), normalizedArgs[i].GetType())
			require.Equal(t, originalArgs[i].(ast.ValueExpr).GetValue(), normalizedArgs[i].(ast.ValueExpr).GetValue())
		}
		require.NotSame(t, originalArgs[2].(ast.ValueExpr).GetValue(), normalizedArgs[2].(ast.ValueExpr).GetValue())
		normalizedArgs[3].(ast.ValueExpr).GetValue().(types.BinaryLiteral)[0] = 'B'
		require.Equal(t, byte('A'), originalArgs[3].(ast.ValueExpr).GetValue().(types.BinaryLiteral)[0])
	})

	t.Run("CastTypes", func(t *testing.T) {
		stmt, err := parser.New().ParseOneStmt("select concat(week(d), cast('A' as char), convert('B', char), cast('C' as char character set latin1), convert('D', char character set ascii), binary 'E')", "utf8mb4", "utf8mb4_general_ci")
		require.NoError(t, err)
		expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
		originalArgs := expr.(*ast.FuncCallExpr).Args
		ctx := exprstatic.NewEvalContext(exprstatic.WithDefaultWeekFormatMode("3"))
		normalized, err := normalizeGeneratedColumnWeekMode(ctx, expr)
		require.NoError(t, err)
		normalizedArgs := normalized.(*ast.FuncCallExpr).Args
		for i := 1; i < len(originalArgs); i++ {
			original := originalArgs[i].(*ast.FuncCastExpr)
			cloned := normalizedArgs[i].(*ast.FuncCastExpr)
			require.Equal(t, original.Tp, cloned.Tp)
			require.Equal(t, original.FunctionType, cloned.FunctionType)
			require.Equal(t, original.ExplicitCharSet, cloned.ExplicitCharSet)
			require.NotSame(t, original.Tp, cloned.Tp)
			cloned.Tp.SetFlen(123)
			require.NotEqual(t, 123, original.Tp.GetFlen())
		}
		require.Len(t, originalArgs[0].(*ast.FuncCallExpr).Args, 1)
	})
}

func TestGeneratedColumnWeekModeQueryText(t *testing.T) {
	for _, sqlMode := range []mysql.SQLMode{mysql.ModeNone, mysql.ModeNoBackslashEscapes, mysql.ModeANSIQuotes} {
		for _, tc := range []struct{ original, replay string }{
			{"WEEK(d /* ) */)", "WEEK(d /* ) */, 3)"},
			{"week(d # )\n)", "week(d # )\n, 3)"},
			{"week(d -- )\n)", "week(d -- )\n, 3)"},
			{"week(if(')'=')', d, null))", "week(if(')'=')', d, null), 3)"},
			{"week(trim(both null from d))", "week(trim(both null from d), 3)"},
			{"week(date_add(d, interval week(d) day)) + week(d,0)", "week(date_add(d, interval week(d, 3) day), 3) + week(d,0)"},
			{"week(/*!50100 ( */ d) /*! ) */", "week(/*!50100 ( */ d) /*! , 3) */"},
			{"week(/*T![auto_rand] ( */ d) /*T! ) */", "week(/*T![auto_rand] ( */ d) /*T! , 3) */"},
			{"week(d /*T![unknown] ) */)", "week(d /*T![unknown] ) */, 3)"},
			{"week(d,0)", "week(d,0)"},
			{"week(d,0)) AS (week(d)", "week(d,0)) AS (week(d, 3)"},
		} {
			t.Run(fmt.Sprintf("%d/%s", sqlMode, tc.original), func(t *testing.T) {
				ctx := mock.NewContext()
				ctx.GetSessionVars().SQLMode = sqlMode
				require.NoError(t, ctx.GetSessionVars().SetSystemVar("default_week_format", "3"))
				require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBEnableStrictDoubleTypeCheck, "0"))
				require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBEnableWindowFunction, "0"))
				// Keep unrelated literal spelling, escaping and comments byte-for-byte.
				prefix := "CREATE TABLE t(d date, rank int, f double(10), w int AS ("
				suffix := "), tag varchar(20) default 'a\\\\b)' comment 'week(d)')"
				query := prefix + tc.original + suffix
				p := parser.New()
				p.SetSQLMode(sqlMode)
				p.SetParserConfig(ctx.GetSessionVars().BuildParserConfig())
				stmt, err := p.ParseOneStmt(query, "", "")
				require.NoError(t, err)
				info, err := BuildTableInfoWithStmt(NewMetaBuildContextWithSctx(ctx), stmt.(*ast.CreateTableStmt), "utf8mb4", "utf8mb4_bin", nil)
				require.NoError(t, err)
				// PREPARE retains the AST even if these settings change before EXECUTE.
				require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBEnableStrictDoubleTypeCheck, "1"))
				require.NoError(t, ctx.GetSessionVars().SetSystemVar(vardef.TiDBEnableWindowFunction, "1"))
				jobW := NewJobWrapperWithArgs(&model.Job{Type: model.ActionCreateTable, Query: query}, &model.CreateTableArgs{TableInfo: info}, false)
				require.NoError(t, rewriteGeneratedColumnWeekModeQuery(ctx, jobW))
				require.Equal(t, prefix+tc.replay+suffix, jobW.Query)
				_, err = p.ParseOneStmt(jobW.Query, "", "")
				require.NoError(t, err)
			})
		}
	}
	t.Run("prepared SQL mode drift retains existing history", func(t *testing.T) {
		ctx := mock.NewContext()
		ctx.GetSessionVars().SQLMode = mysql.ModeANSIQuotes
		query := `create table t(d date, tag varchar(20) default "text", w int as (week(d)))`
		p := parser.New()
		p.SetSQLMode(mysql.ModeANSIQuotes)
		_, err := p.ParseOneStmt(query, "", "")
		require.Error(t, err)
		jobW := NewJobWrapperWithArgs(&model.Job{Type: model.ActionAddColumn, Query: query}, &model.TableColumnArgs{
			Col: &model.ColumnInfo{Name: ast.NewCIStr("w"), GeneratedExprString: "week(`d`, 3)"},
		}, false)
		require.NoError(t, rewriteGeneratedColumnWeekModeQuery(ctx, jobW))
		require.Equal(t, query, jobW.Query)
	})
}

func TestCheckGeneratedColumnExprsAllowsRepair(t *testing.T) {
	sctx := mock.NewContext()
	ctx := NewMetaBuildContextWithSctx(sctx)
	stmt, err := parser.New().ParseOneStmt("create table t (c0 int, c1 int as (json_contains(c0, '1')) virtual)", "", "")
	require.NoError(t, err)
	tblInfo, err := BuildTableInfoWithStmt(ctx, stmt.(*ast.CreateTableStmt), "utf8mb4", "utf8mb4_bin", nil)
	require.NoError(t, err)

	stmt, err = parser.New().ParseOneStmt("alter table t modify column c1 int as (c0 + 1) virtual", "", "")
	require.NoError(t, err)
	expr := stmt.(*ast.AlterTableStmt).Specs[0].NewColumns[0].Options[0].Expr
	originalBuilder := expression.BuildSimpleExpr
	t.Cleanup(func() { expression.BuildSimpleExpr = originalBuilder })
	buildErr := fmt.Errorf("invalid generated expression")
	for _, tc := range []struct {
		name string
		err  error
	}{{"success", nil}, {"builder error", buildErr}} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContext()
			originalCtx := sctx.GetExprCtx().GetEvalCtx()
			originalCtx.AppendWarning(fmt.Errorf("existing warning"))
			originalCtx.AppendNote(fmt.Errorf("existing note"))
			originalWarnings := originalCtx.CopyWarnings(nil)
			var validationWarnings []contextutil.SQLWarn
			calls := 0
			// The planner cannot be imported into this package. Install a scoped
			// builder to verify that validation uses a flat schema even when an
			// existing generated expression cannot be rebuilt.
			expression.BuildSimpleExpr = func(ctx expression.BuildContext, node ast.ExprNode, opts ...expression.BuildOption) (expression.Expression, error) {
				calls++
				require.Same(t, expr, node)
				var options expression.BuildOptions
				for _, opt := range opts {
					opt(&options)
				}
				require.Same(t, tblInfo, options.SourceTable)
				require.Len(t, options.InputSchema.Columns, 2)
				for i, col := range options.InputSchema.Columns {
					require.Nil(t, col.VirtualExpr)
					require.Equal(t, &tblInfo.Columns[i].FieldType, col.RetType)
					require.Equal(t, tblInfo.Columns[i].Name, options.InputNames[i].ColName)
				}
				evalCtx := ctx.GetEvalCtx()
				typeCtx, originalTypeCtx := evalCtx.TypeCtx(), originalCtx.TypeCtx()
				errCtx, originalErrCtx := evalCtx.ErrCtx(), originalCtx.ErrCtx()
				require.Equal(t, originalTypeCtx.Flags(), typeCtx.Flags())
				require.Equal(t, originalErrCtx.LevelMap(), errCtx.LevelMap())
				require.Equal(t, originalCtx.SQLMode(), evalCtx.SQLMode())
				require.Equal(t, originalCtx.GetOptionalPropSet(), evalCtx.GetOptionalPropSet())
				evalCtx.AppendWarning(fmt.Errorf("direct warning"))
				evalCtx.AppendNote(fmt.Errorf("direct note"))
				typeCtx.AppendWarning(fmt.Errorf("type warning"))
				errCtx.AppendWarning(fmt.Errorf("error warning"))
				errCtx.AppendNote(fmt.Errorf("error note"))
				validationWarnings = evalCtx.CopyWarnings(nil)
				require.Equal(t, len(validationWarnings), evalCtx.WarningCount())
				return nil, tc.err
			}
			err := checkGeneratedColumnExprs(sctx.GetExprCtx(), ast.NewCIStr("test"), tblInfo, expr)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, calls)
			require.Equal(t, originalWarnings, originalCtx.CopyWarnings(nil))
			require.Len(t, validationWarnings, 5)
		})
	}
}

func TestFieldCase(t *testing.T) {
	var fields = []string{"field", "Field"}
	colObjects := make([]*model.ColumnInfo, len(fields))
	for i, name := range fields {
		colObjects[i] = &model.ColumnInfo{
			Name: ast.NewCIStr(name),
		}
	}
	err := checkDuplicateColumn(colObjects)
	require.EqualError(t, err, infoschema.ErrColumnExists.GenWithStackByArgs("Field").Error())
}

func TestIgnorableSpec(t *testing.T) {
	specs := []ast.AlterTableType{
		ast.AlterTableOption,
		ast.AlterTableAddColumns,
		ast.AlterTableAddConstraint,
		ast.AlterTableDropColumn,
		ast.AlterTableDropPrimaryKey,
		ast.AlterTableDropIndex,
		ast.AlterTableDropForeignKey,
		ast.AlterTableModifyColumn,
		ast.AlterTableChangeColumn,
		ast.AlterTableRenameTable,
		ast.AlterTableAlterColumn,
	}
	for _, spec := range specs {
		require.False(t, isIgnorableSpec(spec))
	}

	ignorableSpecs := []ast.AlterTableType{
		ast.AlterTableLock,
		ast.AlterTableAlgorithm,
	}
	for _, spec := range ignorableSpecs {
		require.True(t, isIgnorableSpec(spec))
	}
}

func TestError(t *testing.T) {
	kvErrs := []*terror.Error{
		dbterror.ErrDDLJobNotFound,
		dbterror.ErrCancelFinishedDDLJob,
		dbterror.ErrCannotCancelDDLJob,
	}
	for _, err := range kvErrs {
		code := terror.ToSQLError(err).Code
		require.NotEqual(t, mysql.ErrUnknown, code)
		require.Equal(t, uint16(err.Code()), code)
	}
}

func TestCheckDuplicateConstraint(t *testing.T) {
	constrNames := map[string]bool{}

	// Foreign Key
	err := checkDuplicateConstraint(constrNames, "f1", ast.ConstraintForeignKey)
	require.NoError(t, err)
	err = checkDuplicateConstraint(constrNames, "f1", ast.ConstraintForeignKey)
	require.EqualError(t, err, "[ddl:1826]Duplicate foreign key constraint name 'f1'")

	// Check constraint
	err = checkDuplicateConstraint(constrNames, "c1", ast.ConstraintCheck)
	require.NoError(t, err)
	err = checkDuplicateConstraint(constrNames, "c1", ast.ConstraintCheck)
	require.EqualError(t, err, "[ddl:3822]Duplicate check constraint name 'c1'.")

	// Unique contraints etc
	err = checkDuplicateConstraint(constrNames, "u1", ast.ConstraintUniq)
	require.NoError(t, err)
	err = checkDuplicateConstraint(constrNames, "u1", ast.ConstraintUniq)
	require.EqualError(t, err, "[ddl:1061]Duplicate key name 'u1'")
}

func TestGetTableDataKeyRanges(t *testing.T) {
	// case 1, empty flashbackIDs
	keyRanges := getTableDataKeyRanges([]int64{})
	require.Len(t, keyRanges, 1)
	require.Equal(t, keyRanges[0].StartKey, tablecodec.EncodeTablePrefix(0))
	require.Equal(t, keyRanges[0].EndKey, tablecodec.EncodeTablePrefix(metadef.MaxUserGlobalID))

	// case 2, insert a execluded table ID
	keyRanges = getTableDataKeyRanges([]int64{3})
	require.Len(t, keyRanges, 2)
	require.Equal(t, keyRanges[0].StartKey, tablecodec.EncodeTablePrefix(0))
	require.Equal(t, keyRanges[0].EndKey, tablecodec.EncodeTablePrefix(3))
	require.Equal(t, keyRanges[1].StartKey, tablecodec.EncodeTablePrefix(4))
	require.Equal(t, keyRanges[1].EndKey, tablecodec.EncodeTablePrefix(metadef.MaxUserGlobalID))

	// case 3, insert some execluded table ID
	keyRanges = getTableDataKeyRanges([]int64{3, 5, 9})
	require.Len(t, keyRanges, 4)
	require.Equal(t, keyRanges[0].StartKey, tablecodec.EncodeTablePrefix(0))
	require.Equal(t, keyRanges[0].EndKey, tablecodec.EncodeTablePrefix(3))
	require.Equal(t, keyRanges[1].StartKey, tablecodec.EncodeTablePrefix(4))
	require.Equal(t, keyRanges[1].EndKey, tablecodec.EncodeTablePrefix(5))
	require.Equal(t, keyRanges[2].StartKey, tablecodec.EncodeTablePrefix(6))
	require.Equal(t, keyRanges[2].EndKey, tablecodec.EncodeTablePrefix(9))
	require.Equal(t, keyRanges[3].StartKey, tablecodec.EncodeTablePrefix(10))
	require.Equal(t, keyRanges[3].EndKey, tablecodec.EncodeTablePrefix(metadef.MaxUserGlobalID))
}

func TestFindNextNonTouchedPartitionID(t *testing.T) {
	defs := func(ids ...int64) []model.PartitionDefinition {
		res := make([]model.PartitionDefinition, 0, len(ids))
		for _, id := range ids {
			res = append(res, model.PartitionDefinition{ID: id})
		}
		return res
	}
	// p2 and p3 are reorganized into new partitions, i.e. they are in
	// DroppingDefinitions, while p1, p4 and p5 are non-touched.
	pi := &model.PartitionInfo{
		Definitions:         defs(1, 2, 3, 4, 5),
		DroppingDefinitions: defs(2, 3),
	}
	for _, c := range []struct {
		curr int64
		next int64
	}{
		{1, 4},
		{2, 4},
		{3, 4},
		{4, 5},
		{5, 0},
	} {
		require.Equal(t, c.next, findNextNonTouchedPartitionID(c.curr, pi), "curr %d", c.curr)
	}
	// Not a partition of the table.
	require.Equal(t, int64(0), findNextNonTouchedPartitionID(6, pi))

	// No non-touched partitions left after p1.
	pi = &model.PartitionInfo{
		Definitions:         defs(1, 2, 3),
		DroppingDefinitions: defs(2, 3),
	}
	require.Equal(t, int64(0), findNextNonTouchedPartitionID(1, pi))
}

func TestMergeContinuousKeyRanges(t *testing.T) {
	cases := []struct {
		input  []keyRangeMayExclude
		expect []kv.KeyRange
	}{
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: true,
				},
			},
			[]kv.KeyRange{},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: false,
				},
			},
			[]kv.KeyRange{{StartKey: []byte{1}, EndKey: []byte{2}}},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: false,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{3}, EndKey: []byte{4}},
					exclude: false,
				},
			},
			[]kv.KeyRange{{StartKey: []byte{1}, EndKey: []byte{4}}},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: false,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{3}, EndKey: []byte{4}},
					exclude: true,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{5}, EndKey: []byte{6}},
					exclude: false,
				},
			},
			[]kv.KeyRange{
				{StartKey: []byte{1}, EndKey: []byte{2}},
				{StartKey: []byte{5}, EndKey: []byte{6}},
			},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: true,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{3}, EndKey: []byte{4}},
					exclude: true,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{5}, EndKey: []byte{6}},
					exclude: false,
				},
			},
			[]kv.KeyRange{{StartKey: []byte{5}, EndKey: []byte{6}}},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: false,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{3}, EndKey: []byte{4}},
					exclude: true,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{5}, EndKey: []byte{6}},
					exclude: true,
				},
			},
			[]kv.KeyRange{{StartKey: []byte{1}, EndKey: []byte{2}}},
		},
		{
			[]keyRangeMayExclude{
				{
					r:       kv.KeyRange{StartKey: []byte{1}, EndKey: []byte{2}},
					exclude: true,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{3}, EndKey: []byte{4}},
					exclude: false,
				},
				{
					r:       kv.KeyRange{StartKey: []byte{5}, EndKey: []byte{6}},
					exclude: true,
				},
			},
			[]kv.KeyRange{{StartKey: []byte{3}, EndKey: []byte{4}}},
		},
	}

	for i, ca := range cases {
		ranges := mergeContinuousKeyRanges(ca.input)
		require.Equal(t, ca.expect, ranges, "case %d", i)
	}
}

func TestDetectAndUpdateClassicCompatibility(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	d := &ddl{ddlCtx: &ddlCtx{ctx: ctx, store: store}}

	originalJobVersion := model.GetJobVerInUse()
	originalGlobalIndexV1 := model.GetGlobalIndexV1Supported()
	originalDisabled := vardef.IsLegacyECDSASessionTokenDisabled()
	t.Cleanup(func() {
		model.SetJobVerInUse(originalJobVersion)
		model.SetGlobalIndexV1Supported(originalGlobalIndexV1)
		vardef.SetLegacyECDSASessionTokenDisabled(originalDisabled)
	})
	reset := func() {
		model.SetJobVerInUse(model.JobVersion1)
		model.SetGlobalIndexV1Supported(false)
		vardef.SetLegacyECDSASessionTokenDisabled(kerneltype.IsNextGen())
	}
	// other ut in the same address space might change it
	reset()
	require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
	require.False(t, model.GetGlobalIndexV1Supported())

	t.Run("in ut", func(t *testing.T) {
		reset()
		d.detectAndUpdateClassicCompatibility()
		if testargsv1.ForceV1 {
			require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
		} else {
			require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
		}
		require.True(t, model.GetGlobalIndexV1Supported())
	})

	d.etcdCli = &clientv3.Client{}
	mockGetAllServerInfo := func(t *testing.T, versions ...string) {
		serverInfos := make(map[string]*serverinfo.ServerInfo, len(versions))
		for i, v := range versions {
			serverInfos[fmt.Sprintf("node%d", i)] = &serverinfo.ServerInfo{
				StaticInfo: serverinfo.StaticInfo{
					VersionInfo: serverinfo.VersionInfo{Version: v},
				}}
		}
		bytes, err := json.Marshal(serverInfos)
		require.NoError(t, err)
		inTerms := fmt.Sprintf("return(`%s`)", string(bytes))
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", inTerms)
	}

	t.Run("all support v2 and global index v1", func(t *testing.T) {
		reset()
		mockGetAllServerInfo(t, "8.0.11-TiDB-v8.5.6-alpha-228-g650888fea7-dirty",
			"8.0.11-TiDB-v9.0.0", "8.0.11-TiDB-8.5.6-beta")
		d.detectAndUpdateClassicCompatibilityOnce()
		require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
		require.True(t, model.GetGlobalIndexV1Supported())
	})

	t.Run("all support v2 but not global index v1", func(t *testing.T) {
		reset()
		mockGetAllServerInfo(t, "8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.5.5")
		d.detectAndUpdateClassicCompatibilityOnce()
		require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
		require.False(t, model.GetGlobalIndexV1Supported())
	})

	t.Run("v1 first, later all support v2 and global index v1", func(t *testing.T) {
		reset()
		intervalBak := detectClassicCompatibilityInterval
		t.Cleanup(func() {
			detectClassicCompatibilityInterval = intervalBak
		})
		detectClassicCompatibilityInterval = time.Millisecond
		// unknown version
		mockGetAllServerInfo(t, "unknown")
		iterateCnt := 0
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDetectAndUpdateClassicCompatibilityOnce", func() {
			iterateCnt++
			if iterateCnt == 1 {
				require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// user set version explicitly in config
				mockGetAllServerInfo(t, "9.0.0-xxx")
			} else if iterateCnt == 2 {
				require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// invalid version
				mockGetAllServerInfo(t, "xxx")
			} else if iterateCnt == 3 {
				require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// less than 8.4.0
				mockGetAllServerInfo(t, "8.0.11-TiDB-8.3.0")
			} else if iterateCnt == 4 {
				require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// upgrade case
				mockGetAllServerInfo(t, "8.0.11-TiDB-v8.3.0", "8.0.11-TiDB-v8.3.0", "8.0.11-TiDB-v8.4.0")
			} else if iterateCnt == 5 {
				require.Equal(t, model.JobVersion1, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// all support job v2 but not global index v1
				mockGetAllServerInfo(t, "8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.4.0", "8.0.11-TiDB-v8.4.0")
			} else if iterateCnt == 6 {
				require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
				require.False(t, model.GetGlobalIndexV1Supported())
				// upgrade to version supporting global index v1
				mockGetAllServerInfo(t, "8.0.11-TiDB-v8.5.6", "8.0.11-TiDB-v8.5.6", "8.0.11-TiDB-v8.5.6")
			} else if iterateCnt == 7 && kerneltype.IsClassic() {
				require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
				require.True(t, model.GetGlobalIndexV1Supported())
				require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())
				mockGetAllServerInfo(t, "8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v8.5.9")
			} else {
				require.Equal(t, model.JobVersion2, model.GetJobVerInUse())
				require.True(t, model.GetGlobalIndexV1Supported())
				require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
			}
		})
		d.detectAndUpdateClassicCompatibility()
		d.wg.Wait()
		if kerneltype.IsClassic() {
			require.EqualValues(t, 8, iterateCnt)
		} else {
			require.EqualValues(t, 7, iterateCnt)
		}
	})

	t.Run("legacy ECDSA upgrade gate", func(t *testing.T) {
		if kerneltype.IsNextGen() {
			t.Skip("NextGen always disables legacy ECDSA")
		}
		cases := []struct {
			name     string
			versions []string
			disabled bool
		}{
			{name: "empty registry"},
			{name: "unknown version", versions: []string{"unknown"}},
			{name: "invalid version", versions: []string{"8.0.11-TiDB-invalid"}},
			{name: "mixed versions", versions: []string{"8.0.11-TiDB-v8.5.8", "8.0.11-TiDB-v8.5.9"}},
			{name: "prerelease", versions: []string{"8.0.11-TiDB-v8.5.9-alpha"}, disabled: true},
			{name: "minimum version", versions: []string{"8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v8.5.9"}, disabled: true},
			{name: "newer versions", versions: []string{"8.0.11-TiDB-v8.5.9", "8.0.11-TiDB-v9.0.0-alpha"}, disabled: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				reset()
				store, err := mockstore.NewMockStore()
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, store.Close()) })
				d := &ddl{ddlCtx: &ddlCtx{ctx: ctx, store: store}}
				mockGetAllServerInfo(t, tc.versions...)
				require.NoError(t, d.detectAndUpdateClassicCompatibilityOnce())
				require.Equal(t, tc.disabled, vardef.IsLegacyECDSASessionTokenDisabled())
				txn, err := store.Begin()
				require.NoError(t, err)
				disabled, err := meta.NewReader(txn).GetLegacyECDSASessionTokenDisabled()
				require.NoError(t, err)
				require.Equal(t, tc.disabled, disabled)
				require.NoError(t, txn.Rollback())
			})
		}
	})

	t.Run("persist before disabling and never re-enable", func(t *testing.T) {
		if kerneltype.IsNextGen() {
			t.Skip("NextGen always disables legacy ECDSA")
		}
		reset()
		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		d := &ddl{ddlCtx: &ddlCtx{ctx: ctx, store: store}}
		mockGetAllServerInfo(t, "8.0.11-TiDB-v8.5.9")
		const commitFailpoint = "github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn"
		testfailpoint.Enable(t, commitFailpoint, `return("no_retry")`)
		require.ErrorContains(t, d.detectAndUpdateClassicCompatibilityOnce(), "mock commit error")
		require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())
		testfailpoint.Disable(t, commitFailpoint)
		require.NoError(t, d.detectAndUpdateClassicCompatibilityOnce())
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
		// A restarted node must observe the persisted switch, even with old or
		// unknown server versions. A completed transition cannot be reversed.
		vardef.SetLegacyECDSASessionTokenDisabled(false)
		mockGetAllServerInfo(t, "unknown")
		require.NoError(t, d.detectAndUpdateClassicCompatibilityOnce())
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
		mockGetAllServerInfo(t, "8.0.11-TiDB-v8.5.8")
		require.NoError(t, d.detectAndUpdateClassicCompatibilityOnce())
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
		vardef.SetLegacyECDSASessionTokenDisabled(false)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", `return("invalid JSON")`)
		require.Error(t, d.detectAndUpdateClassicCompatibilityOnce())
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
	})
}

func TestSetGlobalIndexVersionFlag(t *testing.T) {
	originalSupported := model.GetGlobalIndexV1Supported()
	t.Run("version_selection", func(t *testing.T) {
		tblInfo := &model.TableInfo{} // non-clustered (zero value)
		idxInfo := &model.IndexInfo{Global: true, Unique: false}

		model.SetGlobalIndexV1Supported(false)
		t.Cleanup(func() { model.SetGlobalIndexV1Supported(originalSupported) })

		setGlobalIndexVersion(tblInfo, idxInfo)
		require.Equal(t, uint8(0), idxInfo.GlobalIndexVersion)

		model.SetGlobalIndexV1Supported(true)
		setGlobalIndexVersion(tblInfo, idxInfo)
		require.Equal(t, model.GlobalIndexVersionV1, idxInfo.GlobalIndexVersion)
	})
	// Cleanup must preserve the capability negotiated before this test.
	require.Equal(t, originalSupported, model.GetGlobalIndexV1Supported())
}

func TestGetJobCheckIntervalForCreateMaterializedView(t *testing.T) {
	val, changed := getJobCheckInterval(model.ActionCreateMaterializedView, 0)
	require.Equal(t, slowDDLIntervalPolicy[0], val)
	require.True(t, changed)

	val, changed = getJobCheckInterval(model.ActionCreateMaterializedView, len(slowDDLIntervalPolicy))
	require.Equal(t, slowDDLIntervalPolicy[len(slowDDLIntervalPolicy)-1], val)
	require.False(t, changed)

	val, changed = getJobCheckInterval(model.ActionCreateMaterializedViewShadow, 0)
	require.Equal(t, fastDDLIntervalPolicy[0], val)
	require.True(t, changed)

	val, changed = getJobCheckInterval(model.ActionCreateMaterializedViewShadow, len(fastDDLIntervalPolicy))
	require.Equal(t, fastDDLIntervalPolicy[len(fastDDLIntervalPolicy)-1], val)
	require.False(t, changed)
}

func TestIsCreateMaterializedViewBaseCheckCancelledErr(t *testing.T) {
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(infoschema.ErrDatabaseNotExists.GenWithStackByArgs("test")))
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(infoschema.ErrTableNotExists.GenWithStackByArgs("test", "t")))
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(dbterror.ErrInvalidDDLJob.GenWithStackByArgs("invalid job")))
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(dbterror.ErrWrongObject.GenWithStackByArgs("test", "t", "BASE TABLE")))
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(dbterror.ErrInvalidDDLState.GenWithStackByArgs("table", model.StateDeleteOnly)))
	require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(errUnsupportedMaterializedViewOnPartitionTable("CREATE MATERIALIZED VIEW")))
	require.False(t, isCreateMaterializedViewBaseCheckCancelledErr(fmt.Errorf("retry later")))
}

func TestBuildCreateMaterializedViewRefreshInfoUpsertSQL(t *testing.T) {
	compactSQL := func(sql string) string { return strings.Join(strings.Fields(sql), " ") }

	lastSuccessRefreshEndUnixSeconds := int64(1_767_312_304)
	sqlNoUpdate := compactSQL(buildCreateMaterializedViewRefreshInfoUpsertSQL(1, 2, &lastSuccessRefreshEndUnixSeconds, nil, false))
	require.NotContains(t, sqlNoUpdate, "NEXT_REFRESH_UNIX_SECONDS")
	require.NotContains(t, sqlNoUpdate, "VALUES(NEXT_REFRESH_UNIX_SECONDS)")
	require.Contains(t, sqlNoUpdate, "LAST_SUCCESS_REFRESH_END_UNIX_SECONDS")
	require.Contains(t, sqlNoUpdate, "1767312304")

	sqlPrewrite := compactSQL(buildCreateMaterializedViewRefreshInfoUpsertSQL(1, 2, nil, nil, false))
	require.NotContains(t, sqlPrewrite, "1767312304")
	require.Contains(t, sqlPrewrite, "NULL")

	nextRefreshUnixSeconds := int64(1_767_312_305)
	sqlWithValue := compactSQL(buildCreateMaterializedViewRefreshInfoUpsertSQL(1, 2, &lastSuccessRefreshEndUnixSeconds, &nextRefreshUnixSeconds, true))
	require.Contains(t, sqlWithValue, "NEXT_REFRESH_UNIX_SECONDS")
	require.Contains(t, sqlWithValue, "VALUES(NEXT_REFRESH_UNIX_SECONDS)")
	require.Contains(t, sqlWithValue, "1767312305")

	sqlWithNull := compactSQL(buildCreateMaterializedViewRefreshInfoUpsertSQL(1, 2, &lastSuccessRefreshEndUnixSeconds, nil, true))
	require.Contains(t, sqlWithNull, "NEXT_REFRESH_UNIX_SECONDS")
	require.Contains(t, sqlWithNull, "VALUES(NEXT_REFRESH_UNIX_SECONDS)")
	require.Contains(t, sqlWithNull, ", NULL)")
}

func TestBuildCreateMaterializedViewLogPurgeInfoUpsertSQL(t *testing.T) {
	compactSQL := func(sql string) string { return strings.Join(strings.Fields(sql), " ") }

	sqlNoUpdate := compactSQL(buildCreateMaterializedViewLogPurgeInfoUpsertSQL(1, nil, false))
	require.NotContains(t, sqlNoUpdate, "NEXT_PURGE_UNIX_SECONDS")
	require.NotContains(t, sqlNoUpdate, "VALUES(NEXT_PURGE_UNIX_SECONDS)")

	nextPurgeUnixSeconds := int64(1_767_312_305)
	sqlWithValue := compactSQL(buildCreateMaterializedViewLogPurgeInfoUpsertSQL(1, &nextPurgeUnixSeconds, true))
	require.Contains(t, sqlWithValue, "NEXT_PURGE_UNIX_SECONDS")
	require.Contains(t, sqlWithValue, "VALUES(NEXT_PURGE_UNIX_SECONDS)")
	require.Contains(t, sqlWithValue, "1767312305")

	sqlWithNull := compactSQL(buildCreateMaterializedViewLogPurgeInfoUpsertSQL(1, nil, true))
	require.Contains(t, sqlWithNull, "NEXT_PURGE_UNIX_SECONDS")
	require.Contains(t, sqlWithNull, "VALUES(NEXT_PURGE_UNIX_SECONDS)")
	require.Contains(t, sqlWithNull, ", NULL)")
}

func TestBuildCreateMaterializedViewImportSQL(t *testing.T) {
	mvTblInfo := &model.TableInfo{
		Name: ast.NewCIStr("mv"),
		MaterializedView: &model.MaterializedViewInfo{
			SQLContent: "select a, count(1) from t group by a",
		},
	}

	sql, err := buildCreateMaterializedViewImportSQL("test", mvTblInfo, 0, "")
	require.NoError(t, err)
	require.Contains(t, sql, "IMPORT INTO `test`.`mv` FROM (")
	require.Contains(t, sql, "WITH disable_precheck")
	require.NotContains(t, strings.ToUpper(sql), "AS OF TIMESTAMP")

	sql, err = buildCreateMaterializedViewImportSQL("test", mvTblInfo, 0, "100gib")
	require.NoError(t, err)
	require.Contains(t, sql, "WITH disable_precheck, disk_quota='100gib'")

	sql, err = buildCreateMaterializedViewImportSQL("test", mvTblInfo, 12, "64gib")
	require.NoError(t, err)
	require.Contains(t, sql, "WITH disable_precheck, thread=12, disk_quota='64gib'")
}

func TestNormalizeMVDefinitionHintDBNames(t *testing.T) {
	p := parser.New()
	stmt, err := p.ParseOneStmt("select /*+ read_from_storage(tiflash[src]) hash_join_probe(src) */ a, count(1) from t src group by a", "", "")
	require.NoError(t, err)

	selectStmt := stmt.(*ast.SelectStmt)
	normalizeMVDefinitionHintDBNames(selectStmt, ast.NewCIStr("test"))
	sql, err := restoreNodeToCanonicalSQL(selectStmt)
	require.NoError(t, err)
	require.Contains(t, sql, "READ_FROM_STORAGE(TIFLASH[`test`.`src`])")
	require.Contains(t, sql, "HASH_JOIN_PROBE(`test`.`src`)")
}

func TestReplaceMaterializedViewID(t *testing.T) {
	ids, replaced := replaceMaterializedViewID([]int64{10, 20}, 30, 40)
	require.False(t, replaced)
	require.Equal(t, []int64{10, 20}, ids)

	ids, replaced = replaceMaterializedViewID([]int64{10, 20, 10}, 10, 30)
	require.True(t, replaced)
	require.Equal(t, []int64{30, 20}, ids)
}

func TestCheckHistoryJobStmtType(t *testing.T) {
	p := parser.New()
	parseStmt := func(sql string) ast.StmtNode {
		stmt, _, err := p.ParseSQL(sql)
		require.NoError(t, err)
		require.Len(t, stmt, 1)
		return stmt[0]
	}

	createTableStmt := parseStmt("create table t (a int)")
	createMViewStmt := parseStmt("create materialized view mv (a, c) as select a, count(1) from t group by a")
	createMLogStmt := parseStmt("create materialized view log on t (a)")
	refreshMViewStmt := parseStmt("refresh materialized view mv complete out of place")
	dropTableStmt := parseStmt("drop table t")
	createDBStmt := parseStmt("create database test")
	createPolicyStmt := parseStmt("create placement policy p followers=1")

	require.True(t, checkHistoryJobStmtType(model.ActionCreateTable, createTableStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateTable, createMLogStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateTable, createMViewStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreateMaterializedView, createMViewStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateMaterializedView, createTableStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreateMaterializedViewLog, createMLogStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateMaterializedViewLog, createTableStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreateMaterializedViewShadow, refreshMViewStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateMaterializedViewShadow, createTableStmt))
	require.True(t, checkHistoryJobStmtType(model.ActionDropMaterializedViewShadow, dropTableStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionDropMaterializedViewShadow, createTableStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreateSchema, createDBStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateSchema, createTableStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreatePlacementPolicy, createPolicyStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreatePlacementPolicy, createTableStmt))

	require.True(t, checkHistoryJobStmtType(model.ActionCreateTables, createTableStmt))
	require.False(t, checkHistoryJobStmtType(model.ActionCreateTables, createMLogStmt))
}

func TestMaterializedViewLogBaseInitialBuildState(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		state      model.SchemaState
		buildState model.MViewInitBuildState
		valid      bool
	}{
		{name: "ready", state: model.StatePublic, buildState: model.MViewInitBuildReady, valid: true},
		{name: "deferred", state: model.StatePublic, buildState: model.MViewInitBuildDeferred},
		{name: "building", state: model.StatePublic, buildState: model.MViewInitBuildBuilding},
		{name: "not public", state: model.StateWriteOnly, buildState: model.MViewInitBuildReady},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			info := &model.TableInfo{
				State:            testCase.state,
				MaterializedView: &model.MaterializedViewInfo{InitBuildState: testCase.buildState},
			}
			require.Equal(t, testCase.valid, isValidMaterializedViewLogBaseTable("test", info))
		})
	}
}

func TestValidateMaterializedViewSourceState(t *testing.T) {
	base := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("base"),
		State: model.StatePublic,
	}
	require.NoError(t, validateMaterializedViewSourceState("test", base))

	view := base.Clone()
	view.View = &model.ViewInfo{}
	require.ErrorContains(t, validateMaterializedViewSourceState("test", view), "is not BASE TABLE")

	building := base.Clone()
	building.MaterializedView = &model.MaterializedViewInfo{InitBuildState: model.MViewInitBuildBuilding}
	require.ErrorContains(t, validateMaterializedViewSourceState("test", building), "initial build is in progress")

	deferred := base.Clone()
	deferred.MaterializedView = &model.MaterializedViewInfo{InitBuildState: model.MViewInitBuildDeferred}
	require.ErrorContains(t, validateMaterializedViewSourceState("test", deferred), "initial build has not completed")
}

func TestValidateMaterializedViewSourceMLog(t *testing.T) {
	source := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("mv_parent"),
		State: model.StatePublic,
		MaterializedViewBase: &model.MaterializedViewBaseInfo{
			MLogID: 2,
		},
	}
	mlog := &model.TableInfo{
		ID:                  2,
		Name:                ast.NewCIStr("$mlog$mv_parent"),
		State:               model.StatePublic,
		MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: 1},
	}
	require.NoError(t, validateMaterializedViewSourceMLog("test", source, mlog))

	wrongBase := mlog.Clone()
	wrongBase.MaterializedViewLog.BaseTableID = 3
	require.ErrorContains(t, validateMaterializedViewSourceMLog("test", source, wrongBase), "is not a materialized view log")

	wrongID := mlog.Clone()
	wrongID.ID = 3
	require.ErrorContains(t, validateMaterializedViewSourceMLog("test", source, wrongID), "is not a materialized view log")

	notMLog := mlog.Clone()
	notMLog.MaterializedViewLog = nil
	require.ErrorContains(t, validateMaterializedViewSourceMLog("test", source, notMLog), "is not a materialized view log")
}

func TestOnCreateMaterializedViewBaseCheckNestedSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(source, mlog *model.TableInfo)
		err    string
	}{
		{name: "ready"},
		{name: "building", mutate: func(source, _ *model.TableInfo) {
			source.MaterializedView.InitBuildState = model.MViewInitBuildBuilding
		}, err: "initial build is in progress"},
		{name: "deferred", mutate: func(source, _ *model.TableInfo) {
			source.MaterializedView.InitBuildState = model.MViewInitBuildDeferred
		}, err: "initial build has not completed"},
		{name: "source_not_public", mutate: func(source, _ *model.TableInfo) {
			source.State = model.StateWriteOnly
		}, err: "not in public"},
		{name: "wrong_mlog_source", mutate: func(_, mlog *model.TableInfo) {
			mlog.MaterializedViewLog.BaseTableID = 99
		}, err: "invalid materialized view log metadata"},
		{name: "mlog_not_public", mutate: func(_, mlog *model.TableInfo) {
			mlog.State = model.StateWriteOnly
		}, err: "invalid materialized view log metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := mockstore.NewMockStore()
			require.NoError(t, err)
			defer func() { require.NoError(t, store.Close()) }()
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
			err = kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
				m := meta.NewMutator(txn)
				require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))
				source := &model.TableInfo{
					ID: 2, Name: ast.NewCIStr("mv_parent"), State: model.StatePublic,
					MaterializedView:     &model.MaterializedViewInfo{InitBuildState: model.MViewInitBuildReady},
					MaterializedViewBase: &model.MaterializedViewBaseInfo{MLogID: 3},
				}
				mlog := &model.TableInfo{
					ID: 3, Name: ast.NewCIStr("$mlog$mv_parent"), State: model.StatePublic,
					MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: source.ID},
				}
				if tc.mutate != nil {
					tc.mutate(source, mlog)
				}
				require.NoError(t, m.CreateTableOrView(1, source))
				require.NoError(t, m.CreateTableOrView(1, mlog))
				actual, err := onCreateMaterializedViewBaseCheck(m, 1, source.ID, "test")
				if tc.err == "" {
					require.NoError(t, err)
					require.Equal(t, source.ID, actual.ID)
				} else {
					require.ErrorContains(t, err, tc.err)
					require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(err))
					if validateErr := validateMaterializedViewSourceMLog("test", source, mlog); validateErr != nil {
						require.True(t, dbterror.ErrInvalidDDLJob.Equal(err))
						require.ErrorContains(t, err, validateErr.Error())
					}
				}
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestValidateMaterializedViewNestingDepth(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sharedDepth int
		cycle       bool
		missing     bool
		err         string
	}{
		{name: "shared_sources_at_limit", sharedDepth: 13},
		{name: "shared_sources_above_limit", sharedDepth: 14, err: "materialized view nesting depth exceeds maximum of 16"},
		{name: "cycle", cycle: true, err: "materialized view nesting depth exceeds maximum of 16"},
		{name: "missing_source", missing: true, err: "table 99 missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tables := map[int64]*model.TableInfo{1: {ID: 1}}
			for depth := 1; depth <= tc.sharedDepth; depth++ {
				id := int64(depth + 1)
				tables[id] = &model.TableInfo{ID: id, MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{id - 1}}}
			}
			sharedID := int64(tc.sharedDepth + 1)
			tables[100] = &model.TableInfo{ID: 100, MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{sharedID}}}
			source := &model.TableInfo{ID: 101, MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{sharedID, 100}}}
			if tc.cycle {
				source.MaterializedView.BaseTableIDs = []int64{source.ID}
				tables[source.ID] = source
			}
			if tc.missing {
				source.MaterializedView.BaseTableIDs = []int64{99}
			}
			err := validateMaterializedViewNestingDepth(source, func(id int64) (*model.TableInfo, error) {
				if tbl, ok := tables[id]; ok {
					return tbl, nil
				}
				return nil, fmt.Errorf("table %d missing", id)
			})
			if tc.err == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.err)
			}
		})
	}
}

func TestOnCreateMaterializedViewBaseCheckNestingDepth(t *testing.T) {
	for _, sourceDepth := range []int{0, 1, 15, 16, 17} {
		t.Run(fmt.Sprintf("source_depth_%d", sourceDepth), func(t *testing.T) {
			store, err := mockstore.NewMockStore()
			require.NoError(t, err)
			defer func() { require.NoError(t, store.Close()) }()
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
			err = kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
				m := meta.NewMutator(txn)
				require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))
				const mlogID int64 = 100
				var source *model.TableInfo
				for depth := 0; depth <= sourceDepth; depth++ {
					source = &model.TableInfo{
						ID: int64(depth + 2), Name: ast.NewCIStr(fmt.Sprintf("source_%d", depth)), State: model.StatePublic,
					}
					if depth > 0 {
						source.MaterializedView = &model.MaterializedViewInfo{BaseTableIDs: []int64{source.ID - 1}}
					}
					if depth == sourceDepth {
						source.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: mlogID}
					}
					require.NoError(t, m.CreateTableOrView(1, source))
				}
				require.NoError(t, m.CreateTableOrView(1, &model.TableInfo{
					ID: mlogID, Name: ast.NewCIStr("$mlog$source"), State: model.StatePublic,
					MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: source.ID},
				}))
				_, err := onCreateMaterializedViewBaseCheck(m, 1, source.ID, "test")
				if sourceDepth < 16 {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "materialized view nesting depth exceeds maximum of 16")
					require.True(t, isCreateMaterializedViewBaseCheckCancelledErr(err))
				}
				return nil
			})
			require.NoError(t, err)
		})
	}
}
