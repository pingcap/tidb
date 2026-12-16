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

package importinto_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	sqlsvrapimock "github.com/pingcap/tidb/pkg/domain/sqlsvrapi/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/dxf/importinto"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskkey"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/importdef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/mock/gomock"
)

type importTestSessionPool struct {
	*pools.ResourcePool
}

func (p importTestSessionPool) Destroy(resource pools.Resource) {
	resource.Close()
}

func newImportTestRuntime(ctrl *gomock.Controller, store kv.Storage, sessPool *pools.ResourcePool) *sqlsvrapimock.MockRuntime {
	var destroyableSessPool tidbutil.DestroyableSessionPool
	if sessPool != nil {
		destroyableSessPool = importTestSessionPool{ResourcePool: sessPool}
	}
	runtime := sqlsvrapimock.NewMockRuntime(ctrl)
	runtime.EXPECT().Store().Return(store).AnyTimes()
	runtime.EXPECT().SysSessionPool().Return(destroyableSessPool).AnyTimes()
	return runtime
}

func TestSchedulerExtLocalSort(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return tk.Session(), nil
	}, 1, 1, time.Second)
	defer pool.Close()
	ctx := context.WithValue(context.Background(), "etcd", true)
	ctx = util.WithInternalSourceType(ctx, "taskManager")
	mgr := storage.NewTaskManager(pool)
	storage.SetTaskManager(mgr)
	sch := scheduler.NewManager(util.WithInternalSourceType(ctx, "scheduler"), store, mgr, "host:port", proto.NodeResourceForTest)

	// create job
	conn := tk.Session().GetSQLExecutor()
	jobID, err := importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	gotJobInfo, err := importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "pending", gotJobInfo.Status)
	logicalPlan := &importinto.LogicalPlan{
		JobID: jobID,
		Plan: importer.Plan{
			DBName: "test",
			TableInfo: &model.TableInfo{
				Name:  ast.NewCIStr("t"),
				State: model.StatePublic,
			},
			DisableTiKVImportMode: true,
		},
		Stmt:              `IMPORT INTO db.tb FROM 'gs://test-load/*.csv?endpoint=xxx'`,
		EligibleInstances: []*serverinfo.ServerInfo{{StaticInfo: serverinfo.StaticInfo{ID: "1"}}},
		ChunkMap:          map[int32][]importer.Chunk{1: {{Path: "gs://test-load/1.csv"}}},
	}
	bs, err := logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task := &proto.Task{
		TaskBase: proto.TaskBase{
			Type:  proto.TaskTypeExample,
			Step:  proto.StepInit,
			State: proto.TaskStatePending,
		},
		Meta:            bs,
		StateUpdateTime: time.Now(),
	}
	manager, err := storage.GetTaskManager()
	require.NoError(t, err)
	taskID, err := manager.CreateTask(ctx, taskkey.ForJob(jobID), proto.ImportInto, "", 1, "", 1, proto.ExtraParams{}, bs)
	require.NoError(t, err)
	task.ID = taskID

	// to import stage, job should be running
	d := sch.MockScheduler(task)
	var taskMgr scheduler.TaskManager = manager
	ext := importinto.NewImportSchedulerForTest(proto.ImportStepImport, task, scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))
	subtaskMetas, err := ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 1)
	nextStep := ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepImport, nextStep)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	// update task/subtask, and finish subtask, so we can go to next stage
	subtasks := make([]*proto.Subtask, 0, len(subtaskMetas))
	for i, m := range subtaskMetas {
		subtasks = append(subtasks, proto.NewSubtask(nextStep, task.ID, task.Type, "", 1, m, i+1))
	}
	err = manager.SwitchTaskStep(ctx, task, proto.TaskStateRunning, nextStep, subtasks)
	require.NoError(t, err)
	task.Step = nextStep
	gotSubtasks, err := manager.GetSubtasksWithHistory(ctx, taskID, proto.ImportStepImport)
	require.NoError(t, err)
	for _, s := range gotSubtasks {
		require.NoError(t, manager.FinishSubtask(ctx, s.ExecID, s.ID, []byte("{}")))
	}
	// to post-process stage, job should be running and in validating step
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 1)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepPostProcess, task.Step)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "validating", gotJobInfo.Step)
	// on next stage, job should be finished
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 0)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.StepDone, task.Step)
	require.NoError(t, ext.OnDone(ctx, d, task))
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "finished", gotJobInfo.Status)

	// create another job, fail it before start (task reverted at init step).
	// it should be marked as failed instead of being left pending.
	jobID, err = importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	logicalPlan.JobID = jobID
	bs, err = logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task.Meta = bs
	task.Step = proto.StepInit
	task.State = proto.TaskStateReverting
	task.Error = errors.New("precheck failed")
	require.NoError(t, ext.OnDone(ctx, d, task))
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "failed", gotJobInfo.Status)
	activeJobCnt, err := importer.GetActiveJobCnt(ctx, conn, gotJobInfo.TableSchema, gotJobInfo.TableName)
	require.NoError(t, err)
	require.Equal(t, int64(0), activeJobCnt)

	// create another job, start it, and fail it.
	jobID, err = importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	logicalPlan.JobID = jobID
	bs, err = logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task.Meta = bs
	require.NoError(t, importer.StartJob(ctx, conn, jobID, importer.JobStepImporting))
	task.State = proto.TaskStateReverting
	task.Error = errors.New("met error")
	require.NoError(t, ext.OnDone(ctx, d, task))
	require.NoError(t, err)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "failed", gotJobInfo.Status)

	// create another job, start it, and cancel it.
	jobID, err = importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	logicalPlan.JobID = jobID
	bs, err = logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task.Meta = bs
	require.NoError(t, importer.StartJob(ctx, conn, jobID, importer.JobStepImporting))
	task.State = proto.TaskStateReverting
	task.Error = errors.New("cancelled by user")
	require.NoError(t, ext.OnDone(ctx, d, task))
	require.NoError(t, err)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "cancelled", gotJobInfo.Status)

	jobID, err = importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	require.NoError(t, importer.CancelJob(ctx, conn, jobID))
	logicalPlan.JobID = jobID
	bs, err = logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task.Meta = bs
	task.Step = proto.StepInit
	task.State = proto.TaskStatePending
	if kerneltype.IsNextGen() {
		// If a nextgen dangling import job was already cancelled before scheduler
		// admission, the scheduler should enter the existing cancel/revert path
		// without planning work or generating subtasks.
		err = ext.OnPrepare(ctx, d, task)
		require.Error(t, err)
		require.True(t, storage.IsCancelledErr(err), err)
		gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "cancelled", gotJobInfo.Status)
		require.Equal(t, "", gotJobInfo.Step)

		subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
		require.Error(t, err)
		require.True(t, storage.IsCancelledErr(err), err)
		require.Nil(t, subtaskMetas)
	} else {
		// Classic has no dangling import job window: CANCEL IMPORT JOB changes the
		// DXF task to cancelling, so this import-job status check must not reject
		// scheduler planning if a test calls the hook directly.
		subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
		require.NoError(t, err)
		require.NotNil(t, subtaskMetas)
	}
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "cancelled", gotJobInfo.Status)
	require.Equal(t, "", gotJobInfo.Step)
}

func TestSchedulerPrepareEnabledJobTransitionsFromPreparingToFirstBusinessPhase(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	if !kerneltype.IsNextGen() {
		t.Skip("prepare mode only applies in nextgen kernel")
	}

	host := "127.0.0.1"
	opt := fakestorage.Options{
		Scheme:     "http",
		Host:       host,
		Port:       0,
		PublicHost: host,
	}
	server, err := fakestorage.NewServerWithOptions(opt)
	require.NoError(t, err)
	defer server.Stop()
	gcsEndpoint := fmt.Sprintf("%s/storage/v1/", server.URL())
	sortStorageURI := fmt.Sprintf("gs://sort-bucket/import?endpoint=%s&access-key=aaaaaa&secret-access-key=bbbbbb", gcsEndpoint)
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: "sort-bucket"})
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: "test-load"})
	server.CreateObject(fakestorage.Object{
		ObjectAttrs: fakestorage.ObjectAttrs{
			BucketName: "test-load",
			Name:       "1.csv",
		},
		Content: []byte("1\n"),
	})

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int)")
	tbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
		context.Background(),
		ast.NewCIStr("test"),
		ast.NewCIStr("t"),
	)
	require.NoError(t, err)
	tblInfo := tbl.Meta().Clone()
	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return tk.Session(), nil
	}, 1, 1, time.Second)
	defer pool.Close()
	ctx := context.WithValue(context.Background(), "etcd", true)
	ctx = util.WithInternalSourceType(ctx, "taskManager")
	mgr := storage.NewTaskManager(pool)
	storage.SetTaskManager(mgr)
	sch := scheduler.NewManager(util.WithInternalSourceType(ctx, "scheduler"), store, mgr, "host:port", proto.NodeResourceForTest)
	keyspace := store.GetKeyspace()
	scope := handle.GetTargetScope()
	require.NoError(t, mgr.InitMeta(ctx, ":4000", scope))

	conn := tk.Session().GetSQLExecutor()
	var taskMgr scheduler.TaskManager = mgr
	createPrepareTask := func(t *testing.T) (int64, *proto.Task) {
		t.Helper()
		jobID, err := importer.CreateJob(ctx, conn, "test", "t", tblInfo.ID,
			"root", "", &importer.ImportParameters{}, 0)
		require.NoError(t, err)
		defaultCharset := "utf8mb4"
		logicalPlan := &importinto.LogicalPlan{
			JobID: jobID,
			Plan: importer.Plan{
				Path:   fmt.Sprintf("gs://test-load/*.csv?endpoint=%s&access-key=aaaaaa&secret-access-key=bbbbbb", gcsEndpoint),
				Format: importer.DataFormatAuto,
				DBName: "test",
				TableInfo: func() *model.TableInfo {
					c := tblInfo.Clone()
					c.Name = ast.NewCIStr("t")
					c.State = model.StatePublic
					return c
				}(),
				DisableTiKVImportMode: true,
				CloudStorageURI:       sortStorageURI,
				InImportInto:          true,
				Charset:               &defaultCharset,
				FieldNullDef:          []string{`\N`},
				LineFieldsInfo: importdef.LineFieldsInfo{
					FieldsTerminatedBy: ",",
					FieldsEnclosedBy:   `"`,
					FieldsEscapedBy:    `\`,
					LinesStartingBy:    ``,
					LinesTerminatedBy:  ``,
				},
			},
			Stmt: `IMPORT INTO test.t FROM 'gs://test-load/*.csv?endpoint=xxx'`,
		}
		require.True(t, importer.ShouldUseAsyncPrepare(&logicalPlan.Plan))
		bs, err := logicalPlan.ToTaskMeta()
		require.NoError(t, err)
		task := &proto.Task{
			TaskBase: proto.TaskBase{
				Type:        proto.ImportInto,
				Step:        proto.StepInit,
				State:       proto.TaskStatePending,
				ExtraParams: proto.ExtraParams{PrepareMode: proto.PrepareModeRequired},
			},
			Meta:            bs,
			StateUpdateTime: time.Now(),
		}
		task.ID, err = mgr.CreateTask(
			ctx,
			taskkey.ForJob(jobID),
			proto.ImportInto,
			keyspace,
			1,
			scope,
			1,
			proto.ExtraParams{PrepareMode: proto.PrepareModeRequired},
			bs,
		)
		require.NoError(t, err)
		return jobID, task
	}

	t.Run("transitions_to_encode_and_sort", func(t *testing.T) {
		jobID, task := createPrepareTask(t)
		d := sch.MockScheduler(task)
		ext := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task,
			scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))

		require.NoError(t, ext.OnPrepare(ctx, d, task))
		info, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, importer.JobStatusRunning, info.Status)
		require.Equal(t, importer.JobStepPreparing, info.Step)
		require.Equal(t, importer.DataFormatCSV, info.Parameters.Format)
		require.EqualValues(t, 2, info.SourceFileSize)
		require.False(t, info.StartTime.IsZero())
		startTime := info.StartTime

		task.Step = proto.StepPrepared
		nextStep := ext.GetNextStep(&task.TaskBase)
		require.Equal(t, proto.ImportStepEncodeAndSort, nextStep)
		metas, err := ext.OnNextSubtasksBatch(ctx, d, task, 1, nextStep)
		require.NoError(t, err)
		require.NotEmpty(t, metas)
		info, err = importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, importer.JobStatusRunning, info.Status)
		require.Equal(t, importer.JobStepGlobalSorting, info.Step)
		require.Equal(t, startTime, info.StartTime)
	})

	t.Run("cancelled_before_prepare", func(t *testing.T) {
		jobID, task := createPrepareTask(t)
		require.NoError(t, importer.CancelJob(ctx, conn, jobID))
		d := sch.MockScheduler(task)
		ext := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task,
			scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))

		err := ext.OnPrepare(ctx, d, task)
		require.Error(t, err)
		require.True(t, storage.IsCancelledErr(err), err)
		info, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "cancelled", info.Status)
		require.Equal(t, "", info.Step)
		require.Equal(t, 0, task.RequiredSlots)
		require.Equal(t, 0, task.MaxNodeCount)
	})

	t.Run("cancelled_after_prepare", func(t *testing.T) {
		jobID, task := createPrepareTask(t)
		d := sch.MockScheduler(task)
		ext := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task,
			scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))
		require.NoError(t, ext.OnPrepare(ctx, d, task))
		info, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, importer.JobStatusRunning, info.Status)
		require.Equal(t, importer.JobStepPreparing, info.Step)
		require.NoError(t, importer.CancelJob(ctx, conn, jobID))

		task.Step = proto.StepPrepared
		nextStep := ext.GetNextStep(&task.TaskBase)
		require.Equal(t, proto.ImportStepEncodeAndSort, nextStep)
		metas, err := ext.OnNextSubtasksBatch(ctx, d, task, 1, nextStep)
		require.Error(t, err)
		require.True(t, storage.IsCancelledErr(err), err)
		require.Nil(t, metas)
		info, err = importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "cancelled", info.Status)
		require.Equal(t, importer.JobStepPreparing, info.Step)
	})
}

func TestSchedulerOnDoneCancelResetsTableMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	if !kerneltype.IsClassic() {
		t.Skip("table mode is only set in classic kernel")
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int)")

	dom := domain.GetDomain(tk.Session())
	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)

	tblInfo := tbl.Meta().Clone()
	require.NoError(t, ddl.AlterTableMode(dom.DDLExecutor(), tk.Session(), model.TableModeImport, dbInfo.ID, tblInfo.ID))

	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, model.TableModeImport, tbl.Meta().Mode)

	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return tk.Session(), nil
	}, 1, 1, time.Second)
	defer pool.Close()
	ctx := context.WithValue(context.Background(), "etcd", true)
	ctx = util.WithInternalSourceType(ctx, "taskManager")
	mgr := storage.NewTaskManager(pool)
	storage.SetTaskManager(mgr)

	// Create a job to ensure onDone cancels it successfully.
	conn := tk.Session().GetSQLExecutor()
	jobID, err := importer.CreateJob(ctx, conn, "test", "t", tblInfo.ID,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)

	logicalPlan := &importinto.LogicalPlan{
		JobID: jobID,
		Plan: importer.Plan{
			DBName: "test",
			DBID:   dbInfo.ID,
			TableInfo: func() *model.TableInfo {
				c := tblInfo.Clone()
				c.Name = ast.NewCIStr("t")
				c.State = model.StatePublic
				return c
			}(),
			DisableTiKVImportMode: true,
		},
		Stmt: `IMPORT INTO db.tb FROM 'gs://test-load/*.csv?endpoint=xxx'`,
	}
	bs, err := logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task := &proto.Task{
		TaskBase: proto.TaskBase{
			ID:    1,
			Type:  proto.TaskTypeExample,
			Step:  proto.StepInit,
			State: proto.TaskStateReverting,
		},
		Meta:  bs,
		Error: errors.New("cancelled by user"),
	}

	var taskMgr scheduler.TaskManager = mgr
	ext := importinto.NewImportSchedulerForTest(proto.ImportStepImport, task, scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))
	require.NoError(t, ext.OnDone(ctx, nil, task))

	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, model.TableModeNormal, tbl.Meta().Mode)
}

func TestSchedulerExtGlobalSort(t *testing.T) {
	t.Run("files", func(t *testing.T) { testSchedulerExtGlobalSort(t, proto.ImportStepEncodeAndSort) })
	t.Run("query", func(t *testing.T) { testSchedulerExtGlobalSort(t, proto.ImportStepQuery) })
}

func testSchedulerExtGlobalSort(t *testing.T, sourceStep proto.Step) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	host := "127.0.0.1"
	port := uint16(4448)
	opt := fakestorage.Options{
		Scheme:     "http",
		Host:       host,
		Port:       port,
		PublicHost: host,
	}
	gcsEndpoint := fmt.Sprintf("http://%s:%d/storage/v1/", host, port)
	sortStorageURI := fmt.Sprintf("gs://sort-bucket/import?endpoint=%s&access-key=aaaaaa&secret-access-key=bbbbbb", gcsEndpoint)
	server, err := fakestorage.NewServerWithOptions(opt)
	defer server.Stop()
	require.NoError(t, err)
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: "sort-bucket"})
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: "test-load"})

	// Domain start scheduler manager automatically, we need to disable it as
	// we test import task management in this case.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	store := testkit.CreateMockStore(t)
	keyspace := store.GetKeyspace()
	scope := handle.GetTargetScope()
	tk := testkit.NewTestKit(t, store)
	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return tk.Session(), nil
	}, 1, 1, time.Second)
	defer pool.Close()
	ctx := context.WithValue(context.Background(), "etcd", true)
	ctx = util.WithInternalSourceType(ctx, "taskManager")
	mgr := storage.NewTaskManager(pool)
	storage.SetTaskManager(mgr)
	sch := scheduler.NewManager(util.WithInternalSourceType(ctx, "scheduler"), store, mgr, "host:port", proto.NodeResourceForTest)
	require.NoError(t, mgr.InitMeta(ctx, ":4000", scope))

	// create job
	conn := tk.Session().GetSQLExecutor()
	jobID, err := importer.CreateJob(ctx, conn, "test", "t", 1,
		"root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	gotJobInfo, err := importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "pending", gotJobInfo.Status)
	logicalPlan := &importinto.LogicalPlan{
		JobID: jobID,
		Plan: importer.Plan{
			Path:   fmt.Sprintf("gs://test-load/*.csv?endpoint=%s&access-key=aaaaaa&secret-access-key=bbbbbb", gcsEndpoint),
			Format: "csv",
			DBName: "test",
			TableInfo: &model.TableInfo{
				Name:  ast.NewCIStr("t"),
				State: model.StatePublic,
			},
			DisableTiKVImportMode: true,
			CloudStorageURI:       sortStorageURI,
			InImportInto:          true,
		},
		Stmt:              `IMPORT INTO db.tb FROM 'gs://test-load/*.csv?endpoint=xxx'`,
		EligibleInstances: []*serverinfo.ServerInfo{{StaticInfo: serverinfo.StaticInfo{ID: "1"}}},
		ChunkMap: map[int32][]importer.Chunk{
			1: {{Path: "gs://test-load/1.csv"}},
			2: {{Path: "gs://test-load/2.csv"}},
		},
	}
	sourceSubtasks := 2
	if sourceStep == proto.ImportStepQuery {
		logicalPlan.Plan.QuerySource = &importer.QuerySource{}
		logicalPlan.Plan.Keyspace = keyspace
		logicalPlan.Plan.DataSourceType = importer.DataSourceTypeQuery
		logicalPlan.Plan.Path = ""
		logicalPlan.ChunkMap = nil
		logicalPlan.Stmt = "IMPORT INTO db.tb FROM (SELECT * FROM db.src)"
		sourceSubtasks = 1
	}
	bs, err := logicalPlan.ToTaskMeta()
	require.NoError(t, err)
	task := &proto.Task{
		TaskBase: proto.TaskBase{
			Type:          proto.ImportInto,
			Step:          proto.StepInit,
			State:         proto.TaskStatePending,
			RequiredSlots: 16,
		},
		Meta:            bs,
		StateUpdateTime: time.Now(),
	}
	manager, err := storage.GetTaskManager()
	require.NoError(t, err)
	taskMeta, err := json.Marshal(task)
	require.NoError(t, err)
	taskID, err := manager.CreateTask(ctx, taskkey.ForJob(jobID), proto.ImportInto, keyspace, 1, scope, 1, proto.ExtraParams{}, taskMeta)
	require.NoError(t, err)
	task.ID = taskID

	// Enter the source step; the job should be running.
	d := sch.MockScheduler(task)
	var taskMgr scheduler.TaskManager = manager
	ext := importinto.NewImportSchedulerForTest(sourceStep, task, scheduler.NewParamForTest(taskMgr, newImportTestRuntime(ctrl, store, pool)))
	task.Keyspace = keyspace
	require.NoError(t, ext.Init())
	subtaskMetas, err := ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, sourceSubtasks)
	nextStep := ext.GetNextStep(&task.TaskBase)
	require.Equal(t, sourceStep, nextStep)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "global-sorting", gotJobInfo.Step)
	// update task/subtask, and finish subtask, so we can go to next stage
	subtasks := make([]*proto.Subtask, 0, len(subtaskMetas))
	for i, m := range subtaskMetas {
		subtasks = append(subtasks, proto.NewSubtask(nextStep, task.ID, task.Type, "", 1, m, i+1))
	}
	err = manager.SwitchTaskStep(ctx, task, proto.TaskStatePending, nextStep, subtasks)
	task.Step = nextStep
	require.NoError(t, err)
	gotSubtasks, err := manager.GetSubtasksWithHistory(ctx, taskID, task.Step)
	require.NoError(t, err)
	sortStepMeta := &importinto.ImportStepMeta{
		SortedDataMeta: &globalsort.SortedKVMeta{
			StartKey:    []byte("ta"),
			EndKey:      []byte("tc"),
			TotalKVSize: 12,
			MultipleFilesStats: []simplesst.MultipleFilesStat{
				{
					Filenames: [][2]string{
						{"gs://sort-bucket/data/1", "gs://sort-bucket/data/1.stat"},
					},
				},
			},
		},
		SortedIndexMetas: map[int64]*globalsort.SortedKVMeta{
			1: {
				StartKey:    []byte("ia"),
				EndKey:      []byte("ic"),
				TotalKVSize: 12,
				MultipleFilesStats: []simplesst.MultipleFilesStat{
					{
						Filenames: [][2]string{
							{"gs://sort-bucket/index/1", "gs://sort-bucket/index/1.stat"},
						},
					},
				},
			},
		},
	}
	sortStepMetaBytes, err := json.Marshal(sortStepMeta)
	require.NoError(t, err)
	for _, s := range gotSubtasks {
		require.NoError(t, manager.FinishSubtask(ctx, s.ExecID, s.ID, sortStepMetaBytes))
		summary := &execute.SubtaskSummary{}
		summary.RowCnt.Store(3)
		require.NoError(t, manager.UpdateSubtaskSummary(ctx, s.ID, summary))
	}

	// to merge-sort stage
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/importinto/forceMergeSort", `return("data")`)
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 1)
	nextStep = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepMergeSort, nextStep)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "global-sorting", gotJobInfo.Step)
	// update task/subtask, and finish subtask, so we can go to next stage
	subtasks = make([]*proto.Subtask, 0, len(subtaskMetas))
	for i, m := range subtaskMetas {
		subtasks = append(subtasks, proto.NewSubtask(nextStep, task.ID, task.Type, "", 1, m, i+1))
	}
	err = manager.SwitchTaskStep(ctx, task, proto.TaskStatePending, nextStep, subtasks)
	require.NoError(t, err)
	task.Step = nextStep
	gotSubtasks, err = manager.GetSubtasksWithHistory(ctx, taskID, task.Step)
	require.NoError(t, err)
	mergeSortStepMeta := &importinto.MergeSortStepMeta{
		KVGroup: "data",
		SortedKVMeta: globalsort.SortedKVMeta{
			StartKey:    []byte("ta"),
			EndKey:      []byte("tc"),
			TotalKVSize: 12,
		},
		DataFiles: []string{"gs://sort-bucket/data/1"},
	}
	mergeSortStepMetaBytes, err := json.Marshal(mergeSortStepMeta)
	require.NoError(t, err)
	for _, s := range gotSubtasks {
		require.NoError(t, manager.FinishSubtask(ctx, s.ExecID, s.ID, mergeSortStepMetaBytes))
	}

	// to write-and-ingest stage
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/importinto/mockWriteIngestSpecs", "return(true)")
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 2)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepWriteAndIngest, task.Step)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "importing", gotJobInfo.Step)
	// to collect-conflicts state
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 0)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepCollectConflicts, task.Step)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "resolving-conflicts", gotJobInfo.Step)
	// to conflict-resolution state
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 0)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepConflictResolution, task.Step)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "resolving-conflicts", gotJobInfo.Step)
	// on next stage, to post-process stage
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 1)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.ImportStepPostProcess, task.Step)
	var completedMeta taskinfo.TaskMeta
	require.NoError(t, json.Unmarshal(task.Meta, &completedMeta))
	require.EqualValues(t, 3*sourceSubtasks, completedMeta.Summary.ImportedRows)
	gotJobInfo, err = importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, "running", gotJobInfo.Status)
	require.Equal(t, "validating", gotJobInfo.Step)
	// next stage, done
	subtaskMetas, err = ext.OnNextSubtasksBatch(ctx, d, task, 1, ext.GetNextStep(&task.TaskBase))
	require.NoError(t, err)
	require.Len(t, subtaskMetas, 0)
	task.Step = ext.GetNextStep(&task.TaskBase)
	require.Equal(t, proto.StepDone, task.Step)
}

type columnarTestStore struct {
	kv.Storage
	kv.StorageWithPD
	columnarTestPD *columnarTestPD
}

type columnarTestPD struct {
	pdhttp.Client
	addr       string
	secondAddr string
	err        error
}

func (s *columnarTestStore) GetPDHTTPClient() pdhttp.Client { return s.columnarTestPD }

func (s *columnarTestPD) GetStores(context.Context) (*pdhttp.StoresInfo, error) {
	if s.err != nil {
		return nil, s.err
	}
	stores := &pdhttp.StoresInfo{Stores: []pdhttp.StoreInfo{{Store: pdhttp.MetaStore{StatusAddress: s.addr}}}}
	if s.secondAddr != "" {
		stores.Stores = append(stores.Stores, pdhttp.StoreInfo{Store: pdhttp.MetaStore{StatusAddress: s.secondAddr}})
	}
	return stores, nil
}

func TestImportSuspendsTiFlashBeforeIngest(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("CSE columnar storage is NextGen only")
	}
	for _, outcome := range []string{"finished", "failed", "cancelled"} {
		t.Run(outcome, func(t *testing.T) { testImportReplicaLifecycle(t, outcome) })
	}
}

type failingImportScheduler struct {
	scheduler.Scheduler
	attempts *atomic.Int32
}

func (s failingImportScheduler) Init() error {
	s.attempts.Add(1)
	return errors.New("persistent scheduler initialization failure")
}

type retryingImportCleaner struct {
	importinto.ImportCleaner
	calls atomic.Int32
}

func (c *retryingImportCleaner) RecoverImport(ctx context.Context, task *proto.Task) error {
	if c.calls.Add(1) == 1 {
		return errors.New("target runtime temporarily unavailable")
	}
	return c.ImportCleaner.RecoverImport(ctx, task)
}

func TestImportCleanupAfterInitFailure(t *testing.T) {
	for _, scenario := range []string{"failed", "persistent", "unverified", "wrong table", "wrong schema", "delayed"} {
		t.Run(scenario, func(t *testing.T) { testImportWriterDrain(t, "", scenario) })
	}
}

func TestImportReplicaWriterDrain(t *testing.T) {
	for _, outcome := range []string{"cancelled", "failed"} {
		for _, scenario := range []string{"local", "stale step", "lost registration"} {
			t.Run(outcome+"/"+scenario, func(t *testing.T) { testImportWriterDrain(t, outcome, scenario) })
		}
	}
}

func TestImportReplicaAttemptDrain(t *testing.T) {
	for _, step := range []proto.Step{proto.ImportStepCollectConflicts, proto.ImportStepConflictResolution, proto.ImportStepPostProcess} {
		for _, outcome := range []string{"cancelled", "failed"} {
			for _, scenario := range []string{"local", "init failure", "same address"} {
				t.Run(proto.Step2Str(proto.ImportInto, step)+"/"+outcome+"/"+scenario, func(t *testing.T) {
					testImportStepDrain(t, outcome, scenario, step)
				})
			}
		}
	}
	for _, outcome := range []string{"cancelled", "failed"} {
		t.Run("sibling/"+outcome, func(t *testing.T) {
			testImportStepDrain(t, outcome, "sibling", proto.ImportStepWriteAndIngest)
		})
		t.Run("missed reversion/"+outcome, func(t *testing.T) {
			testImportStepDrain(t, outcome, "missed reversion", proto.ImportStepWriteAndIngest)
		})
	}
}

// Skip discovery on the original manager while its attempt keeps running.
type delayedImportPoll struct {
	*storage.TaskManager
	hold    atomic.Bool
	skipped atomic.Int32
}

func (m *delayedImportPoll) GetTaskExecInfoByExecID(ctx context.Context, id string) ([]*storage.TaskExecInfo, error) {
	if m.hold.Load() {
		m.skipped.Add(1)
		return nil, nil
	}
	return m.TaskManager.GetTaskExecInfoByExecID(ctx, id)
}

func TestImportReplicaRecoveryFaults(t *testing.T) {
	for _, scenario := range []string{
		"post-process", "collect-conflicts",
		"other job", "missing table", "zero ID", "missing URI", "missing URI cleanup",
		"retry cancel", "retry cleanup", "live failed", "paused",
	} {
		t.Run(scenario, func(t *testing.T) { testImportWriterDrain(t, "", scenario) })
	}
}

func TestImportReplicaHTTPDrain(t *testing.T) {
	for _, outcome := range []string{"cancelled", "failed"} {
		for _, response := range []string{"success", "undetermined", "not leader", "502", "504", "truncated", "truncated 200"} {
			t.Run(outcome+"/"+response, func(t *testing.T) { testImportWriterDrain(t, outcome, "HTTP "+response) })
		}
	}
}

type ingestStore struct {
	split.SplitClient
	addr string
}

func (s ingestStore) GetStore(context.Context, uint64, ...opt.GetStoreOption) (*metapb.Store, error) {
	return &metapb.Store{StatusAddress: s.addr}, nil
}

func testIngestRequest(t *testing.T, handler http.HandlerFunc) func(context.Context) error {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/write_sst" {
			fmt.Fprint(w, `{"sst_meta":{"id":123}}`)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	client := ingestcli.NewClient(server.URL, 1, false, server.Client(), ingestStore{addr: server.Listener.Addr().String()})
	writer, err := client.WriteClient(t.Context(), 1)
	require.NoError(t, err)
	defer writer.Close()
	written, err := writer.Recv()
	require.NoError(t, err)
	return func(ctx context.Context) error {
		return client.Ingest(ctx, &ingestcli.IngestRequest{
			Region:    &split.RegionInfo{Region: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}},
			WriteResp: written,
		})
	}
}

// Simulate a gateway that can lose the outcome while its upstream is blocked.
func blockedIngest(t *testing.T, response string, started, stopping chan struct{}, release <-chan struct{}) func(context.Context, *proto.Subtask) error {
	reply := make(chan struct{})
	backendDone := make(chan struct{})
	ingest := testIngestRequest(t, func(w http.ResponseWriter, _ *http.Request) {
		go func() {
			close(started)
			<-release
			close(backendDone)
		}()
		<-reply
		var pb errorpb.Error
		switch response {
		case "HTTP success":
			<-backendDone
			w.WriteHeader(http.StatusOK)
			return
		case "HTTP 502":
			w.WriteHeader(http.StatusBadGateway)
			return
		case "HTTP 504":
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		case "HTTP truncated":
			w.Header().Set("Content-Length", "100")
		case "HTTP truncated 200":
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			return
		case "HTTP not leader":
			pb.NotLeader = &errorpb.NotLeader{}
			pb.Message = "ingest_files channel error"
		case "HTTP undetermined":
			pb.UndeterminedResult = &errorpb.UndeterminedResult{}
		}
		data, err := pb.Marshal()
		assert.NoError(t, err)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write(data)
	})
	return func(ctx context.Context, _ *proto.Subtask) error {
		ctx = ingestcli.WithIngestDrain(ctx)
		go func() {
			<-ctx.Done()
			close(stopping)
			close(reply)
		}()
		err := ingest(ctx)
		if ingestcli.HasUnconfirmedIngest(ctx) {
			return storage.ErrIngestUnconfirmed
		}
		return err
	}
}

type waiterPool struct {
	tidbutil.DestroyableSessionPool
	reads      int
	transition func()
	park       func()
}

func (p *waiterPool) Get() (pools.Resource, error) {
	p.reads++
	if p.reads == 2 {
		p.transition()
	}
	if p.reads == 3 && p.park != nil {
		p.park()
	}
	return p.DestroyableSessionPool.Get()
}

// Inject inconsistent persisted metadata. The other job holds a real running
// attempt while the original scheduler tries to finalize cancellation.
func testInvalidImportBinding(ctx context.Context, t *testing.T, mgr *storage.TaskManager, tk *testkit.TestKit, task *proto.Task, scenario string) {
	dom := domain.GetDomain(tk.Session())
	taskID := task.ID
	require.NoError(t, mgr.RevertTask(ctx, taskID, proto.TaskStateRunning, errors.New(storage.TaskCancelMessage)))
	var damaged taskinfo.TaskMeta
	require.NoError(t, json.Unmarshal(task.Meta, &damaged))
	switch scenario {
	case "other job":
		dbName := ast.NewCIStr(damaged.Plan.DBName)
		conn := tk.Session().GetSQLExecutor()
		step := proto.ImportStepWriteAndIngest
		tk.MustExec("create table other(a int)")
		tk.MustExec("alter table other set tiflash replica 1")
		other, err := dom.InfoSchema().TableByName(ctx, dbName, ast.NewCIStr("other"))
		require.NoError(t, err)
		otherID, err := importer.CreateJob(ctx, conn, "test", "other", other.Meta().ID, "root", "", &importer.ImportParameters{}, 123)
		require.NoError(t, err)
		require.NoError(t, importer.StartJob(ctx, conn, otherID, importer.JobStepImporting))
		damaged.JobID, damaged.Plan.TableInfo = otherID, other.Meta()
		require.NoError(t, dom.AlterTableMode(ctx, model.AlterTableModeTarget{
			SchemaID: damaged.Plan.DBID, SchemaName: dbName, TableID: other.Meta().ID, TableName: other.Meta().Name,
			TargetMode: model.TableModeImport, ImportJobID: otherID,
		}))
		otherMeta, err := json.Marshal(damaged)
		require.NoError(t, err)
		otherTaskID, err := mgr.CreateTask(ctx, taskkey.ForJob(otherID), task.Type, task.Keyspace, 1, "", 1, proto.ExtraParams{}, otherMeta)
		require.NoError(t, err)
		otherTask, err := mgr.GetTaskByID(ctx, otherTaskID)
		require.NoError(t, err)
		writer := proto.NewSubtask(step, otherTaskID, task.Type, "writer", 1, proto.EmptyMeta, 1)
		require.NoError(t, mgr.SwitchTaskStep(ctx, otherTask, proto.TaskStateRunning, step, []*proto.Subtask{writer}))
		rows, err := mgr.GetActiveSubtasks(ctx, otherTaskID)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		token, err := storage.ClaimImportWriter(ctx, mgr, rows[0])
		require.NoError(t, err)
		defer func() {
			got, err := mgr.GetSubtaskCheckpoint(ctx, rows[0].ID)
			require.NoError(t, err)
			require.Equal(t, token, got)
			other, err := dom.InfoSchema().TableByName(ctx, dbName, ast.NewCIStr("other"))
			require.NoError(t, err)
			require.Equal(t, model.TableModeImport, other.Meta().Mode)
			require.Equal(t, otherID, other.Meta().SuspendedTiFlashReplica.JobID)
			job, err := importer.GetJob(ctx, conn, otherID, "root", true)
			require.NoError(t, err)
			require.Equal(t, importer.JobStatusRunning, job.Status)
		}()
	case "missing table":
		damaged.Plan.TableInfo = nil
	case "zero ID":
		damaged.Plan.TableInfo.ID = 0
	case "missing URI", "missing URI cleanup":
		damaged.Plan.CloudStorageURI = ""
	}
	damagedMeta, err := json.Marshal(damaged)
	require.NoError(t, err)
	_, err = mgr.ExecuteSQLWithNewSession(ctx, "update mysql.tidb_global_task set meta=%? where id=%?", damagedMeta, taskID)
	require.NoError(t, err)
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	if scenario == "missing URI cleanup" {
		require.ErrorContains(t, (&importinto.ImportCleaner{}).RecoverImport(ctx, task), "incomplete plan")
	} else {
		sch := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, scheduler.NewParamForTest(mgr, dom))
		require.Error(t, sch.OnDone(ctx, nil, task))
	}
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateAwaitingResolution, task.State)
}

func testImportWriterDrain(t *testing.T, outcome, scenario string) {
	step := proto.ImportStepWriteAndIngest
	switch scenario {
	case "post-process":
		step = proto.ImportStepPostProcess
	case "collect-conflicts":
		step = proto.ImportStepCollectConflicts
	}
	testImportStepDrain(t, outcome, scenario, step)
}

func testImportStepDrain(t *testing.T, outcome, scenario string, step proto.Step) {
	if kerneltype.IsClassic() {
		t.Skip("NextGen import recovery")
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")
	tk.MustExec("alter table t set tiflash replica 1")
	ctx := util.WithInternalSourceType(context.Background(), "taskManager")
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	current := func() *model.TableInfo {
		table, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("t"))
		require.NoError(t, err)
		return table.Meta()
	}
	conn := tk.Session().GetSQLExecutor()
	jobID, err := importer.CreateJob(ctx, conn, "test", "t", current().ID, "root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	require.NoError(t, importer.StartJob(ctx, conn, jobID, importer.JobStepImporting))
	meta, err := json.Marshal(&taskinfo.TaskMeta{JobID: jobID, Plan: importer.Plan{
		DBID: db.ID, DBName: "test", TableInfo: current(), CloudStorageURI: "file://" + t.TempDir(),
		ColumnarStoreType: "columnar", DisableTiKVImportMode: true,
	}})
	require.NoError(t, err)
	if scenario == "wrong table" || scenario == "wrong schema" {
		tk.MustExec("create table other(a int)")
		other, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("other"))
		require.NoError(t, err)
		var plan taskinfo.TaskMeta
		require.NoError(t, json.Unmarshal(meta, &plan))
		if scenario == "wrong table" {
			plan.Plan.TableInfo = other.Meta()
		} else {
			plan.Plan.DBID = db.ID + 10000
		}
		meta, err = json.Marshal(plan)
		require.NoError(t, err)
	}
	require.NoError(t, dom.AlterTableMode(ctx, model.AlterTableModeTarget{
		SchemaID: db.ID, SchemaName: db.Name, TableID: current().ID, TableName: current().Name,
		TargetMode: model.TableModeImport, ImportJobID: jobID,
	}))
	mgr := storage.NewTaskManager(dom.SysSessionPool())
	old, _ := storage.GetTaskManager()
	storage.SetTaskManager(mgr)
	defer storage.SetTaskManager(old)
	require.NoError(t, mgr.InitMeta(ctx, "writer", handle.GetTargetScope()))
	taskID, err := mgr.CreateTask(ctx, taskkey.ForJob(jobID), proto.ImportInto, store.GetKeyspace(), 1, handle.GetTargetScope(), 1, proto.ExtraParams{}, meta)
	require.NoError(t, err)
	task, err := mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	pending := []*proto.Subtask{proto.NewSubtask(step, taskID, task.Type, "writer", 1, []byte("{}"), 1)}
	sibling := scenario == "sibling" || scenario == "missed reversion"
	if sibling {
		pending = append(pending, proto.NewSubtask(step, taskID, task.Type, "peer", 1, []byte("{}"), 2))
	}
	require.NoError(t, mgr.SwitchTaskStep(ctx, task, proto.TaskStateRunning, step, pending))
	subs, err := mgr.GetActiveSubtasks(ctx, taskID)
	require.NoError(t, err)
	require.Len(t, subs, len(pending))
	testutil.ReduceCheckInterval(t)
	if scenario == "paused" {
		_, err := mgr.PauseTask(ctx, task.Key)
		require.NoError(t, err)
		require.NoError(t, mgr.PausedTask(ctx, taskID))
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		paused, err := handle.WaitTaskDoneOrPausedWithResult(waitCtx, taskID)
		require.NoError(t, err)
		require.Equal(t, proto.TaskStatePaused, paused.State)
		return
	}
	if scenario == "retry cancel" || scenario == "retry cleanup" || scenario == "live failed" {
		pool := &waiterPool{DestroyableSessionPool: dom.SysSessionPool()}
		// Change the row between the base and full reads. A subsequent poll
		// must return the new repair error while the table is still suspended.
		state := proto.TaskStateFailed
		if scenario == "retry cancel" {
			require.NoError(t, mgr.AwaitingResolveTask(ctx, taskID, proto.TaskStateRunning, errors.New("needs repair")))
			pool.transition = func() {
				require.NoError(t, mgr.CancelTask(ctx, taskID))
				state = proto.TaskStateCancelling
			}
		} else {
			require.NoError(t, mgr.FailTask(ctx, taskID, proto.TaskStateRunning, errors.New("failed")))
			pool.transition = func() {
				if scenario == "retry cleanup" {
					require.NoError(t, mgr.RevertTask(ctx, taskID, proto.TaskStateFailed, errors.New("recovering")))
					state = proto.TaskStateReverting
				}
			}
		}
		pool.park = func() {
			require.NoError(t, mgr.AwaitingResolveTask(ctx, taskID, state, errors.New("verify executor")))
		}
		storage.SetTaskManager(storage.NewTaskManager(pool))
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		result, err := handle.WaitTaskDoneOrPausedWithResult(waitCtx, taskID)
		require.ErrorContains(t, err, "verify executor")
		require.Equal(t, proto.TaskStateAwaitingResolution, result.State)
		require.Equal(t, model.TableModeImport, current().Mode)
		require.NotNil(t, current().SuspendedTiFlashReplica)
		return
	}
	orphan := step != proto.ImportStepWriteAndIngest
	if (orphan && outcome == "") || scenario == "persistent" || scenario == "unverified" || scenario == "delayed" {
		if orphan || scenario == "unverified" {
			require.NoError(t, mgr.StartSubtask(ctx, subs[0].ID, "writer"))
		}
		execID := "writer"
		if scenario != "delayed" {
			require.NoError(t, mgr.DeleteDeadNodes(ctx, []string{"writer"}))
			execID = "idle"
			require.NoError(t, mgr.InitMeta(ctx, execID, handle.GetTargetScope()))
		}
		idle, err := taskexecutor.NewManager(ctx, store, execID, mgr, proto.NodeResourceForTest)
		require.NoError(t, err)
		require.NoError(t, idle.Start())
		defer idle.Stop()
		require.NoError(t, mgr.CancelTask(ctx, taskID))
		var attempts atomic.Int32
		scheduler.RegisterSchedulerFactory(proto.ImportInto, func(context.Context, *proto.Task, scheduler.Param) scheduler.Scheduler {
			return failingImportScheduler{attempts: &attempts}
		})
		defer scheduler.RegisterSchedulerFactory(proto.ImportInto, importinto.NewImportScheduler)
		retry := &retryingImportCleaner{}
		blocked, resume := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		if scenario == "delayed" {
			scheduler.RegisterCleanerFactory(proto.ImportInto, func() scheduler.Cleaner { return retry })
			defer scheduler.RegisterCleanerFactory(proto.ImportInto, func() scheduler.Cleaner { return &importinto.ImportCleaner{} })
			hold := sync.OnceFunc(func() {
				close(blocked)
				<-resume
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionAlterTableMode {
					hold()
				}
			})
		}
		owner := scheduler.NewManager(ctx, store, mgr, execID, proto.NodeResourceForTest)
		owner.Start()
		defer owner.Stop()
		defer unblock()
		waitCtx, cancel := context.WithTimeout(ctx, 7*time.Second)
		defer cancel()
		waited := make(chan error, 1)
		go func() { waited <- handle.WaitTaskDoneByKey(waitCtx, taskkey.ForJob(jobID)) }()
		if orphan || scenario == "unverified" {
			require.ErrorContains(t, <-waited, "writer")
			task, err = mgr.GetTaskByID(ctx, taskID)
			require.NoError(t, err)
			require.Equal(t, proto.TaskStateAwaitingResolution, task.State)
			require.ErrorContains(t, task.Error, "writer")
			if orphan {
				require.ErrorContains(t, task.Error, proto.Step2Str(task.Type, step))
				require.GreaterOrEqual(t, attempts.Load(), int32(2))
				require.Equal(t, model.TableModeImport, current().Mode)
				job, err := importer.GetJob(ctx, conn, jobID, "root", true)
				require.NoError(t, err)
				require.Equal(t, importer.JobStatusRunning, job.Status)
			}
			require.NotNil(t, current().SuspendedTiFlashReplica)
			return
		}
		if scenario == "delayed" {
			select {
			case <-blocked:
			case <-waitCtx.Done():
				t.Fatal("reset was not submitted")
			}
			select {
			case err := <-waited:
				t.Fatalf("waiter returned before reset: %v", err)
			case <-time.After(650 * time.Millisecond):
			}
			require.GreaterOrEqual(t, retry.calls.Load(), int32(2))
			require.NotNil(t, current().SuspendedTiFlashReplica)
			stillRunning, err := mgr.GetTaskByID(ctx, taskID)
			require.NoError(t, err)
			require.Equal(t, proto.TaskStateReverting, stillRunning.State)
			unblock()
		}
		require.NoError(t, <-waited)
		require.GreaterOrEqual(t, attempts.Load(), int32(2))
		job, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "cancelled", job.Status)
		require.Equal(t, model.TableModeNormal, current().Mode)
		require.NotNil(t, current().TiFlashReplica)
		return
	}
	if outcome != "" {
		ctrl := gomock.NewController(t)
		started, stopping, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		poll := &delayedImportPoll{TaskManager: mgr}
		var posts atomic.Int32
		var ingest func(context.Context) error
		writerCtx := make(chan context.Context, 1)
		var peerToken string
		var peerID int64
		if sibling {
			ingest = testIngestRequest(t, func(w http.ResponseWriter, _ *http.Request) {
				posts.Add(1)
				w.WriteHeader(http.StatusOK)
			})
			for _, st := range subs {
				if st.ExecID == "peer" {
					peerID = st.ID
					peerToken, err = storage.ClaimImportWriter(ctx, mgr, st)
					require.NoError(t, err)
				}
			}
			require.NotEmpty(t, peerToken)
		}
		run := func(ctx context.Context, _ *proto.Subtask) error {
			writerCtx <- ctx
			close(started)
			<-ctx.Done()
			close(stopping)
			<-release
			return ctx.Err()
		}
		httpCase := strings.HasPrefix(scenario, "HTTP ")
		if httpCase {
			run = blockedIngest(t, scenario, started, stopping, release)
		}
		ext := testutil.GetCommonTaskExecutorExt(ctrl, func(task *proto.Task) (execute.StepExecutor, error) {
			return testutil.GetCommonStepExecutor(ctrl, task.Step, run), nil
		})
		original := taskexecutor.GetTaskExecutorFactory(proto.ImportInto)
		defer taskexecutor.RegisterTaskType(proto.ImportInto, original)
		taskexecutor.RegisterTaskType(proto.ImportInto, func(ctx context.Context, task *proto.Task, param taskexecutor.Param) taskexecutor.TaskExecutor {
			exec := taskexecutor.NewBaseTaskExecutor(ctx, task, param)
			exec.Extension = ext
			return exec
		})
		workers, err := taskexecutor.NewManager(ctx, store, "writer", poll, proto.NodeResourceForTest)
		require.NoError(t, err)
		require.NoError(t, workers.Start())
		defer workers.Stop()
		defer unblock()
		wait := func(ch <-chan struct{}) {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for import writer or scheduler")
			}
		}
		wait(started)
		delayed := scenario == "same address" || sibling
		if delayed {
			poll.hold.Store(true)
			require.Eventually(t, func() bool { return poll.skipped.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
		}
		if sibling {
			require.NoError(t, storage.ReleaseImportWriter(ctx, mgr, peerID, peerToken, true))
		}
		if outcome == "failed" {
			require.NoError(t, mgr.FailTask(ctx, taskID, proto.TaskStateRunning, errors.New("scheduler failed")))
			failed, err := mgr.GetTaskByID(ctx, taskID)
			require.NoError(t, err)
			require.ErrorContains(t, (&importinto.ImportCleaner{}).Clean(ctx, failed), "drain subtasks")
		} else {
			require.NoError(t, mgr.CancelTask(ctx, taskID))
		}
		task, err = mgr.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		if scenario == "same address" {
			require.NoError(t, mgr.DeleteDeadNodes(ctx, []string{"writer"}))
			require.NoError(t, mgr.InitMeta(ctx, "writer", handle.GetTargetScope()))
			replacement, err := taskexecutor.NewManager(ctx, store, "writer", mgr, proto.NodeResourceForTest)
			require.NoError(t, err)
			require.NoError(t, replacement.Start())
			defer replacement.Stop()
		}
		var attempts atomic.Int32
		done := make(chan struct{})
		if scenario == "init failure" {
			scheduler.RegisterSchedulerFactory(proto.ImportInto, func(context.Context, *proto.Task, scheduler.Param) scheduler.Scheduler {
				return failingImportScheduler{attempts: &attempts}
			})
			defer scheduler.RegisterSchedulerFactory(proto.ImportInto, importinto.NewImportScheduler)
			owner := scheduler.NewManager(ctx, store, mgr, "writer", proto.NodeResourceForTest)
			owner.Start()
			defer owner.Stop()
		} else {
			scheduleCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			sch := importinto.NewImportScheduler(scheduleCtx, task, scheduler.NewParamForTest(mgr, dom))
			require.NoError(t, sch.Init())
			go func() {
				defer close(done)
				sch.ScheduleTask()
			}()
			defer func() {
				cancel()
				<-done
				sch.Close()
			}()
		}
		waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		waited := make(chan error, 1)
		go func() { waited <- handle.WaitTaskDoneByKey(waitCtx, task.Key) }()
		checkHeld := func() {
			select {
			case result := <-waited:
				t.Fatalf("waiter returned before original attempt exited: %v", result)
			case <-time.After(500 * time.Millisecond):
			}
			live, err := mgr.GetTaskByID(ctx, taskID)
			require.NoError(t, err)
			require.Equal(t, proto.TaskStateReverting, live.State)
			require.Equal(t, model.TableModeImport, current().Mode)
			require.Nil(t, current().TiFlashReplica)
			require.Equal(t, jobID, current().SuspendedTiFlashReplica.JobID)
			job, err := importer.GetJob(ctx, conn, jobID, "root", true)
			require.NoError(t, err)
			require.Equal(t, importer.JobStatusRunning, job.Status)
		}
		if delayed {
			checkHeld()
			if scenario == "missed reversion" {
				// Simulate the peer being unreachable for an entire heartbeat
				// timeout. Its original manager only polls again after repair.
				_, err := mgr.ExecuteSQLWithNewSession(ctx, `update mysql.tidb_background_subtask
					set state_update_time=0 where task_key=%? and exec_id='writer'`, storage.TaskIDToKey(taskID))
				require.NoError(t, err)
				require.ErrorContains(t, <-waited, "unconfirmed")
				wait(done)
				parked, err := mgr.GetTaskByID(ctx, taskID)
				require.NoError(t, err)
				require.Equal(t, proto.TaskStateAwaitingResolution, parked.State)
			}
			if scenario == "sibling" {
				// Even before its next discovery poll, this writer must refuse
				// a new submission once cancellation has reached SYSTEM.
				require.ErrorIs(t, ingest(ingestcli.WithIngestDrain(<-writerCtx)), context.Canceled)
				require.Zero(t, posts.Load())
			}
			poll.hold.Store(false)
		}
		wait(stopping)
		if sibling {
			if scenario == "sibling" {
				checkHeld()
				unblock()
				require.ErrorContains(t, <-waited, peerToken)
				wait(done)
				left, err := mgr.GetActiveSubtasks(ctx, taskID)
				require.NoError(t, err)
				require.Len(t, left, 1)
				require.Equal(t, peerID, left[0].ID)
			}
			held, err := mgr.GetSubtaskCheckpoint(ctx, peerID)
			require.NoError(t, err)
			require.Equal(t, "unconfirmed:"+peerToken, held)
			require.Equal(t, model.TableModeImport, current().Mode)
			require.NotNil(t, current().SuspendedTiFlashReplica)
			return
		}
		if httpCase && scenario != "HTTP success" {
			wait(done)
			require.ErrorContains(t, <-waited, "unconfirmed")
			task, err = mgr.GetTaskByID(ctx, taskID)
			require.NoError(t, err)
			require.Equal(t, proto.TaskStateAwaitingResolution, task.State)
			require.ErrorContains(t, task.Error, "unconfirmed:writer/")
			require.Equal(t, model.TableModeImport, current().Mode)
			require.Nil(t, current().TiFlashReplica)
			require.Equal(t, jobID, current().SuspendedTiFlashReplica.JobID)
			job, err := importer.GetJob(ctx, conn, jobID, "root", true)
			require.NoError(t, err)
			require.Equal(t, importer.JobStatusRunning, job.Status)
			return
		}
		if scenario == "stale step" || scenario == "lost registration" {
			if scenario == "lost registration" {
				require.NoError(t, mgr.DeleteDeadNodes(ctx, []string{"writer"}))
			}
			require.NoError(t, mgr.InitMeta(ctx, "idle", handle.GetTargetScope()))
			// Simulate a late assignment from a balancer using an older task
			// snapshot. Even a persisted move cannot transfer the attempt.
			_, err := mgr.ExecuteSQLWithNewSession(ctx,
				"update mysql.tidb_background_subtask set exec_id='idle' where id=%?", subs[0].ID)
			require.NoError(t, err)
			idle, err := taskexecutor.NewManager(ctx, store, "idle", mgr, proto.NodeResourceForTest)
			require.NoError(t, err)
			require.NoError(t, idle.Start())
			defer idle.Stop()
		}
		// Keep RunSubtask blocked across multiple scheduler and executor ticks.
		checkHeld()
		active, err := mgr.GetActiveSubtasks(ctx, taskID)
		require.NoError(t, err)
		require.Len(t, active, 1)
		require.Equal(t, proto.SubtaskStateRunning, active[0].State)
		unblock()
		require.NoError(t, <-waited)
		if scenario == "init failure" {
			require.GreaterOrEqual(t, attempts.Load(), int32(2))
		} else {
			wait(done)
		}
		finished, err := mgr.GetTaskByIDWithHistory(ctx, taskID)
		require.NoError(t, err)
		require.Equal(t, proto.TaskStateReverted, finished.State)
		require.Equal(t, model.TableModeNormal, current().Mode)
		require.NotNil(t, current().TiFlashReplica)
		require.Nil(t, current().SuspendedTiFlashReplica)
		job, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, importer.JobStepImporting, job.Step)
		require.Equal(t, outcome, job.Status)
		return
	}
	initErr := errors.New("replacement scheduler failed")
	cleaner := &importinto.ImportCleaner{}
	require.NoError(t, mgr.CancelSubtask(ctx, "writer", taskID))
	switch scenario {
	case "other job", "missing table", "zero ID", "missing URI", "missing URI cleanup":
		testInvalidImportBinding(ctx, t, mgr, tk, task, scenario)
		require.Equal(t, jobID, current().SuspendedTiFlashReplica.JobID)
		job, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, importer.JobStatusRunning, job.Status)
		return
	}
	if scenario == "wrong table" || scenario == "wrong schema" {
		require.NoError(t, mgr.FailTask(ctx, taskID, proto.TaskStateRunning, initErr))
		task, err = mgr.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		require.ErrorContains(t, cleaner.Clean(ctx, task), "mismatch")
		task, err = mgr.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		require.Equal(t, proto.TaskStateAwaitingResolution, task.State)
		require.Equal(t, jobID, current().SuspendedTiFlashReplica.JobID)
		job, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "running", job.Status)
		return
	}
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	// A failed replacement must not use metadata for a different job.
	require.NoError(t, mgr.FailTask(ctx, taskID, task.State, initErr))
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	task.Key = taskkey.ForJob(jobID + 1)
	require.ErrorContains(t, cleaner.Clean(ctx, task), "mismatch")
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateAwaitingResolution, task.State)
	require.NotNil(t, current().SuspendedTiFlashReplica)
	// Retry with the original binding, including a second cleanup attempt.
	require.NoError(t, mgr.FailTask(ctx, taskID, task.State, initErr))
	for range 2 {
		task, err = mgr.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		require.NoError(t, cleaner.Clean(ctx, task))
		require.NotNil(t, current().TiFlashReplica)
		require.Equal(t, model.TableModeNormal, current().Mode)
		job, err := importer.GetJob(ctx, conn, jobID, "root", true)
		require.NoError(t, err)
		require.Equal(t, "failed", job.Status)
	}
}

func testImportReplicaLifecycle(t *testing.T, outcome string) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int) partition by hash(a) partitions 2")
	tk.MustExec("alter table t set tiflash replica 2 location labels 'zone', 'rack'")
	ctx := util.WithInternalSourceType(context.Background(), "taskManager")
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tableInfo := func() *model.TableInfo {
		tbl, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("t"))
		require.NoError(t, err)
		return tbl.Meta()
	}
	parts := tableInfo().Partition.Definitions
	for _, part := range parts {
		require.NoError(t, dom.DDLExecutor().UpdateTableReplicaInfo(tk.Session(), part.ID, true))
	}
	original := tableInfo()
	require.True(t, original.TiFlashReplica.Available)
	planned := original.Clone()
	if outcome == "finished" {
		// The replica was added after the plan was captured.
		planned.TiFlashReplica = nil
	}
	conn := tk.Session().GetSQLExecutor()
	jobID, err := importer.CreateJob(ctx, conn, "test", "t", original.ID, "root", "", &importer.ImportParameters{}, 123)
	require.NoError(t, err)
	require.NoError(t, importer.StartJob(ctx, conn, jobID, importer.JobStepGlobalSorting))
	meta, err := json.Marshal(&taskinfo.TaskMeta{JobID: jobID, Plan: importer.Plan{
		DBID:                  db.ID,
		DBName:                "test",
		TableInfo:             planned,
		CloudStorageURI:       "file://" + t.TempDir(),
		DisableTiKVImportMode: true,
		ColumnarStoreType:     "columnar",
	}})
	require.NoError(t, err)
	task := &proto.Task{
		TaskBase: proto.TaskBase{
			ID:            1,
			Type:          proto.ImportInto,
			Key:           taskkey.ForJobInKeyspace(store.GetKeyspace(), jobID),
			Keyspace:      store.GetKeyspace(),
			Step:          proto.ImportStepMergeSort,
			State:         proto.TaskStateRunning,
			RequiredSlots: 1,
			MaxNodeCount:  1,
		},
		Meta: meta,
	}
	testStore := &columnarTestStore{Storage: store, columnarTestPD: &columnarTestPD{}}
	var observed atomic.Int32
	serve := func(response string) *httptest.Server {
		// A cancelled sibling request can still be running on the server when
		// the client returns. Drain each round before changing its response.
		observed.Store(0)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			assert.Equal(t, fmt.Sprint(store.GetCodec().GetKeyspaceID()), query.Get("keyspace_id"))
			assert.Contains(t, []string{fmt.Sprint(parts[0].ID), fmt.Sprint(parts[1].ID)}, query.Get("table_id"))
			observed.Add(1)
			if response == "unavailable" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, response)
		}))
		testStore.columnarTestPD.addr = server.Listener.Addr().String()
		return server
	}
	pool := pools.NewResourcePool(func() (pools.Resource, error) { return tk.Session(), nil }, 1, 1, time.Second)
	defer pool.Close()
	runtime := newImportTestRuntime(gomock.NewController(t), testStore, pool)
	runtime.EXPECT().AlterTableMode(gomock.Any(), gomock.Any()).DoAndReturn(dom.AlterTableMode).Times(2)
	mgr := storage.NewTaskManager(pool)
	param := scheduler.NewParamForTest(mgr, runtime)
	ext := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, param)
	taskHandle := scheduler.NewManager(ctx, store, mgr, "host:port", proto.NodeResourceForTest).MockScheduler(task)
	checkPending := func(response string) {
		server := serve(response)
		defer server.Close()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := ext.OnNextSubtasksBatch(ctx, taskHandle, task, 1, proto.ImportStepWriteAndIngest)
			assert.ErrorContains(c, err, "waiting for columnar replica synchronization")
			assert.True(c, ext.IsRetryableErr(err))
			assert.Positive(c, observed.Load())
		}, 6*time.Second, 100*time.Millisecond)
	}
	// An initial build is still running. Wait before removing the replica.
	if outcome == "failed" {
		testStore.columnarTestPD.err = errors.New("PD unavailable")
		_, err := ext.OnNextSubtasksBatch(ctx, taskHandle, task, 1, proto.ImportStepWriteAndIngest)
		require.ErrorContains(t, err, "PD unavailable")
		require.True(t, ext.IsRetryableErr(err))
		testStore.columnarTestPD.err = nil
		// A scheduler tick during backoff should not contact PD or TiKV.
		_, err = ext.OnNextSubtasksBatch(ctx, taskHandle, task, 1, proto.ImportStepWriteAndIngest)
		require.ErrorContains(t, err, "waiting for columnar replica synchronization")
		require.Zero(t, observed.Load())
		ext = importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, param)
		checkPending("unavailable")
	}
	checkPending(`{"ready":1,"total":2}`)
	require.NotNil(t, tableInfo().TiFlashReplica)
	// The DDL is visible in TiDB but CSE still serves the old replica.
	checkPending(`{"ready":2,"total":2}`)
	checkPending(`{"ready":0,"total":0}`)
	require.Nil(t, tableInfo().TiFlashReplica)
	require.Equal(t, model.TableModeImport, tableInfo().Mode)
	if outcome == "cancelled" {
		// A legacy plan can be picked up by a scheduler with different defaults.
		var legacy taskinfo.TaskMeta
		require.NoError(t, json.Unmarshal(task.Meta, &legacy))
		legacy.Plan.ColumnarStoreType = ""
		task.Meta, err = json.Marshal(legacy)
		require.NoError(t, err)
		config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "tiflash" })
	}

	// A new scheduler must resume the wait without recording the empty replica.
	server := serve(`{"ready":0,"total":2}`)
	defer server.Close()
	ext = importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, param)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/importinto/mockWriteIngestSpecs", "return(true)")
	if outcome == "finished" {
		for _, body := range []string{`{"total":2}`, `{"total":2,"ready":null}`, `{"ready":0}`, `{"ready":0,"total":null}`} {
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }))
			testStore.columnarTestPD.secondAddr = second.Listener.Addr().String()
			ext = importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, param)
			specs, err := ext.OnNextSubtasksBatch(ctx, taskHandle, task, 1, proto.ImportStepWriteAndIngest)
			second.Close()
			require.Error(t, err, body)
			require.True(t, ext.IsRetryableErr(err))
			require.Empty(t, specs)
		}
		second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"ready":0,"total":0}`) }))
		defer second.Close()
		testStore.columnarTestPD.secondAddr = second.Listener.Addr().String()
		observed.Store(0)
		ext = importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, param)
	}
	if outcome == "failed" {
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/importinto/failWhenDispatchWriteIngestSubtask", "return(true)")
		_, err = ext.OnNextSubtasksBatch(ctx, nil, task, 1, proto.ImportStepWriteAndIngest)
		require.ErrorContains(t, err, "injected error")
		task.State = proto.TaskStateReverting
		task.Error = err
	} else {
		subtasks, err := ext.OnNextSubtasksBatch(ctx, taskHandle, task, 1, proto.ImportStepWriteAndIngest)
		require.NoError(t, err)
		require.Len(t, subtasks, 2)
		require.Nil(t, tableInfo().TiFlashReplica)
		task.Step = proto.ImportStepPostProcess
		if outcome == "cancelled" {
			task.State = proto.TaskStateReverting
			task.Error = errors.New(storage.TaskCancelMessage)
		}
	}
	require.EqualValues(t, 2, observed.Load())
	require.NoError(t, ext.OnDone(ctx, nil, task))
	job, err := importer.GetJob(ctx, conn, jobID, "root", true)
	require.NoError(t, err)
	require.Equal(t, outcome, job.Status)
	require.Nil(t, tableInfo().SuspendedTiFlashReplica)
	require.Equal(t, model.TableModeNormal, tableInfo().Mode)
	require.Equal(t, &model.TiFlashReplicaInfo{Count: 2, LocationLabels: []string{"zone", "rack"}}, tableInfo().TiFlashReplica)
}

func TestImportReplicaQueuedSuspend(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("NextGen replica suspension")
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	for _, scenario := range []string{"intact", "missing URI", "wrong store"} {
		t.Run(scenario, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			ctx := util.WithInternalSourceType(t.Context(), "taskManager")
			db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
			require.True(t, ok)
			tk.MustExec("create table test.t(a int)")
			tk.MustExec("alter table test.t set tiflash replica 1")
			current := func() *model.TableInfo {
				tbl, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("t"))
				require.NoError(t, err)
				return tbl.Meta()
			}
			conn := tk.Session().GetSQLExecutor()
			jobID, err := importer.CreateJob(ctx, conn, "test", "t", current().ID, "root", "", &importer.ImportParameters{}, 123)
			require.NoError(t, err)
			require.NoError(t, importer.StartJob(ctx, conn, jobID, importer.JobStepGlobalSorting))
			target := model.AlterTableModeTarget{SchemaID: db.ID, SchemaName: db.Name, TableID: current().ID,
				TableName: current().Name, TargetMode: model.TableModeImport, ImportJobID: jobID}
			atOwner, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			hold := sync.OnceFunc(func() { close(atOwner); <-resume })
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionAlterTableMode {
					hold()
				}
			})
			suspended := make(chan error, 1)
			go func() { suspended <- dom.AlterTableMode(ctx, target) }()
			select {
			case <-atOwner:
			case <-time.After(5 * time.Second):
				t.Fatal("suspension did not reach DDL owner")
			}
			require.Nil(t, current().SuspendedTiFlashReplica)
			plan := importer.Plan{DBID: db.ID, DBName: "test", TableInfo: current(), CloudStorageURI: "file://" + t.TempDir(),
				ColumnarStoreType: "columnar", DisableTiKVImportMode: true}
			switch scenario {
			case "missing URI":
				plan.CloudStorageURI = ""
			case "wrong store":
				plan.ColumnarStoreType = "tiflash"
			}
			meta, err := json.Marshal(taskinfo.TaskMeta{JobID: jobID, Plan: plan})
			require.NoError(t, err)
			task := &proto.Task{TaskBase: proto.TaskBase{ID: jobID, Type: proto.ImportInto, Keyspace: store.GetKeyspace(),
				Key: taskkey.ForJob(jobID), Step: proto.ImportStepMergeSort, State: proto.TaskStateReverting},
				Meta: meta, Error: errors.New(storage.TaskCancelMessage)}
			// The first session reads the durable job. Hold the second, which
			// finalizes cancellation, until the queued suspension has committed.
			atUpdate, update := make(chan struct{}), make(chan struct{})
			finish := sync.OnceFunc(func() { close(update) })
			defer finish()
			pool := &waiterPool{DestroyableSessionPool: dom.SysSessionPool(), transition: func() { close(atUpdate); <-update }}
			runtime := sqlsvrapimock.NewMockRuntime(gomock.NewController(t))
			runtime.EXPECT().Store().Return(store).AnyTimes()
			runtime.EXPECT().SysSessionPool().Return(pool).AnyTimes()
			runtime.EXPECT().AlterTableMode(gomock.Any(), gomock.Any()).DoAndReturn(dom.AlterTableMode).AnyTimes()
			sch := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task,
				scheduler.NewParamForTest(storage.NewTaskManager(pool), runtime))
			result := make(chan error, 1)
			go func() { result <- sch.OnDone(ctx, nil, task) }()
			require.Eventually(t, func() bool {
				select {
				case <-atUpdate:
					return true
				default:
					return len(tk.MustQuery("select job_id from mysql.tidb_ddl_job").Rows()) >= 2
				}
			}, 5*time.Second, 10*time.Millisecond)
			release()
			require.NoError(t, <-suspended)
			finish()
			require.NoError(t, <-result)
			job, err := importer.GetJob(ctx, conn, jobID, "root", true)
			require.NoError(t, err)
			require.Equal(t, "cancelled", job.Status)
			require.Equal(t, model.TableModeNormal, current().Mode)
			require.Nil(t, current().SuspendedTiFlashReplica)
			require.NotNil(t, current().TiFlashReplica)
			require.ErrorContains(t, dom.AlterTableMode(ctx, target), "stale TiFlash suspension")
		})
	}
}

func TestImportReplicaCleanup(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
	if kerneltype.IsClassic() {
		t.Skip("NextGen import recovery")
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	ctx := util.WithInternalSourceType(t.Context(), "taskManager")
	mgr := storage.NewTaskManager(dom.SysSessionPool())
	old, _ := storage.GetTaskManager()
	storage.SetTaskManager(mgr)
	defer storage.SetTaskManager(old)
	conn := tk.Session().GetSQLExecutor()
	for _, scenario := range []string{"late", "closed before finalization", "competing", "drop table", "drop database", "failed cleanup", "ordinary", "authorized"} {
		t.Run(scenario, func(t *testing.T) {
			tk.MustExec("create database d")
			defer tk.MustExec("drop database if exists d")
			tk.MustExec("create table d.t(a int)")
			if scenario != "late" && scenario != "closed before finalization" {
				tk.MustExec("alter table d.t set tiflash replica 1")
			}
			db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("d"))
			require.True(t, ok)
			tbl, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("t"))
			require.NoError(t, err)
			create := func() int64 {
				id, err := importer.CreateJob(ctx, conn, "d", "t", tbl.Meta().ID, "root", "", &importer.ImportParameters{}, 123)
				require.NoError(t, err)
				require.NoError(t, importer.StartJob(ctx, conn, id, importer.JobStepGlobalSorting))
				return id
			}
			if scenario == "authorized" {
				tk.MustExec("create user 'writer'@'%'")
				tk.MustExec("grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'writer'@'%'")
				defer tk.MustExec("drop user 'writer'@'%'")
				tk.MustExec("alter database d read only = 1")
			}
			var bypass bool
			if scenario == "authorized" {
				writer := testkit.NewTestKit(t, store)
				require.NoError(t, writer.Session().Auth(&auth.UserIdentity{Username: "writer", Hostname: "%"}, nil, nil, nil))
				bypass = privilege.CanWriteReadOnlySchema(writer.Session(), "d")
				require.True(t, bypass)
			}
			target := model.AlterTableModeTarget{
				SchemaID: db.ID, SchemaName: db.Name, TableID: tbl.Meta().ID, TableName: tbl.Meta().Name,
				TargetMode: model.TableModeImport, ImportJobID: create(),
			}
			cancelID := target.ImportJobID
			if scenario == "competing" {
				cancelID = create()
			}
			meta, err := json.Marshal(&taskinfo.TaskMeta{JobID: cancelID, Plan: importer.Plan{
				DBID: db.ID, DBName: "d", TableInfo: tbl.Meta(), SchemaReadOnlyBypass: bypass,
				CloudStorageURI:   "file://" + t.TempDir(),
				ColumnarStoreType: "columnar", DisableTiKVImportMode: true,
			}})
			require.NoError(t, err)
			task := &proto.Task{TaskBase: proto.TaskBase{ID: cancelID, Keyspace: store.GetKeyspace(), Type: proto.ImportInto,
				Key:   taskkey.ForJobInKeyspace(store.GetKeyspace(), cancelID),
				State: proto.TaskStateReverting, Step: proto.StepInit}, Meta: meta, Error: errors.New(storage.TaskCancelMessage)}
			sch := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, scheduler.NewParamForTest(mgr, dom))
			switch scenario {
			case "ordinary", "authorized":
				if scenario == "ordinary" {
					tk.MustExec("alter database d read only = 1")
				}
				defer tk.MustExec("alter database d read only = 0")
				wrong := target
				wrong.ImportJobID += 1000
				require.ErrorContains(t, dom.AlterTableMode(ctx, wrong), "stale TiFlash suspension")
				wrong.ImportJobID = 0
				require.Error(t, dom.AlterTableMode(ctx, wrong))
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"ready":1,"total":1}`) }))
				defer server.Close()
				testStore := &columnarTestStore{Storage: store, columnarTestPD: &columnarTestPD{addr: server.Listener.Addr().String()}}
				runtime := newImportTestRuntime(gomock.NewController(t), testStore, nil)
				runtime.EXPECT().AlterTableMode(gomock.Any(), gomock.Any()).DoAndReturn(dom.AlterTableMode)
				replacement := importinto.NewImportSchedulerForTest(proto.ImportStepEncodeAndSort, task, scheduler.NewParamForTest(mgr, runtime))
				_, err = replacement.OnNextSubtasksBatch(ctx, nil, task, 1, proto.ImportStepWriteAndIngest)
				require.ErrorContains(t, err, "waiting for columnar replica synchronization")
			case "late", "closed before finalization":
				tk.MustExec("alter table d.t set tiflash replica 1")
				// A previous scheduler has built target and has yet to submit it.
				tk.MustExec("alter table d.t set tiflash replica 0")
				if scenario == "late" {
					break
				}
				reset := target
				reset.TargetMode = model.TableModeNormal
				require.NoError(t, dom.AlterTableMode(ctx, reset))
				require.NoError(t, importer.UpdateJobPreparedInfo(ctx, conn, cancelID, 123, "csv"))
				tk.MustExec("alter table d.t set tiflash replica 1")
				require.ErrorContains(t, dom.AlterTableMode(ctx, target), "stale TiFlash suspension")
				tk.MustExec("alter table d.t set tiflash replica 0")
			case "drop table", "drop database", "failed cleanup":
				if scenario == "drop table" {
					tk.MustExec("drop table d.t")
				} else {
					tk.MustExec("drop database d")
				}
				_, err := sch.OnNextSubtasksBatch(ctx, nil, task, 1, proto.ImportStepWriteAndIngest)
				require.Error(t, err)
			}
			want := "cancelled"
			if scenario == "failed cleanup" {
				task.State, task.Error = proto.TaskStateFailed, errors.New("fatal init error")
				require.NoError(t, (&importinto.ImportCleaner{}).Clean(ctx, task))
				want = "failed"
			} else {
				require.NoError(t, sch.OnDone(ctx, nil, task))
			}
			job, err := importer.GetJob(ctx, conn, cancelID, "root", true)
			require.NoError(t, err)
			require.Equal(t, want, job.Status)
			switch scenario {
			case "late":
				tk.MustExec("alter table d.t set tiflash replica 1")
				require.Error(t, dom.AlterTableMode(ctx, target))
			case "competing":
				require.NoError(t, dom.AlterTableMode(ctx, target))
				target.TargetMode = model.TableModeNormal
				require.NoError(t, dom.AlterTableMode(ctx, target))
			}
		})
	}
}
