// Copyright 2026 PingCAP, Inc.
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

package jobsubmit_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/ddl/jobsubmit"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type submitTestEnv struct {
	store kv.Storage
	tk    *testkit.TestKit
	opts  jobsubmit.SubmitOptions
}

type fakeServerStateSyncer struct {
	upgrading bool
}

func (*fakeServerStateSyncer) Init(context.Context) error { return nil }

func (s *fakeServerStateSyncer) UpdateGlobalState(_ context.Context, info *serverstate.StateInfo) error {
	s.upgrading = info.State == serverstate.StateUpgrading
	return nil
}

func (s *fakeServerStateSyncer) GetGlobalState(context.Context) (*serverstate.StateInfo, error) {
	if s.upgrading {
		return serverstate.NewStateInfo(serverstate.StateUpgrading), nil
	}
	return serverstate.NewStateInfo(serverstate.StateNormalRunning), nil
}

func (s *fakeServerStateSyncer) IsUpgradingState() bool { return s.upgrading }

func (*fakeServerStateSyncer) WatchChan() clientv3.WatchChan { return nil }

func (*fakeServerStateSyncer) Rewatch(context.Context) {}

func newSubmitTestEnv(t *testing.T) submitTestEnv {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithStoreType(mockstore.EmbedUnistore))
	// Stop the mock DDL owner and wait for its scheduler to exit so
	// SubmitBatch's queued jobs remain available for inspection.
	dom.DDL().OwnerManager().Close()
	tk := testkit.NewTestKit(t, store)

	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return testkit.NewTestKit(t, store).Session(), nil
	}, 8, 8, time.Second)
	t.Cleanup(func() {
		pool.Close()
	})

	sessPool := sess.NewSessionPool(pool)
	sysTblMgr := systable.NewManager(sessPool)
	return submitTestEnv{
		store: store,
		tk:    tk,
		opts: jobsubmit.SubmitOptions{
			Store:             store,
			SessPool:          sessPool,
			SysTblMgr:         sysTblMgr,
			MinJobIDRefresher: systable.NewMinJobIDRefresher(sysTblMgr),
			ServerStateSyncer: &fakeServerStateSyncer{},
		},
	}
}

func getGlobalIDForSubmitTest(ctx context.Context, t *testing.T, store kv.Storage) int64 {
	var res int64
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		id, err := m.GetGlobalID()
		require.NoError(t, err)
		res = id
		return nil
	}))
	return res
}

func setBDRRoleForSubmitTest(ctx context.Context, t *testing.T, store kv.Storage, role ast.BDRRole) {
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		return meta.NewMutator(txn).SetBDRRole(string(role))
	}))
}

func newTableModeSpec(t *testing.T) *jobsubmit.JobSpec {
	job, args, noop, err := jobsubmit.BuildAlterTableModeJob(newAlterTableModeSession(), model.AlterTableModeTarget{
		SchemaID:    100,
		SchemaName:  ast.NewCIStr("TestDB"),
		TableID:     200,
		TableName:   ast.NewCIStr("T1"),
		CurrentMode: model.TableModeNormal,
		TargetMode:  model.TableModeImport,
	})
	require.NoError(t, err)
	require.False(t, noop)
	return &jobsubmit.JobSpec{
		Job:         job,
		Args:        args,
		IDAllocated: true,
	}
}

func TestSubmitBatchEnqueuesTableModeJob(t *testing.T) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	env := newSubmitTestEnv(t)
	spec := newTableModeSpec(t)
	initialGID := getGlobalIDForSubmitTest(ctx, t, env.store)

	err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
	require.NoError(t, err)
	require.Greater(t, spec.Job.ID, initialGID)
	require.Equal(t, model.JobStateQueueing, spec.Job.State)
	require.NotZero(t, spec.Job.StartTS)
	require.Equal(t, string(ast.BDRRoleNone), spec.Job.BDRRole)

	jobW, err := env.opts.SysTblMgr.GetJobByID(ctx, spec.Job.ID)
	require.NoError(t, err)
	require.Equal(t, model.ActionAlterTableMode, jobW.Type)
	require.Equal(t, model.JobStateQueueing, jobW.State)
	require.EqualValues(t, 100, jobW.SchemaID)
	require.EqualValues(t, 200, jobW.TableID)
	require.Equal(t, "skip", jobW.Query)
	require.Equal(t, []model.InvolvingSchemaInfo{{
		Database: "testdb",
		Table:    "t1",
	}}, jobW.InvolvingSchemaInfo)
	args, err := model.GetAlterTableModeArgs(jobW.Job)
	require.NoError(t, err)
	require.Equal(t, model.TableModeImport, args.TableMode)

	env.tk.MustQuery(
		fmt.Sprintf("select schema_ids, table_ids, type, processing from mysql.tidb_ddl_job where job_id = %d", spec.Job.ID),
	).Check(testkit.Rows(fmt.Sprintf("100 200 %d 0", model.ActionAlterTableMode)))

	t.Run("normalizes scheduler names", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		spec := newTableModeSpec(t)
		spec.Job.SchemaName = "TestDB"
		spec.Job.TableName = "T1"
		spec.Job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{
			{Database: "TestDB", Table: "T1"},
			{Database: "AnotherDB", Table: model.InvolvingAll},
			{Database: model.InvolvingAll, Table: model.InvolvingAll},
		}

		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.NoError(t, err)
		require.Equal(t, "testdb", spec.Job.SchemaName)
		require.Equal(t, "t1", spec.Job.TableName)
		require.Equal(t, []model.InvolvingSchemaInfo{
			{Database: "testdb", Table: "t1"},
			{Database: "anotherdb", Table: model.InvolvingAll},
			{Database: model.InvolvingAll, Table: model.InvolvingAll},
		}, spec.Job.InvolvingSchemaInfo)

		jobW, err := env.opts.SysTblMgr.GetJobByID(ctx, spec.Job.ID)
		require.NoError(t, err)
		require.Equal(t, spec.Job.InvolvingSchemaInfo, jobW.InvolvingSchemaInfo)
	})

	t.Run("initializes missing trace info", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		spec := newTableModeSpec(t)
		require.Nil(t, spec.Job.TraceInfo)

		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.NoError(t, err)
		require.Equal(t, &tracing.TraceInfo{}, spec.Job.TraceInfo)

		jobW, err := env.opts.SysTblMgr.GetJobByID(ctx, spec.Job.ID)
		require.NoError(t, err)
		require.Equal(t, &tracing.TraceInfo{}, jobW.TraceInfo)
	})

	t.Run("preserves existing trace info", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		spec := newTableModeSpec(t)
		traceInfo := &tracing.TraceInfo{
			SessionAlias: "submit-trace",
			TraceID:      []byte("trace-id"),
			ConnectionID: 123,
		}
		spec.Job.TraceInfo = traceInfo

		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.NoError(t, err)
		require.Same(t, traceInfo, spec.Job.TraceInfo)

		jobW, err := env.opts.SysTblMgr.GetJobByID(ctx, spec.Job.ID)
		require.NoError(t, err)
		require.Equal(t, traceInfo, jobW.TraceInfo)
	})
}

func TestSubmitBatchAllocatesIDsAndInsertsJob(t *testing.T) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	env := newSubmitTestEnv(t)
	spec := &jobsubmit.JobSpec{
		Job: &model.Job{
			Version:             model.JobVersion2,
			Type:                model.ActionCreateTable,
			SchemaName:          "test",
			InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{Database: "test", Table: "created_by_jobsubmit"}},
		},
		Args: &model.CreateTableArgs{
			TableInfo: &model.TableInfo{
				Name: ast.NewCIStr("created_by_jobsubmit"),
				Partition: &model.PartitionInfo{
					Enable: true,
					Definitions: []model.PartitionDefinition{
						{Name: ast.NewCIStr("p0")},
						{Name: ast.NewCIStr("p1")},
					},
				},
			},
		},
	}
	initialGID := getGlobalIDForSubmitTest(ctx, t, env.store)

	err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
	require.NoError(t, err)
	require.Greater(t, spec.Job.ID, initialGID)
	require.Greater(t, spec.Job.TableID, initialGID)
	createArgs := spec.Args.(*model.CreateTableArgs)
	require.Equal(t, spec.Job.TableID, createArgs.TableInfo.ID)
	require.Len(t, createArgs.TableInfo.Partition.Definitions, 2)
	require.Greater(t, createArgs.TableInfo.Partition.Definitions[0].ID, initialGID)
	require.Greater(t, createArgs.TableInfo.Partition.Definitions[1].ID, initialGID)
	env.tk.MustQuery(
		fmt.Sprintf("select schema_ids, table_ids from mysql.tidb_ddl_job where job_id = %d", spec.Job.ID),
	).Check(testkit.Rows(fmt.Sprintf("0 %d", spec.Job.TableID)))
}

func TestSubmitBatchReservesAffinityTableGroupIDs(t *testing.T) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	env := newSubmitTestEnv(t)
	submit := func(partitions, memberSlots int64) (*model.Job, *model.AffinityTableGroupInfo, error) {
		group := &model.AffinityTableGroupInfo{Name: ast.NewCIStr("G"), Partitions: partitions, MemberSlots: memberSlots}
		spec := &jobsubmit.JobSpec{
			Job: &model.Job{
				Version:             model.JobVersion2,
				Type:                model.ActionCreateAffinityTableGroup,
				SchemaName:          "g",
				InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{AffinityTableGroup: "g"}},
			},
			Args: &model.AffinityTableGroupArgs{GroupInfo: group},
		}
		return spec.Job, group, jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
	}

	before := getGlobalIDForSubmitTest(ctx, t, env.store)
	job, group, err := submit(4, 8)
	require.NoError(t, err)
	require.Equal(t, before+1, group.ID)
	require.Equal(t, group.ID, job.SchemaID)
	require.Equal(t, before+2, job.ID)
	require.Equal(t, before+3, group.StartID)
	require.Equal(t, before+2+32, getGlobalIDForSubmitTest(ctx, t, env.store))
	env.tk.MustQuery(fmt.Sprintf("select schema_ids, table_ids from mysql.tidb_ddl_job where job_id = %d", job.ID)).
		Check(testkit.Rows(fmt.Sprintf("%d 0", group.ID)))

	// A job with 32 reserved IDs reaches the limit exactly.
	limit := int64(vardef.DefTiDBAffinityTableGroupMaxGlobalID)
	current := getGlobalIDForSubmitTest(ctx, t, env.store)
	require.NoError(t, kv.RunInNewTxn(ctx, env.store, true, func(_ context.Context, txn kv.Transaction) error {
		_, err := meta.NewMutator(txn).AdvanceGlobalIDs(int(limit - 2 - 32 - current))
		return err
	}))
	atLimit := getGlobalIDForSubmitTest(ctx, t, env.store)
	_, _, err = submit(1, 33)
	require.True(t, dbterror.ErrAffinityTableGroupIDBudget.Equal(err), "%v", err)
	require.Equal(t, atLimit, getGlobalIDForSubmitTest(ctx, t, env.store), "a rejected job must not use IDs")
	_, _, err = submit(4, 8)
	require.NoError(t, err)
	require.Equal(t, limit, getGlobalIDForSubmitTest(ctx, t, env.store))
}

func TestSubmitBatchChecksAndPauseState(t *testing.T) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)

	t.Run("invalid involving schema info", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		spec := newTableModeSpec(t)
		spec.Job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{{Database: "test"}}
		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.ErrorContains(t, err, "must have non-empty name")
		env.tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Check(testkit.Rows("0"))
	})

	t.Run("flashback cluster job blocks submit", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		env.tk.MustExec(fmt.Sprintf(`insert into mysql.tidb_ddl_job(job_id, reorg, schema_ids, table_ids, job_meta, type, processing)
			values(123, 0, '1', '1', '{"id":123}', %d, 0)`, model.ActionFlashbackCluster))
		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{newTableModeSpec(t)})
		require.ErrorContains(t, err, "have flashback cluster job")
	})

	t.Run("BDR restricted DDL is denied", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		setBDRRoleForSubmitTest(ctx, t, env.store, ast.BDRRolePrimary)
		spec := newTableModeSpec(t)
		spec.Job.CDCWriteSource = 0
		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.ErrorContains(t, err, "bdr role")
		env.tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Check(testkit.Rows("0"))
	})

	t.Run("upgrade state pauses non-system DDL before insert", func(t *testing.T) {
		env := newSubmitTestEnv(t)
		env.opts.ServerStateSyncer.(*fakeServerStateSyncer).upgrading = true
		spec := newTableModeSpec(t)
		err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
		require.NoError(t, err)
		require.Equal(t, model.JobStatePausing, spec.Job.State)
		require.Equal(t, model.AdminCommandBySystem, spec.Job.AdminOperator)
		jobW, err := env.opts.SysTblMgr.GetJobByID(ctx, spec.Job.ID)
		require.NoError(t, err)
		require.Equal(t, model.JobStatePausing, jobW.State)
		require.Equal(t, model.AdminCommandBySystem, jobW.AdminOperator)
	})
}

func TestSubmitBatchRetryCleanup(t *testing.T) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	env := newSubmitTestEnv(t)
	spec := &jobsubmit.JobSpec{
		Job: &model.Job{
			Version:             model.JobVersion2,
			Type:                model.ActionCreateTable,
			SchemaName:          "test",
			InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{Database: "test", Table: "retry_cleanup"}},
		},
		Args: &model.CreateTableArgs{
			TableInfo: &model.TableInfo{Name: ast.NewCIStr("retry_cleanup")},
		},
	}

	var assignedIDs []int64
	var cleanupIDs []int64
	env.opts.BeforeInsertWithAssignedIDs = func(specs []*jobsubmit.JobSpec) func() {
		require.Len(t, specs, 1)
		id := specs[0].Job.ID
		require.NotZero(t, id)
		assignedIDs = append(assignedIDs, id)
		return func() {
			cleanupIDs = append(cleanupIDs, id)
		}
	}
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockGenGIDRetryableError", `1*return(true)`)

	err := jobsubmit.SubmitBatch(ctx, env.opts, []*jobsubmit.JobSpec{spec})
	require.NoError(t, err)
	require.Len(t, assignedIDs, 2)
	require.Len(t, cleanupIDs, 1)
	require.Equal(t, assignedIDs[0], cleanupIDs[0])
	require.Equal(t, assignedIDs[1], spec.Job.ID)
	env.tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Check(testkit.Rows("1"))
}
