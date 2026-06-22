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

package ddl

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/disttask/framework/scheduler"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	fieldtypes "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestGenerateNonPartitionPlanPersistsOnlyReadRangeMetadata(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	d := &ddl{
		ddlCtx: &ddlCtx{
			ctx:   context.Background(),
			store: store,
		},
	}
	err := kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		return txn.Set(tablecodec.EncodeRowKeyWithHandle(tblInfo.ID, kv.IntHandle(1)), []byte{1})
	})
	require.NoError(t, err)

	metas, err := generateNonPartitionPlan(
		context.Background(),
		d,
		tblInfo,
		job,
		[]int64{11},
		false,
		true,
		1,
		nil,
		zap.NewNop(),
	)
	require.NoError(t, err)
	require.NotEmpty(t, metas)

	for _, metaBytes := range metas {
		meta, err := decodeBackfillSubTaskMeta(context.Background(), "", metaBytes)
		require.NoError(t, err)
		require.NotZero(t, meta.TS)
		require.Nil(t, meta.SPFreshBuildRead)
	}
}

func TestBuildSPFreshBuildRoutePlanPersistsBuildLevelRouting(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "127.0.0.1:1234", "http://worker-1:19000")
	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	job.RealStartTS = 12345

	routePlan, err := buildSPFreshBuildRoutePlan(store, job, tblInfo, []*model.IndexInfo{tblInfo.Indices[0]})
	require.NoError(t, err)
	keyspaceID := uint32(store.GetCodec().GetKeyspaceID())
	require.Equal(t, backend.SPFreshIndexBuildID(keyspaceID, job.ID, tblInfo.ID, tblInfo.Indices[0].ID), routePlan.IndexBuildID)
	require.Equal(t, keyspaceID, routePlan.KeyspaceID)
	require.Equal(t, job.ID, routePlan.JobID)
	require.Equal(t, tblInfo.ID, routePlan.PhysicalTableID)
	require.Equal(t, tblInfo.Indices[0].ID, routePlan.IndexID)
	require.Equal(t, job.RealStartTS, routePlan.BaseSnapshotTS)
	require.Equal(t, []string{"http://127.0.0.1:1234", "http://worker-1:19000"}, routePlan.OwnerEndpoints)
	require.Equal(t, "round_robin_v1", routePlan.Algorithm)
}

func TestSPFreshRoutePlanDrivesRemoteSortAfterConfigCleared(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = nil
	})

	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	job.RealStartTS = 12345
	indexInfo := tblInfo.Indices[0]
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    backend.SPFreshIndexBuildID(1, job.ID, tblInfo.ID, indexInfo.ID),
		KeyspaceID:      1,
		JobID:           job.ID,
		PhysicalTableID: tblInfo.ID,
		IndexID:         indexInfo.ID,
		BaseSnapshotTS:  job.RealStartTS,
		OwnerEndpoints:  []string{"http://worker-0:19000"},
		Algorithm:       "round_robin_v1",
	}
	taskMeta := &BackfillTaskMeta{
		Job:                   *job,
		SPFreshBuildRoutePlan: routePlan,
	}

	taskMetaBytes, err := json.Marshal(taskMeta)
	require.NoError(t, err)
	sch := &LitBackfillScheduler{
		BaseScheduler: scheduler.NewBaseScheduler(context.Background(), &proto.Task{
			TaskBase: proto.TaskBase{
				ID:   1,
				Type: proto.Backfill,
			},
			Meta: taskMetaBytes,
		}, scheduler.Param{}),
	}
	require.NoError(t, sch.Init())
	require.True(t, sch.RemoteSort)
	require.Equal(t, proto.BackfillStepWriteAndIngest, sch.GetNextStep(&proto.TaskBase{Step: proto.BackfillStepReadIndex}))

	exec := &readIndexStepExecutor{
		job:              job,
		indexes:          []*model.IndexInfo{indexInfo},
		spfreshRoutePlan: routePlan,
	}
	require.True(t, exec.isRemoteSort())
}

func TestSPFreshRoutePlanOverridesCloudStorageURI(t *testing.T) {
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	job.RealStartTS = 12345
	indexInfo := tblInfo.Indices[0]
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    backend.SPFreshIndexBuildID(1, job.ID, tblInfo.ID, indexInfo.ID),
		KeyspaceID:      1,
		JobID:           job.ID,
		PhysicalTableID: tblInfo.ID,
		IndexID:         indexInfo.ID,
		BaseSnapshotTS:  job.RealStartTS,
		OwnerEndpoints:  []string{"http://worker-0:19000"},
		Algorithm:       "round_robin_v1",
	}
	taskMeta := &BackfillTaskMeta{
		Job:                   *job,
		CloudStorageURI:       "s3://legacy-global-sort-bucket/tmp",
		SPFreshBuildRoutePlan: routePlan,
	}

	taskMetaBytes, err := json.Marshal(taskMeta)
	require.NoError(t, err)
	sch := &LitBackfillScheduler{
		BaseScheduler: scheduler.NewBaseScheduler(context.Background(), &proto.Task{
			TaskBase: proto.TaskBase{
				ID:   1,
				Type: proto.Backfill,
			},
			Meta: taskMetaBytes,
		}, scheduler.Param{}),
	}
	require.NoError(t, sch.Init())
	require.True(t, sch.RemoteSort)
	require.False(t, sch.GlobalSort)
	require.Equal(t, proto.BackfillStepWriteAndIngest, sch.GetNextStep(&proto.TaskBase{Step: proto.BackfillStepReadIndex}))
}

func TestBackfillSchedulerOnDoneCleansSPFreshBuildShardsAfterTaskDone(t *testing.T) {
	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	clusterID, err := resolveSPFreshClusterID(context.Background(), store)
	require.NoError(t, err)

	type cleanupCall struct {
		workerURL string
		clusterID uint64
		prefix    string
	}
	var (
		mu    sync.Mutex
		calls []cleanupCall
	)
	newWorker := func() *httptest.Server {
		var server *httptest.Server
		server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, http.MethodDelete, r.Method)
			require.Equal(t, "/spfresh/build", r.URL.Path)
			require.Equal(t, "1-2-3-4-endpoint-", r.URL.Query().Get("task_id"))
			require.Equal(t, "1-2-3-4-endpoint-", r.URL.Query().Get("task_id_prefix"))
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, cleanupCall{
				workerURL: server.URL,
				clusterID: clusterID,
				prefix:    r.URL.Query().Get("task_id_prefix"),
			})
			w.WriteHeader(http.StatusOK)
		}))
		return server
	}
	first := newWorker()
	defer first.Close()
	second := newWorker()
	defer second.Close()

	taskMetaBytes, err := json.Marshal(&BackfillTaskMeta{
		Job: model.Job{ID: 2},
		SPFreshBuildRoutePlan: &SPFreshBuildRoutePlan{
			IndexBuildID:    "1-2-3-4",
			JobID:           2,
			PhysicalTableID: 3,
			IndexID:         4,
			BaseSnapshotTS:  5,
			OwnerEndpoints:  []string{first.URL, second.URL},
			Algorithm:       "round_robin_v1",
		},
	})
	require.NoError(t, err)

	sch := &LitBackfillScheduler{d: &ddl{ddlCtx: &ddlCtx{store: store}}}
	err = sch.OnDone(context.Background(), nil, &proto.Task{
		TaskBase: proto.TaskBase{ID: 99, Type: proto.Backfill},
		Meta:     taskMetaBytes,
	})
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.ElementsMatch(t, []cleanupCall{
		{workerURL: first.URL, clusterID: clusterID, prefix: "1-2-3-4-endpoint-"},
		{workerURL: second.URL, clusterID: clusterID, prefix: "1-2-3-4-endpoint-"},
	}, calls)
}

func TestGenerateNonPartitionPlanBootstrapsEmptySPFreshWhenRemoteSortDisabled(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	d := &ddl{
		ddlCtx: &ddlCtx{
			ctx:   context.Background(),
			store: store,
		},
	}

	var (
		called            bool
		gotIndexIDs       []int64
		gotBaseSnapshotTS uint64
	)
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(_ context.Context, _ kv.Storage, _ string, _ *model.TableInfo, indexIDs []int64, baseSnapshotTS uint64) error {
		called = true
		gotIndexIDs = append([]int64(nil), indexIDs...)
		gotBaseSnapshotTS = baseSnapshotTS
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	metas, err := generateNonPartitionPlan(
		context.Background(),
		d,
		tblInfo,
		job,
		[]int64{11},
		false,
		false,
		1,
		nil,
		zap.NewNop(),
	)
	require.NoError(t, err)
	require.Nil(t, metas)
	require.True(t, called)
	require.Equal(t, []int64{int64(11)}, gotIndexIDs)
	require.NotZero(t, gotBaseSnapshotTS)
}

func TestGenerateNonPartitionPlanSkipsDirectBootstrapForEmptyRoutedSPFresh(t *testing.T) {
	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)
	d := &ddl{
		ddlCtx: &ddlCtx{
			ctx:   context.Background(),
			store: store,
		},
	}
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    backend.SPFreshIndexBuildID(uint32(store.GetCodec().GetKeyspaceID()), job.ID, tblInfo.ID, 11),
		KeyspaceID:      uint32(store.GetCodec().GetKeyspaceID()),
		JobID:           job.ID,
		PhysicalTableID: tblInfo.ID,
		IndexID:         11,
		BaseSnapshotTS:  12345,
		OwnerEndpoints:  []string{"http://worker-0:19000"},
		Algorithm:       "round_robin_v1",
	}

	called := false
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(context.Context, kv.Storage, string, *model.TableInfo, []int64, uint64) error {
		called = true
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	metas, err := generateNonPartitionPlan(
		context.Background(),
		d,
		tblInfo,
		job,
		[]int64{11},
		false,
		true,
		1,
		routePlan,
		zap.NewNop(),
	)
	require.NoError(t, err)
	require.Nil(t, metas)
	require.False(t, called)
}

func TestBootstrapEmptySPFreshIndexesUsesBackfillSnapshotAndIndexIDs(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	var (
		gotIndexIDs       []int64
		gotBaseSnapshotTS uint64
	)
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(_ context.Context, _ kv.Storage, _ string, _ *model.TableInfo, indexIDs []int64, baseSnapshotTS uint64) error {
		gotIndexIDs = append([]int64(nil), indexIDs...)
		gotBaseSnapshotTS = baseSnapshotTS
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	require.NoError(t, bootstrapEmptySPFreshIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		[]int64{11},
		12345,
		zap.NewNop(),
	))
	require.Equal(t, []int64{int64(11)}, gotIndexIDs)
	require.Equal(t, uint64(12345), gotBaseSnapshotTS)
}

func TestBootstrapEmptySPFreshIndexesPropagatesBootstrapFailure(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(context.Context, kv.Storage, string, *model.TableInfo, []int64, uint64) error {
		return stderrors.New("mock bootstrap failed")
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	err := bootstrapEmptySPFreshIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		[]int64{11},
		12345,
		zap.NewNop(),
	)
	require.ErrorContains(t, err, "mock bootstrap failed")
}

func TestBootstrapEmptySPFreshIndexesKeepsPlainIndexNoop(t *testing.T) {
	tblInfo := newPlainBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	called := false
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(context.Context, kv.Storage, string, *model.TableInfo, []int64, uint64) error {
		called = true
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	err := bootstrapEmptySPFreshIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		[]int64{21},
		12345,
		zap.NewNop(),
	)
	require.NoError(t, err)
	require.False(t, called)
}

func TestBootstrapSkippedSPFreshBackfillIndexesUsesSkipSnapshotAndIndexIDs(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	var (
		gotIndexIDs       []int64
		gotBaseSnapshotTS uint64
	)
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(_ context.Context, _ kv.Storage, _ string, _ *model.TableInfo, indexIDs []int64, baseSnapshotTS uint64) error {
		gotIndexIDs = append([]int64(nil), indexIDs...)
		gotBaseSnapshotTS = baseSnapshotTS
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	require.NoError(t, bootstrapSkippedSPFreshBackfillIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		tblInfo.Indices,
		67890,
		zap.NewNop(),
	))
	require.Equal(t, []int64{int64(11)}, gotIndexIDs)
	require.Equal(t, uint64(67890), gotBaseSnapshotTS)
}

func TestBootstrapSkippedSPFreshBackfillIndexesPropagatesBootstrapFailure(t *testing.T) {
	withSPFreshRemoteBackendConfig(t, "http://127.0.0.1:1234")
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(context.Context, kv.Storage, string, *model.TableInfo, []int64, uint64) error {
		return stderrors.New("mock bootstrap failed")
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	err := bootstrapSkippedSPFreshBackfillIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		tblInfo.Indices,
		67890,
		zap.NewNop(),
	)
	require.ErrorContains(t, err, "mock bootstrap failed")
}

func TestBootstrapSkippedSPFreshBackfillIndexesKeepsPlainIndexNoop(t *testing.T) {
	tblInfo := newPlainBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	called := false
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(context.Context, kv.Storage, string, *model.TableInfo, []int64, uint64) error {
		called = true
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	err := bootstrapSkippedSPFreshBackfillIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		tblInfo.Indices,
		67890,
		zap.NewNop(),
	)
	require.NoError(t, err)
	require.False(t, called)
}

func TestBootstrapSkippedSPFreshBackfillIndexesRequiresRemoteBackendErrorType(t *testing.T) {
	tblInfo := newSPFreshBackfillTableInfo()
	job := newSPFreshBackfillJob(t, tblInfo.ID)

	err := bootstrapSkippedSPFreshBackfillIndexes(
		context.Background(),
		nil,
		tblInfo,
		job,
		tblInfo.Indices,
		67890,
		zap.NewNop(),
	)
	require.Error(t, err)
	require.True(t, dbterror.ErrUnsupportedIndexType.Equal(err), "unexpected error: %v", err)
}

func withSPFreshRemoteBackendConfig(t *testing.T, addrs ...string) {
	t.Helper()
	origCfg := config.GetGlobalConfig()
	newCfg := *origCfg
	newCfg.TiKVAPIServiceAddrs = append([]string(nil), addrs...)
	config.StoreGlobalConfig(&newCfg)
	t.Cleanup(func() {
		config.StoreGlobalConfig(origCfg)
	})
}

func newSPFreshBackfillJob(t *testing.T, tableID int64) *model.Job {
	defaultSQLMode, err := mysql.GetSQLMode(mysql.DefaultSQLMode)
	require.NoError(t, err)
	return &model.Job{
		ID:       time.Now().UnixNano(),
		SchemaID: 1,
		TableID:  tableID,
		ReorgMeta: &model.DDLReorgMeta{
			SQLMode:     defaultSQLMode,
			Location:    &model.TimeZoneLocation{Name: time.UTC.String(), Offset: 0},
			ReorgTp:     model.ReorgTypeIngest,
			IsDistReorg: true,
		},
	}
}

func newPlainBackfillTableInfo() *model.TableInfo {
	return &model.TableInfo{
		ID:    101,
		Name:  pmodel.NewCIStr("t_plain"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      pmodel.NewCIStr("id"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *fieldtypes.NewFieldType(mysql.TypeLonglong),
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:    21,
				Name:  pmodel.NewCIStr("idx_id"),
				Table: pmodel.NewCIStr("t_plain"),
				State: model.StatePublic,
				Tp:    pmodel.IndexTypeBtree,
				Columns: []*model.IndexColumn{
					{Name: pmodel.NewCIStr("id"), Offset: 0, Length: fieldtypes.UnspecifiedLength},
				},
			},
		},
	}
}

func newSPFreshBackfillTableInfo() *model.TableInfo {
	vecType := fieldtypes.NewFieldType(mysql.TypeTiDBVectorFloat32)
	vecType.SetFlen(3)
	return &model.TableInfo{
		ID:    102,
		Name:  pmodel.NewCIStr("t_spfresh"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      pmodel.NewCIStr("id"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *fieldtypes.NewFieldType(mysql.TypeLonglong),
			},
			{
				ID:        2,
				Name:      pmodel.NewCIStr("vec"),
				Offset:    1,
				State:     model.StatePublic,
				FieldType: *vecType,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:    11,
				Name:  pmodel.NewCIStr("idx_vec"),
				Table: pmodel.NewCIStr("t_spfresh"),
				State: model.StatePublic,
				Tp:    pmodel.IndexTypeSPFresh,
				Columns: []*model.IndexColumn{
					{Name: pmodel.NewCIStr("vec"), Offset: 1, Length: fieldtypes.UnspecifiedLength},
				},
				VectorInfo: &model.VectorIndexInfo{
					Kind:           model.VectorIndexKindSPFresh,
					Dimension:      3,
					DistanceMetric: model.DistanceMetricCosine,
				},
			},
		},
	}
}
