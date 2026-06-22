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

package ddl

import (
	"context"
	"encoding/json"
	goerrors "errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/local"
	"github.com/pingcap/tidb/pkg/lightning/backend/remote"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/util/tikvapi"
	"github.com/stretchr/testify/require"
)

type recordingBackendCtx struct {
	registerCalls  int
	ingestCalls    int
	closeCalls     int
	lastUnregister ingest.UnregisterOpt
	flushCalls     int
	watermarks     []bool
	flushFlushed   *bool
	flushImported  bool
	advanceErr     error
	finishErr      error
}

func (b *recordingBackendCtx) Register(_ []int64, _ []bool, _ table.Table) ([]ingest.Engine, error) {
	b.registerCalls++
	return nil, nil
}

func (b *recordingBackendCtx) FinishAndUnregisterEngines(opt ingest.UnregisterOpt) error {
	b.lastUnregister = opt
	return b.finishErr
}

func (b *recordingBackendCtx) IngestIfQuotaExceeded(context.Context, int, int) error {
	return nil
}

func (b *recordingBackendCtx) Ingest(context.Context) error {
	b.ingestCalls++
	return nil
}

func (b *recordingBackendCtx) Flush(_ context.Context) (bool, bool, error) {
	b.flushCalls++
	flushed := true
	if b.flushFlushed != nil {
		flushed = *b.flushFlushed
	}
	return flushed, b.flushImported, nil
}

func (*recordingBackendCtx) NextStartKey() kv.Key { return nil }

func (*recordingBackendCtx) TotalKeyCount() int { return 0 }

func (*recordingBackendCtx) AddChunk(int, kv.Key) {}

func (*recordingBackendCtx) UpdateChunk(int, int, bool) {}

func (*recordingBackendCtx) FinishChunk(int, int) {}

func (b *recordingBackendCtx) AdvanceWatermark(imported bool) error {
	b.watermarks = append(b.watermarks, imported)
	return b.advanceErr
}

func (*recordingBackendCtx) GetImportTS() uint64 { return 0 }

func (*recordingBackendCtx) GetLocalBackend() *local.Backend { return nil }

func (*recordingBackendCtx) CollectRemoteDuplicateRows(int64, table.Table) error { return nil }

func (*recordingBackendCtx) GetDiskUsage() uint64 { return 0 }

func (b *recordingBackendCtx) Close() { b.closeCalls++ }

func TestIndexWriteResultSinkAdvancesWatermarkAfterFlushOnly(t *testing.T) {
	backendCtx := &recordingBackendCtx{}
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()

	sink := newIndexWriteResultSink(wctx, backendCtx, nil, nil, &EmptyRowCntListener{})
	require.NoError(t, sink.flush())
	require.Equal(t, 1, backendCtx.flushCalls)
	require.Equal(t, []bool{false}, backendCtx.watermarks)
}

func TestIndexWriteResultSinkAdvancesWatermarkAfterFlush(t *testing.T) {
	backendCtx := &recordingBackendCtx{flushImported: true}
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()

	sink := newIndexWriteResultSink(wctx, backendCtx, nil, nil, &EmptyRowCntListener{})
	require.NoError(t, sink.flush())
	require.Equal(t, 1, backendCtx.flushCalls)
	require.Equal(t, []bool{true}, backendCtx.watermarks)
}

func TestIndexWriteResultSinkSkipsWatermarkWhenFlushNoops(t *testing.T) {
	flushed := false
	backendCtx := &recordingBackendCtx{flushFlushed: &flushed}
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()

	sink := newIndexWriteResultSink(wctx, backendCtx, nil, nil, &EmptyRowCntListener{})
	require.NoError(t, sink.flush())
	require.Equal(t, 1, backendCtx.flushCalls)
	require.Empty(t, backendCtx.watermarks)
}

func TestIndexWriteResultSinkPropagatesAdvanceWatermarkError(t *testing.T) {
	backendCtx := &recordingBackendCtx{
		flushImported: true,
		advanceErr:    goerrors.New("advance watermark failed"),
	}
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()

	sink := newIndexWriteResultSink(wctx, backendCtx, nil, nil, &EmptyRowCntListener{})
	err := sink.flush()
	require.ErrorContains(t, err, "advance watermark failed")
	require.Equal(t, 1, backendCtx.flushCalls)
	require.Equal(t, []bool{true}, backendCtx.watermarks)
}

func TestReadIndexRemoteSortFinishedWritesSPFreshBuildReadRef(t *testing.T) {
	sm := &BackfillSubTaskMeta{}
	meta, err := sm.Marshal()
	require.NoError(t, err)
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	summary := ingest.SPFreshBuildReadSummary{
		IndexBuildID:       indexBuildID,
		ReadSubtaskOrdinal: 5,
		KeyspaceID:         1,
		JobID:              2,
		PhysicalTableID:    3,
		IndexID:            4,
		BaseSnapshotTS:     6,
		PutChunks:          7,
		PutBytes:           8,
		BuildShards: []SPFreshBuildShardOwner{
			{
				BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 1),
				Owner:           "http://worker-0:19000",
				EndpointOrdinal: 1,
			},
			{
				BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 2),
				Owner:           "http://worker-1:19000",
				EndpointOrdinal: 2,
			},
		},
	}
	subtask := &proto.Subtask{
		SubtaskBase: proto.SubtaskBase{TaskID: 11},
		Meta:        meta,
	}
	backendCtx := &summaryBackendCtx{
		summary: summary,
		ok:      true,
	}
	exec := &readIndexStepExecutor{
		indexes: []*model.IndexInfo{{
			ID: 4,
			Tp: pmodel.IndexTypeSPFresh,
			VectorInfo: &model.VectorIndexInfo{
				Kind: model.VectorIndexKindSPFresh,
			},
		}},
	}

	require.NoError(t, exec.onRemoteSortFinished(context.Background(), subtask, sm, backendCtx))
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", subtask.Meta)
	require.NoError(t, err)
	require.Equal(t, &SPFreshBuildReadRef{
		IndexBuildID:       summary.IndexBuildID,
		ReadSubtaskOrdinal: summary.ReadSubtaskOrdinal,
		KeyspaceID:         summary.KeyspaceID,
		JobID:              summary.JobID,
		PhysicalTableID:    summary.PhysicalTableID,
		IndexID:            summary.IndexID,
		BaseSnapshotTS:     summary.BaseSnapshotTS,
		PutChunks:          summary.PutChunks,
		PutBytes:           summary.PutBytes,
		BuildShards:        summary.BuildShards,
	}, decoded.SPFreshBuildRead)
}

func TestReadIndexRemoteSortFinishedRejectsWritesWithoutSPFreshBuildShards(t *testing.T) {
	sm := &BackfillSubTaskMeta{}
	meta, err := sm.Marshal()
	require.NoError(t, err)
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	subtask := &proto.Subtask{Meta: meta}
	backendCtx := &summaryBackendCtx{
		summary: ingest.SPFreshBuildReadSummary{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 5,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     6,
			PutChunks:          7,
			PutBytes:           8,
		},
		ok: true,
	}
	exec := &readIndexStepExecutor{
		indexes: []*model.IndexInfo{{
			ID: 4,
			Tp: pmodel.IndexTypeSPFresh,
			VectorInfo: &model.VectorIndexInfo{
				Kind: model.VectorIndexKindSPFresh,
			},
		}},
	}

	err = exec.onRemoteSortFinished(context.Background(), subtask, sm, backendCtx)
	require.ErrorContains(t, err, "wrote 7 chunks but has no shard owners")
	require.Equal(t, meta, subtask.Meta)
}

func TestLegacySPFreshRemoteSortReadIndexFinishesWithoutRoutePlan(t *testing.T) {
	exec := &readIndexStepExecutor{
		indexes: []*model.IndexInfo{newTestSPFreshIndexInfo(4)},
	}
	backendCtx := &recordingBackendCtx{}

	err := exec.finishRemoteSortReadIndex(context.Background(), &proto.Subtask{}, &BackfillSubTaskMeta{}, backendCtx)

	require.NoError(t, err)
	require.Equal(t, ingest.OptCloseEngines, backendCtx.lastUnregister)
}

func TestReadIndexRemoteSortRejectsMultipleSPFreshBeforeBackendSetup(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"http://127.0.0.1:1234"}
	})
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()
	exec := &readIndexStepExecutor{
		job: &model.Job{
			ID:        1,
			ReorgMeta: &model.DDLReorgMeta{},
		},
		indexes: []*model.IndexInfo{
			newTestSPFreshIndexInfo(4),
			newTestSPFreshIndexInfo(5),
		},
		remoteSort: true,
	}

	err := exec.runLocalPipeline(context.Background(), wctx, &proto.Subtask{}, &BackfillSubTaskMeta{}, 1)
	require.ErrorContains(t, err, "supports one SPFresh index")
}

func TestReadIndexRemoteSortRejectsMixedSPFreshBeforeBackendSetup(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"http://127.0.0.1:1234"}
	})
	wctx := workerpool.NewContext(context.Background())
	defer wctx.Cancel()
	exec := &readIndexStepExecutor{
		job: &model.Job{
			ID:        1,
			ReorgMeta: &model.DDLReorgMeta{},
		},
		indexes: []*model.IndexInfo{
			newTestSPFreshIndexInfo(4),
			{ID: 5},
		},
		remoteSort: true,
	}

	err := exec.runLocalPipeline(context.Background(), wctx, &proto.Subtask{}, &BackfillSubTaskMeta{}, 1)
	require.ErrorContains(t, err, "supports one SPFresh index")
}

func TestReadIndexRemoteSortFinishFailureDoesNotWriteSPFreshBuildReadRef(t *testing.T) {
	sm := &BackfillSubTaskMeta{}
	meta, err := sm.Marshal()
	require.NoError(t, err)
	subtask := &proto.Subtask{Meta: meta}
	backendCtx := &summaryBackendCtx{
		summary: ingest.SPFreshBuildReadSummary{
			IndexBuildID:       backend.SPFreshIndexBuildID(1, 2, 3, 4),
			ReadSubtaskOrdinal: 5,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     6,
			PutChunks:          7,
			PutBytes:           8,
		},
		ok: true,
	}
	backendCtx.finishErr = goerrors.New("flush failed")
	exec := &readIndexStepExecutor{
		indexes: []*model.IndexInfo{{
			ID: 4,
			Tp: pmodel.IndexTypeSPFresh,
			VectorInfo: &model.VectorIndexInfo{
				Kind: model.VectorIndexKindSPFresh,
			},
		}},
	}

	err = exec.finishRemoteSortReadIndex(context.Background(), subtask, sm, backendCtx)
	require.ErrorContains(t, err, "flush failed")
	require.Equal(t, meta, subtask.Meta)
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", subtask.Meta)
	require.NoError(t, err)
	require.Nil(t, decoded.SPFreshBuildRead)
}

func TestReadIndexRemoteSortFinishRejectsMultipleSPFreshBeforeFlush(t *testing.T) {
	sm := &BackfillSubTaskMeta{}
	meta, err := sm.Marshal()
	require.NoError(t, err)
	subtask := &proto.Subtask{Meta: meta}
	backendCtx := &summaryBackendCtx{
		summary: ingest.SPFreshBuildReadSummary{
			IndexBuildID:       backend.SPFreshIndexBuildID(1, 2, 3, 4),
			ReadSubtaskOrdinal: 5,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     6,
			PutChunks:          7,
			PutBytes:           8,
		},
		ok: true,
	}
	exec := &readIndexStepExecutor{
		indexes: []*model.IndexInfo{
			newTestSPFreshIndexInfo(4),
			newTestSPFreshIndexInfo(5),
		},
	}

	err = exec.finishRemoteSortReadIndex(context.Background(), subtask, sm, backendCtx)
	require.ErrorContains(t, err, "supports one SPFresh index")
	require.Zero(t, backendCtx.lastUnregister)
	require.Equal(t, meta, subtask.Meta)
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", subtask.Meta)
	require.NoError(t, err)
	require.Nil(t, decoded.SPFreshBuildRead)
}

func TestRemoteIngestExecutorRejectsMixedSPFreshReadRefBeforeCoordinator(t *testing.T) {
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	readMeta := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:    indexBuildID,
			KeyspaceID:      1,
			JobID:           2,
			PhysicalTableID: 3,
			IndexID:         4,
			BaseSnapshotTS:  5,
		},
	}
	metaBytes, err := readMeta.Marshal()
	require.NoError(t, err)

	exec, err := newRemoteIngestExecutor(
		&model.Job{ID: 2},
		[]*model.IndexInfo{
			newTestSPFreshIndexInfo(4),
			{ID: 5},
		},
		nil,
		func(context.Context) (ingest.BackendCtx, error) {
			t.Fatal("normal ingest backend should not be opened for invalid mixed SPFresh metadata")
			return nil, nil
		},
	)
	require.NoError(t, err)

	err = exec.RunSubtask(context.Background(), &proto.Subtask{Meta: metaBytes})
	require.ErrorContains(t, err, "supports one SPFresh index")
}

func newTestSPFreshIndexInfo(id int64) *model.IndexInfo {
	return &model.IndexInfo{
		ID: id,
		Tp: pmodel.IndexTypeSPFresh,
		VectorInfo: &model.VectorIndexInfo{
			Kind: model.VectorIndexKindSPFresh,
		},
	}
}

type summaryBackendCtx struct {
	recordingBackendCtx
	summary ingest.SPFreshBuildReadSummary
	ok      bool
}

func (b *summaryBackendCtx) SPFreshBuildReadSummaryForIndex(int64) (ingest.SPFreshBuildReadSummary, bool) {
	return b.summary, b.ok
}

func TestRemoteIngestExecutorRunSubtask(t *testing.T) {
	backendCtx := &recordingBackendCtx{}
	exec, err := newRemoteIngestExecutor(
		&model.Job{ID: 1},
		[]*model.IndexInfo{{ID: 7, Unique: true}},
		nil,
		func(context.Context) (ingest.BackendCtx, error) {
			return backendCtx, nil
		},
	)
	require.NoError(t, err)

	require.NoError(t, exec.RunSubtask(context.Background(), &proto.Subtask{}))
	require.Equal(t, 1, backendCtx.registerCalls)
	require.Equal(t, 1, backendCtx.ingestCalls)
	require.Equal(t, ingest.OptCleanData|ingest.OptCheckDup, backendCtx.lastUnregister)
	require.Equal(t, 1, backendCtx.closeCalls)
}

func TestRemoteIngestExecutorCoordinatesRoutedSPFreshReadRef(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var (
		mu          sync.Mutex
		sealed      []string
		deleted     []string
		commitBody  map[string]any
		commitCalls int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NotEmpty(t, r.URL.Query().Get("cluster_id"))
		taskID := r.URL.Query().Get("task_id")
		switch {
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			mu.Lock()
			sealed = append(sealed, taskID)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"task_id":"` + taskID + `","status":"sealed","finished":true}`))
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			mu.Lock()
			commitCalls++
			mu.Unlock()
			require.Empty(t, taskID)
			require.Empty(t, r.URL.Query().Get("commit"))
			require.NoError(t, json.NewDecoder(r.Body).Decode(&commitBody))
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodDelete:
			mu.Lock()
			deleted = append(deleted, taskID)
			mu.Unlock()
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	indexBuildID := backend.SPFreshIndexBuildID(12, 34, 56, 78)
	buildShards := []SPFreshBuildShardOwner{
		{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: server.URL, EndpointOrdinal: 1},
		{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 2), Owner: server.URL, EndpointOrdinal: 2},
	}
	readRef := &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      12,
		JobID:           34,
		PhysicalTableID: 56,
		IndexID:         78,
		BaseSnapshotTS:  90,
		PutChunks:       2,
		PutBytes:        100,
		BuildShards:     buildShards,
	}
	backendCtx := &recordingBackendCtx{}
	err := runSPFreshCoordinatorTestSubtaskWithBackendCtx(t, server, readRef, backendCtx)
	require.NoError(t, err)
	require.Zero(t, backendCtx.registerCalls)
	require.Zero(t, backendCtx.ingestCalls)

	require.ElementsMatch(t, []string{
		backend.SPFreshBuildShardID(indexBuildID, 1),
		backend.SPFreshBuildShardID(indexBuildID, 2),
	}, sealed)
	require.Equal(t, 1, commitCalls)
	require.Equal(t, indexBuildID, commitBody["build_id"])
	require.Equal(t, float64(12), commitBody["keyspace_id"])
	require.Equal(t, float64(56), commitBody["table_id"])
	require.Equal(t, float64(78), commitBody["index_id"])
	require.NotContains(t, commitBody, "build_attempt_id")
	require.Equal(t, float64(90), commitBody["base_snapshot_ts"])
	require.Empty(t, deleted)
}

func TestRemoteIngestExecutorUsesPersistedRoutePlanEndpointsAfterConfigChange(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var configEndpointCalls int
	configEndpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		configEndpointCalls++
		http.Error(w, "current config endpoint should not be used", http.StatusInternalServerError)
	}))
	t.Cleanup(configEndpoint.Close)

	var commitCalls int
	routeEndpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			_, _ = w.Write([]byte(`{"status":"sealed"}`))
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			commitCalls++
			require.Empty(t, r.URL.Query().Get("task_id"))
			require.Empty(t, r.URL.Query().Get("commit"))
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(routeEndpoint.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{configEndpoint.URL}
	})

	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	keyspaceID := uint32(store.GetCodec().GetKeyspaceID())
	tblInfo := newSPFreshBackfillTableInfo()
	indexID := tblInfo.Indices[0].ID
	indexBuildID := backend.SPFreshIndexBuildID(keyspaceID, 2, tblInfo.ID, indexID)
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      keyspaceID,
		JobID:           2,
		PhysicalTableID: tblInfo.ID,
		IndexID:         indexID,
		BaseSnapshotTS:  5,
		OwnerEndpoints:  []string{routeEndpoint.URL},
		Algorithm:       "round_robin_v1",
	}
	readRef := &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      keyspaceID,
		JobID:           2,
		PhysicalTableID: tblInfo.ID,
		IndexID:         indexID,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
		BuildShards: []SPFreshBuildShardOwner{{
			BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 1),
			Owner:           routeEndpoint.URL,
			EndpointOrdinal: 1,
		}},
	}
	readMeta := &BackfillSubTaskMeta{SPFreshBuildRead: readRef}
	metaBytes, err := readMeta.Marshal()
	require.NoError(t, err)
	exec, err := newRemoteIngestExecutor(
		&model.Job{ID: readRef.JobID, TableID: tblInfo.ID},
		[]*model.IndexInfo{tblInfo.Indices[0]},
		tables.MockTableFromMeta(tblInfo).(table.PhysicalTable),
		func(context.Context) (ingest.BackendCtx, error) {
			t.Fatal("non-routed backend context should not be used")
			return nil, nil
		},
		withSPFreshBuildCoordinator(store),
		withSPFreshBuildCoordinatorHTTPClient(routeEndpoint.Client()),
		withSPFreshBuildRoutePlan(routePlan),
	)
	require.NoError(t, err)

	require.NoError(t, exec.RunSubtask(context.Background(), &proto.Subtask{Meta: metaBytes}))
	require.Equal(t, 1, commitCalls)
	require.Zero(t, configEndpointCalls)
}

func TestRemoteIngestExecutorAcceptsAlreadySealedShardAndDefersCleanup(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var deleteCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		taskID := r.URL.Query().Get("task_id")
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			_, _ = w.Write([]byte(`{"task_id":"` + taskID + `","status":"sealed","finished":true}`))
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			require.Empty(t, taskID)
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case r.Method == http.MethodDelete:
			deleteCalls++
			http.Error(w, "cleanup failed", http.StatusInternalServerError)
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	err := runSPFreshCoordinatorTestSubtask(t, server, &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
		BuildShards: []SPFreshBuildShardOwner{
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: server.URL, EndpointOrdinal: 1},
		},
	})
	require.NoError(t, err)
	require.Zero(t, deleteCalls)
}

func TestRemoteIngestExecutorSealFailureBlocksCommit(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var commitCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost {
			commitCalls++
		}
		http.Error(w, "seal failed", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	err := runSPFreshCoordinatorTestSubtask(t, server, &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
		BuildShards: []SPFreshBuildShardOwner{
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: server.URL, EndpointOrdinal: 1},
		},
	})
	require.ErrorContains(t, err, "seal failed")
	require.Zero(t, commitCalls)
}

func TestRemoteIngestExecutorCommitFailureDoesNotCleanup(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var deleteCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			_, _ = w.Write([]byte(`{"status":"sealed"}`))
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			http.Error(w, "commit failed", http.StatusBadRequest)
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodDelete:
			deleteCalls++
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	err := runSPFreshCoordinatorTestSubtask(t, server, &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
		BuildShards: []SPFreshBuildShardOwner{
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: server.URL, EndpointOrdinal: 1},
		},
	})
	require.ErrorContains(t, err, "commit failed")
	require.Zero(t, deleteCalls)
}

func TestRemoteIngestExecutorCommitFallbacksAfterRetryableFailure(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	var failEndpoint string
	var commitEndpoints []string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		taskID := r.URL.Query().Get("task_id")
		switch {
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			_, _ = w.Write([]byte(fmt.Sprintf(`{"task_id":"%s","status":"sealed","finished":true}`, taskID)))
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			endpoint := fmt.Sprintf("http://%s", r.Host)
			commitEndpoints = append(commitEndpoints, endpoint)
			require.Empty(t, taskID)
			require.Empty(t, r.URL.Query().Get("commit"))
			if endpoint == failEndpoint {
				http.Error(w, "commit worker unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	})
	first := httptest.NewServer(handler)
	t.Cleanup(first.Close)
	second := httptest.NewServer(handler)
	t.Cleanup(second.Close)

	endpoints := []string{first.URL, second.URL}
	order, err := spfreshCommitEndpointOrder(indexBuildID, endpoints)
	require.NoError(t, err)
	selected, err := tikvapi.SelectRendezvousEndpoint(indexBuildID, endpoints)
	require.NoError(t, err)
	require.Equal(t, selected, order[0])
	require.Len(t, order, 2)
	failEndpoint = order[0]
	successEndpoint := order[1]

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = endpoints
	})

	err = runSPFreshCoordinatorTestSubtaskWithTargets(t, first.Client(), spfreshWorkerTargets{
		clusterID:   77,
		keyspaceID:  1,
		workerAddrs: endpoints,
	}, &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
		BuildShards: []SPFreshBuildShardOwner{
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: successEndpoint, EndpointOrdinal: 1},
		},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, order, commitEndpoints)
}

func TestRemoteIngestExecutorCommitDoesNotFallbackOnBusinessOrProtocolError(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	cases := []struct {
		name      string
		writeFail func(http.ResponseWriter, string)
		errText   string
	}{
		{
			name: "http_4xx",
			writeFail: func(w http.ResponseWriter, _ string) {
				http.Error(w, "commit rejected", http.StatusBadRequest)
			},
			errText: "commit rejected",
		},
		{
			name: "http_200_validation",
			writeFail: func(w http.ResponseWriter, _ string) {
				_, _ = w.Write([]byte(`{"status":"running"}`))
			},
			errText: `returned status "running"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
			var failEndpoint string
			var commitEndpoints []string
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				taskID := r.URL.Query().Get("task_id")
				switch {
				case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
					_, _ = w.Write([]byte(fmt.Sprintf(`{"task_id":"%s","status":"sealed","finished":true}`, taskID)))
				case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
					endpoint := fmt.Sprintf("http://%s", r.Host)
					commitEndpoints = append(commitEndpoints, endpoint)
					require.Empty(t, taskID)
					require.Empty(t, r.URL.Query().Get("commit"))
					if endpoint == failEndpoint {
						tc.writeFail(w, taskID)
						return
					}
					_, _ = w.Write([]byte(`{"status":"ready"}`))
				default:
					http.Error(w, "unexpected request", http.StatusBadRequest)
				}
			})
			first := httptest.NewServer(handler)
			t.Cleanup(first.Close)
			second := httptest.NewServer(handler)
			t.Cleanup(second.Close)

			endpoints := []string{first.URL, second.URL}
			order, err := spfreshCommitEndpointOrder(indexBuildID, endpoints)
			require.NoError(t, err)
			require.Len(t, order, 2)
			failEndpoint = order[0]
			successEndpoint := order[1]

			err = runSPFreshCoordinatorTestSubtaskWithTargets(t, first.Client(), spfreshWorkerTargets{
				clusterID:   77,
				keyspaceID:  1,
				workerAddrs: endpoints,
			}, &SPFreshBuildReadRef{
				IndexBuildID:    indexBuildID,
				KeyspaceID:      1,
				JobID:           2,
				PhysicalTableID: 3,
				IndexID:         4,
				BaseSnapshotTS:  5,
				PutChunks:       1,
				PutBytes:        10,
				BuildShards: []SPFreshBuildShardOwner{
					{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: successEndpoint, EndpointOrdinal: 1},
				},
			}, nil)
			require.ErrorContains(t, err, tc.errText)
			require.Equal(t, []string{order[0]}, commitEndpoints)
		})
	}
}

func TestRemoteIngestExecutorCommitDoesNotFallbackAfterContextCancel(t *testing.T) {
	okWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("canceled commit should not reach worker: %s %s", r.Method, r.URL.String())
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	}))
	t.Cleanup(okWorker.Close)
	closedEndpoint := closedHTTPURL(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := (&remoteIngestExecutor{httpClient: okWorker.Client()}).commitSPFreshBuildReady(ctx, spfreshWorkerTargets{
		clusterID:   77,
		keyspaceID:  1,
		workerAddrs: []string{closedEndpoint, okWorker.URL},
	}, remote.SPFreshBuildCommitRequest{
		BuildID:        "1-2-3-4",
		KeyspaceID:     1,
		TableID:        3,
		IndexID:        4,
		BaseSnapshotTS: 5,
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestRemoteIngestExecutorZeroShardWithPutOutputFails(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	err := runSPFreshCoordinatorTestSubtask(t, server, &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		PutChunks:       1,
		PutBytes:        10,
	})
	require.ErrorContains(t, err, "has read-index PUT output")
}

func TestRemoteIngestExecutorEmptyRoutedBuildBootstrapsReadyIndex(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	var (
		bootstrapWorker  string
		bootstrapIndexes []int64
		bootstrapTS      uint64
		bootstrapCalls   int
	)
	origBootstrap := bootstrapSPFreshReadyIndexes
	bootstrapSPFreshReadyIndexes = func(
		_ context.Context,
		_ kv.Storage,
		workerAddr string,
		_ *model.TableInfo,
		indexIDs []int64,
		baseSnapshotTS uint64,
	) error {
		bootstrapCalls++
		bootstrapWorker = workerAddr
		bootstrapIndexes = append([]int64(nil), indexIDs...)
		bootstrapTS = baseSnapshotTS
		return nil
	}
	t.Cleanup(func() {
		bootstrapSPFreshReadyIndexes = origBootstrap
	})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/spfresh/build" && r.Method == http.MethodPost && r.URL.Query().Get("seal") == "true":
			t.Errorf("empty routed SPFresh build should not seal uninitialized shard %q", r.URL.Query().Get("task_id"))
			http.Error(w, "unexpected seal", http.StatusInternalServerError)
		case r.URL.Path == "/spfresh/build/commit" && r.Method == http.MethodPost:
			t.Error("empty routed SPFresh build should bootstrap Ready metadata directly")
			http.Error(w, "unexpected commit", http.StatusInternalServerError)
		default:
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{server.URL}
	})

	store := createMockStore(t)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	tblInfo := newSPFreshBackfillTableInfo()
	keyspaceID := uint32(store.GetCodec().GetKeyspaceID())
	indexBuildID := backend.SPFreshIndexBuildID(keyspaceID, 2, tblInfo.ID, 11)
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      keyspaceID,
		JobID:           2,
		PhysicalTableID: tblInfo.ID,
		IndexID:         11,
		BaseSnapshotTS:  5,
		OwnerEndpoints:  []string{server.URL, server.URL},
		Algorithm:       "round_robin_v1",
	}
	readRef := &SPFreshBuildReadRef{
		IndexBuildID:    indexBuildID,
		KeyspaceID:      routePlan.KeyspaceID,
		JobID:           2,
		PhysicalTableID: tblInfo.ID,
		IndexID:         11,
		BaseSnapshotTS:  5,
	}
	readMeta := &BackfillSubTaskMeta{SPFreshBuildRead: readRef}
	metaBytes, err := readMeta.Marshal()
	require.NoError(t, err)

	exec, err := newRemoteIngestExecutor(
		&model.Job{ID: readRef.JobID, TableID: tblInfo.ID},
		[]*model.IndexInfo{tblInfo.Indices[0]},
		tables.MockTableFromMeta(tblInfo).(table.PhysicalTable),
		func(context.Context) (ingest.BackendCtx, error) {
			t.Fatal("non-routed backend context should not be used")
			return nil, nil
		},
		withSPFreshBuildCoordinator(store),
		withSPFreshBuildCoordinatorHTTPClient(server.Client()),
		withSPFreshBuildRoutePlan(routePlan),
	)
	require.NoError(t, err)

	require.NoError(t, exec.RunSubtask(context.Background(), &proto.Subtask{Meta: metaBytes}))
	require.Equal(t, 1, bootstrapCalls)
	require.Equal(t, []int64{readRef.IndexID}, bootstrapIndexes)
	require.Equal(t, readRef.BaseSnapshotTS, bootstrapTS)

	expectedWorker, err := selectSPFreshBootstrapOwner(spfreshWorkerTargets{
		keyspaceID:  keyspaceID,
		workerAddrs: routePlan.OwnerEndpoints,
	}, tblInfo, []int64{readRef.IndexID})
	require.NoError(t, err)
	require.Equal(t, expectedWorker, bootstrapWorker)
}

func TestGenerateRemoteIngestPlanCarriesRoutedSPFreshReadRef(t *testing.T) {
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	firstRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 1,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			PutChunks:          6,
			PutBytes:           7,
			BuildShards: []SPFreshBuildShardOwner{
				{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: "http://worker-0:19000", EndpointOrdinal: 1},
			},
		},
	}
	firstMetaBytes, err := firstRead.Marshal()
	require.NoError(t, err)
	secondRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 2,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			PutChunks:          8,
			PutBytes:           9,
			BuildShards: []SPFreshBuildShardOwner{
				{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 2), Owner: "http://worker-1:19000", EndpointOrdinal: 2},
			},
		},
	}
	secondMetaBytes, err := secondRead.Marshal()
	require.NoError(t, err)
	handle := &remoteIngestPlanTaskHandle{
		metas: map[proto.Step][][]byte{
			proto.BackfillStepReadIndex: {firstMetaBytes, secondMetaBytes},
		},
	}

	metas, err := generateRemoteIngestPlan(context.Background(), handle, &proto.Task{
		TaskBase: proto.TaskBase{ID: 11},
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", metas[0])
	require.NoError(t, err)
	require.Equal(t, &SPFreshBuildReadRef{
		IndexBuildID:       indexBuildID,
		ReadSubtaskOrdinal: 1,
		KeyspaceID:         1,
		JobID:              2,
		PhysicalTableID:    3,
		IndexID:            4,
		BaseSnapshotTS:     5,
		PutChunks:          14,
		PutBytes:           16,
		BuildShards: []SPFreshBuildShardOwner{
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 1), Owner: "http://worker-0:19000", EndpointOrdinal: 1},
			{BuildShardID: backend.SPFreshBuildShardID(indexBuildID, 2), Owner: "http://worker-1:19000", EndpointOrdinal: 2},
		},
	}, decoded.SPFreshBuildRead)
}

func TestGenerateRemoteIngestPlanUsesRoutePlanForEmptySPFreshRead(t *testing.T) {
	routePlan := &SPFreshBuildRoutePlan{
		IndexBuildID:    backend.SPFreshIndexBuildID(1, 2, 3, 4),
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 3,
		IndexID:         4,
		BaseSnapshotTS:  5,
		OwnerEndpoints:  []string{"http://worker-0:19000", "http://worker-1:19000"},
		Algorithm:       "round_robin_v1",
	}
	taskMetaBytes, err := json.Marshal(&BackfillTaskMeta{
		SPFreshBuildRoutePlan: routePlan,
	})
	require.NoError(t, err)
	handle := &remoteIngestPlanTaskHandle{
		metas: map[proto.Step][][]byte{
			proto.BackfillStepReadIndex: nil,
		},
	}

	metas, err := generateRemoteIngestPlan(context.Background(), handle, &proto.Task{
		TaskBase: proto.TaskBase{ID: 11},
		Meta:     taskMetaBytes,
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", metas[0])
	require.NoError(t, err)
	require.Equal(t, &SPFreshBuildReadRef{
		IndexBuildID:    routePlan.IndexBuildID,
		KeyspaceID:      routePlan.KeyspaceID,
		JobID:           routePlan.JobID,
		PhysicalTableID: routePlan.PhysicalTableID,
		IndexID:         routePlan.IndexID,
		BaseSnapshotTS:  routePlan.BaseSnapshotTS,
	}, decoded.SPFreshBuildRead)
}

func TestGenerateRemoteIngestPlanReusesIdenticalSPFreshBuildShardOwner(t *testing.T) {
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	duplicateShard := SPFreshBuildShardOwner{
		BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 2),
		Owner:           "http://worker-2:19000",
		EndpointOrdinal: 2,
	}
	firstRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 2,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			PutChunks:          6,
			PutBytes:           7,
			BuildShards:        []SPFreshBuildShardOwner{duplicateShard},
		},
	}
	firstMetaBytes, err := firstRead.Marshal()
	require.NoError(t, err)
	secondRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 1,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			PutChunks:          8,
			PutBytes:           9,
			BuildShards: []SPFreshBuildShardOwner{
				{
					BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 1),
					Owner:           "http://worker-1:19000",
					EndpointOrdinal: 1,
				},
				duplicateShard,
			},
		},
	}
	secondMetaBytes, err := secondRead.Marshal()
	require.NoError(t, err)
	handle := &remoteIngestPlanTaskHandle{
		metas: map[proto.Step][][]byte{
			proto.BackfillStepReadIndex: {firstMetaBytes, secondMetaBytes},
		},
	}

	metas, err := generateRemoteIngestPlan(context.Background(), handle, &proto.Task{
		TaskBase: proto.TaskBase{ID: 11},
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	decoded, err := decodeBackfillSubTaskMeta(context.Background(), "", metas[0])
	require.NoError(t, err)
	require.Equal(t, &SPFreshBuildReadRef{
		IndexBuildID:       indexBuildID,
		ReadSubtaskOrdinal: 2,
		KeyspaceID:         1,
		JobID:              2,
		PhysicalTableID:    3,
		IndexID:            4,
		BaseSnapshotTS:     5,
		PutChunks:          14,
		PutBytes:           16,
		BuildShards: []SPFreshBuildShardOwner{
			{
				BuildShardID:    backend.SPFreshBuildShardID(indexBuildID, 1),
				Owner:           "http://worker-1:19000",
				EndpointOrdinal: 1,
			},
			duplicateShard,
		},
	}, decoded.SPFreshBuildRead)
}

func TestGenerateRemoteIngestPlanRejectsConflictingSPFreshBuildShardOwner(t *testing.T) {
	indexBuildID := backend.SPFreshIndexBuildID(1, 2, 3, 4)
	buildShardID := backend.SPFreshBuildShardID(indexBuildID, 1)
	firstRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 1,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			BuildShards: []SPFreshBuildShardOwner{
				{BuildShardID: buildShardID, Owner: "http://worker-1:19000", EndpointOrdinal: 1},
			},
		},
	}
	firstMetaBytes, err := firstRead.Marshal()
	require.NoError(t, err)
	secondRead := &BackfillSubTaskMeta{
		SPFreshBuildRead: &SPFreshBuildReadRef{
			IndexBuildID:       indexBuildID,
			ReadSubtaskOrdinal: 1,
			KeyspaceID:         1,
			JobID:              2,
			PhysicalTableID:    3,
			IndexID:            4,
			BaseSnapshotTS:     5,
			BuildShards: []SPFreshBuildShardOwner{
				{BuildShardID: buildShardID, Owner: "http://worker-2:19000", EndpointOrdinal: 1},
			},
		},
	}
	secondMetaBytes, err := secondRead.Marshal()
	require.NoError(t, err)
	handle := &remoteIngestPlanTaskHandle{
		metas: map[proto.Step][][]byte{
			proto.BackfillStepReadIndex: {firstMetaBytes, secondMetaBytes},
		},
	}

	_, err = generateRemoteIngestPlan(context.Background(), handle, &proto.Task{
		TaskBase: proto.TaskBase{ID: 11},
	})
	require.ErrorContains(t, err, "conflicting owners")
}

func TestGenerateRemoteIngestPlanRejectsMissingTaskHandle(t *testing.T) {
	_, err := generateRemoteIngestPlan(context.Background(), nil, &proto.Task{
		TaskBase: proto.TaskBase{ID: 11},
	})
	require.ErrorContains(t, err, "requires task handle")
}

func runSPFreshCoordinatorTestSubtask(
	t *testing.T,
	server *httptest.Server,
	readRef *SPFreshBuildReadRef,
) error {
	t.Helper()
	return runSPFreshCoordinatorTestSubtaskWithBackendCtx(t, server, readRef, nil)
}

func runSPFreshCoordinatorTestSubtaskWithBackendCtx(
	t *testing.T,
	server *httptest.Server,
	readRef *SPFreshBuildReadRef,
	backendCtx *recordingBackendCtx,
) error {
	t.Helper()
	return runSPFreshCoordinatorTestSubtaskWithTargets(t, server.Client(), spfreshWorkerTargets{
		clusterID:   77,
		keyspaceID:  readRef.KeyspaceID,
		workerAddrs: []string{server.URL},
	}, readRef, backendCtx)
}

func runSPFreshCoordinatorTestSubtaskWithTargets(
	t *testing.T,
	httpClient *http.Client,
	targets spfreshWorkerTargets,
	readRef *SPFreshBuildReadRef,
	backendCtx *recordingBackendCtx,
) error {
	t.Helper()
	readMeta := &BackfillSubTaskMeta{SPFreshBuildRead: readRef}
	metaBytes, err := readMeta.Marshal()
	require.NoError(t, err)
	if backendCtx == nil {
		backendCtx = &recordingBackendCtx{}
	}
	exec, err := newRemoteIngestExecutor(
		&model.Job{ID: readRef.JobID},
		[]*model.IndexInfo{newTestSPFreshIndexInfo(readRef.IndexID)},
		nil,
		func(context.Context) (ingest.BackendCtx, error) {
			return backendCtx, nil
		},
		withSPFreshBuildCoordinator(nil),
		withSPFreshBuildCoordinatorHTTPClient(httpClient),
	)
	require.NoError(t, err)
	exec.resolveWorkerTargets = func(context.Context, kv.Storage) (spfreshWorkerTargets, error) {
		return targets, nil
	}
	return exec.RunSubtask(context.Background(), &proto.Subtask{Meta: metaBytes})
}

func closedHTTPURL(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())
	return fmt.Sprintf("http://%s", addr)
}

type remoteIngestPlanTaskHandle struct {
	metas map[proto.Step][][]byte
}

func (h *remoteIngestPlanTaskHandle) GetPreviousSubtaskMetas(_ int64, step proto.Step) ([][]byte, error) {
	return h.metas[step], nil
}

func (*remoteIngestPlanTaskHandle) WithNewSession(func(se sessionctx.Context) error) error {
	return nil
}

func (*remoteIngestPlanTaskHandle) WithNewTxn(context.Context, func(se sessionctx.Context) error) error {
	return nil
}
