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

package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	lkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/checkpoints"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func TestAppendRowsSPFreshBuildEncoding(t *testing.T) {
	w := &writer{
		e: &engine{taskType: taskTypeSPFreshBuild},
	}
	rows := lkv.MakeRowsFromKvPairs([]common.KvPair{
		{Key: []byte("h1"), Val: []byte{1, 2, 3}},
		{Key: []byte("h2"), Val: []byte{4, 5}},
	})

	err := w.AppendRows(context.Background(), nil, rows)
	require.NoError(t, err)
	require.Equal(t, []byte{
		2, 0, 'h', '1', 1, 2, 3,
		2, 0, 'h', '2', 4, 5,
	}, w.buf)
}

func TestSPFreshDistanceMetricToAPI(t *testing.T) {
	cases := map[model.DistanceMetric]string{
		model.DistanceMetricL2:           "l2",
		model.DistanceMetricCosine:       "cosine",
		model.DistanceMetricInnerProduct: "inner_product",
	}
	for metric, expected := range cases {
		got, err := spfreshDistanceMetricToAPI(metric)
		require.NoError(t, err)
		require.Equal(t, expected, got)
	}
}

func TestSPFreshBuildPutChunkUsesCommonProgressRetry(t *testing.T) {
	var gotChunks []uint64
	var gotBodies []string
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPut, req.Method)
		require.Equal(t, "/spfresh/build", req.URL.Path)
		require.Equal(t, "7", req.URL.Query().Get("cluster_id"))
		require.Equal(t, "task-1", req.URL.Query().Get("task_id"))
		require.Equal(t, "11", req.URL.Query().Get("writer_id"))

		chunkID, err := strconv.ParseUint(req.URL.Query().Get("chunk_id"), 10, 64)
		require.NoError(t, err)
		body, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		gotChunks = append(gotChunks, chunkID)
		gotBodies = append(gotBodies, string(body))

		var respBody string
		switch len(gotChunks) {
		case 1:
			require.Equal(t, uint64(2), chunkID)
			respBody = `{"handled-chunk-id":0,"flushed-chunk-id":0}`
		case 2:
			require.Equal(t, uint64(1), chunkID)
			respBody = `{"handled-chunk-id":1,"flushed-chunk-id":0}`
		case 3:
			require.Equal(t, uint64(2), chunkID)
			respBody = `{"handled-chunk-id":2,"flushed-chunk-id":2}`
		default:
			t.Fatalf("unexpected request %d for chunk %d", len(gotChunks), chunkID)
		}
		return jsonResponse(req, respBody), nil
	})}

	cache, err := newChunkCache("task-1", 11, "", true)
	require.NoError(t, err)
	require.NoError(t, cache.put(1, []byte("first")))
	c := newTestChunkSender(client, cache, taskTypeSPFreshBuild)

	err = c.putChunkToRemote(context.Background(), &chunk{id: 2, data: []byte("second")})
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 1, 2}, gotChunks)
	require.Equal(t, []string{"second", "first", "second"}, gotBodies)
	require.Equal(t, uint64(0), c.getFlushedChunkID())
	require.Equal(t, uint64(2), c.loadState().HandledChunkID)
	_, err = cache.get(1)
	require.NoError(t, err)
	_, err = cache.get(2)
	require.NoError(t, err)
}

func TestSPFreshBuildFlushUsesCommonFlushedChunkIDsForRecovery(t *testing.T) {
	var gotOps []string
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "/spfresh/build", req.URL.Path)
		require.Equal(t, "7", req.URL.Query().Get("cluster_id"))
		require.Equal(t, "task-1", req.URL.Query().Get("task_id"))
		require.Equal(t, "11", req.URL.Query().Get("writer_id"))

		var respBody string
		switch req.Method {
		case http.MethodPost:
			require.Equal(t, "true", req.URL.Query().Get("flush"))
			require.Equal(t, "2", req.URL.Query().Get("target_chunk_id"))
			gotOps = append(gotOps, "flush")
			if len(gotOps) == 1 {
				respBody = `{"flushed-chunk-ids":{"11":0}}`
			} else {
				respBody = `{"flushed-chunk-ids":{"11":2}}`
			}
		case http.MethodPut:
			chunkID, err := strconv.ParseUint(req.URL.Query().Get("chunk_id"), 10, 64)
			require.NoError(t, err)
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.NotEmpty(t, body)
			gotOps = append(gotOps, fmt.Sprintf("put-%d", chunkID))
			respBody = fmt.Sprintf(
				`{"handled-chunk-id":%d,"flushed-chunk-id":%d}`,
				chunkID,
				chunkID,
			)
		default:
			t.Fatalf("method=%s, want POST or PUT", req.Method)
		}
		return jsonResponse(req, respBody), nil
	})}

	cache, err := newChunkCache("task-1", 11, "", true)
	require.NoError(t, err)
	require.NoError(t, cache.put(1, []byte("first")))
	require.NoError(t, cache.put(2, []byte("second")))
	c := newTestChunkSender(client, cache, taskTypeSPFreshBuild)
	c.nextChunkID.Store(2)

	err = c.sendFlushToRemote(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"flush", "put-1", "put-2", "flush"}, gotOps)
	require.Equal(t, uint64(2), c.getFlushedChunkID())
	require.Equal(t, uint64(2), c.loadState().HandledChunkID)
}

func TestSPFreshBuildRoutesWriterSlotToOneEndpointShard(t *testing.T) {
	ctx := context.Background()
	var senderID uint64 = 1000
	var mu sync.Mutex
	var requests []string
	putBodies := make(map[string]string)

	handler := func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		taskID := req.URL.Query().Get("task_id")
		writerID := req.URL.Query().Get("writer_id")
		chunkID := req.URL.Query().Get("chunk_id")
		body, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		mu.Lock()
		requestKey := req.Method + " " + taskID + " writer=" + writerID + " chunk=" + chunkID + " flush=" + req.URL.Query().Get("flush") + " target=" + req.URL.Query().Get("target_chunk_id")
		requests = append(requests, requestKey)
		if req.Method == http.MethodPut {
			putBodies[requestKey] = string(body)
		}
		mu.Unlock()

		switch req.Method {
		case http.MethodPost:
			if req.URL.Query().Get("flush") == "true" {
				_, _ = w.Write([]byte(fmt.Sprintf(`{"flushed-chunk-ids":{"%s":%s}}`, writerID, req.URL.Query().Get("target_chunk_id"))))
				return
			}
			_, _ = w.Write([]byte(`{}`))
		case http.MethodPut:
			_, _ = w.Write([]byte(fmt.Sprintf(`{"handled-chunk-id":%s,"flushed-chunk-id":0}`, chunkID)))
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	}
	first := httptest.NewServer(http.HandlerFunc(handler))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(handler))
	defer second.Close()

	stats := &backend.SPFreshBuildPutStats{}
	b := &Backend{
		logger:          log.L(),
		httpClient:      http.DefaultClient,
		chunkCacheInMem: true,
		allocateSenderIDFn: func(context.Context) (uint64, error) {
			senderID++
			return senderID, nil
		},
	}
	e := newTestRoutedSPFreshBuildEngine(t, b, []string{first.URL, second.URL}, stats)
	w := &writer{e: e, spfreshWriterSlot: 1}
	defer func() {
		require.NoError(t, w.closeChunkSenders())
	}()

	w.buf = append(w.buf, "first-complete-chunk"...)
	require.NoError(t, w.addChunk(ctx))
	w.buf = append(w.buf, "second-complete-chunk"...)
	require.NoError(t, w.addChunk(ctx))

	require.NoError(t, w.flush(ctx))
	putChunks, putBytes := stats.Snapshot()
	require.Equal(t, int64(2), putChunks)
	require.Equal(t, int64(len("first-complete-chunk")+len("second-complete-chunk")), putBytes)
	require.Equal(t, []backend.SPFreshBuildShardOwner{
		{
			BuildShardID:    "index-build-1-endpoint-1",
			Owner:           first.URL,
			EndpointOrdinal: 1,
		},
	}, e.spfreshBuildRouting.UsedBuildShards())

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{
		"POST index-build-1-endpoint-1 writer= chunk= flush= target=",
		"PUT index-build-1-endpoint-1 writer=1001 chunk=1 flush= target=",
		"PUT index-build-1-endpoint-1 writer=1001 chunk=2 flush= target=",
		"POST index-build-1-endpoint-1 writer=1001 chunk= flush=true target=2",
	}, requests)
	require.Equal(t, "first-complete-chunk", putBodies["PUT index-build-1-endpoint-1 writer=1001 chunk=1 flush= target="])
	require.Equal(t, "second-complete-chunk", putBodies["PUT index-build-1-endpoint-1 writer=1001 chunk=2 flush= target="])
}

func TestSPFreshBuildRoutePlanEagerInitSendsManifestToEveryShard(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	initRequests := make(map[string]spfreshIndexRequest)

	handler := func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		if req.Method != http.MethodPost || req.URL.Query().Get("flush") == "true" {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		taskID := req.URL.Query().Get("task_id")
		var body spfreshIndexRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		initRequests[taskID] = body
		mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}
	first := httptest.NewServer(http.HandlerFunc(handler))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(handler))
	defer second.Close()

	b := &Backend{
		keyspaceID: 1,
		logger:     log.L(),
		httpClient: http.DefaultClient,
	}
	e := newTestRoutedSPFreshBuildEngine(t, b, []string{first.URL, second.URL}, &backend.SPFreshBuildPutStats{})

	require.NoError(t, e.ensureAllSPFreshBuildShardsInitialized(ctx))

	wantShardIDs := []string{"index-build-1-endpoint-1", "index-build-1-endpoint-2"}
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, initRequests, 2)
	for _, shardID := range wantShardIDs {
		req, ok := initRequests[shardID]
		require.True(t, ok, "missing init for %s", shardID)
		require.Equal(t, "index-build-1", req.BuildID)
		require.Equal(t, shardID, req.ShardID)
		require.Equal(t, wantShardIDs, req.ShardIDs)
		require.Equal(t, uint32(1), req.KeyspaceID)
		require.Equal(t, int64(42), req.TableID)
		require.Equal(t, int64(7), req.IndexID)
		require.Equal(t, uint64(12345), req.BaseSnapshotTS)
	}
}

func TestSPFreshBuildSingleEndpointReusesShardSender(t *testing.T) {
	ctx := context.Background()
	var senderID uint64 = 2000
	var putTargets []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		if req.URL.Query().Get("task_id") != "index-build-1-endpoint-1" {
			http.Error(w, "bad task_id", http.StatusBadRequest)
			return
		}
		switch req.Method {
		case http.MethodPost:
			if req.URL.Query().Get("flush") == "true" {
				if req.URL.Query().Get("target_chunk_id") != "2" {
					http.Error(w, "bad target_chunk_id", http.StatusBadRequest)
					return
				}
				_, _ = w.Write([]byte(`{"flushed-chunk-ids":{"2001":2}}`))
				return
			}
			_, _ = w.Write([]byte(`{}`))
		case http.MethodPut:
			putTargets = append(putTargets, req.URL.Query().Get("writer_id")+":"+req.URL.Query().Get("chunk_id"))
			_, _ = w.Write([]byte(fmt.Sprintf(`{"handled-chunk-id":%s,"flushed-chunk-id":0}`, req.URL.Query().Get("chunk_id"))))
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	stats := &backend.SPFreshBuildPutStats{}
	b := &Backend{
		logger:          log.L(),
		httpClient:      server.Client(),
		chunkCacheInMem: true,
		allocateSenderIDFn: func(context.Context) (uint64, error) {
			senderID++
			return senderID, nil
		},
	}
	e := newTestRoutedSPFreshBuildEngine(t, b, []string{server.URL}, stats)
	w := &writer{e: e, spfreshWriterSlot: 1}
	defer func() {
		require.NoError(t, w.closeChunkSenders())
	}()

	w.buf = append(w.buf, "first"...)
	require.NoError(t, w.addChunk(ctx))
	w.buf = append(w.buf, "second"...)
	require.NoError(t, w.addChunk(ctx))
	require.NoError(t, w.flush(ctx))

	require.Equal(t, []string{"2001:1", "2001:2"}, putTargets)
	require.NotNil(t, w.shardSender)
	require.Equal(t, []backend.SPFreshBuildShardOwner{
		{
			BuildShardID:    "index-build-1-endpoint-1",
			Owner:           server.URL,
			EndpointOrdinal: 1,
		},
	}, e.spfreshBuildRouting.UsedBuildShards())
}

func TestSPFreshBuildShardInitSharedAcrossWriters(t *testing.T) {
	ctx := context.Background()
	var senderID uint64 = 3000
	var mu sync.Mutex
	var initCount int
	var putTargets []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		if req.URL.Query().Get("task_id") != "index-build-1-endpoint-1" {
			http.Error(w, "bad task_id", http.StatusBadRequest)
			return
		}
		switch req.Method {
		case http.MethodPost:
			if req.URL.Query().Get("flush") == "true" {
				_, _ = w.Write([]byte(fmt.Sprintf(
					`{"flushed-chunk-ids":{"%s":%s}}`,
					req.URL.Query().Get("writer_id"),
					req.URL.Query().Get("target_chunk_id"),
				)))
				return
			}
			mu.Lock()
			initCount++
			mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		case http.MethodPut:
			body, err := io.ReadAll(req.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			putTargets = append(putTargets, req.URL.Query().Get("writer_id")+":"+req.URL.Query().Get("chunk_id")+":"+string(body))
			mu.Unlock()
			_, _ = w.Write([]byte(fmt.Sprintf(`{"handled-chunk-id":%s,"flushed-chunk-id":0}`, req.URL.Query().Get("chunk_id"))))
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	stats := &backend.SPFreshBuildPutStats{}
	b := &Backend{
		logger:          log.L(),
		httpClient:      server.Client(),
		chunkCacheInMem: true,
		allocateSenderIDFn: func(context.Context) (uint64, error) {
			senderID++
			return senderID, nil
		},
	}
	e := newTestRoutedSPFreshBuildEngine(t, b, []string{server.URL}, stats)
	writers := []*writer{{e: e, spfreshWriterSlot: 1}, {e: e, spfreshWriterSlot: 2}}
	defer func() {
		for _, w := range writers {
			require.NoError(t, w.closeChunkSenders())
		}
	}()

	writers[0].buf = append(writers[0].buf, "first"...)
	require.NoError(t, writers[0].addChunk(ctx))
	writers[1].buf = append(writers[1].buf, "second"...)
	require.NoError(t, writers[1].addChunk(ctx))
	require.NoError(t, writers[0].flush(ctx))
	require.NoError(t, writers[1].flush(ctx))

	mu.Lock()
	require.Equal(t, 1, initCount)
	require.ElementsMatch(t, []string{"3001:1:first", "3002:1:second"}, putTargets)
	mu.Unlock()
	putChunks, putBytes := stats.Snapshot()
	require.Equal(t, int64(2), putChunks)
	require.Equal(t, int64(len("first")+len("second")), putBytes)
	require.Equal(t, []backend.SPFreshBuildShardOwner{
		{
			BuildShardID:    "index-build-1-endpoint-1",
			Owner:           server.URL,
			EndpointOrdinal: 1,
		},
	}, e.spfreshBuildRouting.UsedBuildShards())
}

func TestSPFreshBuildShardInitSingleflightConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	const writerCount = 8
	var senderID atomic.Uint64
	senderID.Store(4000)
	var initCount atomic.Int64
	initStarted := make(chan struct{})
	releaseInit := make(chan struct{})
	var closeInitStarted sync.Once

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		if req.URL.Query().Get("task_id") != "index-build-1-endpoint-1" {
			http.Error(w, "bad task_id", http.StatusBadRequest)
			return
		}
		switch req.Method {
		case http.MethodPost:
			if req.URL.Query().Get("flush") == "true" {
				_, _ = w.Write([]byte(fmt.Sprintf(
					`{"flushed-chunk-ids":{"%s":%s}}`,
					req.URL.Query().Get("writer_id"),
					req.URL.Query().Get("target_chunk_id"),
				)))
				return
			}
			if initCount.Add(1) == 1 {
				closeInitStarted.Do(func() {
					close(initStarted)
				})
				<-releaseInit
			}
			_, _ = w.Write([]byte(`{}`))
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, req.Body)
			_, _ = w.Write([]byte(fmt.Sprintf(`{"handled-chunk-id":%s,"flushed-chunk-id":0}`, req.URL.Query().Get("chunk_id"))))
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	stats := &backend.SPFreshBuildPutStats{}
	b := &Backend{
		logger:          log.L(),
		httpClient:      server.Client(),
		chunkCacheInMem: true,
		allocateSenderIDFn: func(context.Context) (uint64, error) {
			return senderID.Add(1), nil
		},
	}
	e := newTestRoutedSPFreshBuildEngine(t, b, []string{server.URL}, stats)
	writers := make([]*writer, writerCount)
	errCh := make(chan error, writerCount)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		writers[i] = &writer{e: e, spfreshWriterSlot: i + 1}
		wg.Add(1)
		go func(i int, w *writer) {
			defer wg.Done()
			<-start
			w.buf = append(w.buf, fmt.Sprintf("chunk-%d", i)...)
			errCh <- w.addChunk(ctx)
		}(i, writers[i])
	}

	close(start)
	select {
	case <-initStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("SPFresh build shard init did not start")
	}
	close(releaseInit)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	for _, w := range writers {
		require.NoError(t, w.closeChunkSenders())
	}
	require.Equal(t, int64(1), initCount.Load())
}

func TestSPFreshBuildInitReturnsDownstreamError(t *testing.T) {
	const downstreamErr = "codec v1 nullspaceid is rejected"
	b, e, vectorIndex, vectorColumnID, baseSnapshotTS := newTestSPFreshBuildBackendAndEngine(t, http.StatusBadRequest, downstreamErr)
	err := b.spfreshBuildInit(context.Background(), e, vectorIndex, vectorColumnID, baseSnapshotTS)
	require.True(t, dbterror.ErrIngestFailed.Equal(err))
	require.Contains(t, err.Error(), downstreamErr)
}

func TestSPFreshBuildInitTaskExistsSucceeds(t *testing.T) {
	b, e, vectorIndex, vectorColumnID, baseSnapshotTS := newTestSPFreshBuildBackendAndEngine(t, http.StatusConflict, taskExitsMsg)
	require.NoError(t, b.spfreshBuildInit(context.Background(), e, vectorIndex, vectorColumnID, baseSnapshotTS))
}

func TestLoadDataInitFollowsRedirectAndRewritesOwner(t *testing.T) {
	withNoOwnerBoundRetryDelay(t)

	redirectRequests := 0
	redirectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectRequests++
		if r.Method != http.MethodPost {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/load_data" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectServer.Close()

	ownerRequests := 0
	ownerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerRequests++
		if r.Method != http.MethodPost {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/load_data" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		http.Redirect(w, r, redirectServer.URL+"/load_data", http.StatusFound)
	}))
	defer ownerServer.Close()

	b := &Backend{
		logger:     log.L(),
		httpClient: ownerServer.Client(),
	}
	e := &engine{
		logger:         log.L(),
		loadDataTaskID: "task-1",
		addr:           ownerServer.URL,
		clusterID:      7,
		ts:             11,
	}

	err := b.loadDataInit(context.Background(), e, 1024)
	require.NoError(t, err)
	require.Equal(t, 1, ownerRequests)
	require.Equal(t, 1, redirectRequests)
	require.Equal(t, redirectServer.URL, e.addr)
}

func TestSPFreshBuildInitDoesNotFollowRedirectOrRewriteOwner(t *testing.T) {
	withNoOwnerBoundRetryDelay(t)

	redirectRequests := 0
	redirectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectRequests++
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectServer.Close()

	ownerRequests := 0
	ownerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerRequests++
		if r.Method != http.MethodPost {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		http.Redirect(w, r, redirectServer.URL+"/spfresh/build", http.StatusFound)
	}))
	defer ownerServer.Close()

	b, e, vectorIndex, vectorColumnID, baseSnapshotTS := newTestSPFreshBuildBackendAndEngine(t, http.StatusOK, "")
	b.httpClient = ownerServer.Client()
	e.httpClient = ownerServer.Client()
	e.addr = ownerServer.URL

	err := b.spfreshBuildInit(context.Background(), e, vectorIndex, vectorColumnID, baseSnapshotTS)
	require.Error(t, err)
	require.Equal(t, 1, ownerRequests)
	require.Equal(t, 0, redirectRequests)
	require.Equal(t, ownerServer.URL, e.addr)
}

func TestCheckLoadDataTaskFollowsRedirect(t *testing.T) {
	withNoOwnerBoundRetryDelay(t)

	redirectRequests := 0
	redirectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectRequests++
		if r.Method != http.MethodGet {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/load_data" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectServer.Close()

	ownerRequests := 0
	ownerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerRequests++
		if r.Method != http.MethodGet {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/load_data" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		http.Redirect(w, r, redirectServer.URL+"/load_data", http.StatusFound)
	}))
	defer ownerServer.Close()

	b := &Backend{
		logger:     log.L(),
		httpClient: ownerServer.Client(),
	}
	exist, err := b.checkTaskOnWorker(context.Background(), "task-1", 7, ownerServer.URL, "/load_data", "loadData")
	require.NoError(t, err)
	require.True(t, exist)
	require.Equal(t, 1, ownerRequests)
	require.Equal(t, 1, redirectRequests)
}

func TestCheckSPFreshBuildTaskDoesNotFollowRedirect(t *testing.T) {
	withNoOwnerBoundRetryDelay(t)

	redirectRequests := 0
	redirectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectRequests++
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectServer.Close()

	ownerRequests := 0
	ownerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerRequests++
		if r.Method != http.MethodGet {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/spfresh/build" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		http.Redirect(w, r, redirectServer.URL+"/spfresh/build", http.StatusFound)
	}))
	defer ownerServer.Close()

	b := &Backend{
		logger:     log.L(),
		httpClient: ownerServer.Client(),
	}
	exist, err := b.checkTaskOnWorker(context.Background(), "task-1", 7, ownerServer.URL, "/spfresh/build", "spfreshBuild")
	require.ErrorIs(t, err, ErrGetTaskState)
	require.False(t, exist)
	require.Equal(t, 1, ownerRequests)
	require.Equal(t, 0, redirectRequests)
}

func TestOwnerBoundRequestRetriesRetryableStatuses(t *testing.T) {
	retryableStatuses := []int{
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	}
	for _, status := range retryableStatuses {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			withNoShortOwnerBoundRetryDelay(t)

			attempts := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts++
				if attempts == 1 {
					w.WriteHeader(status)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			}))
			defer server.Close()

			resp, err := sendShortOwnerBoundRequestWithRetry(context.Background(), server.Client(), http.MethodGet, server.URL, nil, nil)
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, 2, attempts)
		})
	}
}

func TestOwnerBoundRequestDoesNotRetryBusinessStatuses(t *testing.T) {
	businessStatuses := []int{
		http.StatusBadRequest,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusFound,
	}
	for _, status := range businessStatuses {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			withNoOwnerBoundRetryDelay(t)

			attempts := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts++
				w.WriteHeader(status)
			}))
			defer server.Close()

			resp, err := sendShortOwnerBoundRequestWithRetry(context.Background(), server.Client(), http.MethodGet, server.URL, nil, nil)
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, status, resp.StatusCode)
			require.Equal(t, 1, attempts)
		})
	}
}

func TestShortOwnerBoundRequestStopsAfterThreeAttempts(t *testing.T) {
	withNoShortOwnerBoundRetryDelay(t)

	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	resp, err := sendShortOwnerBoundRequestWithRetry(context.Background(), server.Client(), http.MethodGet, server.URL, nil, nil)
	require.Error(t, err)
	require.Nil(t, resp)
	require.Equal(t, 3, attempts)
}

func TestLongOwnerBoundRequestContinuesAfterThreeAttempts(t *testing.T) {
	withNoLongOwnerBoundRetryDelay(t)

	attempts := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 4 {
			cancel()
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	resp, err := sendLongOwnerBoundRequestWithRetry(ctx, server.Client(), http.MethodGet, server.URL, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, resp)
	require.GreaterOrEqual(t, attempts, 4)
}

func TestOpenEngineRequiresRemoteTaskOwnerBeforeInit(t *testing.T) {
	b := &Backend{}
	err := b.OpenEngine(context.Background(), &backend.EngineConfig{
		TaskID: 1,
		TableInfo: &checkpoints.TidbTableInfo{
			ID: 11,
		},
		EngineID: 101,
	}, uuid.New())
	require.ErrorContains(t, err, "remote task owner is not assigned")
}

func newTestSPFreshBuildBackendAndEngine(t *testing.T, statusCode int, body string) (*Backend, *engine, *model.VectorIndexInfo, int64, uint64) {
	t.Helper()
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			require.Equal(t, http.MethodPost, req.Method)
			require.Equal(t, "/spfresh/build", req.URL.Path)
			return &http.Response{
				StatusCode: statusCode,
				Status:     http.StatusText(statusCode),
				Body:       io.NopCloser(strings.NewReader(body)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	logger := log.L()
	backend := &Backend{
		keyspaceID: 0,
		logger:     logger,
		httpClient: client,
	}
	engine := &engine{
		logger:         logger,
		loadDataTaskID: "task-1",
		engineID:       7,
		taskType:       taskTypeSPFreshBuild,
		tbl:            &checkpoints.TidbTableInfo{ID: 42},
		addr:           "http://spfresh-build.test",
		clusterID:      1,
		httpClient:     client,
		backend:        backend,
	}
	vectorIndex := &model.VectorIndexInfo{
		Kind:           model.VectorIndexKindSPFresh,
		Dimension:      3,
		DistanceMetric: model.DistanceMetricL2,
	}
	return backend, engine, vectorIndex, 42, 12345
}

func newTestRoutedSPFreshBuildEngine(
	t *testing.T,
	b *Backend,
	endpoints []string,
	stats *backend.SPFreshBuildPutStats,
) *engine {
	t.Helper()

	routePlan := &backend.SPFreshBuildRoutePlan{
		IndexBuildID:    "index-build-1",
		KeyspaceID:      1,
		JobID:           2,
		PhysicalTableID: 42,
		IndexID:         7,
		BaseSnapshotTS:  12345,
		OwnerEndpoints:  endpoints,
		Algorithm:       backend.SPFreshBuildRouteAlgorithmRoundRobinV1,
	}
	routing, err := backend.NewSPFreshBuildRoutingConfig(routePlan, 3, stats)
	require.NoError(t, err)
	return &engine{
		ctx:                 context.Background(),
		logger:              log.L(),
		engineID:            7,
		taskType:            taskTypeSPFreshBuild,
		tbl:                 &checkpoints.TidbTableInfo{ID: 42},
		clusterID:           9,
		httpClient:          b.httpClient,
		backend:             b,
		spfreshBuildRouting: routing,
		vectorIndex: &model.VectorIndexInfo{
			Kind:           model.VectorIndexKindSPFresh,
			Dimension:      3,
			DistanceMetric: model.DistanceMetricL2,
		},
		vectorColumnID: 2,
		baseSnapshotTS: 12345,
	}
}

func withNoOwnerBoundRetryDelay(t *testing.T) {
	t.Helper()
	withNoShortOwnerBoundRetryDelay(t)
	withNoLongOwnerBoundRetryDelay(t)
}

func withNoShortOwnerBoundRetryDelay(t *testing.T) {
	t.Helper()
	oldDelay := shortOwnerBoundRetryDelay
	shortOwnerBoundRetryDelay = func(int) time.Duration {
		return 0
	}
	t.Cleanup(func() {
		shortOwnerBoundRetryDelay = oldDelay
	})
}

func withNoLongOwnerBoundRetryDelay(t *testing.T) {
	t.Helper()
	oldDelay := longOwnerBoundRetryDelay
	longOwnerBoundRetryDelay = func(int) time.Duration {
		return 0
	}
	t.Cleanup(func() {
		longOwnerBoundRetryDelay = oldDelay
	})
}

func newTestChunkSender(client *http.Client, cache *chunkCache, taskType taskType) *chunkSender {
	c := &chunkSender{
		id:          11,
		e:           &engine{taskType: taskType, addr: "http://remote.test", clusterID: 7, loadDataTaskID: "task-1", logger: log.L()},
		httpClient:  client,
		chunksCache: cache,
	}
	c.state.Store(&chunksState{})
	return c
}

func jsonResponse(req *http.Request, body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     http.StatusText(http.StatusOK),
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
		Request:    req,
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
