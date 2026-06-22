package remote

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/lightning/checkpoints"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
)

func TestSPFreshBuildInitSendsVectorColumnID(t *testing.T) {
	var got spfreshIndexRequest
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodPost {
			t.Fatalf("method=%q, want %q", r.Method, http.MethodPost)
		}
		requireSPFreshBuildRequest(t, r)

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("unmarshal body: %v", err)
		}
		return jsonResponse(r, ""), nil
	})}

	backend := &Backend{
		keyspaceID: 2,
		logger:     log.L(),
		httpClient: client,
	}
	engine := &engine{
		tbl: &checkpoints.TidbTableInfo{
			ID: 100,
		},
		engineID:       200,
		clusterID:      7,
		loadDataTaskID: "task-1",
		addr:           "http://spfresh-build.test",
	}
	vectorIndex := &model.VectorIndexInfo{
		Kind:           model.VectorIndexKindSPFresh,
		Dimension:      3,
		DistanceMetric: model.DistanceMetricL2,
	}
	vectorColumnID := int64(42)
	baseSnapshotTS := uint64(12345)

	if err := backend.spfreshBuildInit(context.Background(), engine, vectorIndex, vectorColumnID, baseSnapshotTS); err != nil {
		t.Fatalf("spfreshBuildInit: %v", err)
	}

	if got.KeyspaceID != backend.keyspaceID {
		t.Fatalf("keyspace_id=%d, want %d", got.KeyspaceID, backend.keyspaceID)
	}
	if got.TableID != engine.tbl.ID {
		t.Fatalf("table_id=%d, want %d", got.TableID, engine.tbl.ID)
	}
	if got.IndexID != int64(engine.engineID) {
		t.Fatalf("index_id=%d, want %d", got.IndexID, engine.engineID)
	}
	if got.Dims != vectorIndex.Dimension {
		t.Fatalf("dims=%d, want %d", got.Dims, vectorIndex.Dimension)
	}
	if got.DistanceMetric != "l2" {
		t.Fatalf("distance_metric=%q, want %q", got.DistanceMetric, "l2")
	}
	if got.Seed != 0 {
		t.Fatalf("seed=%d, want %d", got.Seed, 0)
	}
	if got.VectorColumnID != vectorColumnID {
		t.Fatalf("vector_column_id=%d, want %d", got.VectorColumnID, vectorColumnID)
	}
	if got.BaseSnapshotTS != baseSnapshotTS {
		t.Fatalf("base_snapshot_ts=%d, want %d", got.BaseSnapshotTS, baseSnapshotTS)
	}
	if got.BaseSnapshotTS == 0 {
		t.Fatal("base_snapshot_ts must be > 0")
	}
	if got.BuildID != engine.loadDataTaskID {
		t.Fatalf("build_id=%q, want %q", got.BuildID, engine.loadDataTaskID)
	}
	if got.ShardID != engine.loadDataTaskID {
		t.Fatalf("shard_id=%q, want %q", got.ShardID, engine.loadDataTaskID)
	}
	if len(got.ShardIDs) != 1 || got.ShardIDs[0] != engine.loadDataTaskID {
		t.Fatalf("shard_ids=%v, want [%s]", got.ShardIDs, engine.loadDataTaskID)
	}
}

func TestSPFreshBuildCleanUpPreservesFinishedTask(t *testing.T) {
	var gotMethods []string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)

		gotMethods = append(gotMethods, r.Method)
		switch r.Method {
		case http.MethodGet:
			return jsonResponse(r, `{"task-id":"task-1","status":"finished","finished":true}`), nil
		case http.MethodDelete:
			t.Error("finished spfresh build task should not be deleted")
			return spfreshBuildResponse(r, http.StatusInternalServerError, "unexpected delete"), nil
		default:
			t.Errorf("method=%q, want GET", r.Method)
			return spfreshBuildResponse(r, http.StatusMethodNotAllowed, "bad method"), nil
		}
	})}
	backend, engine := newSPFreshBuildCleanUpTarget(client)

	if err := backend.spfreshBuildCleanUp(context.Background(), engine); err != nil {
		t.Fatalf("spfreshBuildCleanUp: %v", err)
	}
	if len(gotMethods) != 1 || gotMethods[0] != http.MethodGet {
		t.Fatalf("methods=%v, want [GET]", gotMethods)
	}
}

func TestSPFreshBuildCleanUpPreservesKnownFinishedTaskWithoutStateFetch(t *testing.T) {
	var gotMethods []string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		gotMethods = append(gotMethods, r.Method)
		t.Errorf("finished spfresh build task should not issue %s %s", r.Method, r.URL.String())
		return spfreshBuildResponse(r, http.StatusInternalServerError, "unexpected request"), nil
	})}
	backend, engine := newSPFreshBuildCleanUpTarget(client)
	engine.spfreshBuildFinished.Store(true)

	if err := backend.spfreshBuildCleanUp(context.Background(), engine); err != nil {
		t.Fatalf("spfreshBuildCleanUp: %v", err)
	}
	if len(gotMethods) != 0 {
		t.Fatalf("methods=%v, want no request", gotMethods)
	}
}

func TestSPFreshBuildCleanUpDeletesUnfinishedTask(t *testing.T) {
	var gotMethods []string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)

		gotMethods = append(gotMethods, r.Method)
		switch r.Method {
		case http.MethodGet:
			return jsonResponse(r, `{"task-id":"task-1","status":"running"}`), nil
		case http.MethodDelete:
			return jsonResponse(r, ""), nil
		default:
			t.Errorf("method=%q, want GET or DELETE", r.Method)
			return spfreshBuildResponse(r, http.StatusMethodNotAllowed, "bad method"), nil
		}
	})}
	backend, engine := newSPFreshBuildCleanUpTarget(client)

	if err := backend.spfreshBuildCleanUp(context.Background(), engine); err != nil {
		t.Fatalf("spfreshBuildCleanUp: %v", err)
	}
	if len(gotMethods) != 2 || gotMethods[0] != http.MethodGet || gotMethods[1] != http.MethodDelete {
		t.Fatalf("methods=%v, want [GET DELETE]", gotMethods)
	}
}

func TestSPFreshBuildCleanUpDoesNotDeleteWhenStateUnknown(t *testing.T) {
	var gotMethods []string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)

		gotMethods = append(gotMethods, r.Method)
		switch r.Method {
		case http.MethodGet:
			return spfreshBuildResponse(r, http.StatusTeapot, "state unavailable"), nil
		case http.MethodDelete:
			t.Error("spfresh build task with unknown state should not be deleted")
			return spfreshBuildResponse(r, http.StatusInternalServerError, "unexpected delete"), nil
		default:
			t.Errorf("method=%q, want GET", r.Method)
			return spfreshBuildResponse(r, http.StatusMethodNotAllowed, "bad method"), nil
		}
	})}
	backend, engine := newSPFreshBuildCleanUpTarget(client)

	if err := backend.spfreshBuildCleanUp(context.Background(), engine); err == nil {
		t.Fatal("spfreshBuildCleanUp succeeded, want state fetch error")
	}
	if len(gotMethods) != 1 || gotMethods[0] != http.MethodGet {
		t.Fatalf("methods=%v, want [GET]", gotMethods)
	}
}

func TestSealSPFreshBuildShardSendsSealAndAcceptsSealed(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)
		if r.Method != http.MethodPost {
			t.Fatalf("method=%q, want POST", r.Method)
		}
		if got := r.URL.Query().Get("seal"); got != "true" {
			t.Fatalf("seal=%q, want true", got)
		}
		return jsonResponse(r, `{"task_id":"task-1","status":"sealed","finished":true}`), nil
	})}

	if err := SealSPFreshBuildShard(context.Background(), client, "http://spfresh-build.test", 7, "task-1"); err != nil {
		t.Fatalf("SealSPFreshBuildShard: %v", err)
	}
}

func TestCommitSPFreshBuildReadySendsBody(t *testing.T) {
	var got SPFreshBuildCommitRequest
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildCommitRequest(t, r)
		if r.Method != http.MethodPost {
			t.Fatalf("method=%q, want POST", r.Method)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		return jsonResponse(r, `{"build_id":"build-1","status":"ready"}`), nil
	})}

	want := SPFreshBuildCommitRequest{
		BuildID:        "build-1",
		KeyspaceID:     2,
		TableID:        3,
		IndexID:        4,
		BaseSnapshotTS: 5,
	}
	if err := CommitSPFreshBuildReady(context.Background(), client, "http://spfresh-build.test", 7, want); err != nil {
		t.Fatalf("CommitSPFreshBuildReady: %v", err)
	}
	if got != want {
		t.Fatalf("commit body=%+v, want %+v", got, want)
	}
}

func TestIsRetryableSPFreshBuildCommitError(t *testing.T) {
	retryableStatuses := []struct {
		name       string
		statusCode int
	}{
		{name: "request_timeout", statusCode: http.StatusRequestTimeout},
		{name: "too_many_requests", statusCode: http.StatusTooManyRequests},
		{name: "internal", statusCode: http.StatusInternalServerError},
		{name: "bad_gateway", statusCode: http.StatusBadGateway},
		{name: "service_unavailable", statusCode: http.StatusServiceUnavailable},
		{name: "gateway_timeout", statusCode: http.StatusGatewayTimeout},
	}
	for _, tc := range retryableStatuses {
		t.Run(tc.name, func(t *testing.T) {
			err := &SPFreshControlRequestError{Operation: "commit", StatusCode: tc.statusCode}
			if !IsRetryableSPFreshBuildCommitError(err) {
				t.Fatalf("IsRetryableSPFreshBuildCommitError(http %d) = false, want true", tc.statusCode)
			}
		})
	}

	nonRetryableStatuses := []struct {
		name       string
		statusCode int
	}{
		{name: "bad_request", statusCode: http.StatusBadRequest},
		{name: "not_found", statusCode: http.StatusNotFound},
		{name: "conflict", statusCode: http.StatusConflict},
	}
	for _, tc := range nonRetryableStatuses {
		t.Run(tc.name, func(t *testing.T) {
			err := &SPFreshControlRequestError{Operation: "commit", StatusCode: tc.statusCode}
			if IsRetryableSPFreshBuildCommitError(err) {
				t.Fatalf("IsRetryableSPFreshBuildCommitError(http %d) = true, want false", tc.statusCode)
			}
		})
	}

	if !IsRetryableSPFreshBuildCommitError(&SPFreshControlSendError{
		Method: http.MethodPost,
		URL:    "http://spfresh-build.test/spfresh/build/commit",
		Err:    errors.New("connection reset"),
	}) {
		t.Fatal("IsRetryableSPFreshBuildCommitError(send error) = false, want true")
	}
	if IsRetryableSPFreshBuildCommitError(context.Canceled) {
		t.Fatal("IsRetryableSPFreshBuildCommitError(context.Canceled) = true, want false")
	}
}

func TestDeleteSPFreshBuildShardSendsDelete(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)
		if r.Method != http.MethodDelete {
			t.Fatalf("method=%q, want DELETE", r.Method)
		}
		return jsonResponse(r, ""), nil
	})}

	if err := DeleteSPFreshBuildShard(context.Background(), client, "http://spfresh-build.test", 7, "task-1"); err != nil {
		t.Fatalf("DeleteSPFreshBuildShard: %v", err)
	}
}

func TestDeleteSPFreshBuildTasksByPrefixSendsPrefixDelete(t *testing.T) {
	const taskIDPrefix = "1-2-3-4-endpoint-"
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/spfresh/build" {
			t.Fatalf("path=%q, want %q", r.URL.Path, "/spfresh/build")
		}
		if r.Method != http.MethodDelete {
			t.Fatalf("method=%q, want DELETE", r.Method)
		}
		if got := r.URL.Query().Get("cluster_id"); got != "7" {
			t.Fatalf("cluster_id=%q, want %q", got, "7")
		}
		if got := r.URL.Query().Get("task_id_prefix"); got != taskIDPrefix {
			t.Fatalf("task_id_prefix=%q, want %q", got, taskIDPrefix)
		}
		return jsonResponse(r, ""), nil
	})}

	if err := DeleteSPFreshBuildTasksByPrefix(context.Background(), client, "http://spfresh-build.test", 7, taskIDPrefix); err != nil {
		t.Fatalf("DeleteSPFreshBuildTasksByPrefix: %v", err)
	}
}

func TestDeleteSPFreshBuildShardUsesShortRetryBudget(t *testing.T) {
	withNoShortOwnerBoundRetryDelay(t)

	attempts := 0
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)
		if r.Method != http.MethodDelete {
			t.Fatalf("method=%q, want DELETE", r.Method)
		}
		attempts++
		return spfreshBuildResponse(r, http.StatusServiceUnavailable, "retry later"), nil
	})}

	if err := DeleteSPFreshBuildShard(context.Background(), client, "http://spfresh-build.test", 7, "task-1"); err == nil {
		t.Fatal("DeleteSPFreshBuildShard succeeded, want retry error")
	}
	if attempts != 3 {
		t.Fatalf("attempts=%d, want 3", attempts)
	}
}

func TestSPFreshBuildShardControlUsesLongRetryBudget(t *testing.T) {
	cases := []struct {
		name string
		run  func(context.Context, *http.Client) error
	}{
		{
			name: "seal",
			run: func(ctx context.Context, client *http.Client) error {
				return SealSPFreshBuildShard(ctx, client, "http://spfresh-build.test", 7, "task-1")
			},
		},
		{
			name: "commit",
			run: func(ctx context.Context, client *http.Client) error {
				return CommitSPFreshBuildReady(ctx, client, "http://spfresh-build.test", 7, SPFreshBuildCommitRequest{
					BuildID:        "build-1",
					KeyspaceID:     2,
					TableID:        3,
					IndexID:        4,
					BaseSnapshotTS: 5,
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withNoLongOwnerBoundRetryDelay(t)

			attempts := 0
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if err := r.Context().Err(); err != nil {
					return nil, err
				}
				if tc.name == "commit" {
					requireSPFreshBuildCommitRequest(t, r)
				} else {
					requireSPFreshBuildRequest(t, r)
				}
				attempts++
				if attempts == 4 {
					cancel()
				}
				return spfreshBuildResponse(r, http.StatusServiceUnavailable, "retry later"), nil
			})}

			err := tc.run(ctx, client)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s error=%T %[2]v, want context.Canceled", tc.name, err)
			}
			if attempts < 4 {
				t.Fatalf("attempts=%d, want at least 4", attempts)
			}
		})
	}
}

func TestSealSPFreshBuildShardRejectsMissingShard(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requireSPFreshBuildRequest(t, r)
		return spfreshBuildResponse(r, http.StatusNotFound, "task not found"), nil
	})}

	if err := SealSPFreshBuildShard(context.Background(), client, "http://spfresh-build.test", 7, "task-1"); err == nil {
		t.Fatal("SealSPFreshBuildShard succeeded, want missing shard error")
	}
}

func requireSPFreshBuildRequest(t *testing.T, r *http.Request) {
	t.Helper()
	if r.URL.Path != "/spfresh/build" {
		t.Fatalf("path=%q, want %q", r.URL.Path, "/spfresh/build")
	}
	if got := r.URL.Query().Get("cluster_id"); got != "7" {
		t.Fatalf("cluster_id=%q, want %q", got, "7")
	}
	if got := r.URL.Query().Get("task_id"); got != "task-1" {
		t.Fatalf("task_id=%q, want %q", got, "task-1")
	}
}

func requireSPFreshBuildCommitRequest(t *testing.T, r *http.Request) {
	t.Helper()
	if r.URL.Path != "/spfresh/build/commit" {
		t.Fatalf("path=%q, want %q", r.URL.Path, "/spfresh/build/commit")
	}
	if got := r.URL.Query().Get("cluster_id"); got != "7" {
		t.Fatalf("cluster_id=%q, want %q", got, "7")
	}
	if got := r.URL.Query().Get("task_id"); got != "" {
		t.Fatalf("task_id=%q, want empty", got)
	}
	if got := r.URL.Query().Get("commit"); got != "" {
		t.Fatalf("commit=%q, want empty", got)
	}
}

func newSPFreshBuildCleanUpTarget(client *http.Client) (*Backend, *engine) {
	backend := &Backend{
		logger:     log.L(),
		httpClient: client,
	}
	engine := &engine{
		clusterID:      7,
		loadDataTaskID: "task-1",
		addr:           "http://spfresh-build.test",
	}
	return backend, engine
}

func spfreshBuildResponse(req *http.Request, statusCode int, body string) *http.Response {
	return &http.Response{
		StatusCode: statusCode,
		Status:     http.StatusText(statusCode),
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
		Request:    req,
	}
}
