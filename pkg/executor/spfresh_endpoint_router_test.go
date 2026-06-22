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

package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestSPFreshVectorSearchP2CDistributesRequests(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	var firstHits atomic.Int32
	first := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		firstHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(first.Close)

	var secondHits atomic.Int32
	second := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(second.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{first.URL, second.URL}
	})

	exec := &SPFreshVectorSearchExec{}
	for i := 0; i < 16; i++ {
		_, err := exec.vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
		require.NoError(t, err)
	}
	require.Positive(t, firstHits.Load())
	require.Positive(t, secondHits.Load())
}

func TestSPFreshSearchEndpointOrderStartsWithP2CAndAppendsHealthyConfigured(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"worker-0:19000", "worker-1:19000", "worker-2:19000"}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 3)
	states[1].markFailure(time.Now())

	order, err := spfreshRouter.searchEndpointOrder()
	require.NoError(t, err)
	require.Equal(t, []*spfreshEndpointState{states[0], states[2]}, order)
}

func TestSPFreshSearchEndpointOrderRotatesFromLowerInflightSecondCandidate(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"worker-0:19000", "worker-1:19000", "worker-2:19000"}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 3)

	salt := uint64(0)
	spfreshRouter.searchID.Store(salt)
	firstIdx := int(salt % uint64(len(states)))
	secondIdx := int(splitmix64(salt+0x9e3779b97f4a7c15) % uint64(len(states)-1))
	if secondIdx >= firstIdx {
		secondIdx++
	}
	states[firstIdx].searchInflight.Store(10)

	order, err := spfreshRouter.searchEndpointOrder()
	require.NoError(t, err)
	require.Equal(t, []*spfreshEndpointState{
		states[secondIdx],
		states[(secondIdx+1)%len(states)],
		states[(secondIdx+2)%len(states)],
	}, order)
}

func TestSPFreshVectorSearchFallbackAfterSelectedEndpointRetryableStatus(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	var badHits atomic.Int32
	bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	t.Cleanup(bad.Close)

	var goodHits atomic.Int32
	good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(good.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)

	_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), badHits.Load())
	require.Equal(t, int32(1), goodHits.Load())
	require.Zero(t, states[0].searchInflight.Load())
	require.Zero(t, states[1].searchInflight.Load())
	require.Positive(t, states[0].failures.Load())
	require.Zero(t, states[1].failures.Load())
}

func TestSPFreshVectorSearchFallbackAfterSelectedEndpointReadRetryableStatus(t *testing.T) {
	cases := []struct {
		name       string
		statusCode int
	}{
		{name: "request_timeout", statusCode: http.StatusRequestTimeout},
		{name: "too_many_requests", statusCode: http.StatusTooManyRequests},
		{name: "internal", statusCode: http.StatusInternalServerError},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ResetSPFreshVectorSearchForTest()

			var badHits atomic.Int32
			bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				badHits.Add(1)
				http.Error(w, "retryable", tc.statusCode)
			})
			t.Cleanup(bad.Close)

			var goodHits atomic.Int32
			good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				goodHits.Add(1)
				writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
			})
			t.Cleanup(good.Close)

			restore := config.RestoreFunc()
			t.Cleanup(restore)
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
			})

			states, err := spfreshRouter.configuredEndpointStates()
			require.NoError(t, err)
			require.Len(t, states, 2)

			_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
			require.NoError(t, err)
			require.Equal(t, int32(1), badHits.Load())
			require.Equal(t, int32(1), goodHits.Load())
			require.Zero(t, states[0].searchInflight.Load())
			require.Zero(t, states[1].searchInflight.Load())
			require.Positive(t, states[0].failures.Load())
			require.Zero(t, states[1].failures.Load())
		})
	}
}

func TestSPFreshVectorSearchFallbackAfterSelectedEndpointSendError(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	var badHits atomic.Int32
	bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
	})
	bad.Close()

	var goodHits atomic.Int32
	good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(good.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)

	_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(0), badHits.Load())
	require.Equal(t, int32(1), goodHits.Load())
	require.Zero(t, states[0].searchInflight.Load())
	require.Zero(t, states[1].searchInflight.Load())
	require.Positive(t, states[0].failures.Load())
}

func TestSPFreshVectorSearchFallbackAfterSelectedEndpointBodyReadError(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	var badHits atomic.Int32
	bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		hijacker, ok := w.(http.Hijacker)
		require.True(t, ok)
		conn, _, err := hijacker.Hijack()
		require.NoError(t, err)
		_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\ntruncated"))
		require.NoError(t, conn.Close())
	})
	t.Cleanup(bad.Close)

	var goodHits atomic.Int32
	good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(good.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)

	_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), badHits.Load())
	require.Equal(t, int32(1), goodHits.Load())
	require.Zero(t, states[0].searchInflight.Load())
	require.Zero(t, states[1].searchInflight.Load())
	require.Positive(t, states[0].failures.Load())
}

func TestSPFreshVectorSearchNoFallbackOnNonRetryableStatus(t *testing.T) {
	cases := []struct {
		name       string
		statusCode int
	}{
		{name: "bad_request", statusCode: http.StatusBadRequest},
		{name: "not_found", statusCode: http.StatusNotFound},
		{name: "conflict", statusCode: http.StatusConflict},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ResetSPFreshVectorSearchForTest()

			var badHits atomic.Int32
			bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				badHits.Add(1)
				http.Error(w, "worker error", tc.statusCode)
			})
			t.Cleanup(bad.Close)

			var goodHits atomic.Int32
			good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				goodHits.Add(1)
				writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
			})
			t.Cleanup(good.Close)

			restore := config.RestoreFunc()
			t.Cleanup(restore)
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
			})

			states, err := spfreshRouter.configuredEndpointStates()
			require.NoError(t, err)
			require.Len(t, states, 2)

			_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
			require.Error(t, err)
			require.Equal(t, int32(1), badHits.Load())
			require.Equal(t, int32(0), goodHits.Load())
			require.Zero(t, states[0].searchInflight.Load())
			require.Zero(t, states[1].searchInflight.Load())
			require.Zero(t, states[0].failures.Load())
		})
	}
}

func TestSPFreshVectorSearchNoFallbackAfterOKDecodeError(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	var badHits atomic.Int32
	bad := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not protobuf"))
	})
	t.Cleanup(bad.Close)

	var goodHits atomic.Int32
	good := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
	})
	t.Cleanup(good.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{bad.URL, good.URL}
	})

	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)

	_, err = (&SPFreshVectorSearchExec{}).vectorSearch(context.Background(), 1, 1, &tipb.SPFreshSearchRequest{})
	require.Error(t, err)
	require.Equal(t, int32(1), badHits.Load())
	require.Equal(t, int32(0), goodHits.Load())
	require.Zero(t, states[0].searchInflight.Load())
	require.Zero(t, states[1].searchInflight.Load())
	require.Positive(t, states[0].failures.Load())
}

func TestSPFreshEndpointRouterReconcilesByCanonicalEndpoint(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"HTTP://Worker-0:19000", "worker-1:19000"}
	})
	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)
	states[0].searchInflight.Store(7)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"worker-2:19000", "http://worker-0:19000/"}
	})
	states, err = spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 2)
	require.Equal(t, "http://worker-2:19000", states[0].endpoint)
	require.Equal(t, "http://worker-0:19000", states[1].endpoint)
	require.Equal(t, int64(7), states[1].searchInflight.Load())
}

func TestSPFreshEndpointRouterRefreshesEquivalentConfiguredSnapshot(t *testing.T) {
	ResetSPFreshVectorSearchForTest()

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"HTTP://Worker-0:19000"}
	})
	states, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, states, 1)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{"http://worker-0:19000/"}
	})
	nextStates, err := spfreshRouter.configuredEndpointStates()
	require.NoError(t, err)
	require.Len(t, nextStates, 1)
	require.Same(t, states[0], nextStates[0])

	snapshot := spfreshRouter.snapshot.Load()
	require.NotNil(t, snapshot)
	require.Equal(t, []string{"http://worker-0:19000/"}, snapshot.configured)
}

func TestSPFreshEndpointFailureCooldownExponentialAndReset(t *testing.T) {
	state := &spfreshEndpointState{endpoint: "http://worker-0:19000"}
	now := time.Unix(100, 0)

	state.markFailure(now)
	first := time.Duration(state.cooldownUntil.Load() - now.UnixNano())
	require.GreaterOrEqual(t, first, spfreshEndpointMinFailureCooldown)
	require.LessOrEqual(t, first, 1200*time.Millisecond)
	require.False(t, state.healthy(now.Add(first-time.Nanosecond)))

	state.markFailure(now)
	second := time.Duration(state.cooldownUntil.Load() - now.UnixNano())
	require.Greater(t, second, first)
	require.LessOrEqual(t, second, 2400*time.Millisecond)

	for i := 0; i < 8; i++ {
		state.markFailure(now)
	}
	capped := time.Duration(state.cooldownUntil.Load() - now.UnixNano())
	require.LessOrEqual(t, capped, spfreshEndpointMaxFailureCooldown)

	state.markSuccess()
	require.Zero(t, state.failures.Load())
	require.True(t, state.healthy(now))
}

func TestSPFreshVectorSearchInflightDecrement(t *testing.T) {
	cases := []struct {
		name    string
		handler func(http.ResponseWriter, *http.Request)
		cancel  bool
		wantErr bool
	}{
		{
			name: "success",
			handler: func(w http.ResponseWriter, r *http.Request) {
				writeSPFreshSearchProto(w, &tipb.SPFreshSearchResponse{})
			},
		},
		{
			name: "http_error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			},
			wantErr: true,
		},
		{
			name: "decode_error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("not protobuf"))
			},
			wantErr: true,
		},
		{
			name: "cancel",
			handler: func(w http.ResponseWriter, r *http.Request) {
				<-r.Context().Done()
			},
			cancel:  true,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ResetSPFreshVectorSearchForTest()

			srv := newSPFreshSearchTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				tc.handler(w, r)
			})
			t.Cleanup(srv.Close)

			restore := config.RestoreFunc()
			t.Cleanup(restore)
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TiKVAPIServiceAddrs = []string{srv.URL}
			})

			states, err := spfreshRouter.configuredEndpointStates()
			require.NoError(t, err)
			require.Len(t, states, 1)

			ctx := context.Background()
			if tc.cancel {
				cancelCtx, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelCtx
			}
			_, err = (&SPFreshVectorSearchExec{}).vectorSearch(ctx, 1, 1, &tipb.SPFreshSearchRequest{})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Zero(t, states[0].searchInflight.Load())
		})
	}
}

func newSPFreshSearchTestServer(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != spfreshVectorSearchPath {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := r.Body.Close(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		handler(w, r)
	}))
}

func writeSPFreshSearchProto(w http.ResponseWriter, resp *tipb.SPFreshSearchResponse) {
	respBytes, err := proto.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(respBytes)
}
