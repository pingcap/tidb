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

package infosync

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pingcap/tidb/pkg/keyspace"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

func TestColumnarProgressSkipsReplicatorStores(t *testing.T) {
	// A live link adds an Up virtual store to PD. Its status endpoint fails if
	// queried. Table, vector and fulltext progress must use only real TiKV counts.
	original := globalInfoSyncer.Load()
	setGlobalInfoSyncer(&InfoSyncer{tikvCodec: keyspace.CodecV1})
	t.Cleanup(func() { globalInfoSyncer.Store(original) })
	var virtualRequests atomic.Int32
	virtual := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		virtualRequests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(virtual.Close)
	var realRequests atomic.Int32
	real := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		realRequests.Add(1)
		require.Equal(t, "/kvengine/columnar_status", r.URL.Path)
		require.Equal(t, "123", r.URL.Query().Get("table_id"))
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(`{"ready":4,"vector-index-ready":2,"fts-index-ready":6,"total":8}`))
		require.NoError(t, err)
	}))
	t.Cleanup(real.Close)
	stores := map[int64]pdhttp.StoreInfo{
		1: {Store: pdhttp.MetaStore{StatusAddress: strings.TrimPrefix(real.URL, "http://"), StateName: "Up"}},
		2: {Store: pdhttp.MetaStore{
			StatusAddress: strings.TrimPrefix(virtual.URL, "http://"), StateName: "Up",
			Labels: []pdhttp.StoreLabel{{Key: "engine", Value: "replicator"}},
		}},
	}
	cases := []struct {
		name     string
		progress func() (float64, error)
		want     float64
	}{
		{"table", func() (float64, error) { return CalculateColumnarProgress(123, stores) }, 0.5},
		{"vector", func() (float64, error) {
			return CalculateColumnarIndexProgress(123, 456, pmodel.ColumnarIndexTypeVector, stores)
		}, 0.25},
		{"fulltext", func() (float64, error) {
			return CalculateColumnarIndexProgress(123, 456, pmodel.ColumnarIndexTypeFulltext, stores)
		}, 0.75},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Calculate this readiness measure with the mixed PD store map.
			progress, err := tc.progress()
			require.NoError(t, err)
			require.Equal(t, tc.want, progress)
		})
	}
	require.Equal(t, int32(0), virtualRequests.Load())
	require.Equal(t, int32(len(cases)), realRequests.Load())
}

func TestColumnarProgressKeepsRealStoreErrors(t *testing.T) {
	// A failed real TiKV probe must still fail progress, instead of reporting
	// readiness from an incomplete store set. Preserve the tombstone exception.
	original := globalInfoSyncer.Load()
	setGlobalInfoSyncer(&InfoSyncer{tikvCodec: keyspace.CodecV1})
	t.Cleanup(func() { globalInfoSyncer.Store(original) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	for _, state := range []string{"Up", "Tombstone"} {
		t.Run(state, func(t *testing.T) {
			// Probe the failing endpoint as a live store, then a tombstone;
			// only the tombstone may be ignored by either progress function.
			stores := map[int64]pdhttp.StoreInfo{
				1: {Store: pdhttp.MetaStore{StatusAddress: strings.TrimPrefix(server.URL, "http://"), StateName: state}},
			}
			_, tableErr := CalculateColumnarProgress(123, stores)
			_, indexErr := CalculateColumnarIndexProgress(123, 456, pmodel.ColumnarIndexTypeFulltext, stores)
			if state == "Up" {
				require.Error(t, tableErr)
				require.Error(t, indexErr)
			} else {
				require.NoError(t, tableErr)
				require.NoError(t, indexErr)
			}
		})
	}
}
