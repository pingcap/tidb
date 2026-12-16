// Copyright 2025 PingCAP, Inc.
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

package ingestcli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/ingestor/ingestmetric"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	tikvclient "github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/pd/client/opt"
)

func TestJsonByteSlice(t *testing.T) {
	slice := jsonByteSlice("\x03\x02\x00\x02\xff")
	data, err := json.Marshal(slice)
	require.NoError(t, err)
	require.Equal(t, `[3,2,0,2,255]`, string(data))
}

func TestWriteClientWriteChunk(t *testing.T) {
	sstMeta := nextGenResp{nextGenSSTMeta{ID: 1, Smallest: []byte{0}, Biggest: []byte{1}, MetaOffset: 1, CommitTs: 1}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		expected := []byte("\x03\x00key\x05\x00\x00\x00value")
		require.Equal(t, expected, body)
		w.WriteHeader(http.StatusOK)
		sstMetaBytes, err := json.Marshal(sstMeta)
		require.NoError(t, err)
		_, err = w.Write(sstMetaBytes)
		require.NoError(t, err)
	}))
	defer server.Close()

	client := newWriteClient(server.URL, 12345, server.Client(), 67890)
	client.commitTS = 67890
	defer client.Close()
	err := client.init(context.Background())
	require.NoError(t, err)

	req := &WriteRequest{
		Pairs: []*import_sstpb.Pair{
			{Key: []byte("key"), Value: []byte("value")},
		},
	}
	err = client.Write(req)
	require.NoError(t, err)

	resp, err := client.Recv()
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.EqualValues(t, &sstMeta.SstMeta, resp.nextGenSSTMeta)
}

func TestClientWriteServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal server error"))
	}))
	defer server.Close()

	client := newWriteClient(server.URL, 12345, server.Client(), 67890)
	err := client.init(context.Background())
	require.NoError(t, err)

	req := &WriteRequest{Pairs: []*import_sstpb.Pair{{Key: []byte("key"), Value: []byte("value")}}}
	err = client.Write(req)
	require.NoError(t, err) // Error only return when pipeWriter is closed?

	_, err = client.Recv()
	require.Error(t, err)
	require.Contains(t, err.Error(), "internal server error")
}

func TestWriteClientDurationMetricObserveOnce(t *testing.T) {
	sstMeta := nextGenResp{nextGenSSTMeta{ID: 1, Smallest: []byte{0}, Biggest: []byte{1}, MetaOffset: 1, CommitTs: 1}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		time.Sleep(80 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		sstMetaBytes, err := json.Marshal(sstMeta)
		require.NoError(t, err)
		_, err = w.Write(sstMetaBytes)
		require.NoError(t, err)
	}))
	defer server.Close()

	before := histogramSampleCount(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelWriteAPI)
	beforeSum := histogramSampleSum(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelWriteAPI)

	client := newWriteClient(server.URL, 12345, server.Client(), 67890)
	defer client.Close()
	err := client.init(context.Background())
	require.NoError(t, err)

	err = client.Write(&WriteRequest{
		Pairs: []*import_sstpb.Pair{
			{Key: []byte("key1"), Value: []byte("value1")},
		},
	})
	require.NoError(t, err)
	err = client.Write(&WriteRequest{
		Pairs: []*import_sstpb.Pair{
			{Key: []byte("key2"), Value: []byte("value2")},
		},
	})
	require.NoError(t, err)

	_, err = client.Recv()
	require.NoError(t, err)

	after := histogramSampleCount(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelWriteAPI)
	afterSum := histogramSampleSum(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelWriteAPI)
	require.Equal(t, before+1, after)
	require.GreaterOrEqual(t, afterSum-beforeSum, 0.05)
}

func TestClientIngest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/ingest_s3", r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	statusAddr := strings.TrimPrefix(server.URL, "http://")
	client := NewClient(server.URL, 12345, false, server.Client(), &storeClient{addr: statusAddr})
	req := &IngestRequest{
		WriteResp: &WriteResponse{
			nextGenSSTMeta: &nextGenSSTMeta{
				ID: 1,
			},
		},
		Region: &split.RegionInfo{Region: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}},
	}
	err := client.Ingest(context.Background(), req)
	require.NoError(t, err)
}

func TestClientIngestDrain(t *testing.T) {
	accepted, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(accepted)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := NewClient(server.URL, 1, false, server.Client(), &storeClient{addr: strings.TrimPrefix(server.URL, "http://")})
	req := &IngestRequest{
		WriteResp: &WriteResponse{nextGenSSTMeta: &nextGenSSTMeta{ID: 1}},
		Region:    &split.RegionInfo{Region: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}},
	}
	ctx, cancel := context.WithCancel(WithIngestDrain(t.Context()))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Ingest(ctx, req) }()
	<-accepted
	cancel()
	select {
	case err := <-done:
		close(release)
		t.Fatalf("ingest returned before acknowledgement: %v", err)
	case <-time.After(100 * time.Millisecond):
		close(release)
	}
	require.NoError(t, <-done)
	require.ErrorIs(t, client.Ingest(ctx, req), context.Canceled)
	require.False(t, HasUnconfirmedIngest(ctx))
	// Close without replying after receiving the request.
	lost := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	defer lost.Close()
	client = NewClient(lost.URL, 1, false, lost.Client(), &storeClient{addr: strings.TrimPrefix(lost.URL, "http://")})
	lostCtx := WithIngestDrain(t.Context())
	require.Error(t, client.Ingest(lostCtx, req))
	require.True(t, HasUnconfirmedIngest(lostCtx))
}

func TestClientIngestDurationMetric(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/ingest_s3", r.URL.Path)
		time.Sleep(80 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	statusAddr := strings.TrimPrefix(server.URL, "http://")
	client := NewClient(server.URL, 12345, false, server.Client(), &storeClient{addr: statusAddr})
	req := &IngestRequest{
		WriteResp: &WriteResponse{
			nextGenSSTMeta: &nextGenSSTMeta{
				ID: 1,
			},
		},
		Region: &split.RegionInfo{Region: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}},
	}

	before := histogramSampleCount(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelIngestAPI)
	beforeSum := histogramSampleSum(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelIngestAPI)
	err := client.Ingest(context.Background(), req)
	require.NoError(t, err)
	after := histogramSampleCount(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelIngestAPI)
	afterSum := histogramSampleSum(t, ingestmetric.WriteIngestAPIDuration, ingestmetric.LabelIngestAPI)
	require.Equal(t, before+1, after)
	require.GreaterOrEqual(t, afterSum-beforeSum, 0.05)
}

func TestClientIngestError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		pbErr := &errorpb.Error{Message: "test error"}
		data, err := pbErr.Marshal()
		require.NoError(t, err)
		w.Write(data)
	}))
	defer server.Close()

	// serverURL, err := url.Parse(server.URL)
	// require.NoError(t, err)
	statusAddr := strings.TrimPrefix(server.URL, "http://")
	client := NewClient(server.URL, 12345, false, server.Client(), &storeClient{addr: statusAddr})
	req := &IngestRequest{
		WriteResp: &WriteResponse{
			nextGenSSTMeta: &nextGenSSTMeta{
				ID: 123456,
			},
		},
		Region: &split.RegionInfo{Region: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}},
	}
	err := client.Ingest(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "test error")
	require.Contains(t, err.Error(), "ingest SST ID 123456")
}

type storeClient struct {
	split.SplitClient
	addr string
}

func (sc *storeClient) GetStore(_ context.Context, _ uint64, _ ...opt.GetStoreOption) (*metapb.Store, error) {
	return &metapb.Store{
		Address:       sc.addr,
		StatusAddress: sc.addr,
	}, nil
}

func (*storeClient) GetCodecPDClient() *tikvclient.CodecPDClient {
	return nil
}

func TestNextClientURL(t *testing.T) {
	for _, c := range []struct {
		inURL    string
		forHTTP  string
		forHTTPS string
	}{
		{inURL: "localhost:9000", forHTTP: "http://localhost:9000", forHTTPS: "https://localhost:9000"},
		{inURL: "http://localhost:9000", forHTTP: "http://localhost:9000", forHTTPS: "http://localhost:9000"},
		{inURL: "https://localhost:9000", forHTTP: "https://localhost:9000", forHTTPS: "https://localhost:9000"},
	} {
		cli := NewClient(c.inURL, 1, false, util.ClientWithTLS(nil), nil).(*client)
		require.Equal(t, "http://", cli.urlSchema)
		require.Equal(t, c.forHTTP, cli.tikvWorkerURL)

		cli = NewClient(c.inURL, 1, true, util.ClientWithTLS(&tls.Config{}), nil).(*client)
		require.Equal(t, "https://", cli.urlSchema)
		require.Equal(t, c.forHTTPS, cli.tikvWorkerURL)
	}
}

func histogramSampleCount(t *testing.T, histogram *prometheus.HistogramVec, labelValues ...string) uint64 {
	t.Helper()

	observer, err := histogram.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)
	metric, ok := observer.(prometheus.Metric)
	require.True(t, ok)
	pbMetric := &dto.Metric{}
	require.NoError(t, metric.Write(pbMetric))
	return pbMetric.GetHistogram().GetSampleCount()
}

func histogramSampleSum(t *testing.T, histogram *prometheus.HistogramVec, labelValues ...string) float64 {
	t.Helper()

	observer, err := histogram.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)
	metric, ok := observer.(prometheus.Metric)
	require.True(t, ok)
	pbMetric := &dto.Metric{}
	require.NoError(t, metric.Write(pbMetric))
	return pbMetric.GetHistogram().GetSampleSum()
}
