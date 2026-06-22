package executor_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/tidb/pkg/config"
	ingesttestutil "github.com/pingcap/tidb/pkg/ddl/ingest/testutil"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestSPFreshVectorSearchExec_RequestAndDecode(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	var gotReq atomic.Pointer[tipb.SPFreshSearchRequest]
	var gotClusterID atomic.Value // string

	// Distances based on vec_l2_distance(vec, '[1,2,3]').
	rows := []struct {
		handle int64
		vec    string
		dist   float32
	}{
		{handle: 1, vec: `[1,2,3]`, dist: 0},
		{handle: 2, vec: `[1,2,4]`, dist: 1},
		{handle: 3, vec: `[1,2,5]`, dist: 2},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		// This test server is only for /spfresh/search; ignore other DDL-related requests if any.
		if r.URL.Path != "/spfresh/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		gotClusterID.Store(r.URL.Query().Get("cluster_id"))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, r.Body.Close())

		reqPB := &tipb.SPFreshSearchRequest{}
		require.NoError(t, proto.Unmarshal(body, reqPB))
		gotReq.Store(reqPB)

		respPB := &tipb.SPFreshSearchResponse{}
		for _, row := range rows {
			vec, err := types.ParseVectorFloat32(row.vec)
			require.NoError(t, err)
			vecBytes, err := codec.EncodeValue(nil, nil, types.NewVectorFloat32Datum(vec))
			require.NoError(t, err)

			var colVals [][]byte
			for _, col := range reqPB.RequiredColumns {
				switch col.Tp {
				case int32(mysql.TypeTiDBVectorFloat32):
					colVals = append(colVals, vecBytes)
				case int32(mysql.TypeLong):
					// Return empty bytes to force TiDB side to use origin default.
					colVals = append(colVals, nil)
				default:
					t.Fatalf("unexpected required column tp=%v", col.Tp)
				}
			}

			respPB.Rows = append(respPB.Rows, &tipb.SPFreshSearchRow{
				HandleBytes:  kv.IntHandle(row.handle).Encoded(),
				Distance:     row.dist,
				ColumnValues: colVals,
			})
		}

		respBytes, err := proto.Marshal(respPB)
		require.NoError(t, err)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}))
	t.Cleanup(srv.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{srv.URL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_spfresh_exec")
	tk.MustExec("create table t_spfresh_exec(id int primary key, vec vector(3))")
	tk.MustExec("create vector index idx_vec on t_spfresh_exec ((vec_l2_distance(vec))) using spfresh")
	tk.MustExec("insert into t_spfresh_exec(id, vec) values (1,'[1,2,3]'), (2,'[1,2,4]'), (3,'[1,2,5]')")
	tk.MustExec("alter table t_spfresh_exec add column a int default 42")

	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_exec, idx_vec) */ id, a from t_spfresh_exec order by vec_l2_distance(vec, '[1,2,3]') limit 1 offset 2").
		Check(testkit.Rows("3 42"))

	reqPB := gotReq.Load()
	require.NotNil(t, reqPB)

	// LIMIT 1 OFFSET 2 => TopK = 3
	require.Equal(t, uint64(3), reqPB.TopK)
	require.NotZero(t, reqPB.StartTs)
	require.Equal(t, float64(0), reqPB.OversampleFactor)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.VectorSearchIsANNQuery)
	require.Equal(t, uint64(3), tk.Session().GetSessionVars().StmtCtx.VectorSearchTopK)
	require.False(t, reqPB.ReadOnly)

	clusterIDStr, _ := gotClusterID.Load().(string)
	require.NotEmpty(t, clusterIDStr)

	// Query vector bytes should be serialized without dims prefix.
	qv, err := types.ParseVectorFloat32(`[1,2,3]`)
	require.NoError(t, err)
	expected := qv.ZeroCopySerialize()[4:]
	require.True(t, bytes.Equal(expected, reqPB.QueryVectorF32Le), fmt.Sprintf("query_vector_f32_le mismatch: got=%v want=%v", reqPB.QueryVectorF32Le, expected))

	// id (PK handle) should be skipped from required_columns.
	// vec should also be skipped after distance projection rewrite.
	require.Len(t, reqPB.RequiredColumns, 1)
	require.Equal(t, int32(mysql.TypeLong), reqPB.RequiredColumns[0].Tp)
	require.Equal(t, uint32(0), reqPB.BaseBeamSize)
	require.False(t, reqPB.NeedDistance)

	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_exec, idx_vec) */ id, vec_l2_distance(vec, '[1,2,3]') from t_spfresh_exec order by vec_l2_distance(vec, '[1,2,3]') limit 1 offset 2").
		Check(testkit.Rows("3 2"))
	reqPB = gotReq.Load()
	require.NotNil(t, reqPB)
	require.True(t, reqPB.NeedDistance)

	tk.MustExec(`alter table t_spfresh_exec alter index idx_vec set vector_index_param "read_only=true"`)
	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_exec, idx_vec) */ id, a from t_spfresh_exec order by vec_l2_distance(vec, '[1,2,3]') limit 1 offset 2").
		Check(testkit.Rows("3 42"))
	reqPB = gotReq.Load()
	require.NotNil(t, reqPB)
	require.True(t, reqPB.ReadOnly)
	require.Equal(t, uint32(0), reqPB.BaseBeamSize)
	require.Equal(t, float64(0), reqPB.OversampleFactor)

	tk.MustExec(`alter table t_spfresh_exec alter index idx_vec set vector_index_param "search_beam_size=123,oversample_factor=1.5,read_only=false"`)
	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_exec, idx_vec) */ id, a from t_spfresh_exec order by vec_l2_distance(vec, '[1,2,3]') limit 1 offset 2").
		Check(testkit.Rows("3 42"))
	reqPB = gotReq.Load()
	require.NotNil(t, reqPB)
	require.False(t, reqPB.ReadOnly)
	require.Equal(t, uint32(123), reqPB.BaseBeamSize)
	require.Equal(t, 1.5, reqPB.OversampleFactor)
}

func TestSPFreshVectorSearchExec_ExplainAnalyzeStats(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	const (
		readOnly             bool    = false
		oversampleFactor     float64 = 2.5
		partitionsScanned    uint64  = 7
		vectorsScanned       uint64  = 123
		partitionCacheHits   uint64  = 17
		partitionCacheMisses uint64  = 18
		tableLookupKeys      uint64  = 45
		tableLookupBytes     uint64  = 6789
		permitMicros         uint64  = 11_000
		configMicros         uint64  = 12_000
		indexOpenMicros      uint64  = 13_000
		searchMicros         uint64  = 14_000
		tableLookupMicros    uint64  = 15_000
		tikvClientRPCCount   uint64  = 16
		tikvClientRPCMicros  uint64  = 16_000
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		if r.URL.Path != "/spfresh/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, r.Body.Close())

		reqPB := &tipb.SPFreshSearchRequest{}
		require.NoError(t, proto.Unmarshal(body, reqPB))

		respPB := &tipb.SPFreshSearchResponse{
			Rows: []*tipb.SPFreshSearchRow{
				{
					HandleBytes:  kv.IntHandle(1).Encoded(),
					Distance:     0,
					ColumnValues: make([][]byte, len(reqPB.RequiredColumns)),
				},
			},
			Stats: &tipb.SPFreshSearchStats{
				ReadOnly:             readOnly,
				OversampleFactor:     oversampleFactor,
				PartitionsScanned:    partitionsScanned,
				VectorsScanned:       vectorsScanned,
				PartitionCacheHits:   partitionCacheHits,
				PartitionCacheMisses: partitionCacheMisses,
				TableLookupKeys:      tableLookupKeys,
				TableLookupBytes:     tableLookupBytes,
				PermitMicros:         permitMicros,
				ConfigMicros:         configMicros,
				IndexOpenMicros:      indexOpenMicros,
				SearchMicros:         searchMicros,
				TableLookupMicros:    tableLookupMicros,
				TikvClientRpcCount:   tikvClientRPCCount,
				TikvClientRpcMicros:  tikvClientRPCMicros,
			},
		}
		respBytes, err := proto.Marshal(respPB)
		require.NoError(t, err)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}))
	t.Cleanup(srv.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{srv.URL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_spfresh_stats")
	tk.MustExec("create table t_spfresh_stats(id int primary key, vec vector(3))")
	tk.MustExec("create vector index idx_vec on t_spfresh_stats ((vec_l2_distance(vec))) using spfresh")
	tk.MustExec("insert into t_spfresh_stats values (1,'[0,0,0]')")

	rows := tk.MustQuery("explain analyze select /*+ USE_INDEX(t_spfresh_stats, idx_vec) */ id from t_spfresh_stats order by vec_l2_distance(vec, '[0,0,0]') limit 1").Rows()
	found := false
	for _, row := range rows {
		if len(row) == 0 {
			continue
		}
		id, ok := row[0].(string)
		require.True(t, ok)
		if !strings.Contains(id, "SPFreshVectorScan") {
			continue
		}

		found = true
		var cols []string
		for _, c := range row {
			cols = append(cols, c.(string))
		}
		all := strings.Join(cols, " | ")
		require.Contains(t, all, "vector_search: {")
		require.Contains(t, all, fmt.Sprintf("read_only: %t", readOnly))
		require.Contains(t, all, fmt.Sprintf("oversample: %g", oversampleFactor))
		require.Contains(t, all, fmt.Sprintf("partitions_scanned: %d", partitionsScanned))
		require.Contains(t, all, fmt.Sprintf("vectors_scanned: %d", vectorsScanned))
		require.Contains(t, all, fmt.Sprintf("partition_cache_hits: %d", partitionCacheHits))
		require.Contains(t, all, fmt.Sprintf("partition_cache_misses: %d", partitionCacheMisses))
		require.Contains(t, all, fmt.Sprintf("table_lookup_keys: %d", tableLookupKeys))
		require.Contains(t, all, fmt.Sprintf("table_lookup_bytes: %d", tableLookupBytes))
		require.Contains(t, all, "permit: 11ms")
		require.Contains(t, all, "config: 12ms")
		require.Contains(t, all, "index_open: 13ms")
		require.Contains(t, all, "search: 14ms")
		require.Contains(t, all, "table_lookup: 15ms")
		require.Contains(t, all, fmt.Sprintf("tikv_client_rpc_count: %d", tikvClientRPCCount))
		require.Contains(t, all, "tikv_client_rpc: 16ms")
	}
	require.True(t, found)
}

func TestSPFreshVectorSearchExec_P2CDistributesHotIndexSearch(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	var firstHits atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		firstHits.Add(1)
		writeEmptySPFreshSearchResponse(t, w, r)
	}))
	t.Cleanup(first.Close)

	var secondHits atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		secondHits.Add(1)
		writeEmptySPFreshSearchResponse(t, w, r)
	}))
	t.Cleanup(second.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{first.URL, second.URL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_spfresh_p2c")
	tk.MustExec("create table t_spfresh_p2c(id int primary key, vec vector(3))")
	tk.MustExec("create vector index idx_vec on t_spfresh_p2c ((vec_l2_distance(vec))) using spfresh")
	tk.MustExec("insert into t_spfresh_p2c values (1,'[0,0,0]')")

	for i := 0; i < 12; i++ {
		tk.MustQuery("select /*+ USE_INDEX(t_spfresh_p2c, idx_vec) */ id from t_spfresh_p2c order by vec_l2_distance(vec, '[0,0,0]') limit 1").
			Check(testkit.Rows())
	}

	require.Positive(t, firstHits.Load())
	require.Positive(t, secondHits.Load())
}

func TestSPFreshVectorSearchExec_HTTPErrorMapping(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	cases := []struct {
		name       string
		statusCode int
		wantSubstr string
	}{
		{"bad_request", http.StatusBadRequest, "bad request"},
		{"not_found", http.StatusNotFound, "not found"},
		{"conflict", http.StatusConflict, "not ready"},
		{"unavailable", http.StatusServiceUnavailable, "unavailable"},
		{"internal", http.StatusInternalServerError, "failed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			executor.ResetSPFreshVectorSearchForTest()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if handleSPFreshSearchTestBootstrap(t, w, r) {
					return
				}
				require.Equal(t, "/spfresh/search", r.URL.Path)
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte("mock error"))
			}))
			t.Cleanup(srv.Close)

			restore := config.RestoreFunc()
			t.Cleanup(restore)
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TiKVAPIServiceAddrs = []string{srv.URL}
			})

			store, _ := testkit.CreateMockStoreAndDomain(t)
			t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t_spfresh_err")
			tk.MustExec("create table t_spfresh_err(id int primary key, vec vector(3))")
			tk.MustExec("create vector index idx_vec on t_spfresh_err ((vec_l2_distance(vec))) using spfresh")
			tk.MustExec("insert into t_spfresh_err values (1,'[0,0,0]')")

			err := tk.QueryToErr("select /*+ USE_INDEX(t_spfresh_err, idx_vec) */ id from t_spfresh_err order by vec_l2_distance(vec, '[0,0,0]') limit 1")
			require.Error(t, err)
			require.Contains(t, err.Error(), "spfresh /spfresh/search")
			require.Contains(t, err.Error(), tc.wantSubstr)
		})
	}
}

func TestSPFreshVectorSearchExec_VirtualGeneratedColumnFill(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	var gotReq atomic.Pointer[tipb.SPFreshSearchRequest]

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		if r.URL.Path != "/spfresh/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, r.Body.Close())

		reqPB := &tipb.SPFreshSearchRequest{}
		require.NoError(t, proto.Unmarshal(body, reqPB))
		gotReq.Store(reqPB)

		// Always return the only row.
		var colVals [][]byte
		for _, col := range reqPB.RequiredColumns {
			switch col.Tp {
			case int32(mysql.TypeTiDBVectorFloat32):
				vec, err := types.ParseVectorFloat32(`[1,2,3]`)
				require.NoError(t, err)
				vecBytes, err := codec.EncodeValue(nil, nil, types.NewVectorFloat32Datum(vec))
				require.NoError(t, err)
				colVals = append(colVals, vecBytes)
			default:
				t.Fatalf("unexpected required column tp=%v", col.Tp)
			}
		}
		respPB := &tipb.SPFreshSearchResponse{
			Rows: []*tipb.SPFreshSearchRow{
				{
					HandleBytes:  kv.IntHandle(1).Encoded(),
					Distance:     0,
					ColumnValues: colVals,
				},
			},
		}
		respBytes, err := proto.Marshal(respPB)
		require.NoError(t, err)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}))
	t.Cleanup(srv.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{srv.URL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_spfresh_vgen")
	tk.MustExec("create table t_spfresh_vgen(id int primary key, vec vector(3), g int generated always as (id+1) virtual)")
	tk.MustExec("create vector index idx_vec on t_spfresh_vgen ((vec_l2_distance(vec))) using spfresh")
	tk.MustExec("insert into t_spfresh_vgen values (1,'[1,2,3]', default)")

	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_vgen, idx_vec) */ id, g from t_spfresh_vgen order by vec_l2_distance(vec, '[1,2,3]') limit 1").
		Check(testkit.Rows("1 2"))

	reqPB := gotReq.Load()
	require.NotNil(t, reqPB)
}

func TestSPFreshVectorSearchExec_CommonHandlePrefixColumn(t *testing.T) {
	executor.ResetSPFreshVectorSearchForTest()

	var gotReq atomic.Pointer[tipb.SPFreshSearchRequest]

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleSPFreshSearchTestBootstrap(t, w, r) {
			return
		}
		if r.URL.Path != "/spfresh/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.NoError(t, r.Body.Close())

		reqPB := &tipb.SPFreshSearchRequest{}
		require.NoError(t, proto.Unmarshal(body, reqPB))
		gotReq.Store(reqPB)

		// Handle bytes only contains PK prefix for `a(2)` and full `b`.
		handle := testutil.MustNewCommonHandle(t, "ab", 1)

		var colVals [][]byte
		for _, col := range reqPB.RequiredColumns {
			switch col.Tp {
			case int32(mysql.TypeVarchar):
				valBytes, err := codec.EncodeValue(nil, nil, types.NewStringDatum("abcdef"))
				require.NoError(t, err)
				colVals = append(colVals, valBytes)
			default:
				t.Fatalf("unexpected required column tp=%v", col.Tp)
			}
		}

		respPB := &tipb.SPFreshSearchResponse{
			Rows: []*tipb.SPFreshSearchRow{
				{
					HandleBytes:  handle.Encoded(),
					Distance:     0,
					ColumnValues: colVals,
				},
			},
		}
		respBytes, err := proto.Marshal(respPB)
		require.NoError(t, err)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
	}))
	t.Cleanup(srv.Close)

	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVAPIServiceAddrs = []string{srv.URL}
	})

	store, _ := testkit.CreateMockStoreAndDomain(t)
	t.Cleanup(ingesttestutil.InjectMockBackendCtx(t, store))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_spfresh_ch")
	tk.MustExec("create table t_spfresh_ch(a varchar(10), b int, vec vector(3), primary key (a(2), b))")
	tk.MustExec("create vector index idx_vec on t_spfresh_ch ((vec_l2_distance(vec))) using spfresh")
	tk.MustExec("insert into t_spfresh_ch values ('abcdef', 1, '[1,2,3]')")

	tk.MustQuery("select /*+ USE_INDEX(t_spfresh_ch, idx_vec) */ a, b from t_spfresh_ch order by vec_l2_distance(vec, '[1,2,3]') limit 1").
		Check(testkit.Rows("abcdef 1"))

	reqPB := gotReq.Load()
	require.NotNil(t, reqPB)
	require.Len(t, reqPB.RequiredColumns, 1)
	require.Equal(t, int32(mysql.TypeVarchar), reqPB.RequiredColumns[0].Tp)
}

func handleSPFreshSearchTestBootstrap(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
	t.Helper()
	if r.URL.Path != "/spfresh/bootstrap" {
		return false
	}
	require.Equal(t, http.MethodPost, r.Method)
	require.NotEmpty(t, r.URL.Query().Get("cluster_id"))
	_, err := io.Copy(io.Discard, r.Body)
	require.NoError(t, err)
	require.NoError(t, r.Body.Close())
	w.WriteHeader(http.StatusOK)
	return true
}

func writeEmptySPFreshSearchResponse(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	require.Equal(t, "/spfresh/search", r.URL.Path)
	reqBody, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	require.NoError(t, r.Body.Close())

	reqPB := &tipb.SPFreshSearchRequest{}
	require.NoError(t, proto.Unmarshal(reqBody, reqPB))

	respBytes, err := proto.Marshal(&tipb.SPFreshSearchResponse{
		Rows: []*tipb.SPFreshSearchRow{},
	})
	require.NoError(t, err)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(respBytes)
}
