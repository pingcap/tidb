// Copyright 2022 PingCAP, Inc.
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

package copr_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/resourcegroup/runaway"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
<<<<<<< HEAD
=======
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
>>>>>>> 48861f90048 (test: stabilize flaky TestQueryWithConcurrentSmallCop (#69246))
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	tikvutil "github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

func TestBuildCopIteratorWithRowCountHint(t *testing.T) {
	// nil --- 'g' --- 'n' --- 't' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 ->
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) {
			mockstore.BootstrapWithMultiRegions(c, []byte("g"), []byte("n"), []byte("t"))
		}),
	)
	require.NoError(t, err)
	defer require.NoError(t, store.Close())
	copClient := store.GetClient().(*copr.CopClient)
	ctx := context.Background()
	killed := uint32(0)
	vars := kv.NewVariables(&killed)
	opt := &kv.ClientSendOption{}

	ranges := copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	req := &kv.Request{
		Tp:          kv.ReqTypeDAG,
		KeyRanges:   kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, copr.CopSmallTaskRow}),
		Concurrency: 15,
	}
	it, errRes := copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	conc, smallConc := it.GetConcurrency()
	rateLimit := it.GetSendRate()
	require.Equal(t, conc, 1)
	require.Equal(t, smallConc, 1)
	require.Equal(t, rateLimit.GetCapacity(), 2)

	ranges = copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	req = &kv.Request{
		Tp:          kv.ReqTypeDAG,
		KeyRanges:   kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, 3}),
		Concurrency: 15,
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	conc, smallConc = it.GetConcurrency()
	rateLimit = it.GetSendRate()
	require.Equal(t, conc, 1)
	require.Equal(t, smallConc, 2)
	require.Equal(t, rateLimit.GetCapacity(), 3)

	// cross-region long range
	ranges = copr.BuildKeyRanges("a", "z")
	req = &kv.Request{
		Tp:          kv.ReqTypeDAG,
		KeyRanges:   kv.NewNonParitionedKeyRangesWithHint(ranges, []int{10}),
		Concurrency: 15,
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	conc, smallConc = it.GetConcurrency()
	rateLimit = it.GetSendRate()
	require.Equal(t, conc, 1)
	require.Equal(t, smallConc, 2)
	require.Equal(t, rateLimit.GetCapacity(), 3)

	ranges = copr.BuildKeyRanges("a", "z")
	req = &kv.Request{
		Tp:          kv.ReqTypeDAG,
		KeyRanges:   kv.NewNonParitionedKeyRangesWithHint(ranges, []int{copr.CopSmallTaskRow + 1}),
		Concurrency: 15,
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	conc, smallConc = it.GetConcurrency()
	rateLimit = it.GetSendRate()
	require.Equal(t, conc, 4)
	require.Equal(t, smallConc, 0)
	require.Equal(t, rateLimit.GetCapacity(), 4)

	// KeepOrder requests keep 2x sendRate by default, except internal TTL scans
	// which disable prefetching to avoid sending unconsumed next-region cop tasks.
	for _, tc := range []struct {
		name            string
		internal        bool
		sourceType      string
		expectedSendCap int
	}{
		{name: "external-keep-order", internal: false, sourceType: "", expectedSendCap: 2},
		{name: "internal-non-ttl-keep-order", internal: true, sourceType: kv.InternalTxnStats, expectedSendCap: 2},
		{name: "internal-ttl-keep-order", internal: true, sourceType: kv.InternalTxnTTL, expectedSendCap: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &kv.Request{
				Tp:          kv.ReqTypeDAG,
				KeyRanges:   kv.NewNonPartitionedKeyRanges(copr.BuildKeyRanges("a", "z")),
				Concurrency: 1,
				KeepOrder:   true,
			}
			req.RequestSource.RequestSourceInternal = tc.internal
			req.RequestSource.RequestSourceType = tc.sourceType
			it, errRes := copClient.BuildCopIterator(ctx, req, vars, opt)
			require.Nil(t, errRes)
			conc, smallConc := it.GetConcurrency()
			require.Equal(t, 1, conc)
			require.Equal(t, 0, smallConc)
			require.Equal(t, tc.expectedSendCap, it.GetSendRate().GetCapacity())
		})
	}
}

func TestBuildCopIteratorWithSharedRequestRateLimit(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer require.NoError(t, store.Close())

	copClient := store.GetClient().(*copr.CopClient)
	ctx := context.Background()
	killed := uint32(0)
	vars := kv.NewVariables(&killed)
	opt := &kv.ClientSendOption{}
	ranges := copr.BuildKeyRanges("a", "z")

	testCases := []struct {
		name      string
		keepOrder bool
	}{
		{name: "keep-order", keepOrder: true},
		{name: "non-keep-order", keepOrder: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			shared := tikvutil.NewRateLimit(7)
			req := &kv.Request{
				Tp:                   kv.ReqTypeDAG,
				KeyRanges:            kv.NewNonPartitionedKeyRanges(ranges),
				Concurrency:          15,
				KeepOrder:            tc.keepOrder,
				CoprRequestRateLimit: shared,
			}
			it, errRes := copClient.BuildCopIterator(ctx, req, vars, opt)
			require.Nil(t, errRes)
			require.Same(t, shared, it.GetRequestRateLimit())
			require.Equal(t, 7, it.GetRequestRateLimit().GetCapacity())
		})
	}
}

func TestBuildCopIteratorWithBatchStoreCopr(t *testing.T) {
	// nil --- 'g' --- 'n' --- 't' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 ->
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) {
			mockstore.BootstrapWithMultiRegions(c, []byte("g"), []byte("n"), []byte("t"))
		}),
	)
	require.NoError(t, err)
	defer require.NoError(t, store.Close())
	copClient := store.GetClient().(*copr.CopClient)
	ctx := context.Background()
	killed := uint32(0)
	vars := kv.NewVariables(&killed)
	opt := &kv.ClientSendOption{}

	ranges := copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	req := &kv.Request{
		Tp:             kv.ReqTypeDAG,
		KeyRanges:      kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, 3}),
		Concurrency:    15,
		StoreBatchSize: 1,
	}
	it, errRes := copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	tasks := it.GetTasks()
	require.Equal(t, len(tasks), 2)
	require.Equal(t, len(tasks[0].ToPBBatchTasks()), 1)
	require.Equal(t, tasks[0].RowCountHint, 5)
	require.Equal(t, len(tasks[1].ToPBBatchTasks()), 1)
	require.Equal(t, tasks[1].RowCountHint, 9)

	ranges = copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	req = &kv.Request{
		Tp:             kv.ReqTypeDAG,
		KeyRanges:      kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, 3}),
		Concurrency:    15,
		StoreBatchSize: 3,
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	tasks = it.GetTasks()
	require.Equal(t, len(tasks), 1)
	require.Equal(t, len(tasks[0].ToPBBatchTasks()), 3)
	require.Equal(t, tasks[0].RowCountHint, 14)

	// paging will disable store batch.
	ranges = copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	req = &kv.Request{
		Tp:             kv.ReqTypeDAG,
		KeyRanges:      kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, 3}),
		Concurrency:    15,
		StoreBatchSize: 3,
		Paging: struct {
			Enable        bool
			MinPagingSize uint64
			MaxPagingSize uint64
		}{
			Enable:        true,
			MinPagingSize: 1,
			MaxPagingSize: 1024,
		},
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	tasks = it.GetTasks()
	require.Equal(t, len(tasks), 4)

	// only small tasks will be batched.
	ranges = copr.BuildKeyRanges("a", "b", "h", "i", "o", "p")
	req = &kv.Request{
		Tp:             kv.ReqTypeDAG,
		KeyRanges:      kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 33, 32}),
		Concurrency:    15,
		StoreBatchSize: 3,
	}
	it, errRes = copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	tasks = it.GetTasks()
	require.Equal(t, len(tasks), 2)
	require.Equal(t, len(tasks[0].ToPBBatchTasks()), 1)
	require.Equal(t, len(tasks[1].ToPBBatchTasks()), 0)
}

type mockResourceGroupProvider struct {
	rmclient.ResourceGroupProvider
	cfg rmclient.Config
}

func (p *mockResourceGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	if !bytes.Equal(pd.ControllerConfigPathPrefixBytes, key) {
		return nil, errors.New("unsupported configPath")
	}
	payload, _ := json.Marshal(&p.cfg)
	return &meta_storagepb.GetResponse{
		Count: 1,
		Kvs: []*meta_storagepb.KeyValue{
			{
				Key:   key,
				Value: payload,
			},
		},
	}, nil
}

func (p *mockResourceGroupProvider) GetResourceGroup(ctx context.Context, name string, opts ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	group1 := "rg1"
	if name == group1 {
		return &rmpb.ResourceGroup{
			Name: group1,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   2000,
						BurstLimit: 2000,
					},
				},
			},
			RunawaySettings: &rmpb.RunawaySettings{
				Rule: &rmpb.RunawayRule{
					ExecElapsedTimeMs: 1000,
				},
				Action: rmpb.RunawayAction_DryRun,
			},
		}, nil
	}
	return nil, errors.New("not found")
}

func TestBuildCopIteratorWithRunawayChecker(t *testing.T) {
	// nil --- 'g' --- 'n' --- 't' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 ->
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) {
			mockstore.BootstrapWithMultiRegions(c, []byte("g"), []byte("n"), []byte("t"))
		}),
	)
	require.NoError(t, err)
	defer require.NoError(t, store.Close())
	copClient := store.GetClient().(*copr.CopClient)
	ctx := context.Background()
	killed := uint32(0)
	vars := kv.NewVariables(&killed)
	opt := &kv.ClientSendOption{}
	mockPrivider := &mockResourceGroupProvider{
		cfg: *rmclient.DefaultConfig(),
	}

	ranges := copr.BuildKeyRanges("a", "c", "d", "e", "h", "x", "y", "z")
	resourceCtl, err := rmclient.NewResourceGroupController(context.Background(), 1, mockPrivider, nil)
	require.NoError(t, err)
	manager := runaway.NewRunawayManager(resourceCtl, "mock://test", nil, nil, nil, nil)
	defer manager.Stop()

	sql := "select * from t"
	group1 := "rg1"
	checker := manager.DeriveChecker(group1, sql, "test", "test", time.Now())
	manager.AddWatch(&runaway.QuarantineRecord{
		ID:                1,
		ResourceGroupName: group1,
		Watch:             rmpb.RunawayWatchType_Exact,
		WatchText:         sql,
		Action:            rmpb.RunawayAction_CoolDown,
	})
	req := &kv.Request{
		Tp:                kv.ReqTypeDAG,
		KeyRanges:         kv.NewNonParitionedKeyRangesWithHint(ranges, []int{1, 1, 3, 3}),
		Concurrency:       15,
		RunawayChecker:    checker,
		ResourceGroupName: group1,
	}
	checker.BeforeExecutor()
	it, errRes := copClient.BuildCopIterator(ctx, req, vars, opt)
	require.Nil(t, errRes)
	concurrency, smallTaskConcurrency := it.GetConcurrency()
	require.Equal(t, concurrency, 1)
	require.Equal(t, smallTaskConcurrency, 0)
}

// TestQueryWithConcurrentSmallCop checks overlapping requests for each scan wave, independent of query latency.
func TestQueryWithConcurrentSmallCop(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, b int, c int, index idx_b(b)) partition by hash(id) partitions 10;")
	for i := 0; i < 10; i++ {
		tk.MustExec(fmt.Sprintf("insert into t1 values (%v, %v, %v)", i, i, i))
	}
	tk.MustExec("create table t2 (id bigint unsigned key, b int, index idx_b (b));")
	tk.MustExec("insert into t2 values (1,1), (18446744073709551615,2)")
	tk.MustExec("set @@tidb_distsql_scan_concurrency=15")
	tk.MustExec("set @@tidb_executor_concurrency=15")
	tk.MustExec("set @@tidb_session_alias = 'concurrent_small_cop'")
	assertCopWaves := func(sql string, indexRequests, tableRequests int) {
		t.Helper()
		waves := []struct {
			scan     tipb.ExecType
			expected int
			arrived  atomic.Int32
			ready    chan struct{}
		}{
			{scan: tipb.ExecType_TypeIndexScan, expected: indexRequests, ready: make(chan struct{})},
			{scan: tipb.ExecType_TypeTableScan, expected: tableRequests, ready: make(chan struct{})},
		}
		// The deadline bounds a broken concurrency invariant, rather than
		// imposing a latency requirement on a normally scheduled query.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		const hook = "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx"
		require.NoError(t, failpoint.EnableCall(hook, func(req *tikvrpc.Request) {
			copReq, ok := req.Req.(*coprocessor.Request)
			if !ok || copReq.ConnectionAlias != "concurrent_small_cop" {
				return
			}
			var dag tipb.DAGRequest
			if err := dag.Unmarshal(copReq.Data); err != nil || len(dag.Executors) == 0 {
				t.Errorf("invalid Cop DAG request: %v", err)
				return
			}
			for i := range waves {
				wave := &waves[i]
				if dag.Executors[0].Tp != wave.scan {
					continue
				}
				arrived := int(wave.arrived.Add(1))
				if arrived > wave.expected {
					t.Errorf("unexpected extra %s request: %s", wave.scan, sql)
					return
				}
				if arrived == wave.expected {
					close(wave.ready)
				}
				// No request in this wave may finish until all have reached the hook.
				select {
				case <-wave.ready:
				case <-ctx.Done():
					t.Errorf("only %d of %d %s requests overlapped: %s", wave.arrived.Load(), wave.expected, wave.scan, sql)
				}
				return
			}
			t.Errorf("unexpected Cop scan type %s: %s", dag.Executors[0].Tp, sql)
		}))
		defer func() { require.NoError(t, failpoint.Disable(hook)) }()
		// Cancel before disabling the hook so a failed query releases blocked requests.
		defer cancel()
		tk.MustQueryWithContext(ctx, sql)
		require.NoError(t, ctx.Err(), sql)
		for i := range waves {
			require.EqualValues(t, waves[i].expected, waves[i].arrived.Load(), sql)
		}
	}
	// The index lookup needs one wave for all ten partition index scans,
	// followed by one wave for all ten table lookups.
	// Test for https://github.com/pingcap/tidb/pull/57522#discussion_r1875515863
	assertCopWaves("select sum(c) from t1 use index (idx_b) where b < 10;", 10, 10)
	// The covering index reader batches all ten partition ranges into one request.
	assertCopWaves("select id, b from t1 use index (idx_b) where b < 10;", 1, 0)
	// The table reader must scan all ten partitions in one wave.
	assertCopWaves("select * from t1 where c < 10;", 0, 10)
	// The ordered unsigned handle scan must read its two ranges in one wave.
	assertCopWaves("select * from t2 where id >= 1 and id <= 18446744073709551615 order by id;", 0, 2)
<<<<<<< HEAD
=======
}

func TestDMLWithLiteCopWorker(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id bigint auto_increment key, b int);")
	tk.MustExec("insert into t1 (b) values (1),(2),(3),(4),(5),(6),(7),(8);")
	for range 8 {
		tk.MustExec("insert into t1 (b) select b from t1;")
	}
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("2048"))
	tk.MustExec("set @@tidb_enable_paging = off")
	tk.MustExec("set @@tidb_session_alias = 'dml_lite_worker_fallback'")
	var fallbackTriggered atomic.Bool
	copr.SetLiteWorkerFallbackHookForTest(func() {
		fallbackTriggered.Store(true)
	})
	defer copr.SetLiteWorkerFallbackHookForTest(nil)

	// First run update before split, it should not trigger fallback.
	tk.MustExec("update t1 set b=b+1 where id >= 0;")
	require.False(t, fallbackTriggered.Load(), "unexpected lite worker fallback before split")

	// Then split while the next update request is paused so fallback path is deterministically exercised.
	fallbackTriggered.Store(false)
	entered := make(chan struct{})
	release := make(chan struct{})
	var blocked atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx", func(req *tikvrpc.Request) {
		copReq, ok := req.Req.(*coprocessor.Request)
		if !ok || copReq.ConnectionAlias != "dml_lite_worker_fallback" {
			return
		}
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	})
	done := make(chan error, 1)
	go func() {
		_, err := tk.Exec("update t1 set b=b+1 where id >= 0;")
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for cop request")
	}
	tkSplit := testkit.NewTestKit(t, store)
	tkSplit.MustExec("use test")
	tkSplit.MustQuery("split table t1 by (1025);").Check(testkit.Rows("1 1"))
	close(release)
	require.NoError(t, <-done)
	require.True(t, fallbackTriggered.Load(), "lite worker fallback hook not triggered")

	// Test select after split table.
	tk.MustExec("truncate table t1;")
	tk.MustExec("insert into t1 (b) values (1),(2),(3),(4),(5),(6),(7),(8);")
	tk.MustQuery("split table t1 by (3), (6), (9);").Check(testkit.Rows("3 1"))
	tk.MustQuery("select b from t1 order by id").Check(testkit.Rows("1", "2", "3", "4", "5", "6", "7", "8"))
>>>>>>> 48861f90048 (test: stabilize flaky TestQueryWithConcurrentSmallCop (#69246))
}
