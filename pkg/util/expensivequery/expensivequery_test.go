// Copyright 2019 PingCAP, Inc.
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

package expensivequery

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit/testsetup"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"
)

type mockSessionManager struct {
	sessmgr.Manager
	mu        sync.Mutex
	snapshots []*sessmgr.ProcessInfo
	pi        *sessmgr.ProcessInfo
	calls     atomic.Int32
}

func (m *mockSessionManager) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	m.calls.Add(1)
	// Return a fresh shallow copy on every tick to simulate lazy ProcessInfo replacement,
	// and retain every returned snapshot so assertions verify none were mutated by Run().
	cp := *m.pi
	m.mu.Lock()
	m.snapshots = append(m.snapshots, &cp)
	m.mu.Unlock()
	return map[uint64]*sessmgr.ProcessInfo{cp.ID: &cp}
}

func TestExpensiveQueryDoesNotMutateProcessInfo(t *testing.T) {
	origLevel := log.GetLevel()
	log.SetLevel(zapcore.WarnLevel)
	t.Cleanup(func() {
		log.SetLevel(origLevel)
	})
	origQueryTh := atomic.SwapUint64(&vardef.ExpensiveQueryTimeThreshold, 1)
	origTxnTh := atomic.SwapUint64(&vardef.ExpensiveTxnTimeThreshold, 1)
	t.Cleanup(func() {
		atomic.StoreUint64(&vardef.ExpensiveQueryTimeThreshold, origQueryTh)
		atomic.StoreUint64(&vardef.ExpensiveTxnTimeThreshold, origTxnTh)
	})

	exitCh := make(chan struct{})
	h := NewExpensiveQueryHandle(exitCh)
	sm := &mockSessionManager{
		pi: &sessmgr.ProcessInfo{
			ID:                99,
			Info:              "SELECT SLEEP(10)",
			Time:              time.Now().Add(-5 * time.Second),
			CurTxnStartTS:     777,
			CurTxnCreateTime:  time.Now().Add(-5 * time.Second),
			StmtCtx:           stmtctx.NewStmtCtx(),
			RefCountOfStmtCtx: new(stmtctx.ReferenceCount),
			StatsInfo:         func(any) map[string]uint64 { return nil },
			RedactSQL:         "OFF",
		},
	}
	h.SetSessionManager(sm)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Run()
	}()

	require.Eventually(t, func() bool {
		return sm.calls.Load() >= 3
	}, 3*time.Second, 20*time.Millisecond)
	close(exitCh)
	<-done

	// Every snapshot delivered to Run() must remain strictly unmutated.
	sm.mu.Lock()
	defer sm.mu.Unlock()
	require.GreaterOrEqual(t, len(sm.snapshots), 3)
	for _, snap := range sm.snapshots {
		require.True(t, snap.ExpensiveTxnLogTime.IsZero())
		require.True(t, snap.ExpensiveLogTime.IsZero())
	}
}

func TestMain(m *testing.M) {
	testsetup.SetupForCommonTest()
	opts := []goleak.Option{
		goleak.IgnoreTopFunction("github.com/golang/glog.(*fileSink).flushDaemon"),
		goleak.IgnoreTopFunction("github.com/bazelbuild/rules_go/go/tools/bzltestutil.RegisterTimeoutHandler.func1"),
		goleak.IgnoreTopFunction("github.com/lestrrat-go/httprc.runFetchWorker"),
		goleak.IgnoreTopFunction("go.etcd.io/etcd/client/pkg/v3/logutil.(*MergeLogger).outputLoop"),
		goleak.IgnoreTopFunction("go.opencensus.io/stats/view.(*worker).start"),
	}
	goleak.VerifyTestMain(m, opts...)
}
