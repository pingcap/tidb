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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit/testsetup"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

type mockSessionManager struct {
	sessmgr.Manager
	calls atomic.Int32
	pi    *sessmgr.ProcessInfo
}

func (m *mockSessionManager) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	m.calls.Add(1)
	// Return a fresh shallow copy on every tick to simulate lazy ProcessInfo replacement.
	cp := *m.pi
	return map[uint64]*sessmgr.ProcessInfo{cp.ID: &cp}
}

func TestExpensiveQueryDoesNotMutateProcessInfo(t *testing.T) {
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

	// Published ProcessInfo snapshots must remain unmutated.
	require.True(t, sm.pi.ExpensiveTxnLogTime.IsZero())
	require.True(t, sm.pi.ExpensiveLogTime.IsZero())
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
