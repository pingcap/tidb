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

package session

import (
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

func TestLazyProcessInfoSemanticsAndConcurrency(t *testing.T) {
	sessVars := variable.NewSessionVars(nil)
	sessVars.ConnectionID = 42
	sessVars.CurrentDB = "test"
	sessVars.StmtCtx = stmtctx.NewStmtCtx()
	sessVars.TxnCtx = &variable.TransactionContext{}
	s := &session{sessionVars: sessVars}

	// Before SetProcessInfo, ShowProcess is nil and MaxExecutionDeadline is false.
	require.Nil(t, s.ShowProcess())
	_, ok := s.MaxExecutionDeadline()
	require.False(t, ok)

	t0 := time.Now().Add(-time.Second)
	s.SetProcessInfo("SELECT 1", t0, mysql.ComQuery, 0)
	_, ok = s.MaxExecutionDeadline()
	require.False(t, ok)

	// Repeated ShowProcess() returns the same cached immutable snapshot until updated.
	pi1 := s.ShowProcess()
	require.NotNil(t, pi1)
	require.Equal(t, "SELECT 1", pi1.Info)
	require.Equal(t, uint64(0), pi1.CurTxnStartTS)
	require.Same(t, pi1, s.ShowProcess())

	// UpdateProcessInfo updates the internal buffer and invalidates publishedPI
	// without mutating previously published snapshots.
	txnCreate := time.Now()
	s.sessionVars.TxnCtx.StartTS = 12345
	s.sessionVars.TxnCtx.CreateTime = txnCreate
	s.UpdateProcessInfo()

	require.Equal(t, uint64(0), pi1.CurTxnStartTS)
	pi2 := s.ShowProcess()
	require.NotNil(t, pi2)
	require.NotSame(t, pi1, pi2)
	require.Equal(t, uint64(12345), pi2.CurTxnStartTS)
	require.True(t, pi2.CurTxnCreateTime.Equal(txnCreate))

	// MaxExecutionDeadline reflects non-zero MaxExecutionTime without ShowProcess materialization.
	s.SetProcessInfo("SELECT 2", t0, mysql.ComQuery, 2500)
	deadline, ok := s.MaxExecutionDeadline()
	require.True(t, ok)
	require.True(t, deadline.Equal(t0.Add(2500*time.Millisecond)))

	// Same Info + Command preserves original start time.
	s.SetProcessInfo("SELECT 2", t0.Add(5*time.Second), mysql.ComQuery, 3000)
	deadline2, ok := s.MaxExecutionDeadline()
	require.True(t, ok)
	require.True(t, deadline2.Equal(t0.Add(3000*time.Millisecond)))

	// ComSleep resets deadline fast path to disabled.
	s.SetProcessInfo("", time.Now(), mysql.ComSleep, 0)
	_, ok = s.MaxExecutionDeadline()
	require.False(t, ok)

	// Concurrent readers (ShowProcess / MaxExecutionDeadline) vs writer (SetProcessInfo / UpdateProcessInfo).
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if pi := s.ShowProcess(); pi != nil {
						_ = pi.ID + pi.CurTxnStartTS + pi.MaxExecutionTime
					}
					_, _ = s.MaxExecutionDeadline()
				}
			}
		}()
	}

	for i := range 500 {
		s.sessionVars.TxnCtx.StartTS = 0
		s.SetProcessInfo("SELECT ?", time.Now(), mysql.ComQuery, uint64(i%3)*1000)
		s.sessionVars.TxnCtx.StartTS = uint64(i + 1)
		s.UpdateProcessInfo()
		s.SetProcessInfo("", time.Now(), mysql.ComSleep, 0)
	}
	close(stop)
	wg.Wait()
}

func TestLazyStmtTextInline(t *testing.T) {
	var lt variable.LazyStmtText
	lt.SetText("custom")
	require.Equal(t, "custom", lt.String())

	lt.Update("OFF", "SELECT 1", nil)
	require.Equal(t, "SELECT 1", lt.String())
	require.Equal(t, "SELECT 1", lt.String())

	lt.Format = func(s string) string { return "[" + s + "]" }
	lt.Update("OFF", "SELECT 2", nil)
	require.Equal(t, "[SELECT 2]", lt.String())

	var nilLT *variable.LazyStmtText
	require.Equal(t, "", nilLT.String())
}
