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

package stmtctx_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

func TestOOMActionCacheAndReset(t *testing.T) {
	sc := stmtctx.NewStmtCtx()
	sc.InitMemTracker(memory.LabelForSQLText, 100)
	var killer1 sqlkiller.SQLKiller
	var hookCalls []uint64
	panicAct := sc.InitOOMPanicAction(11, &killer1, func(id uint64) {
		hookCalls = append(hookCalls, id)
	})
	panicAct.SetFinished()
	require.True(t, panicAct.IsFinished())

	// Second statement reuses cached action storage cleanly via Reset.
	require.True(t, sc.Reset())
	var killer2 sqlkiller.SQLKiller
	panicAct2 := sc.InitOOMPanicAction(22, &killer2, func(id uint64) {
		hookCalls = append(hookCalls, id)
	})
	require.Same(t, panicAct, panicAct2)
	require.False(t, panicAct2.IsFinished())
	require.Equal(t, uint64(22), panicAct2.ConnID)
	require.Same(t, &killer2, panicAct2.Killer)

	logAct := sc.InitOOMLogAction(33, func(id uint64) {
		hookCalls = append(hookCalls, id)
	})
	logAct.Action(sc.MemTracker)
	require.Equal(t, []uint64{33}, hookCalls)

	require.True(t, sc.Reset())
	logAct2 := sc.InitOOMLogAction(44, func(id uint64) {
		hookCalls = append(hookCalls, id)
	})
	require.Same(t, logAct, logAct2)
	sc.InitMemTracker(memory.LabelForSQLText, 100)
	logAct2.Action(sc.MemTracker)
	require.Equal(t, []uint64{33, 44}, hookCalls)
}

func TestMemArbitratorReuseAcrossReset(t *testing.T) {
	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	prevLimit := memory.ServerMemoryLimit.Load()
	memory.ServerMemoryLimit.Store(10 << 30)
	defer memory.ServerMemoryLimit.Store(prevLimit)
	memory.AjustGlobalMemArbitratorLimit()
	require.True(t, memory.SetGlobalMemArbitratorWorkMode(memory.ArbitratorModeStandardName))

	sc := stmtctx.NewStmtCtx()
	sc.InitMemTracker(memory.LabelForSQLText, -1)
	sc.MemTracker.SessionID.Store(202)
	require.True(t, sc.MemTracker.InitMemArbitratorForTest())
	require.True(t, sc.MemTracker.DetachMemArbitrator(false))

	first := sc.MemTracker.TakeReusableMemArbitrator()
	require.NotEqual(t, memory.ReusableMemArbitrator{}, first)
	sc.MemTracker.SetReusableMemArbitrator(first)

	// Reset must keep MemArbitrator nil until InitMemArbitrator is called.
	require.True(t, sc.Reset())
	sc.InitMemTracker(memory.LabelForSQLText, -1)
	require.Nil(t, sc.MemTracker.MemArbitrator)

	// Surviving an intervening statement reset that never calls InitMemArbitrator (e.g. BEGIN/COMMIT).
	require.True(t, sc.Reset())
	sc.InitMemTracker(memory.LabelForSQLText, -1)
	require.Nil(t, sc.MemTracker.MemArbitrator)

	// Reuses the exact same *memArbitrator across both resets.
	require.True(t, sc.MemTracker.InitMemArbitratorForTest())
	require.True(t, sc.MemTracker.DetachMemArbitrator(false))
	second := sc.MemTracker.TakeReusableMemArbitrator()
	require.Equal(t, first, second)
}
