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
	"fmt"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestSlowTxnEventRedactionIsLazy(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, store.Close())
	})
	se, err := createSession(store)
	require.NoError(t, err)
	t.Cleanup(func() { se.Close() })
	MustExec(t, se, "begin")

	manager := sessiontxn.GetTxnManager(se).(*txnManager)
	testCases := []struct {
		mode     string
		logEvent string
	}{
		{vardef.Off, "select 42"},
		{vardef.On, "select ?"},
		{vardef.Marker, "select ‹42›"},
	}
	events := make([]event, 0, len(testCases))
	for _, tc := range testCases {
		se.GetSessionVars().EnableRedactLog = tc.mode
		before := len(manager.events)
		MustExec(t, se, "select 42")
		require.Greater(t, len(manager.events), before)
		stmtEvent := manager.events[before]
		require.Equal(t, "select 42", stmtEvent.event)
		if tc.mode != vardef.Off {
			// AST text may share storage with a much larger multi-statement input.
			require.NotSame(t, unsafe.StringData(manager.stmtNode.OriginalText()), unsafe.StringData(stmtEvent.event))
		}
		events = append(events, stmtEvent)
	}

	// Changing the session mode must not change how earlier events are logged.
	se.GetSessionVars().EnableRedactLog = vardef.Off
	for i, stmtEvent := range events {
		encoder := zapcore.NewMapObjectEncoder()
		require.NoError(t, stmtEvent.MarshalLogObject(encoder))
		require.Equal(t, testCases[i].logEvent, encoder.Fields["event"])
	}
	MustExec(t, se, "commit")
	for _, txnEvent := range manager.events[:cap(manager.events)] {
		require.NotContains(t, txnEvent.event, "select 42")
	}
}

func TestSlowTxnEventRedactionBudget(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, store.Close())
	})
	for _, mode := range []string{vardef.On, vardef.Marker, vardef.Off} {
		t.Run(mode, func(t *testing.T) {
			se, err := createSession(store)
			require.NoError(t, err)
			t.Cleanup(func() { se.Close() })
			MustExec(t, se, "begin")
			se.GetSessionVars().EnableRedactLog = mode
			manager := sessiontxn.GetTxnManager(se).(*txnManager)
			const budget = 64 * 1024
			remaining := budget
			for i := range 40 {
				// Include an oversized statement, two statements that exactly fill
				// the budget, and many smaller statements after it is exhausted.
				size := budget / 4
				if i == 0 {
					size = budget + 1
				} else if i <= 2 {
					size = budget / 2
				}
				sql := fmt.Sprintf("select '%02d%s'", i, strings.Repeat("x", size-11))
				require.Len(t, sql, size)
				before := len(manager.events)
				MustExec(t, se, sql)
				stmtEvent := manager.events[before]
				if mode != vardef.Off {
					lazy := len(sql) <= remaining
					require.Equal(t, lazy, stmtEvent.redactMode != "", "statement %d", i)
					if lazy {
						remaining -= len(sql)
						require.Equal(t, sql, stmtEvent.event)
					}
				}
				// Eager and deferred events must both use the statement's mode,
				// and MARKER output must not be normalized a second time.
				se.GetSessionVars().EnableRedactLog = vardef.Off
				encoder := zapcore.NewMapObjectEncoder()
				require.NoError(t, stmtEvent.MarshalLogObject(encoder))
				expected := parser.Normalize(sql, mode)
				actual := encoder.Fields["event"].(string)
				require.True(t, expected == actual, "statement %d: expected length %d, prefix %.80q; got length %d, prefix %.80q", i, len(expected), expected, len(actual), actual)
				se.GetSessionVars().EnableRedactLog = mode
			}
			require.Zero(t, GetHistory(se).Count())
			MustExec(t, se, "commit")

			// A new transaction gets a fresh budget.
			MustExec(t, se, "begin")
			before := len(manager.events)
			MustExec(t, se, "select 42")
			require.Equal(t, "select 42", manager.events[before].event)
			MustExec(t, se, "rollback")
		})
	}
}

func TestSlowTxnEventsResetReleasesSQL(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, store.Close())
	})
	for _, resetType := range []string{"begin", "retry", "reset"} {
		t.Run(resetType, func(t *testing.T) {
			retry := resetType == "retry"
			se, err := createSession(store)
			require.NoError(t, err)
			t.Cleanup(func() { se.Close() })
			if retry {
				MustExec(t, se, "create table test.slow_txn_retry (id int)")
				MustExec(t, se, "set tidb_disable_txn_auto_retry = off")
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectOptimisticTxnRetryable", "return(true)")
			}
			MustExec(t, se, "begin optimistic")
			se.GetSessionVars().EnableRedactLog = vardef.On
			manager := sessiontxn.GetTxnManager(se).(*txnManager)
			historyCount := GetHistory(se).Count()
			for i := range 80 {
				MustExec(t, se, fmt.Sprintf("select 'retained-slow-txn-%d%s'", i, strings.Repeat("x", 1024)))
			}
			require.Equal(t, historyCount, GetHistory(se).Count())
			if retry {
				MustExec(t, se, "insert into test.slow_txn_retry values (1)")
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/mockCommitError8942", "1*return(true)->return(false)")
			} else {
				if resetType == "reset" {
					manager.resetEvents()
				} else {
					MustExec(t, se, "begin")
				}
				before := len(manager.events)
				MustExec(t, se, "select 42")
				require.Equal(t, "select 42", manager.events[before].event)
			}
			MustExec(t, se, "commit")
			if retry {
				require.Equal(t, uint64(1), se.GetSessionVars().StmtCtx.ExecRetryCount)
			}
			for i, txnEvent := range manager.events[:cap(manager.events)] {
				require.False(t, strings.Contains(txnEvent.event, "retained-slow-txn-"), "retained SQL event at index %d", i)
			}
		})
	}
}

func TestTxnEndDiagnosticsWhenTrackingDisabledAtStart(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, store.Close())
	})
	se, err := createSession(store)
	require.NoError(t, err)
	t.Cleanup(func() { se.Close() })
	se.GetSessionVars().ConnectionID = 424242

	MustExec(t, se, "begin")
	manager := sessiontxn.GetTxnManager(se).(*txnManager)

	// Simulate production transaction entry when SlowTxnThreshold == 0 and TxnLifecycle tracing is off.
	manager.trackingEvents = false
	clear(manager.events)
	manager.events = manager.events[:0]
	manager.enterTxnInstant = time.Now().Add(-20 * time.Millisecond)

	// Statement event capture remains skipped while trackingEvents is false.
	MustExec(t, se, "select 1")
	require.Empty(t, manager.events)

	// Enable TxnLifecycle tracing and SlowTxnThreshold mid-transaction before commit.
	prevMode := traceevent.CurrentMode()
	_, err = traceevent.SetMode(traceevent.ModeBase)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = traceevent.SetMode(prevMode)
	})

	var conf traceevent.FlightRecorderConfig
	conf.Initialize()
	conf.EnabledCategories = []string{"txn_lifecycle"}
	require.NoError(t, traceevent.StartLogFlightRecorder(&conf))
	t.Cleanup(func() {
		if fr := traceevent.GetFlightRecorder(); fr != nil {
			fr.Close()
		}
	})
	traceevent.FlightRecorder().DiscardOrFlush()
	se.GetSessionVars().SlowTxnThreshold = 5

	MustExec(t, se, "commit")

	events := traceevent.FlightRecorder().Snapshot()
	var found bool
	for _, ev := range events {
		if ev.Name != "txn.end" {
			continue
		}
		var connID uint64
		var slow bool
		var dur time.Duration
		for _, f := range ev.Fields {
			switch f.Key {
			case "conn_id":
				connID = uint64(f.Integer)
			case "slow":
				slow = f.Integer == 1
			case "duration":
				dur = time.Duration(f.Integer)
			}
		}
		if connID == 424242 {
			found = true
			require.True(t, slow)
			require.GreaterOrEqual(t, dur, 20*time.Millisecond)
			break
		}
	}
	require.True(t, found, "expected txn.end trace event even when trackingEvents started false")
}
