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
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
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
