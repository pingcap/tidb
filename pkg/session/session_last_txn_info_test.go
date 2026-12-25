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
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

var benchmarkLastTxnInfo string

func newLastTxnInfoTestSession(scope string, startTS uint64) *session {
	sessionVars := variable.NewSessionVars(nil)
	sessionVars.TxnCtx.TxnScope = scope
	sessionVars.TxnCtx.StartTS = startTS
	return &session{sessionVars: sessionVars}
}

func expectedLastTxnInfo(t testing.TB, scope string, startTS uint64) string {
	t.Helper()
	info, err := json.Marshal(transaction.TxnInfo{
		TxnScope: scope,
		StartTS:  startTS,
	})
	require.NoError(t, err)
	return string(info)
}

func TestSetLastTxnInfoBeforeTxnEndJSONCompatibility(t *testing.T) {
	ctx := context.Background()
	testCases := []struct {
		name    string
		scope   string
		startTS uint64
	}{
		{name: "global-min", scope: kv.GlobalTxnScope, startTS: 1},
		{name: "global-typical", scope: kv.GlobalTxnScope, startTS: 452000123456789012},
		{name: "global-max", scope: kv.GlobalTxnScope, startTS: math.MaxUint64},
		{name: "local-scope", scope: "dc-1", startTS: 452000123456789013},
		{name: "empty-scope", scope: "", startTS: 42},
		{name: "escaped-scope", scope: `zone-"a"\b`, startTS: 99},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := newLastTxnInfoTestSession(tc.scope, tc.startTS)
			s.setLastTxnInfoBeforeTxnEnd()
			got, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
			require.NoError(t, err)
			require.Equal(t, expectedLastTxnInfo(t, tc.scope, tc.startTS), got)
			// Repeated reads return the same value.
			got2, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
			require.NoError(t, err)
			require.Equal(t, got, got2)
		})
	}

	t.Run("inactive-txn-preserves-previous", func(t *testing.T) {
		s := newLastTxnInfoTestSession(kv.GlobalTxnScope, 12345)
		s.setLastTxnInfoBeforeTxnEnd()
		s.GetSessionVars().TxnCtx.StartTS = 0
		s.setLastTxnInfoBeforeTxnEnd()

		got, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
		require.NoError(t, err)
		require.Equal(t, expectedLastTxnInfo(t, kv.GlobalTxnScope, 12345), got)
	})

	t.Run("commit-hook-overwrites-pending-and-preserves-on-inactive", func(t *testing.T) {
		s := newLastTxnInfoTestSession(kv.GlobalTxnScope, 12345)
		s.setLastTxnInfoBeforeTxnEnd()

		committed := `{"txn_scope":"global","start_ts":12345,"commit_ts":12346}`
		s.GetSessionVars().SetLastTxnInfo(committed)
		require.Equal(t, committed, s.GetSessionVars().GetLastTxnInfo())

		// Inactive txn should preserve committed value.
		s.GetSessionVars().TxnCtx.StartTS = 0
		s.setLastTxnInfoBeforeTxnEnd()
		require.Equal(t, committed, s.GetSessionVars().GetLastTxnInfo())

		// Subsequent active txn overwrites committed value lazily.
		s.GetSessionVars().TxnCtx.StartTS = 67890
		s.setLastTxnInfoBeforeTxnEnd()
		require.Equal(t, expectedLastTxnInfo(t, kv.GlobalTxnScope, 67890), s.GetSessionVars().GetLastTxnInfo())
	})
}

func BenchmarkSetLastTxnInfoBeforeTxnEnd(b *testing.B) {
	ctx := context.Background()

	b.Run("Global", func(b *testing.B) {
		s := newLastTxnInfoTestSession(kv.GlobalTxnScope, 452000123456789012)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			s.GetSessionVars().TxnCtx.StartTS = 452000123456789012 + uint64(i)
			s.setLastTxnInfoBeforeTxnEnd()
		}
		b.StopTimer()
		val, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkLastTxnInfo = val
	})

	b.Run("LocalScope", func(b *testing.B) {
		s := newLastTxnInfoTestSession("dc-1", 452000123456789012)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			s.GetSessionVars().TxnCtx.StartTS = 452000123456789012 + uint64(i)
			s.setLastTxnInfoBeforeTxnEnd()
		}
		b.StopTimer()
		val, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkLastTxnInfo = val
	})

	b.Run("GlobalSetAndRead", func(b *testing.B) {
		s := newLastTxnInfoTestSession(kv.GlobalTxnScope, 452000123456789012)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			s.GetSessionVars().TxnCtx.StartTS = 452000123456789012 + uint64(i)
			s.setLastTxnInfoBeforeTxnEnd()
			val, err := s.GetSessionVars().GetSessionOrGlobalSystemVar(ctx, vardef.TiDBLastTxnInfo)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkLastTxnInfo = val
		}
	})
}
