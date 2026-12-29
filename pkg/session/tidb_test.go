// Copyright 2015 PingCAP, Inc.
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
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/ast"
	session_metrics "github.com/pingcap/tidb/pkg/session/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

type recordingObserver struct {
	count int
}

func (o *recordingObserver) Observe(float64) {
	o.count++
}

func TestSharedLockLostRollsBackTransaction(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	testCases := []struct {
		name           string
		beginSQL       string
		pessimistic    bool
		sharedLockLost bool
	}{
		{
			name:           "pessimistic shared lock lost",
			beginSQL:       "begin pessimistic",
			pessimistic:    true,
			sharedLockLost: true,
		},
		{
			name:           "optimistic shared lock lost mode mismatch",
			beginSQL:       "begin optimistic",
			pessimistic:    false,
			sharedLockLost: true,
		},
		{
			name:           "pessimistic deadlock unchanged",
			beginSQL:       "begin pessimistic",
			pessimistic:    true,
			sharedLockLost: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()

			MustExec(t, se, testCase.beginSQL)
			txnManager := sessiontxn.GetTxnManager(se)
			txn, err := txnManager.ActivateTxn()
			require.NoError(t, err)
			require.True(t, txn.Valid())
			require.Equal(t, testCase.pessimistic, txn.IsPessimistic())
			require.NotNil(t, txnManager.GetContextProvider())

			recorder := &recordingObserver{}
			var restoreObserver func()
			if testCase.pessimistic {
				originalObserver := session_metrics.TransactionDurationPessimisticAbortGeneral
				session_metrics.TransactionDurationPessimisticAbortGeneral = recorder
				restoreObserver = func() {
					session_metrics.TransactionDurationPessimisticAbortGeneral = originalObserver
				}
			} else {
				originalObserver := session_metrics.TransactionDurationOptimisticAbortGeneral
				session_metrics.TransactionDurationOptimisticAbortGeneral = recorder
				restoreObserver = func() {
					session_metrics.TransactionDurationOptimisticAbortGeneral = originalObserver
				}
			}
			defer restoreObserver()

			var stmtErr error
			if testCase.sharedLockLost {
				stmtErr = kv.ErrSharedLockLost.GenWithStackByArgs(txn.StartTS(), "6B6579")
			} else {
				stmtErr = exeerrors.ErrDeadlock
			}
			got := autoCommitAfterStmt(context.Background(), se, stmtErr, nil)
			require.Same(t, stmtErr, got)
			if testCase.sharedLockLost {
				require.True(t, kv.ErrSharedLockLost.Equal(got))
			} else {
				require.True(t, exeerrors.ErrDeadlock.Equal(got))
			}
			require.False(t, se.sessionVars.InTxn())
			require.False(t, se.txn.Valid())
			require.Nil(t, txnManager.GetContextProvider())
			require.Equal(t, 1, recorder.count)
		})
	}
}

func TestDomapHandleNil(t *testing.T) {
	// this is required for enterprise plugins
	// ref: https://github.com/pingcap/tidb/issues/37319
	require.NotPanics(t, func() {
		_, _ = domap.Get(nil)
	})
}

func TestSysSessionPoolGoroutineLeak(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)

	count := 200
	stmts := make([]ast.StmtNode, count)
	for i := 0; i < count; i++ {
		stmt, err := se.ParseWithParams(context.Background(), "select * from mysql.user limit 1")
		require.NoError(t, err)
		stmts[i] = stmt
	}
	// Test an issue that sysSessionPool doesn't call session's Close, cause
	// asyncGetTSWorker goroutine leak.
	var wg util.WaitGroupWrapper
	for i := 0; i < count; i++ {
		s := stmts[i]
		wg.Run(func() {
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
			_, _, err := se.ExecRestrictedStmt(ctx, s)
			require.NoError(t, err)
		})
	}
	wg.Wait()
}

func TestSchemaCacheSizeVar(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)

	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	size, isNull, err := m.GetSchemaCacheSize()
	require.NoError(t, err)
	require.Equal(t, size, uint64(0))
	require.Equal(t, isNull, true)
	require.NoError(t, txn.Rollback())

	dom, err := BootstrapSession(store)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	txn, err = store.Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	size, isNull, err = m.GetSchemaCacheSize()
	require.NoError(t, err)
	require.Equal(t, size, uint64(variable.DefTiDBSchemaCacheSize))
	require.Equal(t, isNull, false)
	require.NoError(t, txn.Rollback())
}
