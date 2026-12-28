// Copyright 2024 PingCAP, Inc.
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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/resourcegroup/runaway"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInitLegacyECDSASessionToken(t *testing.T) {
	original := vardef.IsLegacyECDSASessionTokenDisabled()
	t.Cleanup(func() { vardef.SetLegacyECDSASessionTokenDisabled(original) })
	t.Run("fresh bootstrap", func(t *testing.T) {
		if kerneltype.IsClassic() {
			vardef.SetLegacyECDSASessionTokenDisabled(false)
		}
		store, dom := CreateStoreAndBootstrap(t)
		defer func() { require.NoError(t, store.Close()) }()
		defer dom.Close()
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
		version, err := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)
		disabled, err := meta.NewReader(store.GetSnapshot(version)).GetLegacyECDSASessionTokenDisabled()
		require.NoError(t, err)
		require.Equal(t, kerneltype.IsClassic(), disabled)
	})
	if kerneltype.IsNextGen() {
		require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
		// A nil embedded store proves NextGen bypasses metadata entirely.
		require.NoError(t, initLegacyECDSASessionToken(&legacySessionTokenStorage{}, false))
		require.NoError(t, initLegacyECDSASessionToken(&legacySessionTokenStorage{}, true))
		return
	}
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	vardef.SetLegacyECDSASessionTokenDisabled(false)
	// Existing clusters without the metadata key retain upgrade compatibility.
	require.NoError(t, initLegacyECDSASessionToken(store, false))
	require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())

	injectedErr := errors.New("legacy session token metadata failure")
	failingStore := &legacySessionTokenStorage{
		Storage:      store,
		commitErr:    injectedErr,
		beforeCommit: func() { require.False(t, vardef.IsLegacyECDSASessionTokenDisabled()) },
	}
	require.ErrorIs(t, initLegacyECDSASessionToken(failingStore, true), injectedErr)
	require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())
	require.NoError(t, initLegacyECDSASessionToken(store, false))
	require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())

	failingStore.commitErr = nil
	failingStore.readErr = injectedErr
	require.ErrorIs(t, initLegacyECDSASessionToken(failingStore, false), injectedErr)
	require.False(t, vardef.IsLegacyECDSASessionTokenDisabled())
	// Startup must propagate metadata read failures before initializing a domain.
	_, err = BootstrapSession(failingStore)
	require.ErrorIs(t, err, injectedErr)

	// Fresh bootstrap commits the transition before publishing it in memory.
	failingStore.readErr = nil
	require.NoError(t, initLegacyECDSASessionToken(failingStore, true))
	require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
	vardef.SetLegacyECDSASessionTokenDisabled(false)
	require.NoError(t, initLegacyECDSASessionToken(store, false))
	require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
	require.NoError(t, initLegacyECDSASessionToken(store, true))

	// A missing flag from another store must never undo an observed transition.
	emptyStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, emptyStore.Close()) })
	require.NoError(t, initLegacyECDSASessionToken(emptyStore, false))
	require.True(t, vardef.IsLegacyECDSASessionTokenDisabled())
}

type legacySessionTokenStorage struct {
	kv.Storage
	readErr      error
	commitErr    error
	beforeCommit func()
}

func (s *legacySessionTokenStorage) Begin(opts ...tikv.TxnOption) (kv.Transaction, error) {
	txn, err := s.Storage.Begin(opts...)
	if err != nil {
		return nil, err
	}
	return &legacySessionTokenTransaction{Transaction: txn, readErr: s.readErr, commitErr: s.commitErr, beforeCommit: s.beforeCommit}, nil
}

type legacySessionTokenTransaction struct {
	kv.Transaction
	readErr      error
	commitErr    error
	beforeCommit func()
}

func (t *legacySessionTokenTransaction) Get(ctx context.Context, key kv.Key, opts ...kv.GetOption) (kv.ValueEntry, error) {
	if t.readErr != nil {
		return kv.ValueEntry{}, t.readErr
	}
	return t.Transaction.Get(ctx, key, opts...)
}

func (t *legacySessionTokenTransaction) Commit(ctx context.Context) error {
	if t.beforeCommit != nil {
		t.beforeCommit()
	}
	if t.commitErr != nil {
		if err := t.Transaction.Rollback(); err != nil {
			return err
		}
		return t.commitErr
	}
	return t.Transaction.Commit(ctx)
}

func TestGetStartMode(t *testing.T) {
	require.Equal(t, ddl.Normal, getStartMode(currentBootstrapVersion))
	require.Equal(t, ddl.Normal, getStartMode(currentBootstrapVersion+1))
	require.Equal(t, ddl.Upgrade, getStartMode(currentBootstrapVersion-1))
	require.Equal(t, ddl.Bootstrap, getStartMode(0))
}

func TestMDLInitializationPolicies(t *testing.T) {
	original := vardef.IsMDLEnabled()
	t.Cleanup(func() { vardef.SetEnableMDL(original) })
	for _, initializer := range []struct {
		name   string
		policy mdlInitPolicy
	}{
		{"normal", mdlInitEnableOnNull},
		{"bootstrap", mdlInitForceEnable},
		{"upgrade", mdlInitKeepDisabledOnNull},
		{"BR", mdlInitKeepDisabledOnNull},
	} {
		for _, state := range []string{"missing", "enabled", "disabled"} {
			t.Run(initializer.name+"/"+state, func(t *testing.T) {
				store, err := mockstore.NewMockStore()
				require.NoError(t, err)
				defer func() { require.NoError(t, store.Close()) }()
				if state != "missing" {
					txn, err := store.Begin()
					require.NoError(t, err)
					require.NoError(t, meta.NewMutator(txn).SetMetadataLock(state == "enabled"))
					require.NoError(t, txn.Commit(context.Background()))
				}
				expectedEnabled := state == "enabled" || initializer.name == "bootstrap" ||
					(state == "missing" && initializer.name == "normal")
				vardef.SetEnableMDL(!expectedEnabled)
				_, err = initMDLVariable(store, initializer.policy)
				require.NoError(t, err)
				// Next-gen always reports MDL enabled, independently of persisted metadata.
				require.Equal(t, expectedEnabled || kerneltype.IsNextGen(), vardef.IsMDLEnabled())
				txn, err := store.Begin()
				require.NoError(t, err)
				enabled, missing, err := meta.NewMutator(txn).GetMetadataLock()
				require.NoError(t, err)
				require.NoError(t, txn.Rollback())
				require.Equal(t, expectedEnabled, enabled)
				require.Equal(t, state == "missing" && !expectedEnabled, missing)
			})
		}
	}
}

func TestNormalizeStmtCancellationError(t *testing.T) {
	vars := variable.NewSessionVars(nil)
	require.NoError(t, handlePendingSQLKillerSignal(vars))
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(context.Background(), vars, context.Canceled), context.Canceled)
	vars.SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(handlePendingSQLKillerSignal(vars)))

	// A successful or undetermined commit result takes priority over a timeout signal.
	require.NoError(t, executor.NormalizeStmtCancellationError(context.Background(), vars, nil))
	require.True(t, terror.ErrResultUndetermined.Equal(
		executor.NormalizeStmtCancellationError(context.Background(), vars, terror.ErrResultUndetermined),
	))

	otherErr := errors.New("other error")
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(context.Background(), vars, otherErr), otherErr)

	err := executor.NormalizeStmtCancellationError(context.Background(), vars, context.Canceled)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(context.Background(), vars, context.DeadlineExceeded)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(context.Background(), vars, fmt.Errorf("request canceled: %w", context.Canceled))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(context.Background(), vars, fmt.Errorf("request deadline exceeded: %w", context.DeadlineExceeded))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(context.Background(), vars, status.Error(codes.Canceled, "canceled"))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(context.Background(), vars, status.Error(codes.DeadlineExceeded, "deadline exceeded"))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))

	vars.SQLKiller.Reset()
	// The context keeps the kill reason after the signal is cleared.
	killedCtx, kill := context.WithCancelCause(context.Background())
	kill(vars.SQLKiller.KillError(sqlkiller.QueryInterrupted))
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(executor.NormalizeStmtCancellationError(killedCtx, vars, killedCtx.Err())))
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(killedCtx, vars, otherErr), otherErr)
	// Other cancellation causes are not kills.
	canceledCtx, cancel := context.WithCancelCause(context.Background())
	cancel(otherErr)
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(canceledCtx, vars, canceledCtx.Err()), context.Canceled)

	// A background kill can arrive just before a successful Exec detaches
	// its trackers and resets the session signal, ahead of autocommit.
	checker := runaway.NewChecker(&runaway.Manager{}, "test", &rmpb.RunawaySettings{
		Action: rmpb.RunawayAction_Kill, Rule: &rmpb.RunawayRule{ExecElapsedTimeMs: 1},
	}, "insert into t values (1)", "digest", "", time.Now().Add(-time.Second))
	w := checker.NewWriteChecker(context.Background(), nil, func() {
		vars.SQLKiller.SendKillSignal(sqlkiller.RunawayQueryExceeded)
	}, "")
	defer w.Finish()
	vars.StmtCtx.RunawayChecker = w
	w.CheckRuleKillAction()
	vars.SQLKiller.Reset()
	ctx, stop := w.CommitContext(context.Background())
	defer stop()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, exeerrors.ErrResourceGroupQueryRunawayInterrupted.Equal(executor.NormalizeStmtCancellationError(context.Background(), vars, ctx.Err())))
	require.NoError(t, executor.NormalizeStmtCancellationError(context.Background(), vars, nil))
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(context.Background(), vars, otherErr), otherErr)
	require.True(t, terror.ErrResultUndetermined.Equal(executor.NormalizeStmtCancellationError(context.Background(), vars, terror.ErrResultUndetermined)))

	vars.SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(handlePendingSQLKillerSignal(vars)))
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(executor.NormalizeStmtCancellationError(context.Background(), vars, context.Canceled)))
}

func TestLastTxnInfoBeforeTxnEnd(t *testing.T) {
	s := &session{sessionVars: variable.NewSessionVars(nil)}
	vars := s.sessionVars
	vars.TxnCtx.StartTS, vars.TxnCtx.TxnScope = 42, "global"
	s.setLastTxnInfoBeforeTxnEnd()
	first := vars.LastTxnInfo
	require.Contains(t, first, `"start_ts":42`)
	require.Contains(t, first, `"txn_scope":"global"`)

	// A commit hook can replace the session variable independently.
	vars.LastTxnInfo = `{"commit_ts":44}`
	s.setLastTxnInfoBeforeTxnEnd()
	require.Equal(t, first, vars.LastTxnInfo)

	vars.TxnCtx.TxnScope = "zone-a"
	s.setLastTxnInfoBeforeTxnEnd()
	require.Contains(t, vars.LastTxnInfo, `"txn_scope":"zone-a"`)
	vars.TxnCtx.StartTS = 45
	s.setLastTxnInfoBeforeTxnEnd()
	require.Contains(t, vars.LastTxnInfo, `"start_ts":45`)
	vars.TxnCtx.StartTS = 0
	s.setLastTxnInfoBeforeTxnEnd()
	require.Contains(t, vars.LastTxnInfo, `"start_ts":45`)

	t.Run("rollback on session close", func(t *testing.T) {
		vars.TxnCtx.StartTS = 46
		s.RollbackTxn(context.Background())
		require.Contains(t, vars.LastTxnInfo, `"start_ts":46`)
		last := vars.LastTxnInfo

		// A forced close can roll back while the handler is still finishing a statement.
		vars.TxnCtx.StartTS = 47
		s.RollbackTxn(context.WithValue(context.Background(), inCloseSession{}, struct{}{}))
		require.Equal(t, last, vars.LastTxnInfo)
		require.Equal(t, uint64(46), s.lastTxnInfoBeforeCommit.startTS)
	})

	t.Run("close during statement finalization", func(t *testing.T) {
		vars.TxnCtx.StartTS = 48
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.setLastTxnInfoBeforeTxnEnd()
		}()
		s.RollbackTxn(context.WithValue(context.Background(), inCloseSession{}, struct{}{}))
		<-done
		require.Contains(t, vars.LastTxnInfo, `"start_ts":48`)
	})
}

func TestProcessInfoPlanSnapshot(t *testing.T) {
	for _, width := range []int{2, 128} {
		s := &session{sessionVars: variable.NewSessionVars(nil)}
		s.sessionVars.StmtCtx.InitMemTracker(memory.LabelForSQLText, -1)
		s.sessionVars.StmtCtx.InitDiskTracker(memory.LabelForSQLText, -1)
		s.sessionVars.ConnectionID = 17
		s.sessionVars.CurrentDB = "test"
		s.pctx = newPlanContextImpl(s)
		plan := physicalop.PhysicalUnionAll{}.Init(s.pctx, &property.StatsInfo{RowCount: float64(width)}, 0)
		children := make([]base.PhysicalPlan, width)
		for i := range children {
			children[i] = physicalop.PhysicalTableDual{RowCount: 1}.Init(s.pctx, &property.StatsInfo{RowCount: 1}, 0)
		}
		plan.SetChildren(children...)
		want := plannercore.GetBriefBinaryPlan(plan)
		require.NotEmpty(t, want)
		s.currentPlan = plan
		s.SetProcessInfo("", time.Now(), mysql.ComSleep, 0)
		info := &s.processInfo
		if width == 2 {
			require.NotEmpty(t, info.snapshot)
			require.Empty(t, info.pending.BriefBinaryPlan)
		} else {
			require.Empty(t, info.snapshot)
			require.Equal(t, want, info.pending.BriefBinaryPlan)
		}

		// Metadata readers must leave the plan pending for the first observer.
		id, sc, ok := s.ProcessInfoIDAndStmtCtx()
		require.True(t, ok)
		require.Equal(t, uint64(17), id)
		require.Same(t, s.sessionVars.StmtCtx, sc)
		s.txn.mu.TxnInfo.StartTS = 42
		txn := s.TxnInfo()
		require.NotNil(t, txn)
		require.Equal(t, uint64(17), txn.ProcessInfo.ConnectionID)
		require.Equal(t, "test", txn.ProcessInfo.CurrentDB)
		require.Same(t, &info.pending, info.current)

		// Queries without a new plan carry the previous one forward.
		// Race the first observer against that handover and other observers.
		const readers = 4
		done := make(chan bool, readers)
		for range readers {
			go func() {
				for range 100 {
					gotID, gotSC, found := s.ProcessInfoIDAndStmtCtx()
					if !found || gotID != id || gotSC != sc ||
						s.TxnInfo().ProcessInfo.ConnectionID != id || s.ShowProcess().BriefBinaryPlan != want {
						done <- false
						return
					}
				}
				done <- true
			}()
		}
		for range 100 {
			s.SetProcessInfo("", time.Now(), mysql.ComSleep, 0)
		}
		for range readers {
			require.True(t, <-done)
		}
		current := s.ShowProcess()
		require.Equal(t, want, current.BriefBinaryPlan)
		require.Same(t, current, s.ShowProcess())
		s.sessionVars.TxnCtx.StartTS = 42
		s.UpdateProcessInfo()
		require.Equal(t, want, s.ShowProcess().BriefBinaryPlan)
		require.Zero(t, current.CurTxnStartTS)
		s.ForgetLastStatement()
		require.Nil(t, s.ShowProcess())
		_, _, ok = s.ProcessInfoIDAndStmtCtx()
		require.False(t, ok)
		require.Zero(t, s.TxnInfo().ProcessInfo.ConnectionID)
	}
}

func TestSetProcessInfoDuringRetry(t *testing.T) {
	se := &session{sessionVars: variable.NewSessionVars(nil)}
	start := time.Unix(1, 0)
	se.SetProcessInfo("commit", start, mysql.ComQuery, 100)
	begin, timeout := se.ProcessInfoTimeAndTimeout()
	require.Same(t, &se.processInfo.pending, se.processInfo.current)
	first := se.ShowProcess()
	require.Equal(t, first.Time, begin)
	require.Equal(t, first.MaxExecutionTime, timeout)
	require.Equal(t, uint64(100), timeout)

	// Transaction replay can publish different SQL while retaining the outer statement's start time.
	se.sessionVars.RetryInfo.Retrying = true
	se.SetProcessInfo("update t set a = 2", time.Unix(2, 0), mysql.ComQuery, 0)
	begin, timeout = se.ProcessInfoTimeAndTimeout()
	require.Equal(t, start, begin)
	require.Zero(t, timeout)
	require.Equal(t, start, se.ShowProcess().Time)

	se.sessionVars.RetryInfo.Retrying = false
	nextStart := time.Unix(3, 0)
	se.SetProcessInfo("select 1", nextStart, mysql.ComQuery, 0)
	require.Equal(t, nextStart, se.ShowProcess().Time)
	require.Equal(t, start, first.Time)
	require.Equal(t, "commit", first.Info)
}

func TestMustGetStoreBootstrapVersionRetriesTransaction(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).FinishBootstrap(currentBootstrapVersion))
	require.NoError(t, txn.Commit(context.Background()))

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn", `return("retry_once")`)
	conf := new(log.Config)
	lg, p, err := log.InitLogger(conf, zap.WithFatalHook(zapcore.WriteThenPanic))
	require.NoError(t, err)
	restoreLog := log.ReplaceGlobals(lg, p)
	defer restoreLog()

	require.NotPanics(t, func() {
		require.Equal(t, currentBootstrapVersion, mustGetStoreBootstrapVersion(store))
	})
}

func TestWaitSystemBootVersion(t *testing.T) {
	const systemKeyspaceID uint32 = 0xFFFFFF - 1
	store, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.EmbedUnistore),
		mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: systemKeyspaceID},
			Name:     keyspace.System,
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	originSystemStore := kvstore.GetSystemStorage()
	kvstore.SetSystemStorage(store)
	t.Cleanup(func() {
		kvstore.SetSystemStorage(originSystemStore)
	})

	t.Run("get the version after retry", func(t *testing.T) {
		// Unistore was opened outside the synctest bubble, so keep its write path
		// outside too to avoid mixing its WaitGroups across the bubble boundary.
		bootstrapCh := make(chan struct{})
		bootstrapErrCh := make(chan error, 1)
		stopCh := make(chan struct{})
		defer close(stopCh)
		go func() {
			select {
			case <-bootstrapCh:
			case <-stopCh:
				return
			}

			txn, err := store.Begin()
			if err == nil {
				err = meta.NewMutator(txn).FinishBootstrap(currentBootstrapVersion)
			}
			if err == nil {
				err = txn.Commit(context.Background())
			}
			bootstrapErrCh <- err
		}()

		synctest.Test(t, func(t *testing.T) {
			core, logs := observer.New(zap.InfoLevel)
			restoreLog := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{})
			defer restoreLog()

			versionCh := make(chan int64, 1)
			go func() {
				versionCh <- waitSystemBootVersion()
			}()

			require.Eventually(t, func() bool {
				return logs.FilterMessage("waiting for the SYSTEM keyspace bootstrap to complete").Len() > 0
			}, 30*time.Second, 10*time.Millisecond)

			bootstrapCh <- struct{}{}
			require.NoError(t, <-bootstrapErrCh)

			select {
			case version := <-versionCh:
				require.Equal(t, currentBootstrapVersion, version)
			case <-time.After(30 * time.Second):
				require.Fail(t, "timed out waiting for SYSTEM keyspace bootstrap version")
			}
		})
	})

	t.Run("exhaust all retry budget", func(t *testing.T) {
		// reset the boot status
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, meta.NewMutator(txn).FinishBootstrap(0))
		require.NoError(t, txn.Commit(context.Background()))

		core, _ := observer.New(zap.InfoLevel)
		restoreLog := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{})
		defer restoreLog()

		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			require.Equal(t, int64(notBootstrapped), waitSystemBootVersion())
			require.Greater(t, time.Since(start), 29*time.Minute)
		})
	})
}

func TestBootstrapSessionImplUserKSVersionGuard(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("keyspace guard only applies to next-gen kernel")
	}

	const (
		systemKeyspaceID uint32 = 0xFFFFFF - 1
		userKeyspaceID   uint32 = 0xFFFFFF - 2
	)

	newKSStore := func(t *testing.T, keyspaceID uint32, keyspaceName string) kv.Storage {
		t.Helper()
		store, err := mockstore.NewMockStore(
			mockstore.WithStoreType(mockstore.EmbedUnistore),
			mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID},
				Name:     keyspaceName,
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, store.Close())
		})
		return store
	}

	setBootstrapVersion := func(t *testing.T, store kv.Storage, ver int64) {
		t.Helper()
		txn, err := store.Begin()
		require.NoError(t, err)
		err = meta.NewMutator(txn).FinishBootstrap(ver)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))
		store.SetOption(StoreBootstrappedKey, nil)
	}

	t.Run("fatal when user target version is ahead of system version", func(t *testing.T) {
		systemStore := newKSStore(t, systemKeyspaceID, keyspace.System)
		userStore := newKSStore(t, userKeyspaceID, "user_keyspace_guard_fatal")
		setBootstrapVersion(t, systemStore, currentBootstrapVersion-1)
		setBootstrapVersion(t, userStore, currentBootstrapVersion-1)

		originSystemStore := kvstore.GetSystemStorage()
		kvstore.SetSystemStorage(systemStore)
		t.Cleanup(func() {
			kvstore.SetSystemStorage(originSystemStore)
		})

		createSessionCalled := false
		createSessionStub := func(_ kv.Storage, _ int) ([]*session, error) {
			createSessionCalled = true
			return nil, errors.New("must-not-be-called")
		}

		conf := new(log.Config)
		lg, p, err := log.InitLogger(conf, zap.WithFatalHook(zapcore.WriteThenPanic))
		require.NoError(t, err)
		restoreLog := log.ReplaceGlobals(lg, p)
		defer restoreLog()

		var panicVal any
		_, _ = func() (_ *domain.Domain, err error) {
			defer func() {
				panicVal = recover()
			}()
			return bootstrapSessionImpl(context.Background(), userStore, createSessionStub, nil)
		}()
		require.NotNil(t, panicVal)
		panicMsg := fmt.Sprint(panicVal)
		require.True(t, strings.HasPrefix(panicMsg, "bootstrap version of user keyspace must be smaller or equal"))
		require.False(t, createSessionCalled)
	})
}

func TestDDLTableVersionTables(t *testing.T) {
	require.True(t, slices.IsSortedFunc(ddlTableVersionTables, func(a, b versionedDDLTables) int {
		return cmp.Compare(a.ver, b.ver)
	}), "ddlTableVersionTables should be sorted by version")
	allDDLTables := make([]TableBasicInfo, 0, len(ddlTableVersionTables)*2)
	for _, v := range ddlTableVersionTables {
		allDDLTables = append(allDDLTables, v.tables...)
	}
	testTableBasicInfoSlice(t, allDDLTables, " mysql.%s (")
}

func testTableBasicInfoSlice(t *testing.T, allTables []TableBasicInfo, sqlFmt string) {
	t.Helper()
	require.True(t, slices.IsSortedFunc(allTables, func(a, b TableBasicInfo) int {
		if a.ID == b.ID {
			t.Errorf("table IDs should be unique, a=%d, b=%d", a.ID, b.ID)
		}
		if a.Name == b.Name {
			t.Errorf("table names should be unique, a=%s, b=%s", a.Name, b.Name)
		}
		return cmp.Compare(b.ID, a.ID)
	}), "tables should be sorted by table ID in descending order")
	for _, vt := range allTables {
		require.Greater(t, vt.ID, metadef.ReservedGlobalIDLowerBound, "table ID should be greater than ReservedGlobalIDLowerBound")
		require.LessOrEqual(t, vt.ID, metadef.ReservedGlobalIDUpperBound, "table ID should be less than or equal to ReservedGlobalIDUpperBound")
		require.Equal(t, strings.ToLower(vt.Name), vt.Name, "table name should be in lower case")
		require.Contains(t, vt.SQL, fmt.Sprintf(sqlFmt, vt.Name),
			fmt.Sprintf("table SQL should contain table name and follow the format %s", sqlFmt))
	}
}

func TestMemArbitratorSession(t *testing.T) {
	require.Equal(t, int64(15), approxParseSQLTokenCnt("/*select * from **/SELECT x FROM `t\\`` # abc \nwhere a = 1.23 and b = 'abc\"d\\'e' -- abc \nand c_1_2 in \"abc'd\\\"e\" # (1,2,3)\n"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("select @@version @a")) // not select ... from ...
	require.Equal(t, int64(0), approxParseSQLTokenCnt("set @a=1"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("desc analyze table t"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("analyze table t"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("/*select * from **/explain show warnings"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("/*select * from **/desc show columns from t"))
	require.Equal(t, int64(5), approxParseSQLTokenCnt("insert into t values 1"))
	require.Equal(t, int64(5), approxParseSQLTokenCnt("update t set a=1"))
	require.Equal(t, int64(6), approxParseSQLTokenCnt("delete from t where a=1"))
	require.Equal(t, int64(5), approxParseSQLTokenCnt("replace into t values 1"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("prepare stmt1 from 'select * from t where a=? and b=?'"))
	require.Equal(t, int64(0), approxParseSQLTokenCnt("execute stmt1 using @a,@b,@c"))
	require.Equal(t, int64(10), approxParseSQLTokenCnt("select * from `a_1`.`b_2` where c1 = ? and c2 = ?"))
	require.Equal(t, int64(9), approxCompilePlanTokenCnt("select * from `a_1`.`b_2` where c1 = ? and c2 = ?", true))
	require.Equal(t, int64(0), approxCompilePlanTokenCnt("select @@version @a", true))
	require.Equal(t, int64(3), approxCompilePlanTokenCnt("select @@version @a", false))

	normalizedSQL := "select * from `t` where `a` = ?"
	db1DigestID := buildMemArbitratorDigestID(normalizedSQL, "db1")
	db2DigestID := buildMemArbitratorDigestID(normalizedSQL, "db2")
	require.NotEqual(t, db1DigestID, db2DigestID)

	explicitDBSQL := "select * from `db3`.`t` where `a` = ?"
	require.NotEqual(t,
		buildMemArbitratorDigestID(explicitDBSQL, "db1"),
		buildMemArbitratorDigestID(explicitDBSQL, "db2"))
	require.Equal(t,
		buildMemArbitratorDigestID(explicitDBSQL, "DB1"),
		buildMemArbitratorDigestID(explicitDBSQL, "db1"))

	require.NotEqual(t,
		buildMemArbitratorDigestID(normalizedSQL, "db1"),
		buildMemArbitratorDigestID(normalizedSQL, "db2"))
	require.Equal(t, memory.InvalidDigestID, buildMemArbitratorDigestID("", "db1"))
}

func TestAttachStatsCollectorForInternalSession(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	se, err := CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer se.Close()
	require.Nil(t, se.statsCollector)
	restore := se.AttachStatsCollectorForInternalSession()
	require.NotNil(t, se.statsCollector)
	statsCollector, idxUsageCollector := se.statsCollector, se.idxUsageCollector
	restoreNested := se.AttachStatsCollectorForInternalSession()
	restoreNested()
	require.Same(t, statsCollector, se.statsCollector)
	require.Equal(t, idxUsageCollector, se.idxUsageCollector)
	restore()
	require.Nil(t, se.statsCollector)
	require.Nil(t, se.idxUsageCollector)
	// A session without an attached domain has no collectors to restore.
	(&session{}).AttachStatsCollectorForInternalSession()()
}

func TestAdvisoryLockWithoutProcessInfo(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer func() {
		se.Close()
		require.Zero(t, se.advisoryLockOwnerID.Load())
	}()
	require.Nil(t, se.ShowProcess())
	lockName := t.Name()
	require.Zero(t, se.IsUsedAdvisoryLock(lockName))
	require.NoError(t, se.GetAdvisoryLock(lockName, 1))
	ownerID := se.IsUsedAdvisoryLock(lockName)
	require.NotZero(t, ownerID)

	// Executing SQL must not change the owner of later locks on this session.
	se.SetConnectionID(12345)
	se.SetProcessInfo("select 1", time.Now(), mysql.ComQuery, 0)
	require.NoError(t, se.GetAdvisoryLock(lockName+"-second", 1))
	require.Equal(t, ownerID, se.IsUsedAdvisoryLock(lockName+"-second"))
	require.True(t, se.ReleaseAdvisoryLock(lockName))
	require.True(t, se.ReleaseAdvisoryLock(lockName+"-second"))
	require.Zero(t, se.IsUsedAdvisoryLock(lockName))
}

func TestAdvisoryLockUsesProcessInfoOwner(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	const connID uint64 = 12345
	se.SetConnectionID(connID)
	se.SetProcessInfo("select 1", time.Now(), mysql.ComQuery, 0)
	require.NoError(t, se.GetAdvisoryLock(t.Name(), 1))
	require.Equal(t, connID, se.IsUsedAdvisoryLock(t.Name()))
	require.True(t, se.ReleaseAdvisoryLock(t.Name()))
}

func TestAdvisoryLockSetupFailureReleasesSession(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	resource, err := dom.SysSessionPool().Get()
	require.NoError(t, err)
	se := resource.(*session)
	cleaned := false
	clean := func() {
		cleaned = true
		dom.SysSessionPool().Put(resource)
	}
	defer func() {
		if !cleaned {
			se.RollbackTxn(context.Background())
			clean()
		}
	}()

	injectedErr := errors.New("advisory lock SET failed")
	original := variable.GetSysVar(vardef.InnodbLockWaitTimeout)
	override := *original
	override.SetSession = func(vars *variable.SessionVars, value string) error {
		if vars == se.GetSessionVars() {
			return injectedErr
		}
		return original.SetSession(vars, value)
	}
	variable.RegisterSysVar(&override)
	defer variable.RegisterSysVar(original)

	lock := &advisoryLock{session: se, ctx: context.Background(), clean: clean}
	require.ErrorIs(t, lock.GetLock(t.Name(), 1), injectedErr)
	require.True(t, cleaned, "failed lock setup must return the borrowed session")
}
