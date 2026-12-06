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
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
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
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(vars, context.Canceled), context.Canceled)
	vars.SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(handlePendingSQLKillerSignal(vars)))

	// A successful or undetermined commit result takes priority over a timeout signal.
	require.NoError(t, executor.NormalizeStmtCancellationError(vars, nil))
	require.True(t, terror.ErrResultUndetermined.Equal(
		executor.NormalizeStmtCancellationError(vars, terror.ErrResultUndetermined),
	))

	otherErr := errors.New("other error")
	require.ErrorIs(t, executor.NormalizeStmtCancellationError(vars, otherErr), otherErr)

	err := executor.NormalizeStmtCancellationError(vars, context.Canceled)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(vars, context.DeadlineExceeded)
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(vars, fmt.Errorf("request canceled: %w", context.Canceled))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(vars, fmt.Errorf("request deadline exceeded: %w", context.DeadlineExceeded))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(vars, status.Error(codes.Canceled, "canceled"))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
	err = executor.NormalizeStmtCancellationError(vars, status.Error(codes.DeadlineExceeded, "deadline exceeded"))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))

	vars.SQLKiller.Reset()
	vars.SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(handlePendingSQLKillerSignal(vars)))
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(executor.NormalizeStmtCancellationError(vars, context.Canceled)))
}

func TestSetProcessInfoDuringRetry(t *testing.T) {
	se := &session{sessionVars: variable.NewSessionVars(nil)}
	start := time.Unix(1, 0)
	se.SetProcessInfo("commit", start, mysql.ComQuery, 0)

	// Transaction replay can publish different SQL while retaining the outer statement's start time.
	se.sessionVars.RetryInfo.Retrying = true
	se.SetProcessInfo("update t set a = 2", time.Unix(2, 0), mysql.ComQuery, 0)
	require.Equal(t, start, se.ShowProcess().Time)

	se.sessionVars.RetryInfo.Retrying = false
	nextStart := time.Unix(3, 0)
	se.SetProcessInfo("select 1", nextStart, mysql.ComQuery, 0)
	require.Equal(t, nextStart, se.ShowProcess().Time)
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

func TestSlowTxnLogRedactionAndZeroHotPathAllocs(t *testing.T) {
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()

	ctx := context.Background()
	execSQL := func(sql string) {
		t.Helper()
		rss, err := se.Execute(ctx, sql)
		require.NoError(t, err)
		for _, rs := range rss {
			_, err = drainRecordSet(ctx, se, rs, nil)
			require.NoError(t, err)
			require.NoError(t, rs.Close())
		}
	}

	execSQL("use test")
	execSQL("create table t (id bigint primary key, v varchar(32))")
	execSQL("insert into t values (987654321, 'secret_val')")

	encodeSlowTxnEntry := func(entry observer.LoggedEntry) string {
		enc := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
		buf, err := enc.EncodeEntry(entry.Entry, entry.Context)
		require.NoError(t, err)
		return buf.String()
	}

	execSQL("set @@session.tidb_slow_txn_log_threshold = 1")
	defer func() {
		se.GetSessionVars().EnableRedactLog = vardef.Off
	}()

	t.Run("redact ON", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
		defer restore()

		se.GetSessionVars().EnableRedactLog = vardef.On
		execSQL("begin")
		execSQL("select 'top_secret', v from t where id = 987654321")
		time.Sleep(3 * time.Millisecond)
		execSQL("commit")

		entries := logs.FilterMessage("slow transaction").All()
		require.Len(t, entries, 1)
		encoded := encodeSlowTxnEntry(entries[0])
		require.NotContains(t, encoded, "top_secret")
		require.NotContains(t, encoded, "987654321")
		require.Contains(t, encoded, "select ? , `v` from `t` where `id` = ?")
	})

	t.Run("redact MARKER", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
		defer restore()

		se.GetSessionVars().EnableRedactLog = vardef.Marker
		execSQL("begin")
		execSQL("select 'top_secret', v from t where id = 987654321")
		time.Sleep(3 * time.Millisecond)
		execSQL("commit")

		entries := logs.FilterMessage("slow transaction").All()
		require.Len(t, entries, 1)
		encoded := encodeSlowTxnEntry(entries[0])
		require.Contains(t, encoded, "‹top_secret›")
		require.Contains(t, encoded, "‹987654321›")
	})

	t.Run("redact OFF", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
		defer restore()

		se.GetSessionVars().EnableRedactLog = vardef.Off
		execSQL("begin")
		execSQL("select 'top_secret', v from t where id = 987654321")
		time.Sleep(3 * time.Millisecond)
		execSQL("commit")

		entries := logs.FilterMessage("slow transaction").All()
		require.Len(t, entries, 1)
		encoded := encodeSlowTxnEntry(entries[0])
		require.Contains(t, encoded, "select 'top_secret', v from t where id = 987654321")
	})

	t.Run("mid-txn redact mode change preserves per-statement mode", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
		defer restore()

		se.GetSessionVars().EnableRedactLog = vardef.On
		execSQL("begin")
		execSQL("select 'secret_under_on' from t where id = 987654321")
		se.GetSessionVars().EnableRedactLog = vardef.Off
		execSQL("select 'visible_under_off' from t where id = 987654321")
		time.Sleep(3 * time.Millisecond)
		execSQL("commit")

		entries := logs.FilterMessage("slow transaction").All()
		require.Len(t, entries, 1)
		encoded := encodeSlowTxnEntry(entries[0])
		require.NotContains(t, encoded, "secret_under_on")
		require.Contains(t, encoded, "visible_under_off")
	})

	t.Run("sensitive statement never retains plaintext password in events", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})
		defer restore()

		se.GetSessionVars().EnableRedactLog = vardef.Off
		p := parser.New()
		sensitiveNode, err := p.ParseOneStmt("create user 'u_redact_test'@'%' identified by 'PlaintextPwd123!'", "", "")
		require.NoError(t, err)

		mgr := getTxnManager(se).(*txnManager)
		require.NoError(t, mgr.EnterNewTxn(ctx, &sessiontxn.EnterNewTxnRequest{Type: sessiontxn.EnterNewTxnDefault}))
		require.NoError(t, mgr.OnStmtStart(ctx, sensitiveNode))
		for _, ev := range mgr.events {
			require.NotContains(t, ev.event, "PlaintextPwd123!")
		}
		time.Sleep(3 * time.Millisecond)
		se.RollbackTxn(ctx)

		entries := logs.FilterMessage("slow transaction").All()
		require.Len(t, entries, 1)
		encoded := encodeSlowTxnEntry(entries[0])
		require.NotContains(t, encoded, "PlaintextPwd123!")
	})

	t.Run("zero allocations in OnStmtStart on hot path with redact ON", func(t *testing.T) {
		execSQL("set @@session.tidb_slow_txn_log_threshold = 0")
		se.GetSessionVars().EnableRedactLog = vardef.On

		p := parser.New()
		stmtNode, err := p.ParseOneStmt("SELECT c FROM sbtest17 WHERE id=?", "", "")
		require.NoError(t, err)

		mgr := getTxnManager(se).(*txnManager)
		require.NoError(t, mgr.EnterNewTxn(ctx, &sessiontxn.EnterNewTxnRequest{Type: sessiontxn.EnterNewTxnDefault}))
		require.NoError(t, mgr.OnStmtStart(ctx, stmtNode))

		allocs := testing.AllocsPerRun(1000, func() {
			mgr.resetEvents()
			if err := mgr.OnStmtStart(ctx, stmtNode); err != nil {
				t.Fatal(err)
			}
		})
		mgr.OnTxnEnd()
		require.Zero(t, allocs)
	})
}
