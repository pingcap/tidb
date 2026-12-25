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

package gcworker

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	tikvutil "github.com/tikv/client-go/v2/util"
	"github.com/tikv/pd/client/clients/gc"
)

func mustExecGCWorkerSQL(t *testing.T, se sessionapi.Session, sql string) {
	t.Helper()
	rs, err := se.Execute(gcContext(), sql)
	require.NoError(t, err, "sql=%s", sql)
	for _, r := range rs {
		if r != nil {
			require.NoError(t, r.Close())
		}
	}
}

func TestCheckPrepareRetriesPendingDeleteRangesUnderGCBarrier(t *testing.T) {
	util.EmulatorGCDisable()
	t.Cleanup(util.EmulatorGCEnable)

	oldWait := txnSafePointSyncWaitTime
	txnSafePointSyncWaitTime = 0
	t.Cleanup(func() { txnSafePointSyncWaitTime = oldWait })

	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	se := createSession(s.store)
	defer se.Close()
	mustExecGCWorkerSQL(t, se, "use test")
	mustExecGCWorkerSQL(t, se, "create table t_barrier_old(a int)")
	mustExecGCWorkerSQL(t, se, "create table t_barrier_new(a int)")

	// Drop t_barrier_old before advancing safePoint to SP1.
	mustExecGCWorkerSQL(t, se, "drop table t_barrier_old")

	// Round 1: run a full leaderTick -> runGCJob at SP1 while TiKV UnsafeDestroyRange
	// fails transiently, so PD broadcasts GCSafePoint == SP1 while t_barrier_old stays
	// pending in mysql.gc_delete_range.
	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		return nil, fmt.Errorf("injected transient tikv error")
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	s.oracle.AddOffset(30 * time.Minute)
	s.gcWorker.lastFinish = time.Now().Add(-gcWaitTime)
	require.NoError(t, s.gcWorker.leaderTick(gcContext()))
	require.True(t, s.gcWorker.gcIsRunning)
	select {
	case err := <-s.gcWorker.done:
		require.NoError(t, err)
		s.gcWorker.gcIsRunning = false
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for round 1 GC job")
	}

	keyspaceID := uint32(s.store.GetCodec().GetKeyspaceID())
	gcStatesCli := s.pdClient.GetGCStatesClient(keyspaceID)
	gcState, err := gcStatesCli.GetGCState(context.Background())
	require.NoError(t, err)
	sp1 := gcState.TxnSafePoint
	require.NotZero(t, sp1)
	require.Equal(t, sp1, gcState.GCSafePoint)

	pending, err := util.LoadDeleteRanges(gcContext(), se, sp1)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	oldDropJobID := pending[0].JobID

	// Place a GC barrier at SP1 so advanceTxnSafePoint holds steady (returns 0),
	// and drop t_barrier_new AFTER SP1 (so its delete-range ts >= SP1).
	_, err = gcStatesCli.SetGCBarrier(context.Background(), "barrier-delrange-retry", sp1, gc.TTLNeverExpire)
	require.NoError(t, err)
	mustExecGCWorkerSQL(t, se, "drop table t_barrier_new")

	// Simulate GC leader failover: a brand-new GCWorker instance with zero in-memory
	// retry state takes over leadership while the GC barrier still holds safePoint at SP1.
	failoverWorker := newTestGCWorker(t, s.store, s.pdClient)
	failoverWorker.lastFinish = time.Now().Add(-gcWaitTime)

	// Recover TiKV and drive Round 2 through leaderTick -> runGCJob at the same SP1
	// (where GCSafePoint == SP1 already): t_barrier_old is cleaned up while
	// t_barrier_new (ts >= sp1) remains untouched in mysql.gc_delete_range.
	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	s.oracle.AddOffset(30 * time.Minute)
	require.NoError(t, failoverWorker.leaderTick(gcContext()))
	require.True(t, failoverWorker.gcIsRunning)
	select {
	case err := <-failoverWorker.done:
		require.NoError(t, err)
		failoverWorker.gcIsRunning = false
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for round 2 stalled-safe-point GC job")
	}

	gcStateAfterRetry, err := gcStatesCli.GetGCState(context.Background())
	require.NoError(t, err)
	require.Equal(t, sp1, gcStateAfterRetry.TxnSafePoint)
	require.Equal(t, sp1, gcStateAfterRetry.GCSafePoint)

	pendingBelowSP1, err := util.LoadDeleteRanges(gcContext(), se, sp1)
	require.NoError(t, err)
	require.Empty(t, pendingBelowSP1)

	futureTS := s.mustAllocTs(t) + 1000
	pendingAll, err := util.LoadDeleteRanges(gcContext(), se, futureTS)
	require.NoError(t, err)
	require.Len(t, pendingAll, 1, "newer range dropped after SP1 cutoff must not be processed early")
	require.NotEqual(t, oldDropJobID, pendingAll[0].JobID)

	// Next prepare under the same barrier must skip GC because no pending ranges remain < sp1.
	s.oracle.AddOffset(30 * time.Minute)
	ok, nextSP, err := failoverWorker.prepare(gcContext())
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, nextSP)

	// Enlarging tikv_gc_life_time makes target < PD's TxnSafePoint
	// (ErrDecreasingTxnSafePoint). With t_barrier_new still pending below a new
	// safe point SP2 (carrying non-zero logical TSO bits), prepare must read PD's
	// authoritative TxnSafePoint rather than truncated SQL tikv_gc_safe_point.
	sp2 := (s.mustAllocTs(t) + 1000) | 7
	_, err = gcStatesCli.DeleteGCBarrier(context.Background(), "barrier-delrange-retry")
	require.NoError(t, err)
	_, err = s.pdClient.GetGCInternalController(keyspaceID).AdvanceTxnSafePoint(gcContext(), sp2)
	require.NoError(t, err)
	require.NoError(t, failoverWorker.saveDuration(gcLifeTimeKey, 24*time.Hour))
	s.oracle.AddOffset(30 * time.Minute)
	ok, decRetrySP, err := failoverWorker.prepare(gcContext())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, sp2, decRetrySP, "must preserve exact PD TxnSafePoint logical bits on ErrDecreasingTxnSafePoint")
	require.NoError(t, failoverWorker.deleteRanges(gcContext(), decRetrySP, gcConcurrency{v: 1}))

	pendingAfterSP2, err := util.LoadDeleteRanges(gcContext(), se, decRetrySP)
	require.NoError(t, err)
	require.Empty(t, pendingAfterSP2)
}

func TestCheckPrepareReplacementLeaderPersistsSQLSafePointBeforeRetry(t *testing.T) {
	util.EmulatorGCDisable()
	t.Cleanup(util.EmulatorGCEnable)

	oldWait := txnSafePointSyncWaitTime
	txnSafePointSyncWaitTime = 0
	t.Cleanup(func() { txnSafePointSyncWaitTime = oldWait })

	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	ctx := gcContext()
	se := createSession(s.store)
	defer se.Close()
	mustExecGCWorkerSQL(t, se, "use test")
	mustExecGCWorkerSQL(t, se, "create table t_failover_sync(a int)")

	// Record an older SQL safe point (SP0) before dropping the table.
	oldSQLSafePointTime, err := s.gcWorker.getOracleTime()
	require.NoError(t, err)
	oldSQLSafePointTime = oldSQLSafePointTime.Truncate(time.Millisecond)
	s.oracle.AddOffset(time.Minute)
	oldSnapTS := s.mustAllocTs(t)
	s.oracle.AddOffset(time.Minute)
	mustExecGCWorkerSQL(t, se, "drop table t_failover_sync")

	// Advance oracle so SP1 is strictly after the drop, then simulate the original
	// GC leader advancing PD's TxnSafePoint to SP1 and exiting before persisting
	// tikv_gc_safe_point in mysql.tidb.
	s.oracle.AddOffset(20 * time.Minute)
	now, err := s.gcWorker.getOracleTime()
	require.NoError(t, err)
	sp1Time := now.Add(-gcDefaultLifeTime).Truncate(time.Millisecond)
	sp1 := oracle.GoTimeToTS(sp1Time)
	require.Greater(t, sp1, oldSnapTS)

	keyspaceID := uint32(s.store.GetCodec().GetKeyspaceID())
	_, err = s.pdClient.GetGCInternalController(keyspaceID).AdvanceTxnSafePoint(ctx, sp1)
	require.NoError(t, err)
	_, err = s.pdClient.GetGCStatesClient(keyspaceID).SetGCBarrier(ctx, "barrier-failover-sync", sp1, gc.TTLNeverExpire)
	require.NoError(t, err)

	oldLastRun := now.Add(-30 * time.Minute).Truncate(time.Millisecond)
	require.NoError(t, s.gcWorker.saveTime(gcSafePointKey, oldSQLSafePointTime))
	require.NoError(t, s.gcWorker.saveTime(gcLastRunTimeKey, oldLastRun))

	// Before takeover, SQL still allows a snapshot older than SP1 because
	// tikv_gc_safe_point is still at SP0.
	preCheckSe := createSession(s.store)
	_, err = preCheckSe.Execute(ctx, fmt.Sprintf("set @@tidb_snapshot = '%d'", oldSnapTS))
	preCheckSe.Close()
	require.NoError(t, err)

	// Replacement GC leader takes over with no in-memory state. Verify that by the
	// time UnsafeDestroyRange executes, tikv_gc_safe_point is already persisted to SP1.
	failoverWorker := newTestGCWorker(t, s.store, s.pdClient)
	failoverWorker.lastFinish = time.Now().Add(-gcWaitTime)

	var (
		destroyMu          sync.Mutex
		destroyCalls       int
		sqlSafePointAtCall *time.Time
		loadErrAtCall      error
	)
	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		sp, loadErr := failoverWorker.loadTime(gcSafePointKey)
		destroyMu.Lock()
		destroyCalls++
		if sqlSafePointAtCall == nil {
			sqlSafePointAtCall = sp
			loadErrAtCall = loadErr
		}
		destroyMu.Unlock()
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	require.NoError(t, failoverWorker.leaderTick(ctx))
	require.True(t, failoverWorker.gcIsRunning)
	select {
	case err := <-failoverWorker.done:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for replacement GC job")
	}

	destroyMu.Lock()
	require.Positive(t, destroyCalls)
	require.NoError(t, loadErrAtCall)
	require.NotNil(t, sqlSafePointAtCall)
	require.Equal(t, sp1, oracle.GoTimeToTS(*sqlSafePointAtCall), "tikv_gc_safe_point must be persisted before range cleanup starts")
	destroyMu.Unlock()

	pending, err := util.LoadDeleteRanges(ctx, se, sp1)
	require.NoError(t, err)
	require.Empty(t, pending)

	// A new SQL session attempting to set a snapshot older than SP1 must be rejected
	// with ErrSnapshotTooOld (error 8055).
	postCheckSe := createSession(s.store)
	defer postCheckSe.Close()
	_, err = postCheckSe.Execute(ctx, fmt.Sprintf("set @@tidb_snapshot = '%d'", oldSnapTS))
	require.Error(t, err)
	require.True(t, variable.ErrSnapshotTooOld.Equal(err), "expected ErrSnapshotTooOld (8055), got: %v", err)
}

func TestCheckPrepareReplacementLeaderAbortsRetryWhenSQLSafePointPersistFails(t *testing.T) {
	util.EmulatorGCDisable()
	t.Cleanup(util.EmulatorGCEnable)

	oldWait := txnSafePointSyncWaitTime
	txnSafePointSyncWaitTime = 0
	t.Cleanup(func() { txnSafePointSyncWaitTime = oldWait })

	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	ctx := gcContext()
	se := createSession(s.store)
	defer se.Close()
	mustExecGCWorkerSQL(t, se, "use test")
	mustExecGCWorkerSQL(t, se, "create table t_failover_err(a int)")

	oldSQLSafePointTime, err := s.gcWorker.getOracleTime()
	require.NoError(t, err)
	oldSQLSafePointTime = oldSQLSafePointTime.Truncate(time.Millisecond)
	s.oracle.AddOffset(time.Minute)
	oldSnapTS := s.mustAllocTs(t)
	s.oracle.AddOffset(time.Minute)
	mustExecGCWorkerSQL(t, se, "drop table t_failover_err")

	s.oracle.AddOffset(20 * time.Minute)
	now, err := s.gcWorker.getOracleTime()
	require.NoError(t, err)
	sp1Time := now.Add(-gcDefaultLifeTime).Truncate(time.Millisecond)
	sp1 := oracle.GoTimeToTS(sp1Time)

	keyspaceID := uint32(s.store.GetCodec().GetKeyspaceID())
	_, err = s.pdClient.GetGCInternalController(keyspaceID).AdvanceTxnSafePoint(ctx, sp1)
	require.NoError(t, err)
	_, err = s.pdClient.GetGCStatesClient(keyspaceID).SetGCBarrier(ctx, "barrier-failover-err", sp1, gc.TTLNeverExpire)
	require.NoError(t, err)

	oldLastRun := now.Add(-30 * time.Minute).Truncate(time.Millisecond)
	require.NoError(t, s.gcWorker.saveTime(gcSafePointKey, oldSQLSafePointTime))
	require.NoError(t, s.gcWorker.saveTime(gcLastRunTimeKey, oldLastRun))

	var destroyCalled atomic.Bool
	s.client.unsafeDestroyRangeHandler = func(_ string, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
		destroyCalled.Store(true)
		return &tikvrpc.Response{Resp: &kvrpcpb.UnsafeDestroyRangeResponse{}}, nil
	}
	t.Cleanup(func() { s.client.unsafeDestroyRangeHandler = nil })

	// Inject a write failure specifically when persisting tikv_gc_safe_point.
	var injectedHits atomic.Int32
	failSaveSafePoint := func(_ string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		for _, m := range req.Prewrite().GetMutations() {
			if bytes.Contains(m.GetKey(), []byte(gcSafePointKey)) || bytes.Contains(m.GetValue(), []byte(gcSafePointKey)) {
				injectedHits.Add(1)
				return &tikvrpc.Response{
					Resp: &kvrpcpb.PrewriteResponse{
						Errors: []*kvrpcpb.KeyError{{Abort: "injected tikv_gc_safe_point persistence failure"}},
					},
				}, nil
			}
		}
		return nil, nil
	}
	s.client.prewriteHandler.Store(&failSaveSafePoint)
	t.Cleanup(func() { s.client.prewriteHandler.Store(nil) })

	failoverWorker := newTestGCWorker(t, s.store, s.pdClient)
	failoverWorker.lastFinish = time.Now().Add(-gcWaitTime)

	// Persisting tikv_gc_safe_point fails: leaderTick must return an error and must
	// not launch range cleanup or advance gcLastRunTimeKey.
	err = failoverWorker.leaderTick(ctx)
	require.Error(t, err)
	require.Positive(t, injectedHits.Load(), "expected tikv_gc_safe_point write to be attempted")
	require.False(t, failoverWorker.gcIsRunning)
	require.False(t, destroyCalled.Load(), "range cleanup must not run when persisting tikv_gc_safe_point fails")

	pending, err := util.LoadDeleteRanges(ctx, se, sp1)
	require.NoError(t, err)
	require.NotEmpty(t, pending)

	savedSP, err := failoverWorker.loadTime(gcSafePointKey)
	require.NoError(t, err)
	require.NotNil(t, savedSP)
	require.True(t, savedSP.Equal(oldSQLSafePointTime))

	savedLastRun, err := failoverWorker.loadTime(gcLastRunTimeKey)
	require.NoError(t, err)
	require.NotNil(t, savedLastRun)
	require.True(t, savedLastRun.Equal(oldLastRun), "gcLastRunTimeKey must not advance when persisting tikv_gc_safe_point fails")

	// Once persistence recovers, the next tick immediately retries without waiting
	// for another gcRunInterval, persists tikv_gc_safe_point, and cleans up ranges.
	s.client.prewriteHandler.Store(nil)
	require.NoError(t, failoverWorker.leaderTick(ctx))
	require.True(t, failoverWorker.gcIsRunning)
	select {
	case err := <-failoverWorker.done:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for recovered GC job")
	}

	require.True(t, destroyCalled.Load())
	pending, err = util.LoadDeleteRanges(ctx, se, sp1)
	require.NoError(t, err)
	require.Empty(t, pending)

	checkSe := createSession(s.store)
	defer checkSe.Close()
	_, err = checkSe.Execute(ctx, fmt.Sprintf("set @@tidb_snapshot = '%d'", oldSnapTS))
	require.Error(t, err)
	require.True(t, variable.ErrSnapshotTooOld.Equal(err), "expected ErrSnapshotTooOld (8055), got: %v", err)

	// Normal-advance path must also avoid advancing gcLastRunTimeKey when persisting
	// tikv_gc_safe_point fails, so the next tick retries promptly once writes recover.
	_, err = s.pdClient.GetGCStatesClient(keyspaceID).DeleteGCBarrier(ctx, "barrier-failover-err")
	require.NoError(t, err)
	s.oracle.AddOffset(30 * time.Minute)
	lastRunBeforeNormalErr, err := failoverWorker.loadTime(gcLastRunTimeKey)
	require.NoError(t, err)
	require.NotNil(t, lastRunBeforeNormalErr)
	injectedHits.Store(0)
	s.client.prewriteHandler.Store(&failSaveSafePoint)
	ok, sp, err := failoverWorker.prepare(ctx)
	require.Error(t, err)
	require.False(t, ok)
	require.Zero(t, sp)
	require.Positive(t, injectedHits.Load())
	lastRunAfterNormalErr, err := failoverWorker.loadTime(gcLastRunTimeKey)
	require.NoError(t, err)
	require.NotNil(t, lastRunAfterNormalErr)
	require.True(t, lastRunAfterNormalErr.Equal(*lastRunBeforeNormalErr), "gcLastRunTimeKey must not advance when normal-path tikv_gc_safe_point persistence fails")
	s.client.prewriteHandler.Store(nil)
}

func TestSaveTimeIfNewerNeverRegressesSQLSafePoint(t *testing.T) {
	s := createGCWorkerSuite(t, withSchemaLease(220*time.Minute))
	ctx := gcContext()
	se := createSession(s.store)
	defer se.Close()

	baseTime, err := s.gcWorker.getOracleTime()
	require.NoError(t, err)
	sp0Time := baseTime.Truncate(time.Millisecond)
	s.oracle.AddOffset(2 * time.Minute)
	spATime := sp0Time.Add(2 * time.Minute)
	s.oracle.AddOffset(2 * time.Minute)
	midSnapTS := s.mustAllocTs(t)
	s.oracle.AddOffset(2 * time.Minute)
	spBTime := spATime.Add(4 * time.Minute)
	spA := oracle.GoTimeToTS(spATime)
	spB := oracle.GoTimeToTS(spBTime)
	require.Less(t, spA, midSnapTS)
	require.Less(t, midSnapTS, spB)

	assertMidSnapshotRejected := func() {
		checkSe := createSession(s.store)
		defer checkSe.Close()
		_, execErr := checkSe.Execute(ctx, fmt.Sprintf("set @@tidb_snapshot = '%d'", midSnapTS))
		require.Error(t, execErr)
		require.True(t, variable.ErrSnapshotTooOld.Equal(execErr), "expected ErrSnapshotTooOld (8055), got: %v", execErr)
	}

	oldWorker := newTestGCWorker(t, s.store, s.pdClient)
	newWorker := newTestGCWorker(t, s.store, s.pdClient)

	// Subcase 1: Existing row at SP0. Old worker starts saveTimeIfNewer(SP_A) and
	// pauses at CmdPrewrite while new leader concurrently advances to SP_B.
	// Pessimistic row locking serializes both writes so SQL ends at SP_B and never
	// regresses to SP_A.
	require.NoError(t, oldWorker.saveTime(gcSafePointKey, sp0Time))

	spAVal := []byte(spATime.Format(tikvutil.GCTimeFormat))
	pausedOld := make(chan struct{})
	releaseOld := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseOld) }) }
	var pausedOnce atomic.Bool
	var h handler = func(_ string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if prewrite, ok := req.Req.(*kvrpcpb.PrewriteRequest); ok {
			for _, m := range prewrite.Mutations {
				if bytes.Contains(m.Value, spAVal) && pausedOnce.CompareAndSwap(false, true) {
					close(pausedOld)
					<-releaseOld
				}
			}
		}
		return nil, nil
	}
	s.client.prewriteHandler.Store(&h)
	t.Cleanup(func() { s.client.prewriteHandler.Store(nil) })

	writeCtx, cancelWrites := context.WithCancel(ctx)
	var writers sync.WaitGroup
	// Stop and join every writer even if the test fails early, so the
	// suite cleanup does not close the store while a writer still uses it.
	t.Cleanup(func() {
		cancelWrites()
		release()
		joined := make(chan struct{})
		go func() {
			writers.Wait()
			close(joined)
		}()
		select {
		case <-joined:
		case <-time.After(30 * time.Second):
			t.Error("timed out waiting for saveTimeIfNewer writers to exit")
		}
	})
	oldDone := make(chan error, 1)
	writers.Go(func() {
		oldDone <- oldWorker.saveTimeIfNewer(writeCtx, gcSafePointKey, spATime)
	})

	select {
	case <-pausedOld:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for old worker prewrite pause")
	}

	newDone := make(chan error, 1)
	writers.Go(func() {
		newDone <- newWorker.saveTimeIfNewer(writeCtx, gcSafePointKey, spBTime)
	})

	// Give newWorker time to contend on the locked mysql.tidb row before releasing oldWorker.
	time.Sleep(50 * time.Millisecond)
	release()

	for _, done := range []chan error{oldDone, newDone} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for concurrent saveTimeIfNewer")
		}
	}
	s.client.prewriteHandler.Store(nil)

	savedSP, err := newWorker.loadTime(gcSafePointKey)
	require.NoError(t, err)
	require.NotNil(t, savedSP)
	require.True(t, savedSP.Equal(spBTime), "expected SQL safe point %v, got %v", spBTime, *savedSP)
	assertMidSnapshotRejected()

	// Subcase 2: New leader has already committed SP_B; a delayed old worker
	// resuming with lower SP_A must keep SP_B intact and midSnapTS must stay rejected.
	require.NoError(t, oldWorker.saveTimeIfNewer(ctx, gcSafePointKey, spATime))
	savedSP, err = newWorker.loadTime(gcSafePointKey)
	require.NoError(t, err)
	require.NotNil(t, savedSP)
	require.True(t, savedSP.Equal(spBTime), "delayed older worker must not regress SQL safe point from %v to %v", spBTime, *savedSP)
	assertMidSnapshotRejected()

	// Subcase 3: Missing row initially. Two workers concurrently insert SP_A and SP_B
	// via saveTimeIfNewer; plain INSERT + ErrKeyExists retry ensures final SQL safe
	// point is strictly SP_B regardless of goroutine scheduling order.
	for range 5 {
		mustExecGCWorkerSQL(t, se, fmt.Sprintf("delete from mysql.tidb where variable_name = '%s'", gcSafePointKey))
		start := make(chan struct{})
		errA := make(chan error, 1)
		errB := make(chan error, 1)
		writers.Go(func() {
			<-start
			errA <- oldWorker.saveTimeIfNewer(writeCtx, gcSafePointKey, spATime)
		})
		writers.Go(func() {
			<-start
			errB <- newWorker.saveTimeIfNewer(writeCtx, gcSafePointKey, spBTime)
		})
		close(start)
		require.NoError(t, <-errA)
		require.NoError(t, <-errB)

		savedSP, err = newWorker.loadTime(gcSafePointKey)
		require.NoError(t, err)
		require.NotNil(t, savedSP)
		require.True(t, savedSP.Equal(spBTime), "concurrent empty-row insert regressed SQL safe point to %v", *savedSP)
		assertMidSnapshotRejected()
	}

	// Subcase 4: Corrupted / unparsable non-empty row must be overwritten so GC
	// self-heals instead of stalling forever, while monotonic protection stays active afterward.
	require.NoError(t, oldWorker.saveValueToSysTable(gcSafePointKey, "not-a-valid-gc-time"))
	require.NoError(t, newWorker.saveTimeIfNewer(ctx, gcSafePointKey, spBTime))
	savedSP, err = newWorker.loadTime(gcSafePointKey)
	require.NoError(t, err)
	require.NotNil(t, savedSP)
	require.True(t, savedSP.Equal(spBTime), "unparsable stored value must be overwritten with %v, got %v", spBTime, *savedSP)
	require.NoError(t, oldWorker.saveTimeIfNewer(ctx, gcSafePointKey, spATime))
	savedSP, err = newWorker.loadTime(gcSafePointKey)
	require.NoError(t, err)
	require.NotNil(t, savedSP)
	require.True(t, savedSP.Equal(spBTime), "monotonic guard must still hold after self-healing unparsable value")
	assertMidSnapshotRejected()
}
