// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issyncer

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/schemaver"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/infoschema/isvalidator"
	"github.com/pingcap/tidb/pkg/infoschema/validatorapi"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

type priorityTestSchemaVerSyncer struct {
	schemaver.Syncer
	doneCh       chan struct{}
	globalCh     chan clientv3.WatchResponse
	restartCount atomic.Int32
	onRestart    func()
}

func (s *priorityTestSchemaVerSyncer) Done() <-chan struct{} {
	return s.doneCh
}

func (s *priorityTestSchemaVerSyncer) GlobalVersionCh() clientv3.WatchChan {
	return s.globalCh
}

func (s *priorityTestSchemaVerSyncer) Restart(ctx context.Context) error {
	s.restartCount.Add(1)
	if s.onRestart != nil {
		s.onRestart()
	}
	if err := s.Syncer.Restart(ctx); err != nil {
		return err
	}
	s.doneCh = make(chan struct{})
	return nil
}

func newTestEmptyMDLSessionPool(t *testing.T) util.DestroyableSessionPool {
	t.Helper()
	se := &mdlTestSession{rows: &sqlexec.SimpleRecordSet{}}
	pool := util.NewSessionPool(1, func() (pools.Resource, error) { return se, nil }, nil, nil, nil)
	t.Cleanup(pool.Close)
	return pool
}

func bumpTestTableSchemaVersion(t *testing.T, store kv.Storage, dbID, tblID int64) int64 {
	t.Helper()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnAdmin)
	var ver int64
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		var err error
		ver, err = m.GenSchemaVersion()
		if err != nil {
			return err
		}
		return m.SetSchemaDiff(&model.SchemaDiff{
			Version:  ver,
			Type:     model.ActionAddIndex,
			SchemaID: dbID,
			TableID:  tblID,
		})
	}))
	return ver
}

func seedTestDBAndTable(t *testing.T, store kv.Storage, dbID, tblID int64) int64 {
	t.Helper()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnAdmin)
	var ver int64
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: dbID, Name: ast.NewCIStr("testdb"), State: model.StatePublic}))
		require.NoError(t, m.CreateTableOrView(dbID, &model.TableInfo{ID: tblID, Name: ast.NewCIStr("cycle"), State: model.StatePublic}))
		var err error
		ver, err = m.GenSchemaVersion()
		if err != nil {
			return err
		}
		return m.SetSchemaDiff(&model.SchemaDiff{
			Version:  ver,
			Type:     model.ActionCreateTable,
			SchemaID: dbID,
			TableID:  tblID,
		})
	}))
	return ver
}

func TestMDLMembershipExpiryAndRecoveryInterleavings(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}
	integration.BeforeTestExternal(t)

	origMDL := vardef.IsMDLEnabled()
	t.Cleanup(func() { vardef.SetEnableMDL(origMDL) })
	vardef.SetEnableMDL(true)

	t.Run("reload beats serverinfo restart after lease expiry (#75137)", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
		defer cluster.Terminate(t)
		client := cluster.RandClient()

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		const dbID, tblID = int64(1), int64(100)
		staleVer := seedTestDBAndTable(t, store, dbID, tblID)

		svrInfoSyncer := serverinfo.NewCrossKSSyncer("isolated-tidb", func() uint64 { return 1 }, client, nil, "tenant")
		require.NoError(t, svrInfoSyncer.NewSessionAndStoreServerInfo(ctx))
		defer svrInfoSyncer.RevokeSession()

		schemaVerSyncer := schemaver.NewEtcdSyncer(client, "isolated-tidb")
		require.NoError(t, schemaVerSyncer.Init(ctx))
		defer schemaVerSyncer.Close()

		validator := isvalidator.New(45 * time.Second)
		cache := infoschema.NewCache(store, 16)
		syncer := New(store, cache, 45*time.Second, newTestEmptyMDLSessionPool(t), validator, nil)
		syncer.SetMinJobIDRefresher(systable.NewMinJobIDRefresher(nil))
		syncer.InitRequiredFields(
			func() sessmgr.InfoSchemaCoordinator { return nil },
			schemaVerSyncer,
			svrInfoSyncer,
			nil,
			nil,
		)
		require.NoError(t, syncer.Reload())
		require.Equal(t, staleVer, syncer.InfoSchema().SchemaMetaVersion())

		// Simulate server-info lease expiring in etcd while the node is partitioned,
		// so DDL advances ADD INDEX through multiple schema versions without waiting for it.
		svrInfoSyncer.RevokeSession()
		curLease, _, enforced := svrInfoSyncer.CurrentMembership()
		require.True(t, enforced)
		require.Zero(t, curLease)

		bumpTestTableSchemaVersion(t, store, dbID, tblID)
		bumpTestTableSchemaVersion(t, store, dbID, tblID)
		latestVer := bumpTestTableSchemaVersion(t, store, dbID, tblID)
		require.Greater(t, latestVer, staleVer)

		// Network heals: Reload() runs BEFORE ServerInfoSyncLoop finishes restarting.
		require.NoError(t, syncer.Reload())
		require.Equal(t, latestVer, syncer.InfoSchema().SchemaMetaVersion())

		commitTS := oracle.GoTimeToTS(time.Now())
		// Stale transaction from staleVer must NOT pass under MDL (would corrupt index in #75137).
		_, res := validator.Check(commitTS, staleVer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultUnknown, res)

		// Full load Reset() while server-info is still down must not allow stale commits.
		validator.Reset()
		require.NoError(t, syncer.Reload())
		_, res = validator.Check(commitTS, staleVer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultUnknown, res)

		// Start both SyncLoop and ServerInfoSyncLoop so recovery runs asynchronously.
		loopCtx, cancelLoops := context.WithCancel(ctx)
		syncLoopDone := make(chan struct{})
		go func() {
			defer close(syncLoopDone)
			syncer.SyncLoop(loopCtx)
		}()
		exitCh, svrLoopDone := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(svrLoopDone)
			svrInfoSyncer.ServerInfoSyncLoop(loopCtx, nil, exitCh)
		}()
		defer func() {
			close(exitCh)
			cancelLoops()
			<-svrLoopDone
			<-syncLoopDone
		}()

		// Wait until SyncLoop reloads under the replacement lease and advances the fence.
		require.Eventually(t, func() bool {
			id, validUntil, _ := svrInfoSyncer.CurrentMembership()
			if id == 0 || time.Now().After(validUntil) {
				return false
			}
			_, r := validator.Check(oracle.GoTimeToTS(time.Now()), latestVer, []int64{tblID}, false)
			return r == validatorapi.ResultSucc
		}, 5*time.Second, 20*time.Millisecond)

		allInfo, err := svrInfoSyncer.GetAllServerInfo(ctx)
		require.NoError(t, err)
		require.Contains(t, allInfo, "isolated-tidb")

		// After recovery, the stale-schema txn must fail with ResultFail (ErrInfoSchemaChanged),
		// even if another full-load Reset() happens afterwards.
		validator.Reset()
		require.NoError(t, syncer.Reload())
		commitTS = oracle.GoTimeToTS(time.Now())
		_, res = validator.Check(commitTS, staleVer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultFail, res)

		// Transactions started on the reloaded post-recovery schema succeed.
		_, res = validator.Check(commitTS, latestVer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultSucc, res)
	})

	t.Run("two-session split: schemaVerSyncer recovers while serverinfo is still down", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
		defer cluster.Terminate(t)
		client := cluster.RandClient()

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		const dbID, tblID = int64(1), int64(101)
		seedTestDBAndTable(t, store, dbID, tblID)

		svrInfoSyncer := serverinfo.NewCrossKSSyncer("split-session-tidb", func() uint64 { return 1 }, client, nil, "tenant")
		require.NoError(t, svrInfoSyncer.NewSessionAndStoreServerInfo(ctx))
		defer svrInfoSyncer.RevokeSession()

		schemaVerSyncer := schemaver.NewEtcdSyncer(client, "split-session-tidb")
		require.NoError(t, schemaVerSyncer.Init(ctx))
		defer schemaVerSyncer.Close()

		validator := isvalidator.New(45 * time.Second)
		cache := infoschema.NewCache(store, 16)
		syncer := New(store, cache, 45*time.Second, newTestEmptyMDLSessionPool(t), validator, nil)
		syncer.SetMinJobIDRefresher(systable.NewMinJobIDRefresher(nil))
		syncer.InitRequiredFields(
			func() sessmgr.InfoSchemaCoordinator { return nil },
			schemaVerSyncer,
			svrInfoSyncer,
			nil,
			nil,
		)
		require.NoError(t, syncer.Reload())

		// Both sessions lose their leases.
		validator.Stop()
		svrInfoSyncer.RevokeSession()
		require.False(t, validator.IsStarted())

		// DDL advances to verAfterSchemaSyncer; schemaVerSyncer recovers first.
		verAfterSchemaSyncer := bumpTestTableSchemaVersion(t, store, dbID, tblID)
		require.False(t, syncer.mustReloadAndRestart(ctx))
		require.Equal(t, verAfterSchemaSyncer, syncer.InfoSchema().SchemaMetaVersion())

		// Even though schemaVerSyncer resumed validator, Check() must STILL fail closed
		// because /tidb/server/info is still absent (curLease == 0).
		commitTS := oracle.GoTimeToTS(time.Now())
		_, res := validator.Check(commitTS, verAfterSchemaSyncer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultUnknown, res)

		// DDL advances again to verAfterServerInfo while /tidb/server/info is still absent.
		verAfterServerInfo := bumpTestTableSchemaVersion(t, store, dbID, tblID)

		// Now start SyncLoop and ServerInfoSyncLoop so serverinfo re-registers and reloads.
		loopCtx, cancelLoops := context.WithCancel(ctx)
		syncLoopDone := make(chan struct{})
		go func() {
			defer close(syncLoopDone)
			syncer.SyncLoop(loopCtx)
		}()
		exitCh, svrLoopDone := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(svrLoopDone)
			svrInfoSyncer.ServerInfoSyncLoop(loopCtx, nil, exitCh)
		}()
		defer func() {
			close(exitCh)
			cancelLoops()
			<-svrLoopDone
			<-syncLoopDone
		}()

		require.Eventually(t, func() bool {
			if syncer.InfoSchema().SchemaMetaVersion() != verAfterServerInfo {
				return false
			}
			_, r := validator.Check(oracle.GoTimeToTS(time.Now()), verAfterServerInfo, []int64{tblID}, false)
			return r == validatorapi.ResultSucc
		}, 5*time.Second, 20*time.Millisecond)

		// A transaction started at verAfterSchemaSyncer (during the serverinfo-absent window)
		// must now be rejected with ResultFail, while verAfterServerInfo succeeds.
		commitTS = oracle.GoTimeToTS(time.Now())
		_, res = validator.Check(commitTS, verAfterSchemaSyncer, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultFail, res)
		_, res = validator.Check(commitTS, verAfterServerInfo, []int64{tblID}, false)
		require.Equal(t, validatorapi.ResultSucc, res)
	})

	t.Run("SyncLoop prioritizes closed schemaVerSyncer.Done over ready GlobalVersionCh", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
		defer cluster.Terminate(t)
		client := cluster.RandClient()

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		const dbID, tblID = int64(1), int64(102)
		v1 := seedTestDBAndTable(t, store, dbID, tblID)

		baseSyncer := schemaver.NewEtcdSyncer(client, "priority-tidb")
		require.NoError(t, baseSyncer.Init(ctx))
		defer baseSyncer.Close()

		doneCh := make(chan struct{})
		globalCh := make(chan clientv3.WatchResponse, 1)
		restartedBeforeGlobalRead := make(chan bool, 1)
		schemaVerSyncer := &priorityTestSchemaVerSyncer{
			Syncer:   baseSyncer,
			doneCh:   doneCh,
			globalCh: globalCh,
			onRestart: func() {
				// GlobalVersionCh must still hold its unread event when Done() runs first.
				restartedBeforeGlobalRead <- (len(globalCh) == 1)
			},
		}

		validator := isvalidator.New(45 * time.Second)
		cache := infoschema.NewCache(store, 16)
		syncer := New(store, cache, 45*time.Second, newTestEmptyMDLSessionPool(t), validator, nil)
		syncer.SetMinJobIDRefresher(systable.NewMinJobIDRefresher(nil))
		syncer.InitRequiredFields(
			func() sessmgr.InfoSchemaCoordinator { return nil },
			schemaVerSyncer,
			nil,
			nil,
			nil,
		)
		require.NoError(t, syncer.Reload())

		// Make both GlobalVersionCh() and Done() ready before SyncLoop runs.
		v2 := bumpTestTableSchemaVersion(t, store, dbID, tblID)
		globalCh <- clientv3.WatchResponse{}
		close(doneCh)

		loopCtx, cancelLoop := context.WithCancel(ctx)
		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			syncer.SyncLoop(loopCtx)
		}()
		defer func() {
			cancelLoop()
			<-loopDone
		}()

		// Verify the very first action taken by SyncLoop was handling Done(), before reading GlobalVersionCh.
		select {
		case firstWasDone := <-restartedBeforeGlobalRead:
			require.True(t, firstWasDone, "SyncLoop must handle closed Done() before draining GlobalVersionCh()")
		case <-time.After(5 * time.Second):
			t.Fatal("expected SyncLoop to call schemaVerSyncer.Restart")
		}

		require.Eventually(t, func() bool {
			if !validator.IsStarted() || syncer.InfoSchema().SchemaMetaVersion() < v2 {
				return false
			}
			_, res := validator.Check(oracle.GoTimeToTS(time.Now()), v1, []int64{tblID}, false)
			return res == validatorapi.ResultFail
		}, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("MDL-disabled simultaneous session expiry does not deadlock UpdateSelfVersion", func(t *testing.T) {
		if kerneltype.IsNextGen() {
			t.Skip("MDL is permanently enabled in nextgen")
		}
		vardef.SetEnableMDL(false)
		defer vardef.SetEnableMDL(true)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
		defer cluster.Terminate(t)
		client := cluster.RandClient()

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		const dbID, tblID = int64(1), int64(103)
		seedTestDBAndTable(t, store, dbID, tblID)

		svrInfoSyncer := serverinfo.NewCrossKSSyncer("mdl-off-tidb", func() uint64 { return 1 }, client, nil, "tenant")
		require.NoError(t, svrInfoSyncer.NewSessionAndStoreServerInfo(ctx))
		defer svrInfoSyncer.RevokeSession()

		schemaVerSyncer := schemaver.NewEtcdSyncer(client, "mdl-off-tidb")
		require.NoError(t, schemaVerSyncer.Init(ctx))
		defer schemaVerSyncer.Close()

		validator := isvalidator.New(45 * time.Second)
		cache := infoschema.NewCache(store, 16)
		syncer := New(store, cache, 45*time.Second, newTestEmptyMDLSessionPool(t), validator, nil)
		syncer.SetMinJobIDRefresher(systable.NewMinJobIDRefresher(nil))
		syncer.InitRequiredFields(
			func() sessmgr.InfoSchemaCoordinator { return nil },
			schemaVerSyncer,
			svrInfoSyncer,
			nil,
			nil,
		)
		require.NoError(t, syncer.Reload())

		// Revoke all leases in etcd (both schemaVerSyncer and serverinfo) and bump schema version.
		leases, err := client.Leases(ctx)
		require.NoError(t, err)
		for _, l := range leases.Leases {
			_, err = client.Revoke(ctx, l.ID)
			require.NoError(t, err)
		}
		v2 := bumpTestTableSchemaVersion(t, store, dbID, tblID)

		// Reload with an expired schemaVerSyncer lease when MDL is OFF must return promptly
		// (bounded UpdateSelfVersion timeout) instead of hanging forever on s.m.
		reloadDone := make(chan error, 1)
		go func() {
			reloadDone <- syncer.reload(ctx, false)
		}()
		select {
		case err := <-reloadDone:
			require.NoError(t, err)
			require.Equal(t, v2, syncer.InfoSchema().SchemaMetaVersion())
		case <-time.After(10 * time.Second):
			t.Fatal("reload hung indefinitely on expired schemaVerSyncer lease with MDL disabled")
		}

		// After schemaVerSyncer recovers via the production handleSchemaSyncerDone path
		// (which resets /tidb/ddl/all_schema_versions/<id> to "0" and clears
		// lastPublishedSchemaVer), the subsequent cache-hit reload must republish v2
		// to etcd so WaitVersionSynced succeeds—even on a second restart when v2 was
		// already published before.
		require.False(t, syncer.handleSchemaSyncerDone(ctx))
		waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
		_, err = schemaVerSyncer.WaitVersionSynced(waitCtx, 0, v2, false)
		waitCancel()
		require.NoError(t, err, "recovery after failed publish must republish self schema version on cache hit")

		// Run handleSchemaSyncerDone a second time when lastPublishedSchemaVer == v2
		// to prove production restart resets lastPublishedSchemaVer before reloading.
		require.False(t, syncer.handleSchemaSyncerDone(ctx))
		waitCtx2, waitCancel2 := context.WithTimeout(ctx, 5*time.Second)
		defer waitCancel2()
		_, err = schemaVerSyncer.WaitVersionSynced(waitCtx2, 0, v2, false)
		require.NoError(t, err, "repeated schema-syncer restart must reset lastPublishedSchemaVer and republish on cache hit")
	})
}
