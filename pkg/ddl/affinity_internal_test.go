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

package ddl

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
)

type mockStoreWithCodec struct {
	kv.Storage
	codec tikv.Codec
}

func (m *mockStoreWithCodec) GetCodec() tikv.Codec {
	return m.codec
}

type contextAffinityPDClient struct {
	pdhttp.Client
	calls       int
	hasDeadline bool
	deadline    time.Time
}

func (c *contextAffinityPDClient) BatchDeleteAffinityGroups(ctx context.Context, _ []string, _ bool) error {
	c.calls++
	if _, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://pd/affinity-groups", nil); err != nil {
		return err
	}
	c.deadline, c.hasDeadline = ctx.Deadline()
	return ctx.Err()
}

func TestAffinityDeleteWithTimeoutContext(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "active_ctx", true: "cancelled_ctx"}[cancelled], func(t *testing.T) {
			cli := &contextAffinityPDClient{}
			affinity.InitManager(cli)
			t.Cleanup(func() { affinity.InitManager(nil) })
			ctx, cancel := context.WithCancel(context.Background())
			if cancelled {
				cancel()
			} else {
				defer cancel()
			}
			jobCtx := &jobContext{ctx: ctx, store: &mockStoreWithCodec{}}
			tblInfo := &model.TableInfo{
				ID:       10,
				Name:     ast.NewCIStr("t"),
				Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
			}
			err := deleteTableAffinityGroupsWithTimeout(jobCtx, tblInfo, nil)
			if cancelled {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, cli.calls)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, cli.calls)
				require.True(t, cli.hasDeadline)
			}
		})
	}

	t.Run("mixed_cluster_fresh_cleanup_budget_after_topology_lookup", func(t *testing.T) {
		cli := &contextAffinityPDClient{}
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		job := &model.Job{
			Version:    model.JobVersion2,
			ID:         77,
			Type:       model.ActionDropTable,
			TableID:    10,
			BinlogInfo: &model.HistoryInfo{},
		}
		job.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{
			ID:       10,
			Name:     ast.NewCIStr("t"),
			Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
		})
		job.FillFinishedArgs(&model.DropTableArgs{})

		jobCtx := &jobContext{ctx: context.Background(), store: &mockStoreWithCodec{}}
		for _, tc := range []struct {
			topology gcAffinityTopology
			err      error
		}{
			{gcAffinityTopologyAllSupported, nil},
			{gcAffinityTopologyUnknown, nil},
			{gcAffinityTopologyUnknown, context.DeadlineExceeded},
		} {
			cleanupRetiredAffinityGroupsWithCheck(jobCtx, job, func(ctx context.Context) (gcAffinityTopology, error) {
				_, hasDeadline := ctx.Deadline()
				require.True(t, hasDeadline)
				return tc.topology, tc.err
			})
		}
		require.Zero(t, cli.calls, "all-supported or unknown topology must skip post-commit PD delete")

		var capturedTopoCtx context.Context
		start := time.Now()
		cleanupRetiredAffinityGroupsWithCheck(jobCtx, job, func(ctx context.Context) (gcAffinityTopology, error) {
			capturedTopoCtx = ctx
			_, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline)
			time.Sleep(100 * time.Millisecond)
			return gcAffinityTopologyHasIncompatible, nil
		})
		require.ErrorIs(t, capturedTopoCtx.Err(), context.Canceled)
		require.Equal(t, 1, cli.calls)
		require.True(t, cli.hasDeadline)
		require.GreaterOrEqual(t, cli.deadline.Sub(start), affinityCleanupTimeout+80*time.Millisecond,
			"DeleteGroupsWithRetry must receive a fresh cleanup deadline after topology lookup returns")
	})

	t.Run("delete_ids_with_timeout_acquires_pd_gate", func(t *testing.T) {
		cli := &contextAffinityPDClient{}
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		gate := newAffinityPDGate()
		require.NoError(t, gate.lock(context.Background()))

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := deleteAffinityGroupIDsWithTimeout(&jobContext{ctx: ctx, affinityPDGate: gate}, []string{"_tidb_t_10"})
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, cli.calls)

		gate.unlock()
		require.NoError(t, deleteAffinityGroupIDsWithTimeout(&jobContext{ctx: context.Background(), affinityPDGate: gate}, []string{"_tidb_t_10"}))
		require.Equal(t, 1, cli.calls)
		require.True(t, cli.hasDeadline)
	})
}

func TestResolveDropSchemaAffinityGroupsLargeSchema(t *testing.T) {
	const (
		tables     = 1024
		partitions = 256
		totalIDs   = tables * (partitions + 1)
	)
	allDroppedTableIDs := make([]int64, 0, totalIDs)
	expectedGroups := make([]string, 0, tables*partitions)
	seedGroups := make(map[string][]pdhttp.AffinityGroupKeyRange, 64)
	var codec tikv.Codec
	nextID := int64(10000)
	for i := range tables {
		tid := nextID
		nextID++
		allDroppedTableIDs = append(allDroppedTableIDs, tid)
		for j := range partitions {
			pid := nextID
			nextID++
			allDroppedTableIDs = append(allDroppedTableIDs, pid)
			// Seed a representative subset across tables to verify exact
			// namespace-scoped reconstruction without allocating 262k mock ranges.
			if i%64 == 0 && j < 4 {
				gid := GetPartitionAffinityGroupID(codec, tid, pid)
				expectedGroups = append(expectedGroups, gid)
				seedGroups[gid] = []pdhttp.AffinityGroupKeyRange{{StartKey: []byte("a"), EndKey: []byte("b")}}
			}
		}
	}
	// Seed an unrelated live table's group to ensure it is not matched.
	unrelatedGroup := GetTableAffinityGroupID(codec, 99999999)
	seedGroups[unrelatedGroup] = []pdhttp.AffinityGroupKeyRange{{StartKey: []byte("c"), EndKey: []byte("d")}}
	affinity.InitManager(nil)
	t.Cleanup(func() { affinity.InitManager(nil) })
	require.NoError(t, affinity.CreateGroupsIfNotExists(context.Background(), seedGroups))

	for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		job := &model.Job{
			ID:         99999,
			Version:    ver,
			Type:       model.ActionDropSchema,
			SchemaID:   42,
			SchemaName: "db_large_aff",
			State:      model.JobStateDone,
		}
		hasAff := true
		job.FillFinishedArgs(&model.DropSchemaArgs{
			AllDroppedTableIDs: allDroppedTableIDs,
			HasAffinityTables:  &hasAff,
		})

		encoded, err := job.Encode(true)
		require.NoError(t, err)

		var decoded model.Job
		require.NoError(t, decoded.Decode(encoded))
		decodedArgs, err := model.GetFinishedDropSchemaArgs(&decoded)
		require.NoError(t, err)
		require.Len(t, decodedArgs.AllDroppedTableIDs, totalIDs)
		require.NotNil(t, decodedArgs.HasAffinityTables)
		require.True(t, *decodedArgs.HasAffinityTables)

		resolved, err := ResolveRetiredAffinityGroupIDs(context.Background(), codec, &decoded)
		require.NoError(t, err)
		require.ElementsMatch(t, expectedGroups, resolved)
		require.NotContains(t, resolved, unrelatedGroup)

		decoded.State = model.JobStateRunning
		inFlight, err := ResolveRetiredAffinityGroupIDs(context.Background(), codec, &decoded)
		require.NoError(t, err)
		require.Empty(t, inFlight)
	}
}

func TestResolveDropTableAffinityGroupIDs(t *testing.T) {
	const (
		tableID = int64(100)
		part1   = int64(101)
		part2   = int64(102)
	)
	var codec tikv.Codec
	tableLevel := &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	partitionLevel := &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition}
	for _, tp := range []model.ActionType{
		model.ActionDropTable,
		model.ActionDropMaterializedView,
		model.ActionDropMaterializedViewLog,
		model.ActionDropMaterializedViewShadow,
	} {
		for _, tc := range []struct {
			name         string
			affinity     *model.TableAffinityInfo
			partitionIDs []int64
			expected     []string
		}{
			{name: "no_affinity"},
			{name: "table", affinity: tableLevel, expected: []string{GetTableAffinityGroupID(codec, tableID)}},
			{
				name:         "partition",
				affinity:     partitionLevel,
				partitionIDs: []int64{part2, part1},
				expected:     []string{GetPartitionAffinityGroupID(codec, tableID, part1), GetPartitionAffinityGroupID(codec, tableID, part2)},
			},
		} {
			for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
				t.Run(fmt.Sprintf("%s/%s/%s", tp, tc.name, ver), func(t *testing.T) {
					job := &model.Job{ID: 1, Version: ver, Type: tp, TableID: tableID, State: model.JobStateSynced}
					job.FillFinishedArgs(&model.DropTableArgs{OldPartitionIDs: tc.partitionIDs})
					job.BinlogInfo = &model.HistoryInfo{TableInfo: &model.TableInfo{ID: tableID, Affinity: tc.affinity}}
					encoded, err := job.Encode(true)
					require.NoError(t, err)
					var historyJob model.Job
					require.NoError(t, historyJob.Decode(encoded))

					resolved, err := ResolveRetiredAffinityGroupIDs(context.Background(), codec, &historyJob)
					require.NoError(t, err)
					require.Equal(t, tc.expected, resolved)
				})
			}
		}
	}
}

func TestCheckGCAffinityTopology(t *testing.T) {
	ctx := context.Background()

	// A confirmed incompatible serving node returns HasIncompatible regardless of
	// Go map iteration order even when another entry unmarshals as nil.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"corrupt\":null,\"old\":{}}`)")
	for range 32 {
		topo, err := checkGCAffinityTopology(ctx)
		require.NoError(t, err)
		require.Equal(t, gcAffinityTopologyHasIncompatible, topo)
	}

	for _, topoJSON := range []string{
		`{}`,
		`{"br":{"disable_rpc":true},"assumed":{"assumed_keyspace":"SYSTEM"}}`,
		`{"corrupt":null,"n1":{"gc_affinity_groups":true}}`,
	} {
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
			"return(`"+topoJSON+"`)")
		topo, err := checkGCAffinityTopology(ctx)
		require.NoError(t, err)
		require.Equal(t, gcAffinityTopologyUnknown, topo, topoJSON)
	}

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", `return("invalid json")`)
	topo, err := checkGCAffinityTopology(ctx)
	require.Error(t, err)
	require.Equal(t, gcAffinityTopologyUnknown, topo)

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"n1\":{\"gc_affinity_groups\":true},\"n2\":{\"gc_affinity_groups\":true},\"br\":{\"disable_rpc\":true},\"assumed\":{\"assumed_keyspace\":\"SYSTEM\"}}`)")
	topo, err = checkGCAffinityTopology(ctx)
	require.NoError(t, err)
	require.Equal(t, gcAffinityTopologyAllSupported, topo)
}

func TestAffinityApplyInFlightJobRow(t *testing.T) {
	t.Run("flashback cluster skips entire round", func(t *testing.T) {
		prot := newInFlightAffinityProtection()
		require.NoError(t, applyInFlightJobRow(model.ActionFlashbackCluster, "0", "0", prot))
		require.True(t, prot.skipRound)
	})

	t.Run("comma-separated table_ids protect all objects and suppress repair", func(t *testing.T) {
		prot := newInFlightAffinityProtection()
		require.NoError(t, applyInFlightJobRow(model.ActionTruncateTable, "10", "300,301", prot))
		require.False(t, prot.skipRound)
		require.False(t, prot.skipDeletion)
		require.Contains(t, prot.activeTableIDs, int64(300))
		require.Contains(t, prot.activeTableIDs, int64(301))
		require.True(t, prot.isOwnerMutating(expectedGroupOwner{schemaID: 10, tableID: 300}))
		require.True(t, prot.isOwnerMutating(expectedGroupOwner{schemaID: 10, tableID: 301}))
		require.False(t, prot.isOwnerMutating(expectedGroupOwner{schemaID: 10, tableID: 302}))
	})

	t.Run("zero or empty table_ids skip deletion and mark schema mutating", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			tp        model.ActionType
			schemaIDs string
			tableIDs  string
		}{
			{name: "drop_schema_zero", tp: model.ActionDropSchema, schemaIDs: "60", tableIDs: "0"},
			{name: "create_tables_empty", tp: model.ActionCreateTables, schemaIDs: "60,61", tableIDs: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prot := newInFlightAffinityProtection()
				require.NoError(t, applyInFlightJobRow(tc.tp, tc.schemaIDs, tc.tableIDs, prot))
				require.True(t, prot.skipDeletion)
				require.Contains(t, prot.mutatingSchemaIDs, int64(60))
				require.True(t, prot.isOwnerMutating(expectedGroupOwner{schemaID: 60, tableID: 999}))
			})
		}
	})

	t.Run("partitioning reorg actions skip deletion even with positive table_ids", func(t *testing.T) {
		for _, tp := range []model.ActionType{model.ActionAlterTablePartitioning, model.ActionRemovePartitioning} {
			prot := newInFlightAffinityProtection()
			require.NoError(t, applyInFlightJobRow(tp, "70", "700", prot))
			require.True(t, prot.skipDeletion)
			require.Contains(t, prot.activeTableIDs, int64(700))
			require.Contains(t, prot.mutatingSchemaIDs, int64(70))
		}
	})

	t.Run("malformed schema_ids or table_ids fails closed", func(t *testing.T) {
		for _, tc := range []struct {
			schemaIDs string
			tableIDs  string
		}{
			{schemaIDs: "1", tableIDs: "abc"},
			{schemaIDs: "1", tableIDs: "100,"},
			{schemaIDs: "bad", tableIDs: "100"},
		} {
			prot := newInFlightAffinityProtection()
			require.Error(t, applyInFlightJobRow(model.ActionCreateTable, tc.schemaIDs, tc.tableIDs, prot))
		}
	})
}

// AffinityReconcilerConfigForTest configures an affinityReconciler in tests.
type AffinityReconcilerConfigForTest struct {
	Codec    tikv.Codec
	IsOwner  func() bool
	MinJobID func() int64
}

// ConfigureAffinityReconcilerForTest mutates test settings on d's affinityReconciler
// and returns a restore callback.
func ConfigureAffinityReconcilerForTest(d DDL, cfg AffinityReconcilerConfigForTest) func() {
	dd := d.(*ddl)
	r := dd.affinityReconciler
	origStore := r.store
	origIsOwner := r.isOwner
	origMinJobID := r.minJobID

	if cfg.Codec != nil {
		r.store = &mockStoreWithCodec{Storage: r.store, codec: cfg.Codec}
	}
	if cfg.IsOwner != nil {
		r.isOwner = cfg.IsOwner
	}
	if cfg.MinJobID != nil {
		r.minJobID = cfg.MinJobID
	}

	return func() {
		r.store = origStore
		r.isOwner = origIsOwner
		r.minJobID = origMinJobID
	}
}

// ReconcileAffinityOnceForTest triggers one reconciliation pass synchronously.
func ReconcileAffinityOnceForTest(ctx context.Context, d DDL, sctx sessionctx.Context) error {
	return d.(*ddl).affinityReconciler.reconcileOnce(ctx, sctx)
}

// RunAffinityReconcileTickWithClosedPoolForTest runs one reconciler tick against
// a closed session pool so sessPool.Get() returns an error.
func RunAffinityReconcileTickWithClosedPoolForTest(ctx context.Context, d DDL) {
	pool := sess.NewSessionPool(pools.NewResourcePool(func() (pools.Resource, error) {
		return nil, errors.New("unused")
	}, 1, 1, 0))
	pool.Close()
	d.(*ddl).affinityReconciler.runOneTick(ctx, pool)
}

// ClearAffinityReconcilerForTest clears suspect orphans (simulating owner retirement).
func ClearAffinityReconcilerForTest(d DDL) {
	d.(*ddl).affinityReconciler.clear()
}

type blockingForegroundPDClient struct {
	pdhttp.Client
	createEntered chan struct{}
	releaseCreate chan struct{}
	deleteCalls   atomic.Int32
}

func (c *blockingForegroundPDClient) CreateAffinityGroups(
	_ context.Context,
	groups map[string][]pdhttp.AffinityGroupKeyRange,
	_ ...pdhttp.CreateAffinityGroupsOption,
) (map[string]*pdhttp.AffinityGroupState, error) {
	close(c.createEntered)
	<-c.releaseCreate
	states := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id, ranges := range groups {
		states[id] = &pdhttp.AffinityGroupState{
			AffinityGroup: pdhttp.AffinityGroup{ID: id},
			RangeCount:    len(ranges),
		}
	}
	return states, nil
}

func (c *blockingForegroundPDClient) BatchDeleteAffinityGroups(context.Context, []string, bool) error {
	c.deleteCalls.Add(1)
	return nil
}

func TestAffinityPDGateRWConcurrencyAndWriterPreference(t *testing.T) {
	t.Run("nil_and_zero_value_safety", func(t *testing.T) {
		var nilGate *affinityPDGate
		require.NoError(t, nilGate.rLock(context.Background()))
		nilGate.rUnlock()
		require.NoError(t, nilGate.lock(context.Background()))
		nilGate.unlock()

		zeroGate := &affinityPDGate{}
		require.NoError(t, zeroGate.rLock(context.Background()))
		require.NoError(t, zeroGate.rLock(nil)) //nolint:staticcheck // SA1012: intentionally test nil context support
		zeroGate.rUnlock()
		zeroGate.rUnlock()
		require.NoError(t, zeroGate.lock(nil)) //nolint:staticcheck // SA1012: intentionally test nil context support
		zeroGate.unlock()
	})

	t.Run("foreground_ddl_operations_share_rlock_concurrently", func(t *testing.T) {
		cli := &blockingForegroundPDClient{
			createEntered: make(chan struct{}),
			releaseCreate: make(chan struct{}),
		}
		releaseOnce := sync.OnceFunc(func() { close(cli.releaseCreate) })
		t.Cleanup(releaseOnce)
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		gate := newAffinityPDGate()
		store := &mockStoreWithCodec{}

		createErrCh := make(chan error, 1)
		go func() {
			jobCtx := &jobContext{ctx: context.Background(), store: store, affinityPDGate: gate}
			tblA := &model.TableInfo{
				ID:       101,
				Name:     ast.NewCIStr("t_a"),
				Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
			}
			createErrCh <- createTableAffinityGroupsInPD(jobCtx, tblA)
		}()

		<-cli.createEntered

		// While table A's create holds rLock inside PD, table B's delete and table C's
		// rolling-upgrade cleanup must both complete concurrently without blocking.
		jobCtxB := &jobContext{ctx: context.Background(), store: store, affinityPDGate: gate}
		require.NoError(t, deleteAffinityGroupIDsWithTimeout(jobCtxB, []string{"_tidb_t_102"}))
		require.Equal(t, int32(1), cli.deleteCalls.Load())

		jobC := &model.Job{
			Version:    model.JobVersion2,
			ID:         103,
			Type:       model.ActionDropTable,
			TableID:    103,
			BinlogInfo: &model.HistoryInfo{},
		}
		jobC.FinishTableJob(model.JobStateDone, model.StateNone, 1, &model.TableInfo{
			ID:       103,
			Name:     ast.NewCIStr("t_c"),
			Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
		})
		jobC.FillFinishedArgs(&model.DropTableArgs{})
		cleanupRetiredAffinityGroupsWithCheck(jobCtxB, jobC, func(context.Context) (gcAffinityTopology, error) {
			return gcAffinityTopologyHasIncompatible, nil
		})
		require.Equal(t, int32(2), cli.deleteCalls.Load())

		releaseOnce()
		require.NoError(t, <-createErrCh)
	})

	t.Run("writer_preference_blocks_new_readers_and_waits_for_active_readers", func(t *testing.T) {
		gate := newAffinityPDGate()
		require.NoError(t, gate.rLock(context.Background()))

		writerAcquired := make(chan struct{})
		writerRelease := make(chan struct{})
		writerDone := make(chan error, 1)
		go func() {
			if err := gate.lock(context.Background()); err != nil {
				writerDone <- err
				return
			}
			close(writerAcquired)
			<-writerRelease
			gate.unlock()
			writerDone <- nil
		}()

		// Wait deterministically until the writer registers pendingWriters > 0.
		require.Eventually(t, func() bool {
			gate.mu.Lock()
			defer gate.mu.Unlock()
			return gate.pendingWriters == 1
		}, 5*time.Second, time.Millisecond)

		// New reader must block behind pendingWriters even while R1 holds rLock.
		shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelShort()
		require.ErrorIs(t, gate.rLock(shortCtx), context.DeadlineExceeded)

		reader2Acquired := make(chan struct{})
		go func() {
			if err := gate.rLock(context.Background()); err == nil {
				close(reader2Acquired)
			}
		}()

		select {
		case <-writerAcquired:
			require.FailNow(t, "writer must wait for active rLock to finish")
		case <-reader2Acquired:
			require.FailNow(t, "queued reader must not bypass pending writer")
		default:
		}

		// Releasing R1 hands exclusive ownership to the pending writer before R2.
		gate.rUnlock()
		<-writerAcquired
		select {
		case <-reader2Acquired:
			require.FailNow(t, "queued reader must wait while writer holds exclusive lock")
		default:
		}

		close(writerRelease)
		require.NoError(t, <-writerDone)
		<-reader2Acquired
		gate.rUnlock()
	})

	t.Run("cancelled_waiting_writer_wakes_queued_readers_while_active_reader_is_held", func(t *testing.T) {
		gate := newAffinityPDGate()
		// Active R1 holds rLock throughout the writer's wait and cancellation.
		require.NoError(t, gate.rLock(context.Background()))
		defer gate.rUnlock()

		writerCtx, cancelWriter := context.WithCancel(context.Background())
		writerErrCh := make(chan error, 1)
		go func() {
			writerErrCh <- gate.lock(writerCtx)
		}()

		require.Eventually(t, func() bool {
			gate.mu.Lock()
			defer gate.mu.Unlock()
			return gate.pendingWriters == 1
		}, 5*time.Second, time.Millisecond)

		// Queue R2 and R3 behind the pending writer.
		const queuedReaders = 2
		readerAcquired := make(chan struct{}, queuedReaders)
		readerErrs := make(chan error, queuedReaders)
		for range queuedReaders {
			go func() {
				rCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := gate.rLock(rCtx)
				if err == nil {
					readerAcquired <- struct{}{}
				}
				readerErrs <- err
			}()
		}

		// Ensure queued readers are parked on g.notify while pendingWriters == 1.
		probeCtx, cancelProbe := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelProbe()
		require.ErrorIs(t, gate.rLock(probeCtx), context.DeadlineExceeded)

		// Cancel the waiting writer while R1 STILL holds rLock: R2 and R3 must wake immediately.
		cancelWriter()
		require.ErrorIs(t, <-writerErrCh, context.Canceled)

		for range queuedReaders {
			select {
			case <-readerAcquired:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "queued reader hung after waiting writer cancelled")
			}
			require.NoError(t, <-readerErrs)
		}
		for range queuedReaders {
			gate.rUnlock()
		}
	})
}

type stubAttributeInfoSchema struct {
	infoschema.InfoSchema
	results []infoschemacontext.TableInfoResult
}

func (s stubAttributeInfoSchema) ListTablesWithSpecialAttribute(infoschemacontext.SpecialAttributeFilter) []infoschemacontext.TableInfoResult {
	return s.results
}

func TestHasAffinityTables(t *testing.T) {
	require.False(t, hasAffinityTables(nil))
	require.False(t, hasAffinityTables(stubAttributeInfoSchema{}))
	// InfoSchema V1 returns one TableInfoResult per database with empty TableInfos.
	require.False(t, hasAffinityTables(stubAttributeInfoSchema{
		results: []infoschemacontext.TableInfoResult{
			{DBName: ast.NewCIStr("mysql")},
			{DBName: ast.NewCIStr("test"), TableInfos: []*model.TableInfo{}},
		},
	}))
	require.True(t, hasAffinityTables(stubAttributeInfoSchema{
		results: []infoschemacontext.TableInfoResult{
			{DBName: ast.NewCIStr("mysql")},
			{DBName: ast.NewCIStr("test"), TableInfos: []*model.TableInfo{{ID: 1}}},
		},
	}))
}
