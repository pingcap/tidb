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
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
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

	t.Run("multi-table actions without table_ids skip deletion and mark schema mutating", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			tp              model.ActionType
			schemaIDs       string
			tableIDs        string
			expectMutSchema bool
		}{
			{name: "drop_schema_zero", tp: model.ActionDropSchema, schemaIDs: "60", tableIDs: "0", expectMutSchema: true},
			{name: "create_tables_empty", tp: model.ActionCreateTables, schemaIDs: "60,61", tableIDs: "", expectMutSchema: true},
			{name: "recover_schema_zero", tp: model.ActionRecoverSchema, schemaIDs: "0", tableIDs: "0", expectMutSchema: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prot := newInFlightAffinityProtection()
				require.NoError(t, applyInFlightJobRow(tc.tp, tc.schemaIDs, tc.tableIDs, prot))
				require.True(t, prot.skipDeletion)
				if tc.expectMutSchema {
					require.Contains(t, prot.mutatingSchemaIDs, int64(60))
					require.True(t, prot.isOwnerMutating(expectedGroupOwner{schemaID: 60, tableID: 999}))
				}
			})
		}
	})

	t.Run("unrelated zero-table-id and partitioning reorg actions do not skip global deletion", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			tp        model.ActionType
			schemaIDs string
			tableIDs  string
			wantTID   int64
		}{
			{name: "create_schema", tp: model.ActionCreateSchema, schemaIDs: "70", tableIDs: "0"},
			{name: "create_resource_group", tp: model.ActionCreateResourceGroup, schemaIDs: "0", tableIDs: "0"},
			{name: "create_placement_policy", tp: model.ActionCreatePlacementPolicy, schemaIDs: "0", tableIDs: "0"},
			{name: "modify_schema_charset", tp: model.ActionModifySchemaCharsetAndCollate, schemaIDs: "70", tableIDs: "0"},
			{name: "alter_table_partitioning", tp: model.ActionAlterTablePartitioning, schemaIDs: "70", tableIDs: "700", wantTID: 700},
			{name: "remove_partitioning", tp: model.ActionRemovePartitioning, schemaIDs: "70", tableIDs: "700", wantTID: 700},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prot := newInFlightAffinityProtection()
				require.NoError(t, applyInFlightJobRow(tc.tp, tc.schemaIDs, tc.tableIDs, prot))
				require.False(t, prot.skipDeletion)
				require.Empty(t, prot.mutatingSchemaIDs)
				if tc.wantTID > 0 {
					require.Contains(t, prot.activeTableIDs, tc.wantTID)
				}
			})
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

// DisableAffinityReconcileBackgroundForTest stops background timer ticks on d's
// affinityReconciler (waiting for any in-flight tick to finish) so manual tests
// run deterministically without racing the owner timer.
func DisableAffinityReconcileBackgroundForTest(d DDL) func() {
	r := d.(*ddl).affinityReconciler
	r.bgMu.Lock()
	prev := r.bgDisabled
	r.bgDisabled = true
	r.bgMu.Unlock()
	return func() {
		r.bgMu.Lock()
		r.bgDisabled = prev
		r.bgMu.Unlock()
	}
}

// ConfigureAffinityReconcilerForTest mutates test settings on d's affinityReconciler
// while background ticks are paused and returns a restore callback.
func ConfigureAffinityReconcilerForTest(d DDL, cfg AffinityReconcilerConfigForTest) func() {
	dd := d.(*ddl)
	r := dd.affinityReconciler
	r.bgMu.Lock()
	prevDisabled := r.bgDisabled
	r.bgDisabled = true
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
	r.bgMu.Unlock()

	return func() {
		r.bgMu.Lock()
		r.store = origStore
		r.isOwner = origIsOwner
		r.minJobID = origMinJobID
		r.bgDisabled = prevDisabled
		r.bgMu.Unlock()
	}
}

// ReconcileAffinityOnceForTest triggers one reconciliation pass synchronously.
func ReconcileAffinityOnceForTest(ctx context.Context, d DDL, sctx sessionctx.Context) error {
	return d.(*ddl).affinityReconciler.reconcileOnce(ctx, sctx)
}

// WaitAffinityReconcileIdleForTest waits for any in-flight reconciliation round
// on d to finish or until ctx is cancelled.
func WaitAffinityReconcileIdleForTest(ctx context.Context, d DDL) error {
	return d.(*ddl).affinityReconciler.waitIdle(ctx)
}

// RepairMissingAffinityGroupsForTest exercises repairMissingGroups directly on a
// synthetic missing map in tests without creating hundreds of tables.
func RepairMissingAffinityGroupsForTest(ctx context.Context, missing map[string][]pdhttp.AffinityGroupKeyRange) error {
	r := &affinityReconciler{
		isOwner: func() bool { return true },
	}
	return r.repairMissingGroups(ctx, missing, 0)
}

type panicOncePrefixPDClient struct {
	pdhttp.Client
	calls atomic.Int32
}

func (c *panicOncePrefixPDClient) GetAffinityGroupsByPrefix(context.Context, string) (map[string]*pdhttp.AffinityGroupState, error) {
	if c.calls.Add(1) == 1 {
		panic("injected affinity reconcile tick panic")
	}
	return nil, nil
}

func TestAffinityReconcileTickRecoversPanicAndClosedPool(t *testing.T) {
	r := &affinityReconciler{
		store:     &mockStoreWithCodec{},
		isOwner:   func() bool { return true },
		roundGate: make(chan struct{}, 1),
	}

	// Nil and closed session pools must return cleanly without panicking.
	require.NotPanics(t, func() {
		r.runOneTick(context.Background(), nil)
	})
	closedPool := sess.NewSessionPool(pools.NewResourcePool(func() (pools.Resource, error) {
		return nil, errors.New("unused")
	}, 1, 1, 0))
	closedPool.Close()
	require.NotPanics(t, func() {
		r.runOneTick(context.Background(), closedPool)
	})

	// A panic inside reconcileOnce must be recovered inside runOneTick, return the
	// borrowed session to the pool, and let the next tick reuse it without blocking.
	cli := &panicOncePrefixPDClient{}
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })

	var created atomic.Int32
	resPool := pools.NewResourcePool(func() (pools.Resource, error) {
		if created.Add(1) > 1 {
			return nil, errors.New("session pool leaked")
		}
		return mock.NewContext(), nil
	}, 1, 1, 0)
	pool := sess.NewSessionPool(resPool)
	t.Cleanup(func() {
		if resPool.Available() == resPool.Capacity() {
			pool.Close()
		}
	})

	require.NotPanics(t, func() {
		r.runOneTick(context.Background(), pool)
	})
	require.Equal(t, int32(1), cli.calls.Load())
	require.Equal(t, resPool.Capacity(), resPool.Available(), "recovered panic must return borrowed session")

	// Session was returned by defer sessPool.Put(sctx), so tick 2 borrows the same session and runs.
	require.NotPanics(t, func() {
		r.runOneTick(context.Background(), pool)
	})
	require.Equal(t, int32(2), cli.calls.Load())
	require.Equal(t, int32(1), created.Load())
	require.Equal(t, resPool.Capacity(), resPool.Available())

	// Real timer loop (run) recovers tick 1 panic, continues ticking, and exits cleanly on ctx cancel.
	cli.calls.Store(0)
	r.interval = 5 * time.Millisecond
	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() {
		cancelRun()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("affinityReconciler.run did not exit on context cancellation")
		}
	})
	go func() {
		defer close(done)
		r.run(runCtx, pool)
	}()
	require.Eventually(t, func() bool {
		return cli.calls.Load() >= 2
	}, 5*time.Second, 5*time.Millisecond, "run loop must keep ticking after recovering a tick panic")
	cancelRun()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "affinityReconciler.run did not exit on context cancellation")
	}
	require.Equal(t, int32(1), created.Load(), "session pool must not leak across timer ticks")
	require.Equal(t, resPool.Capacity(), resPool.Available(), "run loop must return borrowed session before exit")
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

type stubFlashbackMetaReader struct {
	meta.Reader
	dbs         []*model.DBInfo
	iterErr     error
	historyJobs map[int64]*model.Job
	historyErrs map[int64]error
	schemaDiffs map[int64]*model.SchemaDiff
}

func (r *stubFlashbackMetaReader) IterDatabases(fn func(*model.DBInfo) error) error {
	if r.iterErr != nil {
		return r.iterErr
	}
	for _, db := range r.dbs {
		if err := fn(db); err != nil {
			return err
		}
	}
	return nil
}

func (r *stubFlashbackMetaReader) GetHistoryDDLJob(id int64) (*model.Job, error) {
	if err, ok := r.historyErrs[id]; ok {
		return nil, err
	}
	return r.historyJobs[id], nil
}

func (r *stubFlashbackMetaReader) GetSchemaDiff(ver int64) (*model.SchemaDiff, error) {
	if r.schemaDiffs == nil {
		return nil, nil
	}
	return r.schemaDiffs[ver], nil
}

type stubFlashbackDeleteRangeContext struct {
	*mock.Context
	jobsNow    []int64
	jobsBefore []int64
}

func (c *stubFlashbackDeleteRangeContext) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	return c
}

func (c *stubFlashbackDeleteRangeContext) ExecRestrictedSQL(_ context.Context, opts []sqlexec.OptionFuncAlias, _ string, _ ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	ids := c.jobsNow
	if sqlexec.GetExecOption(opts).SnapshotTS != 0 {
		ids = c.jobsBefore
	}
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, len(ids))
	for _, id := range ids {
		chk.AppendInt64(0, id)
	}
	rows := make([]chunk.Row, len(ids))
	for i := range ids {
		rows[i] = chk.GetRow(i)
	}
	return rows, nil, nil
}

func TestCheckFlashbackAffinityGroupsErrorPropagationAndKeyspaceFilter(t *testing.T) {
	ctx := context.Background()
	codec := tikv.NewCodecV1(tikv.ModeTxn)
	store := &mockStoreWithCodec{codec: codec}

	sentinel := errors.New("injected snapshot meta failure")
	err := checkFlashbackAffinityGroups(
		ctx,
		mock.NewContext(),
		store,
		&stubFlashbackMetaReader{iterErr: sentinel},
		&stubFlashbackMetaReader{},
		100,
		"2026-12-07 00:00:00",
		flashbackAffinityDiffs{},
	)
	require.ErrorIs(t, err, sentinel)
	require.ErrorContains(t, err, "Get history affinity groups failed, can't do flashback")

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	err = checkFlashbackAffinityGroups(
		canceledCtx,
		mock.NewContext(),
		store,
		&stubFlashbackMetaReader{dbs: []*model.DBInfo{{ID: 1, Name: ast.NewCIStr("test")}}},
		&stubFlashbackMetaReader{},
		100,
		"2026-12-07 00:00:00",
		flashbackAffinityDiffs{},
	)
	require.ErrorIs(t, err, context.Canceled)

	dropJob := &model.Job{
		ID:      20,
		Version: model.JobVersion2,
		Type:    model.ActionDropTable,
		TableID: 55,
		State:   model.JobStateSynced,
		BinlogInfo: &model.HistoryInfo{
			TableInfo: &model.TableInfo{
				ID:       55,
				Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
			},
		},
	}
	dropJob.FillFinishedArgs(&model.DropTableArgs{})
	historyErr := errors.New("injected history job read failure")
	err = checkFlashbackAffinityGroups(
		ctx,
		&stubFlashbackDeleteRangeContext{Context: mock.NewContext(), jobsBefore: []int64{10}, jobsNow: []int64{10, 20}},
		store,
		&stubFlashbackMetaReader{},
		&stubFlashbackMetaReader{
			historyJobs: map[int64]*model.Job{20: dropJob},
			historyErrs: map[int64]error{10: historyErr},
		},
		100,
		"2026-12-07 00:00:00",
		flashbackAffinityDiffs{},
	)
	require.ErrorIs(t, err, historyErr)
	require.NotContains(t, err.Error(), "still waiting for cleanup")

	// Post-flashback DROP DATABASE fails closed if its final schema version or
	// schema diff is missing or inconsistent.
	dropSchemaNoVer := &model.Job{
		ID:       30,
		Version:  model.JobVersion2,
		Type:     model.ActionDropSchema,
		SchemaID: 7,
		State:    model.JobStateSynced,
	}
	dropSchemaNoVer.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: []int64{70}})
	err = checkFlashbackAffinityGroups(
		ctx,
		&stubFlashbackDeleteRangeContext{Context: mock.NewContext(), jobsNow: []int64{30}},
		store,
		&stubFlashbackMetaReader{},
		&stubFlashbackMetaReader{historyJobs: map[int64]*model.Job{30: dropSchemaNoVer}},
		100,
		"2026-12-07 00:00:00",
		flashbackAffinityDiffs{},
	)
	require.ErrorContains(t, err, "has no final schema version")

	dropSchemaBadDiff := &model.Job{
		ID:         31,
		Version:    model.JobVersion2,
		Type:       model.ActionDropSchema,
		SchemaID:   7,
		State:      model.JobStateSynced,
		BinlogInfo: &model.HistoryInfo{SchemaVersion: 42},
	}
	dropSchemaBadDiff.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: []int64{70}})
	for _, badDiff := range []*model.SchemaDiff{
		nil,
		{Version: 42, Type: model.ActionDropTable, SchemaID: 7},
		{Version: 42, Type: model.ActionDropSchema, SchemaID: 8},
	} {
		err = checkFlashbackAffinityGroups(
			ctx,
			&stubFlashbackDeleteRangeContext{Context: mock.NewContext(), jobsNow: []int64{31}},
			store,
			&stubFlashbackMetaReader{},
			&stubFlashbackMetaReader{
				historyJobs: map[int64]*model.Job{31: dropSchemaBadDiff},
				schemaDiffs: map[int64]*model.SchemaDiff{42: badDiff},
			},
			100,
			"2026-12-07 00:00:00",
			flashbackAffinityDiffs{},
		)
		require.ErrorContains(t, err, "missing or inconsistent")
	}

	ks1Codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
	})
	require.NoError(t, err)
	droppedSet := map[int64]struct{}{10: {}}
	wantTable := GetTableAffinityGroupID(ks1Codec, 10)
	wantPart := GetPartitionAffinityGroupID(ks1Codec, 10, 9)
	candidates := []string{
		"_tidb_t_10",
		"_tidb_pt_10_p9",
		"_tidb_ks1_t_10",
		"_tidb_ks1_pt_10_p9",
		"_tidb_ks2_t_10",
		"_tidb_ks2_pt_10_p9",
	}
	var gotStrict, gotWithParent []string
	for _, gid := range candidates {
		if matchDropSchemaAffinityGroupID(ks1Codec, gid, droppedSet, false) {
			gotStrict = append(gotStrict, gid)
		}
		if matchDropSchemaAffinityGroupID(ks1Codec, gid, droppedSet, true) {
			gotWithParent = append(gotWithParent, gid)
		}
	}
	require.Equal(t, []string{wantTable}, gotStrict)
	require.Equal(t, []string{wantTable, wantPart}, gotWithParent)
}
