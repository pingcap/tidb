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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/ngaut/pools"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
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

func TestCollectInFlightJobProtection(t *testing.T) {
	t.Run("flashback skips round", func(t *testing.T) {
		prot := newInFlightAffinityProtection()
		err := collectInFlightJobProtection(&model.Job{Type: model.ActionFlashbackCluster}, prot)
		require.NoError(t, err)
		require.True(t, prot.skipRound)
	})

	t.Run("create table and batch create tables", func(t *testing.T) {
		j1 := &model.Job{Version: model.JobVersion2, Type: model.ActionCreateTable, TableID: 100}
		j1.FillArgs(&model.CreateTableArgs{
			TableInfo: &model.TableInfo{
				ID: 100,
				Partition: &model.PartitionInfo{
					Definitions: []model.PartitionDefinition{{ID: 101}, {ID: 102}},
				},
			},
		})
		j2 := &model.Job{Version: model.JobVersion2, Type: model.ActionCreateTables}
		j2.FillArgs(&model.BatchCreateTableArgs{
			Tables: []*model.CreateTableArgs{
				{TableInfo: &model.TableInfo{ID: 200}},
				{TableInfo: &model.TableInfo{ID: 201, Partition: &model.PartitionInfo{Definitions: []model.PartitionDefinition{{ID: 202}}}}},
			},
		})
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(j1, prot))
		require.NoError(t, collectInFlightJobProtection(j2, prot))
		for _, id := range []int64{100, 101, 102, 200, 201, 202} {
			require.Contains(t, prot.protectedTableIDs, id)
		}
	})

	t.Run("truncate table and partition", func(t *testing.T) {
		j1 := &model.Job{Version: model.JobVersion2, Type: model.ActionTruncateTable, TableID: 300}
		j1.FillArgs(&model.TruncateTableArgs{
			NewTableID:      301,
			NewPartitionIDs: []int64{302, 303},
			OldPartitionIDs: []int64{304, 305},
		})
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(j1, prot))
		for _, id := range []int64{300, 301, 302, 303, 304, 305} {
			require.Contains(t, prot.protectedTableIDs, id)
		}
		require.Contains(t, prot.mutatingTableIDs, int64(300))
		require.Contains(t, prot.mutatingTableIDs, int64(301))
	})

	t.Run("alter table affinity protects and suppresses repair", func(t *testing.T) {
		j := &model.Job{Version: model.JobVersion2, Type: model.ActionAlterTableAffinity, TableID: 400}
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(j, prot))
		require.Contains(t, prot.protectedTableIDs, int64(400))
		require.Contains(t, prot.mutatingTableIDs, int64(400))
	})

	t.Run("recover table and schema", func(t *testing.T) {
		j1 := &model.Job{Version: model.JobVersion2, Type: model.ActionRecoverTable, TableID: 500}
		j1.FillArgs(&model.RecoverArgs{
			RecoverInfo: &model.RecoverSchemaInfo{
				RecoverTableInfos: []*model.RecoverTableInfo{
					{TableInfo: &model.TableInfo{ID: 500, Partition: &model.PartitionInfo{Definitions: []model.PartitionDefinition{{ID: 501}}}}},
				},
			},
		})
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(j1, prot))
		require.Contains(t, prot.protectedTableIDs, int64(500))
		require.Contains(t, prot.protectedTableIDs, int64(501))
		require.False(t, prot.skipDeletion)

		j2 := &model.Job{Version: model.JobVersion2, Type: model.ActionRecoverSchema, SchemaID: 50}
		j2.FillArgs(&model.RecoverArgs{
			RecoverInfo: &model.RecoverSchemaInfo{LoadTablesOnExecute: true},
		})
		prot2 := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(j2, prot2))
		require.True(t, prot2.skipDeletion)
	})

	t.Run("drop schema unfinished vs finished", func(t *testing.T) {
		jRunning := &model.Job{Version: model.JobVersion2, Type: model.ActionDropSchema, SchemaID: 60, State: model.JobStateRunning}
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(jRunning, prot))
		require.Contains(t, prot.mutatingSchemaIDs, int64(60))
		require.True(t, prot.skipDeletion)

		jDone := &model.Job{Version: model.JobVersion2, Type: model.ActionDropSchema, SchemaID: 60, State: model.JobStateDone}
		jDone.FillFinishedArgs(&model.DropSchemaArgs{AllDroppedTableIDs: []int64{601, 602}})
		protDone := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(jDone, protDone))
		require.Contains(t, protDone.mutatingSchemaIDs, int64(60))
		require.Contains(t, protDone.protectedTableIDs, int64(601))
		require.Contains(t, protDone.protectedTableIDs, int64(602))
		require.False(t, protDone.skipDeletion)
	})

	t.Run("multi schema change recurses into subjobs", func(t *testing.T) {
		parent := &model.Job{
			Version: model.JobVersion2,
			Type:    model.ActionMultiSchemaChange,
			TableID: 700,
			MultiSchemaInfo: &model.MultiSchemaInfo{
				SubJobs: []*model.SubJob{
					{Type: model.ActionAlterTableAffinity},
				},
			},
		}
		prot := newInFlightAffinityProtection()
		require.NoError(t, collectInFlightJobProtection(parent, prot))
		require.Contains(t, prot.protectedTableIDs, int64(700))
		require.Contains(t, prot.mutatingTableIDs, int64(700))
	})

	t.Run("corrupted args returns error fail-closed", func(t *testing.T) {
		bad := &model.Job{
			Version: model.JobVersion2,
			Type:    model.ActionCreateTable,
			RawArgs: json.RawMessage(`{invalid-json`),
		}
		prot := newInFlightAffinityProtection()
		require.Error(t, collectInFlightJobProtection(bad, prot))
	})
}

// AffinityReconcilerConfigForTest configures an affinityReconciler in tests.
type AffinityReconcilerConfigForTest struct {
	GracePeriod       *time.Duration
	BatchSize         *int
	Now               func() time.Time
	SchemaLoader      SchemaLoader
	ClearSchemaLoader bool
	Codec             tikv.Codec
	IsOwner           func() bool
}

// ConfigureAffinityReconcilerForTest mutates test settings on d's affinityReconciler
// and returns a restore callback.
func ConfigureAffinityReconcilerForTest(d DDL, cfg AffinityReconcilerConfigForTest) func() {
	dd := d.(*ddl)
	r := dd.affinityReconciler
	origGrace := r.gracePeriod
	origBatch := r.batchSize
	origNow := r.now
	origLoader := r.schemaLoader
	origStore := r.store
	origIsOwner := r.isOwner

	if cfg.GracePeriod != nil {
		r.gracePeriod = *cfg.GracePeriod
	}
	if cfg.BatchSize != nil {
		r.batchSize = *cfg.BatchSize
	}
	if cfg.Now != nil {
		r.now = cfg.Now
	}
	if cfg.ClearSchemaLoader {
		r.schemaLoader = nil
	} else if cfg.SchemaLoader != nil {
		r.schemaLoader = cfg.SchemaLoader
	}
	if cfg.Codec != nil {
		r.store = &mockStoreWithCodec{Storage: r.store, codec: cfg.Codec}
	}
	if cfg.IsOwner != nil {
		r.isOwner = cfg.IsOwner
	}

	return func() {
		r.gracePeriod = origGrace
		r.batchSize = origBatch
		r.now = origNow
		r.schemaLoader = origLoader
		r.store = origStore
		r.isOwner = origIsOwner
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

// AffinityReconcilerSuspectCountForTest returns the current suspect orphan count.
func AffinityReconcilerSuspectCountForTest(d DDL) int {
	r := d.(*ddl).affinityReconciler
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.suspectOrphans)
}
