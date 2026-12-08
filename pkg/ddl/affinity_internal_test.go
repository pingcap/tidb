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
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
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
