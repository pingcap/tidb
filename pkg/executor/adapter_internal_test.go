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

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tidb/pkg/util/topsql"
	topsqlmock "github.com/pingcap/tidb/pkg/util/topsql/collector/mock"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/pingcap/tidb/pkg/util/topsql/stmtstats"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/pd/client/opt"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

type stmtStatsTestContext struct {
	*mock.Context
	stmtStats *stmtstats.StatementStats
}

type maxExecutionTimeTestContext struct {
	*mock.Context
	processInfo *sessmgr.ProcessInfo
}

func (c *maxExecutionTimeTestContext) ShowProcess() *sessmgr.ProcessInfo {
	return c.processInfo
}

type sharedLockMemBufferForTest struct {
	kv.MemBuffer
	getLocal func(key []byte) ([]byte, error)
	rLocks   int
	rUnlocks int
}

func (m *sharedLockMemBufferForTest) GetLocal(_ context.Context, key []byte) ([]byte, error) {
	return m.getLocal(key)
}

func (m *sharedLockMemBufferForTest) RLock() {
	m.rLocks++
}

func (m *sharedLockMemBufferForTest) RUnlock() {
	m.rUnlocks++
}

type sharedLockTxnForTest struct {
	kv.Transaction
	memBuffer kv.MemBuffer
}

func (t *sharedLockTxnForTest) GetMemBuffer() kv.MemBuffer {
	return t.memBuffer
}

func (c *stmtStatsTestContext) GetStmtStats() *stmtstats.StatementStats {
	return c.stmtStats
}

func resetTopProfilingStateForTest(t *testing.T) {
	t.Helper()
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}
	t.Cleanup(func() {
		topsqlstate.DisableTopSQL()
		for topsqlstate.TopRUEnabled() {
			topsqlstate.DisableTopRU()
		}
	})
}

func newExecStmtWithStmtStatsForTest(goCtx context.Context, t *testing.T) (*ExecStmt, *stmtstats.StatementStats) {
	t.Helper()

	stats := stmtstats.CreateStatementStats()
	t.Cleanup(stats.SetFinished)

	sctx := mock.NewContext()
	sctx.GetSessionVars().User = &auth.UserIdentity{Username: "u1", Hostname: "%"}
	sc := sctx.GetSessionVars().StmtCtx
	sc.OriginalSQL = "select * from t where a = 1"
	_, sqlDigest := sc.SQLDigest()
	require.NotNil(t, sqlDigest)
	const normalizedPlan = "TableReader(table:t)->Selection(eq(test.t.a, ?))"
	planDigest := parser.NewDigest([]byte("topru-plan-digest"))
	sc.SetPlanDigest(normalizedPlan, planDigest)

	return &ExecStmt{
		Ctx: &stmtStatsTestContext{
			Context:   sctx,
			stmtStats: stats,
		},
		GoCtx: goCtx,
	}, stats
}

func newFinishedRecordSetForTest() *recordSet {
	ftPK := types.NewFieldType(mysql.TypeLonglong)
	ftPK.AddFlag(mysql.PriKeyFlag)
	ft := types.NewFieldType(mysql.TypeLonglong)
	return &recordSet{
		schema: expression.NewSchema(&expression.Column{RetType: ft}),
		stmt:   &ExecStmt{Ctx: mock.NewContext()},
	}
}

func TestRecordSetNewChunkAfterFinish(t *testing.T) {
	rs := newFinishedRecordSetForTest()

	req := rs.NewChunk(nil)
	require.NotNil(t, req)
	require.Equal(t, 1, req.NumCols())

	req = rs.NewChunk(chunk.NewAllocator())
	require.NotNil(t, req)
	require.Equal(t, 1, req.NumCols())
}

func TestRecordSetNextAfterFinish(t *testing.T) {
	rs := newFinishedRecordSetForTest()

	err := rs.Next(context.Background(), chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 1))
	require.Error(t, err)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(err), err)
}

type recordSetNextHookExecutor struct {
	exec.BaseExecutor
	next func() error
}

func (e *recordSetNextHookExecutor) Next(context.Context, *chunk.Chunk) error {
	return e.next()
}

func TestRecordSetNextTimeoutDuringFetch(t *testing.T) {
	sctx := mock.NewContext()
	vars := sctx.GetSessionVars()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rs := &recordSet{
		stmt: &ExecStmt{Ctx: sctx},
		executor: &recordSetNextHookExecutor{
			BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
			next: func() error {
				// Cancellation can wake a blocked fetch after the initial SQLKiller checks.
				vars.SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
				cancel()
				return ctx.Err()
			},
		},
	}
	err := rs.Next(ctx, rs.NewChunk(nil))
	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err), "%v", err)
}

func TestCheckMaxExecutionTimeExceededPreservesPendingKillReason(t *testing.T) {
	sctx := &maxExecutionTimeTestContext{
		Context: mock.NewContext(),
		processInfo: &sessmgr.ProcessInfo{
			Time:             time.Now().Add(-time.Hour),
			MaxExecutionTime: 1,
		},
	}
	sctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)

	err := checkMaxExecutionTimeExceeded(sctx)
	require.True(t, exeerrors.ErrQueryInterrupted.Equal(err), err)
}

func ruKeyForStmt(t *testing.T, stmt *ExecStmt) stmtstats.RUKey {
	t.Helper()

	sqlDigest, planDigest := stmt.getSQLPlanDigest()
	require.NotNil(t, sqlDigest)
	require.NotNil(t, planDigest)
	return stmtstats.RUKey{
		User:       stmt.Ctx.GetSessionVars().User.String(),
		SQLDigest:  stmtstats.BinaryDigest(sqlDigest),
		PlanDigest: stmtstats.BinaryDigest(planDigest),
	}
}

func TestMoveWrittenSharedLockKeysToExclusive(t *testing.T) {
	injectedErr := errors.New("injected get local error")

	tests := []struct {
		name              string
		exclusiveKeys     []kv.Key
		sharedKeys        []kv.Key
		writtenKeys       map[string]struct{}
		getLocalErrors    map[string]error
		wantExclusiveKeys []kv.Key
		wantSharedKeys    []kv.Key
		wantErr           error
	}{
		{
			name:              "no shared keys",
			exclusiveKeys:     []kv.Key{kv.Key("exclusive")},
			wantExclusiveKeys: []kv.Key{kv.Key("exclusive")},
		},
		{
			name:          "deduplicate exclusive and promote written keys",
			exclusiveKeys: []kv.Key{kv.Key("exclusive")},
			sharedKeys: []kv.Key{
				kv.Key("exclusive"),
				kv.Key("written"),
				kv.Key("shared"),
			},
			writtenKeys: map[string]struct{}{
				"written": {},
			},
			wantExclusiveKeys: []kv.Key{kv.Key("exclusive"), kv.Key("written")},
			wantSharedKeys:    []kv.Key{kv.Key("shared")},
		},
		{
			name: "propagate get local error",
			sharedKeys: []kv.Key{
				kv.Key("bad"),
			},
			getLocalErrors: map[string]error{
				"bad": injectedErr,
			},
			wantErr: injectedErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			memBuffer := &sharedLockMemBufferForTest{
				getLocal: func(key []byte) ([]byte, error) {
					if err, ok := tt.getLocalErrors[string(key)]; ok {
						return nil, err
					}
					if _, ok := tt.writtenKeys[string(key)]; ok {
						return []byte("value"), nil
					}
					return nil, kv.ErrNotExist
				},
			}
			txn := &sharedLockTxnForTest{memBuffer: memBuffer}

			exclusiveKeys, sharedKeys, err := moveWrittenSharedLockKeysToExclusive(
				context.Background(),
				txn,
				tt.exclusiveKeys,
				tt.sharedKeys,
			)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Nil(t, exclusiveKeys)
				require.Nil(t, sharedKeys)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.wantExclusiveKeys, exclusiveKeys)
				require.Equal(t, tt.wantSharedKeys, sharedKeys)
			}
			if len(tt.sharedKeys) > 0 {
				require.Equal(t, 1, memBuffer.rLocks)
				require.Equal(t, 1, memBuffer.rUnlocks)
			} else {
				require.Zero(t, memBuffer.rLocks)
				require.Zero(t, memBuffer.rUnlocks)
			}
		})
	}
}

// TestObserveStmtBeginOnTopProfiling verifies SQL and plan registration on profiling begin.
func TestObserveStmtBeginOnTopProfiling(t *testing.T) {
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}
	topsqlstate.EnableTopRU()
	t.Cleanup(func() {
		topsqlstate.DisableTopSQL()
		for topsqlstate.TopRUEnabled() {
			topsqlstate.DisableTopRU()
		}
	})

	topCollector := topsqlmock.NewTopSQLCollector()
	topsql.SetupTopProfilingForTest(topCollector)

	sctx := mock.NewContext()
	sc := sctx.GetSessionVars().StmtCtx
	sc.OriginalSQL = "select * from t where a = 1"
	normalizedSQL, sqlDigest := sc.SQLDigest()
	require.NotNil(t, sqlDigest)
	const normalizedPlan = "TableReader(table:t)->Selection(eq(test.t.a, ?))"
	planDigest := parser.NewDigest([]byte("topru-plan-digest"))
	sc.SetPlanDigest(normalizedPlan, planDigest)

	stmt := &ExecStmt{
		Ctx:   sctx,
		GoCtx: context.Background(),
	}
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	require.Equal(t, normalizedSQL, topCollector.GetSQL(sqlDigest.Bytes()))
	require.Equal(t, normalizedPlan, topCollector.GetPlan(planDigest.Bytes()))
}

// TestObserveStmtFinishedOnTopProfiling verifies stale RU exec context is cleared
// before the first tick after re-enable.
// Flow: begin-on -> disable -> finish -> re-enable -> tick-before-new-begin
func TestObserveStmtFinishedOnTopProfiling(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	ru := util.NewRUDetailsWith(0, 0, 0)
	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, ru), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	ru.Merge(util.NewRUDetailsWith(10, 0, 0))
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	topsqlstate.EnableTopRU()
	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)

	// Use a non-zero sentinel RU bump (5 is arbitrary) to prove stale execCtx
	// has been cleared; otherwise the next MergeRUInto would leak a positive delta.
	ru.Merge(util.NewRUDetailsWith(5, 0, 0))
	require.Len(t, stats.MergeRUInto(), 0)
}

// TestObserveStmtFinishedOnTopProfilingDoes verifies stale baseline is not reused
// across TopRU toggle windows.
// Flow: begin-on -> disable -> finish -> begin-off(same key) -> re-enable -> finish-on
func TestObserveStmtFinishedOnTopProfilingDoes(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	ruA := util.NewRUDetailsWith(0, 0, 0)
	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, ruA), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	ruA.Merge(util.NewRUDetailsWith(10, 0, 0))
	topsqlstate.DisableTopSQL()
	for topsqlstate.TopRUEnabled() {
		topsqlstate.DisableTopRU()
	}

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	// TopRU is still disabled here; begin-off must not create/reuse an RU execCtx.
	ruB := util.NewRUDetailsWith(20, 0, 0)
	stmt.GoCtx = context.WithValue(context.Background(), util.RUDetailsCtxKey, ruB)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	topsqlstate.EnableTopRU()
	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	stmt.observeStmtFinishedForTopProfiling()

	// Expect only the begin-based execution count and no RU delta from stale baseline.
	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)
}

// TestObserveStmtFinishedOnTopProfilingKeeps verifies TopSQL-only finish stats are
// preserved when TopRU is disabled.
// Flow: begin(topSQL-on/topRU-off) -> finish -> verify duration/network-out stats
func TestObserveStmtFinishedOnTopProfilingKeeps(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopSQL()

	stmt, stats := newExecStmtWithStmtStatsForTest(context.Background(), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())

	vars := stmt.Ctx.GetSessionVars()
	vars.OutPacketBytes.Store(123)
	vars.StartTime = time.Now().Add(-time.Second)

	stmt.observeStmtFinishedForTopProfiling()

	data := stats.Take()
	require.Len(t, data, 1)
	for _, item := range data {
		require.Equal(t, uint64(1), item.ExecCount)
		require.Equal(t, uint64(1), item.DurationCount)
		require.Greater(t, item.SumDurationNs, uint64(0))
		require.Equal(t, uint64(123), item.NetworkOutBytes)
	}
}

// TestObserveStmtFinishedOnTopProfilingIgnores verifies unexpected RUDetails
// context types do not panic and keep TopRU sampling stable.
// Flow: begin(topRU-on, bad RUDetails type) -> finish -> no panic -> zero RU delta
func TestObserveStmtFinishedOnTopProfilingIgnores(t *testing.T) {
	resetTopProfilingStateForTest(t)
	topsqlstate.EnableTopRU()

	stmt, stats := newExecStmtWithStmtStatsForTest(context.WithValue(context.Background(), util.RUDetailsCtxKey, "bad-type"), t)
	_ = stmt.observeStmtBeginForTopProfiling(context.Background())
	key := ruKeyForStmt(t, stmt)

	stmt.Ctx.GetSessionVars().StartTime = time.Now().Add(-time.Second)
	require.NotPanics(t, func() {
		stmt.observeStmtFinishedForTopProfiling()
	})

	m := stats.MergeRUInto()
	require.Len(t, m, 1)
	incr, ok := m[key]
	require.True(t, ok)
	require.Equal(t, uint64(1), incr.ExecCount)
	require.InDelta(t, 0.0, incr.TotalRU, 1e-9)
}

func TestRUDetailsForStatementLogPreservesUnfinalizedRU(t *testing.T) {
	ctx := mock.NewContext()
	ctx.BindDomainAndSchValidator(newMockDomainWithRUVersion(t, rmclient.RUVersionV2), nil)
	stmt := &ExecStmt{Ctx: ctx}
	ruDetails := util.NewRUDetailsWith(11, 7, 20*time.Millisecond)

	unfinalized := stmt.ruDetailsForStatementLog(ruDetails, nil)
	require.Same(t, ruDetails, unfinalized)
	require.Equal(t, 11.0, unfinalized.RRU())
	require.Equal(t, 7.0, unfinalized.WRU())

	finalizedZero := stmt.ruDetailsForStatementLog(ruDetails, []float64{0})
	require.NotSame(t, ruDetails, finalizedZero)
	require.Zero(t, finalizedZero.RRU())
	require.Zero(t, finalizedZero.WRU())
	require.Equal(t, 20*time.Millisecond, finalizedZero.RUWaitDuration())
}

type mockResourceGroupProvider struct {
	rmclient.ResourceGroupProvider
	config *rmclient.Config
}

func newMockResourceGroupProvider(t *testing.T, config *rmclient.Config) *mockResourceGroupProvider {
	t.Helper()
	baseProvider, ok := infosync.NewMockResourceManagerClient(1).(rmclient.ResourceGroupProvider)
	require.True(t, ok)
	return &mockResourceGroupProvider{
		ResourceGroupProvider: baseProvider,
		config:                config,
	}
}

func newMockDomainWithRUVersion(t *testing.T, version rmclient.RUVersion) *domain.Domain {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := rmclient.DefaultConfig()
	cfg.RUVersionPolicy = &rmclient.RUVersionPolicy{Default: version}
	provider := newMockResourceGroupProvider(t, cfg)
	controller, err := rmclient.NewResourceGroupController(ctx, 1, provider, nil, 1)
	require.NoError(t, err)

	do := domain.NewMockDomain()
	do.SetResourceGroupsController(controller)
	return do
}

func (m *mockResourceGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	value, err := json.Marshal(m.config)
	if err != nil {
		return nil, err
	}
	return &meta_storagepb.GetResponse{
		Kvs: []*meta_storagepb.KeyValue{{Value: value}},
	}, nil
}

var _ rmclient.ResourceGroupProvider = (*mockResourceGroupProvider)(nil)

func TestPointGetExecutorReopenAfterClose(t *testing.T) {
	ftPK := types.NewFieldType(mysql.TypeLonglong)
	ftPK.AddFlag(mysql.PriKeyFlag)
	ft := types.NewFieldType(mysql.TypeLonglong)
	tblInfo := &model.TableInfo{
		ID:         100,
		Name:       ast.NewCIStr("t2"),
		PKIsHandle: true,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *ftPK, State: model.StatePublic},
			{ID: 2, Name: ast.NewCIStr("b"), Offset: 1, FieldType: *ft, State: model.StatePublic},
		},
	}
	schema := expression.NewSchema(
		&expression.Column{ID: 1, Index: 0, RetType: ftPK},
		&expression.Column{ID: 2, Index: 1, RetType: ft},
	)
	plan := &physicalop.PointGetPlan{
		TblInfo:    tblInfo,
		Columns:    tblInfo.Columns,
		CachedMeta: &physicalop.PointGetCachedMeta{},
	}
	plan.SetSchema(schema)

	sctx := mock.NewContext()
	e := &PointGetExecutor{
		BaseExecutor: exec.NewBaseExecutor(sctx, schema, 0),
	}
	e.Init(plan)
	require.NotNil(t, e.rowDecoder)
	require.True(t, e.pooledRowDecoder)
	require.NotNil(t, plan.CachedMeta.RowDecoderMeta.Load())

	// Encode a row with column ID 2 -> 42.
	var enc rowcodec.Encoder
	rowBytes, err := enc.Encode(time.UTC, []int64{2}, []types.Datum{types.NewIntDatum(42)}, nil, nil)
	require.NoError(t, err)

	chk := chunk.NewChunkWithCapacity([]*types.FieldType{ftPK, ft}, 2)
	require.NoError(t, e.rowDecoder.DecodeToChunk(rowBytes, 0, kv.IntHandle(7), chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, int64(7), chk.GetRow(0).GetInt64(0))
	require.Equal(t, int64(42), chk.GetRow(0).GetInt64(1))

	// Close returns the pooled decoder and clears e.rowDecoder; repeated Close is safe.
	require.NoError(t, e.Close())
	require.Nil(t, e.rowDecoder)
	require.False(t, e.pooledRowDecoder)
	require.NoError(t, e.Close())

	// Reopen re-acquires a pooled decoder via ensureRowDecoder and decodes cleanly.
	require.NoError(t, e.Open(context.Background()))
	require.NotNil(t, e.rowDecoder)
	require.True(t, e.pooledRowDecoder)
	chk.Reset()
	require.NoError(t, e.rowDecoder.DecodeToChunk(rowBytes, 0, kv.IntHandle(9), chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, int64(9), chk.GetRow(0).GetInt64(0))
	require.Equal(t, int64(42), chk.GetRow(0).GetInt64(1))
	require.NoError(t, e.Close())
	require.Nil(t, e.rowDecoder)
}
