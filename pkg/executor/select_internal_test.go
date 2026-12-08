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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

type lockCtxTxnManager struct {
	sessiontxn.TxnManager
	readTS            uint64
	forUpdateTS       uint64
	readSnapshot      kv.Snapshot
	forUpdateSnapshot kv.Snapshot
}

func (m lockCtxTxnManager) GetStmtReadTS() (uint64, error)      { return m.readTS, nil }
func (m lockCtxTxnManager) GetStmtForUpdateTS() (uint64, error) { return m.forUpdateTS, nil }

func (m lockCtxTxnManager) GetSnapshotWithStmtReadTS() (kv.Snapshot, error) {
	return m.readSnapshot, nil
}

func (m lockCtxTxnManager) GetSnapshotWithStmtForUpdateTS() (kv.Snapshot, error) {
	return m.forUpdateSnapshot, nil
}

type mviewSnapshotProbe struct{ kv.Snapshot }

func (*mviewSnapshotProbe) SetOption(int, any) {}

func TestNewLockCtxPropagatesSharedLockUpgrade(t *testing.T) {
	originalGetTxnManager := sessiontxn.GetTxnManager
	sessiontxn.GetTxnManager = func(sessionctx.Context) sessiontxn.TxnManager {
		return lockCtxTxnManager{forUpdateTS: 9527}
	}
	t.Cleanup(func() {
		sessiontxn.GetTxnManager = originalGetTxnManager
	})

	start := time.Unix(1, 0)
	sctx := &maxExecutionTimeTestContext{
		Context: mock.NewContext(),
		processInfo: &sessmgr.ProcessInfo{
			Time:             start,
			MaxExecutionTime: 1500,
		},
	}
	sctx.GetSessionVars().EnableSharedLockUpgrade = true
	sctx.GetSessionVars().MaxExecutionTime = 0

	lockCtx, err := newLockCtx(sctx, 123, 1, true)
	require.NoError(t, err)
	require.True(t, lockCtx.InShareMode)
	require.True(t, lockCtx.AllowSharedLockUpgrade)
	require.Equal(t, uint64(9527), lockCtx.ForUpdateTS)
	// DML's effective budget applies even when the SELECT timeout is disabled.
	require.Equal(t, start.Add(1500*time.Millisecond), lockCtx.MaxExecutionDeadline)
}

func TestMViewDeltaMergeSnapshotSelection(t *testing.T) {
	readSnapshot := &mviewSnapshotProbe{}
	forUpdateSnapshot := &mviewSnapshotProbe{}
	originalGetTxnManager := sessiontxn.GetTxnManager
	sessiontxn.GetTxnManager = func(sessionctx.Context) sessiontxn.TxnManager {
		return lockCtxTxnManager{
			readTS: 101, forUpdateTS: 202,
			readSnapshot: readSnapshot, forUpdateSnapshot: forUpdateSnapshot,
		}
	}
	t.Cleanup(func() { sessiontxn.GetTxnManager = originalGetTxnManager })

	for _, tc := range []struct {
		name     string
		builder  executorBuilder
		ts       uint64
		snapshot kv.Snapshot
	}{
		{name: "read", ts: 101, snapshot: readSnapshot},
		{name: "update", builder: executorBuilder{inUpdateStmt: true}, ts: 202, snapshot: forUpdateSnapshot},
		{name: "fast_refresh", builder: executorBuilder{inMViewDeltaMergeStmt: true}, ts: 202, snapshot: forUpdateSnapshot},
	} {
		b := tc.builder
		b.sctx = mock.NewContext()
		t.Run(tc.name+"/timestamp", func(t *testing.T) {
			ts, err := b.getSnapshotTS()
			require.NoError(t, err)
			require.Equal(t, tc.ts, ts)
		})
		t.Run(tc.name+"/snapshot", func(t *testing.T) {
			snapshot, err := b.getSnapshot()
			require.NoError(t, err)
			require.Same(t, tc.snapshot, snapshot)
		})
	}

	t.Run("explicit_snapshot", func(t *testing.T) {
		b := executorBuilder{
			sctx:                  mock.NewContext(),
			inMViewDeltaMergeStmt: true,
			forDataReaderBuilder:  true,
			dataReaderTS:          303,
		}
		ts, err := b.getSnapshotTS()
		require.NoError(t, err)
		require.Equal(t, uint64(303), ts)
	})
}

func TestMViewCompleteDeltaApplySnapshotSelection(t *testing.T) {
	readSnapshot := &mviewSnapshotProbe{}
	forUpdateSnapshot := &mviewSnapshotProbe{}
	originalGetTxnManager := sessiontxn.GetTxnManager
	sessiontxn.GetTxnManager = func(sessionctx.Context) sessiontxn.TxnManager {
		return lockCtxTxnManager{
			readTS: 101, forUpdateTS: 202,
			readSnapshot: readSnapshot, forUpdateSnapshot: forUpdateSnapshot,
		}
	}
	t.Cleanup(func() { sessiontxn.GetTxnManager = originalGetTxnManager })

	for _, tc := range []struct {
		name     string
		builder  executorBuilder
		ts       uint64
		snapshot kv.Snapshot
	}{
		{name: "read", ts: 101, snapshot: readSnapshot},
		{name: "update", builder: executorBuilder{inUpdateStmt: true}, ts: 202, snapshot: forUpdateSnapshot},
		{name: "complete_delta_apply", builder: executorBuilder{inMViewCompleteDeltaApplyStmt: true}, ts: 202, snapshot: forUpdateSnapshot},
	} {
		b := tc.builder
		b.sctx = mock.NewContext()
		t.Run(tc.name+"/timestamp", func(t *testing.T) {
			ts, err := b.getSnapshotTS()
			require.NoError(t, err)
			require.Equal(t, tc.ts, ts)
		})
		t.Run(tc.name+"/snapshot", func(t *testing.T) {
			snapshot, err := b.getSnapshot()
			require.NoError(t, err)
			require.Same(t, tc.snapshot, snapshot)
		})
	}

	t.Run("explicit_snapshot", func(t *testing.T) {
		b := executorBuilder{
			sctx:                          mock.NewContext(),
			inMViewCompleteDeltaApplyStmt: true,
			forDataReaderBuilder:          true,
			dataReaderTS:                  303,
		}
		ts, err := b.getSnapshotTS()
		require.NoError(t, err)
		require.Equal(t, uint64(303), ts)
	})
}

func TestMViewDataReaderBuilderSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapshot *plannercore.DataReaderSnapshot
		err      string
	}{
		{"nil_snapshot", nil, "snapshot is nil"},
		{"zero_ts", &plannercore.DataReaderSnapshot{}, "snapshot ts is zero"},
		{"nil_infoschema", &plannercore.DataReaderSnapshot{TS: 303}, "snapshot infoschema is nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := executorBuilder{}
			reader, err := b.newDataReaderBuilderWithSnapshot(nil, tc.snapshot)
			require.Nil(t, reader)
			require.EqualError(t, err, tc.err)
		})
	}

	originalGetTxnManager := sessiontxn.GetTxnManager
	sessiontxn.GetTxnManager = func(sessionctx.Context) sessiontxn.TxnManager {
		return lockCtxTxnManager{readTS: 101, forUpdateTS: 202}
	}
	t.Cleanup(func() { sessiontxn.GetTxnManager = originalGetTxnManager })

	for _, tc := range []struct {
		name    string
		builder executorBuilder
		ts      uint64
	}{
		{name: "read", ts: 101},
		{name: "fast_refresh", builder: executorBuilder{inMViewDeltaMergeStmt: true}, ts: 202},
		{name: "complete_delta_apply", builder: executorBuilder{inMViewCompleteDeltaApplyStmt: true}, ts: 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.builder
			sctx := mock.NewContext()
			b.sctx = sctx
			b.is = infoschema.MockInfoSchema(nil)
			plan := physicalop.PhysicalTableDual{RowCount: 1}.Init(sctx, &property.StatsInfo{RowCount: 1}, 0)
			snapshot := &plannercore.DataReaderSnapshot{TS: 303, InfoSchema: infoschema.MockInfoSchema(nil)}
			for _, explicit := range []bool{false, true} {
				name := "statement_snapshot"
				if explicit {
					name = "explicit_snapshot"
				}
				t.Run(name, func(t *testing.T) {
					var reader *dataReaderBuilder
					var err error
					if explicit {
						reader, err = b.newDataReaderBuilderWithSnapshot(plan, snapshot)
					} else {
						reader, err = b.newDataReaderBuilder(plan)
					}
					require.NoError(t, err)
					require.Same(t, plan, reader.plan)
					require.True(t, reader.forDataReaderBuilder)
					require.Equal(t, b.inMViewDeltaMergeStmt, reader.inMViewDeltaMergeStmt)
					require.Equal(t, b.inMViewCompleteDeltaApplyStmt, reader.inMViewCompleteDeltaApplyStmt)
					require.NotNil(t, reader.stmtCtxLock)
					require.NotNil(t, reader.once)
					ts, err := reader.getSnapshotTS()
					require.NoError(t, err)
					if explicit {
						require.Equal(t, snapshot.TS, ts)
						require.Same(t, snapshot.InfoSchema, reader.is)
						require.True(t, reader.isStaleness)
					} else {
						require.Equal(t, tc.ts, ts)
						require.Same(t, b.is, reader.is)
						require.False(t, reader.isStaleness)
					}
				})
			}
			require.False(t, b.forDataReaderBuilder)
			require.False(t, b.isStaleness)
			require.Zero(t, b.dataReaderTS)
			require.Nil(t, b.stmtCtxLock)
		})
	}
}

type recordingLockTxn struct {
	kv.Transaction
	calls [][]kv.Key
}

func (t *recordingLockTxn) LockKeys(_ context.Context, _ *kv.LockCtx, keys ...kv.Key) error {
	cp := make([]kv.Key, len(keys))
	for i, k := range keys {
		cp[i] = append(kv.Key(nil), k...)
	}
	t.calls = append(t.calls, cp)
	return nil
}

type recordingLockContext struct {
	sessionctx.Context
	txn *recordingLockTxn
}

func (c *recordingLockContext) Txn(bool) (kv.Transaction, error) {
	return c.txn, nil
}

type scriptedHandleChild struct {
	exec.BaseExecutor
	batches [][]int64
	idx     int
}

func (c *scriptedHandleChild) Open(context.Context) error {
	c.idx = 0
	return nil
}

func (c *scriptedHandleChild) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if c.idx >= len(c.batches) {
		return nil
	}
	for _, h := range c.batches[c.idx] {
		req.AppendInt64(0, h)
	}
	c.idx++
	return nil
}

func TestSelectLockExecResetsKeys(t *testing.T) {
	originalGetTxnManager := sessiontxn.GetTxnManager
	sessiontxn.GetTxnManager = func(sessionctx.Context) sessiontxn.TxnManager {
		return lockCtxTxnManager{forUpdateTS: 9527}
	}
	t.Cleanup(func() {
		sessiontxn.GetTxnManager = originalGetTxnManager
	})

	const tblID int64 = 42
	keyFor := func(h int64) kv.Key {
		return tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(h))
	}

	newLockExec := func(lockType ast.SelectLockType, nativeForShare bool) (*SelectLockExec, *scriptedHandleChild, *recordingLockTxn) {
		txn := &recordingLockTxn{}
		baseCtx := mock.NewContext()
		baseCtx.GetSessionVars().EnableSelectForShare = nativeForShare
		sctx := &recordingLockContext{Context: baseCtx, txn: txn}
		idCol := &expression.Column{Index: 0, UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
		schema := expression.NewSchema(idCol)
		child := &scriptedHandleChild{
			BaseExecutor: exec.NewBaseExecutor(sctx, schema, 1),
		}
		lockExec := &SelectLockExec{
			BaseExecutor: exec.NewBaseExecutor(sctx, schema, 2, child),
			Lock:         &ast.SelectLockInfo{LockType: lockType},
			tblID2Handle: map[int64][]plannerutil.HandleCols{
				tblID: {plannerutil.NewIntHandleCols(idCol)},
			},
		}
		return lockExec, child, txn
	}

	for _, tc := range []struct {
		name           string
		lockType       ast.SelectLockType
		nativeForShare bool
	}{
		{name: "FOR UPDATE", lockType: ast.SelectLockForUpdate, nativeForShare: false},
		{name: "FOR SHARE", lockType: ast.SelectLockForShare, nativeForShare: true},
	} {
		t.Run("Close clears keys after early stop/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			lockExec, child, txn := newLockExec(tc.lockType, tc.nativeForShare)
			chk := exec.NewFirstChunk(lockExec)

			// First invocation buffers row 1 and closes before EOF.
			child.batches = [][]int64{{1}}
			require.NoError(t, lockExec.Open(ctx))
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.Empty(t, txn.calls)
			require.Len(t, lockExec.keys, 1)
			require.NoError(t, lockExec.Close())
			require.Nil(t, lockExec.keys)

			// Second invocation drains row 2 to EOF and must lock only row 2.
			child.batches = [][]int64{{2}}
			require.NoError(t, lockExec.Open(ctx))
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 0, chk.NumRows())
			require.NoError(t, lockExec.Close())

			require.Len(t, txn.calls, 1)
			require.Equal(t, []kv.Key{keyFor(2)}, txn.calls[0])
		})

		t.Run("Open clears keys without Close/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			lockExec, child, txn := newLockExec(tc.lockType, tc.nativeForShare)
			chk := exec.NewFirstChunk(lockExec)

			// Buffer row 1, then reopen directly without calling Close.
			child.batches = [][]int64{{1}}
			require.NoError(t, lockExec.Open(ctx))
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.Len(t, lockExec.keys, 1)

			child.batches = [][]int64{{2}}
			require.NoError(t, lockExec.Open(ctx))
			require.Empty(t, lockExec.keys)
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 0, chk.NumRows())
			require.NoError(t, lockExec.Close())

			require.Len(t, txn.calls, 1)
			require.Equal(t, []kv.Key{keyFor(2)}, txn.calls[0])
		})

		t.Run("EOF handoff clears keys on repeated Next/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			lockExec, child, txn := newLockExec(tc.lockType, tc.nativeForShare)
			chk := exec.NewFirstChunk(lockExec)

			child.batches = [][]int64{{1}}
			require.NoError(t, lockExec.Open(ctx))
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 0, chk.NumRows())
			require.Nil(t, lockExec.keys)

			// A repeated Next after EOF must not re-lock stale keys from the previous batch.
			require.NoError(t, lockExec.Next(ctx, chk))
			require.Equal(t, 0, chk.NumRows())
			require.NoError(t, lockExec.Close())

			require.Len(t, txn.calls, 2)
			require.Equal(t, []kv.Key{keyFor(1)}, txn.calls[0])
			require.Empty(t, txn.calls[1])
		})
	}
}
