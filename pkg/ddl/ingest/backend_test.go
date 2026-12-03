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

package ingest

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/local"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

type backendTestDiskRoot struct {
	DiskRoot
	precheck     func() error
	shouldImport bool
}

func (d *backendTestDiskRoot) PreCheckUsage() error {
	if d.precheck != nil {
		return d.precheck()
	}
	return nil
}

func (*backendTestDiskRoot) UpdateUsage() {}

func (d *backendTestDiskRoot) ShouldImport() bool { return d.shouldImport }

func (*backendTestDiskRoot) UsageInfo() string { return "test disk usage" }

func setBackendTestDiskRoot(t *testing.T, diskRoot *backendTestDiskRoot) {
	oldDiskRoot := LitDiskRoot
	LitDiskRoot = diskRoot
	t.Cleanup(func() { LitDiskRoot = oldDiskRoot })
}

func newBackendForDiskPressureTest(t *testing.T) *litBackendCtx {
	ctx := context.Background()
	cfg := &local.BackendConfig{
		LocalStoreDir:     t.TempDir(),
		MemTableSize:      1 << 20,
		MaxOpenFiles:      128,
		CheckpointEnabled: true,
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(globalCfg *config.Config) { globalCfg.TempDir = cfg.LocalStoreDir })
	be, err := local.NewBackendForTest(ctx, *cfg, nil)
	require.NoError(t, err)
	t.Cleanup(be.CloseEngineMgr)
	bc := newBackendContext(ctx, 1, be, cfg, nil, NewMemRootImpl(math.MaxInt64), nil, 1, 1, nil)
	t.Cleanup(func() {
		require.NoError(t, bc.FinishAndUnregisterEngines(OptCloseEngines|OptCleanData))
	})
	return bc
}

func registerBackendTestEngines(t *testing.T, bc *litBackendCtx) []*engineInfo {
	tbl := tables.MockTableFromMeta(&model.TableInfo{Name: ast.NewCIStr("t")})
	// The lock order must follow the writer order, which need not be ascending.
	engines, err := bc.Register([]int64{9, 3}, []bool{false, false}, tbl)
	require.NoError(t, err)
	return []*engineInfo{engines[0].(*engineInfo), engines[1].(*engineInfo)}
}

func requireBackendWriterLocks(t *testing.T, engines []*engineInfo, locked bool) {
	t.Helper()
	for _, ei := range engines {
		canWrite := ei.flushLock.TryRLock()
		if canWrite {
			ei.flushLock.RUnlock()
		}
		require.Equal(t, !locked, canWrite, "writer lock for index %d", ei.indexID)
	}
}

func TestCreateLocalBackendChecksDiskBeforeOpen(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) { cfg.TempDir = t.TempDir() })
	oldMemRoot := LitMemRoot
	LitMemRoot = NewMemRootImpl(math.MaxInt64)
	t.Cleanup(func() { LitMemRoot = oldMemRoot })
	diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	checks := 0
	setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error {
		checks++
		return diskErr
	}})
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/ingest/skipCreateLocalBackend", "return")
	for _, checkDup := range []bool{false, true} {
		job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{}}
		cfg, be, err := CreateLocalBackend(context.Background(), nil, job, true, checkDup, 0)
		require.ErrorIs(t, err, diskErr)
		require.True(t, dbterror.ErrIngestCheckEnvFailed.Equal(err))
		require.Nil(t, cfg)
		require.Nil(t, be)
	}
	require.Equal(t, 2, checks)
}

func TestCreateLocalBackendCloudSortSkipsDiskCheck(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) { cfg.TempDir = t.TempDir() })
	oldMemRoot := LitMemRoot
	LitMemRoot = NewMemRootImpl(math.MaxInt64)
	t.Cleanup(func() { LitMemRoot = oldMemRoot })
	setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error {
		t.Fatal("cloud sort should not check local sort disk admission")
		return nil
	}})
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/ingest/skipCreateLocalBackend", "return")
	job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{UseCloudStorage: true}}
	cfg, _, err := CreateLocalBackend(context.Background(), nil, job, true, false, 0)
	require.NoError(t, err)
	require.NotNil(t, cfg)
}

func TestRegisterChecksDiskBeforeEveryEngine(t *testing.T) {
	diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	for _, rejectAt := range []int{1, 2} {
		t.Run(string(rune('0'+rejectAt)), func(t *testing.T) {
			checks := 0
			setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error {
				checks++
				if checks == rejectAt {
					return diskErr
				}
				return nil
			}})
			bc := newBackendForDiskPressureTest(t)
			tbl := tables.MockTableFromMeta(&model.TableInfo{Name: ast.NewCIStr("t")})
			engines, err := bc.Register([]int64{9, 3}, []bool{false, false}, tbl)
			require.ErrorIs(t, err, diskErr)
			require.Nil(t, engines)
			require.Empty(t, bc.engines)
			require.Equal(t, rejectAt, checks)
			for _, indexID := range []int64{9, 3} {
				_, engineUUID := backend.MakeUUID("t", indexID)
				require.NoDirExists(t, filepath.Join(bc.cfg.LocalStoreDir, engineUUID.String()))
			}
			entries, err := os.ReadDir(bc.cfg.LocalStoreDir)
			require.NoError(t, err)
			require.Empty(t, entries, "previously opened engines must be cleaned up on admission failure")
		})
	}
}

func TestRegisterPreservesEngineDataOnAdmissionFailure(t *testing.T) {
	for _, rejectAt := range []int{1, 2} {
		t.Run(string(rune('0'+rejectAt)), func(t *testing.T) {
			root := t.TempDir()
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(cfg *config.Config) { cfg.TempDir = root })
			// A resumed checkpoint may skip these rows because both indexes were
			// flushed locally. Rejecting another engine must preserve their data.
			var paths []string
			for _, indexID := range []int64{9, 3} {
				_, engineUUID := backend.MakeUUID("t", indexID)
				path := filepath.Join(root, engineUUID.String())
				paths = append(paths, path)
				db, err := pebble.Open(path, &pebble.Options{})
				require.NoError(t, err)
				require.NoError(t, db.Set([]byte("persisted-index-key"), []byte("persisted-value"), pebble.Sync))
				require.NoError(t, db.Flush())
				require.NoError(t, db.Close())
			}
			func() {
				ctx := context.Background()
				cfg := &local.BackendConfig{
					LocalStoreDir: root, MemTableSize: 1 << 20,
					MaxOpenFiles: 128, CheckpointEnabled: true,
				}
				be, err := local.NewBackendForTest(ctx, *cfg, nil)
				require.NoError(t, err)
				defer be.CloseEngineMgr()
				cpMgr := &CheckpointManager{
					ts: 1, localDataIsValid: true,
					flushedKeyLowWatermark: []byte("persisted-index-key"),
				}
				bc := newBackendContext(ctx, 1, be, cfg, nil, NewMemRootImpl(math.MaxInt64), nil, 1, 1, cpMgr)
				defer func() {
					require.NoError(t, bc.FinishAndUnregisterEngines(OptCloseEngines))
				}()
				diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
				checks := 0
				setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error {
					checks++
					if checks == rejectAt {
						return diskErr
					}
					return nil
				}})
				tbl := tables.MockTableFromMeta(&model.TableInfo{Name: ast.NewCIStr("t")})
				engines, err := bc.Register([]int64{9, 3}, []bool{false, false}, tbl)
				require.ErrorIs(t, err, diskErr)
				require.Nil(t, engines)
				require.Empty(t, bc.engines)
				require.Empty(t, bc.engineOrder)
				require.True(t, cpMgr.IsKeyProcessed([]byte("persisted-index-key")))
			}()
			// The caller closes the backend before a later attempt resumes it.
			for _, path := range paths {
				db, err := pebble.Open(path, &pebble.Options{ReadOnly: true})
				require.NoError(t, err)
				value, closer, err := db.Get([]byte("persisted-index-key"))
				require.NoError(t, err)
				require.Equal(t, "persisted-value", string(value))
				require.NoError(t, closer.Close())
				require.NoError(t, db.Close())
			}
		})
	}
}

func TestRegisterReusesEnginesUnderDiskPressure(t *testing.T) {
	diskRoot := &backendTestDiskRoot{}
	setBackendTestDiskRoot(t, diskRoot)
	bc := newBackendForDiskPressureTest(t)
	engines := registerBackendTestEngines(t, bc)
	diskRoot.precheck = func() error {
		t.Fatal("reusing registered engines must not check new-engine admission")
		return nil
	}
	reused, err := bc.Register([]int64{9, 3}, []bool{false, false}, nil)
	require.NoError(t, err)
	require.Same(t, engines[0], reused[0])
	require.Same(t, engines[1], reused[1])
}

func TestRegisterRejectsDifferentEngineOrder(t *testing.T) {
	setBackendTestDiskRoot(t, &backendTestDiskRoot{})
	bc := newBackendForDiskPressureTest(t)
	registerBackendTestEngines(t, bc)
	engines, err := bc.Register([]int64{3, 9}, []bool{false, false}, nil)
	require.ErrorContains(t, err, "engines index ID order mismatch")
	require.Nil(t, engines)
	// Once the old engines are unregistered, a new writer order is allowed.
	require.NoError(t, bc.FinishAndUnregisterEngines(OptCloseEngines|OptCleanData))
	tbl := tables.MockTableFromMeta(&model.TableInfo{Name: ast.NewCIStr("t")})
	engines, err = bc.Register([]int64{3, 9}, []bool{false, false}, tbl)
	require.NoError(t, err)
	require.Len(t, engines, 2)
}

func TestIngestDiskPressureHoldsWriterLocks(t *testing.T) {
	for _, importFails := range []bool{false, true} {
		name, mockResult := "success", "return(false)"
		if importFails {
			name, mockResult = "import failure", "return(true)"
		}
		t.Run(name, func(t *testing.T) {
			setBackendTestDiskRoot(t, &backendTestDiskRoot{shouldImport: true})
			bc := newBackendForDiskPressureTest(t)
			engines := registerBackendTestEngines(t, bc)
			imports, checkpoints := 0, 0
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/ingest/beforeImportAndReset", func(int64) {
				imports++
				requireBackendWriterLocks(t, engines, true)
			})
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/ingest/mockImportAndReset", mockResult)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/ingest/beforeAdvanceWatermark", func(imported bool) {
				checkpoints++
				require.True(t, imported)
				requireBackendWriterLocks(t, engines, true)
			})
			err := bc.IngestIfQuotaExceeded(context.Background(), 1, 1)
			if importFails {
				require.EqualError(t, err, "mock import and reset failed")
				require.Equal(t, 1, imports)
				require.Zero(t, checkpoints)
			} else {
				require.NoError(t, err)
				require.Equal(t, len(engines), imports)
				require.Equal(t, 1, checkpoints)
			}
			requireBackendWriterLocks(t, engines, false)
			require.False(t, bc.flushing.Load())
		})
	}
}

func TestIngestPeriodicFlushReleasesWriterLocks(t *testing.T) {
	setBackendTestDiskRoot(t, &backendTestDiskRoot{})
	bc := newBackendForDiskPressureTest(t)
	engines := registerBackendTestEngines(t, bc)
	bc.updateInterval = 0
	checkpoints := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/ingest/beforeAdvanceWatermark", func(imported bool) {
		checkpoints++
		require.False(t, imported)
		requireBackendWriterLocks(t, engines, false)
	})
	require.NoError(t, bc.IngestIfQuotaExceeded(context.Background(), 1, 1))
	require.Equal(t, 1, checkpoints)
	requireBackendWriterLocks(t, engines, false)
}

func TestIngestDiskPressureFlushFailureReleasesWriterLocks(t *testing.T) {
	setBackendTestDiskRoot(t, &backendTestDiskRoot{shouldImport: true})
	bc := newBackendForDiskPressureTest(t)
	engines := registerBackendTestEngines(t, bc)
	// Remove the underlying engine while leaving its wrapper in the backend
	// context, so flushing it returns a real engine-not-found error.
	require.NoError(t, bc.backend.CloseEngine(context.Background(), engines[0].cfg, engines[0].uuid))
	require.NoError(t, bc.backend.CleanupEngine(context.Background(), engines[0].uuid))
	err := bc.IngestIfQuotaExceeded(context.Background(), 1, 1)
	require.ErrorContains(t, err, "not found")
	requireBackendWriterLocks(t, engines, false)
	require.False(t, bc.flushing.Load())
}

func TestIngestDiskPressureLockOrderAndCancellation(t *testing.T) {
	setBackendTestDiskRoot(t, &backendTestDiskRoot{shouldImport: true})
	bc := newBackendForDiskPressureTest(t)
	engines := registerBackendTestEngines(t, bc)
	lockOrder := make(chan int64, len(engines))
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/ingest/beforeFlushEngineLock", func(indexID int64) {
		lockOrder <- indexID
	})
	var imports atomic.Int32
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/ingest/beforeImportAndReset", func(int64) { imports.Add(1) })
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/ingest/mockImportAndReset", "return(false)")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Simulate a chunk writer holding its first engine while the pressure flush
	// starts. The flush must wait on this engine before taking later locks.
	engines[0].flushLock.RLock()
	done := make(chan error, 1)
	go func() { done <- bc.IngestIfQuotaExceeded(ctx, 1, 1) }()
	var firstIndexID int64
	select {
	case firstIndexID = <-lockOrder:
	case <-time.After(10 * time.Second):
		engines[0].flushLock.RUnlock()
		t.Fatal("ingest did not attempt to lock an engine")
	}
	cancel()
	engines[0].flushLock.RUnlock()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("ingest did not release the writer locks after cancellation")
	}
	require.Equal(t, int64(9), firstIndexID)
	require.Zero(t, imports.Load())
	requireBackendWriterLocks(t, engines, false)
	require.False(t, bc.flushing.Load())
}
