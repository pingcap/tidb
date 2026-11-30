// Copyright 2023 PingCAP, Inc.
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

package ingestctrl

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/br/pkg/mock/mocklocal"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func getBackendConfig(t *testing.T) BackendConfig {
	return BackendConfig{
		MemTableSize:                config.DefaultEngineMemCacheSize,
		MaxOpenFiles:                1000,
		DisableAutomaticCompactions: true,
		LocalStoreDir:               path.Join(t.TempDir(), "sorted-kv"),
		DupeDetectEnabled:           false,
		DuplicateDetectOpt:          common.DupDetectOpt{},
		WorkerConcurrency:           toAtomic(8),
		LocalWriterMemCacheSize:     config.DefaultLocalWriterMemCacheSize,
		CheckpointEnabled:           false,
	}
}

func TestEngineManager(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)
	ctx := context.Background()
	syncMapLen := func(m *sync.Map) int {
		count := 0
		m.Range(func(key, value any) bool {
			count++
			return true
		})
		return count
	}
	isEmptyDir := func(name string) bool {
		f, err := os.Open(name)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.Readdirnames(1) // Or f.Readdir(1)
		if err == io.EOF {
			return true
		}
		require.Fail(t, err.Error())
		return false
	}

	backendConfig := getBackendConfig(t)
	pool := newBufferPool()
	t.Cleanup(pool.Destroy)
	em, err := newEngineManager(backendConfig, storeHelper, log.L(), pool)
	require.NoError(t, err)
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(1), int64(0), nil)
	engine1ID := uuid.New()
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engine1ID))
	require.Equal(t, 1, syncMapLen(&em.engines))
	engineVal, ok := em.engines.Load(engine1ID)
	require.True(t, ok)
	engine := engineVal.(*Engine)
	oldTS := engine.TS
	require.NotZero(t, oldTS)
	engine.TotalSize.Store(1)
	require.True(t, ctrl.Satisfied())
	require.Len(t, em.engineFileSizes(), 1)

	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engine1ID))
	dbBeforeReset := engine.getDB()
	require.Equal(t, 0, int(em.getImportedKVCount(engine1ID)))
	// close non-existent engine
	require.ErrorContains(t, em.closeEngine(ctx, &backend.EngineConfig{}, uuid.New()), "does not exist")

	// reset non-existent engine should work
	require.NoError(t, em.resetEngine(ctx, uuid.New(), false))
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), errors.New("PD unavailable"))
	require.ErrorContains(t, em.resetEngine(ctx, engine1ID, false), "PD unavailable")
	require.Zero(t, engine.TS)
	require.Zero(t, engine.TotalSize.Load())
	require.NotSame(t, dbBeforeReset, engine.getDB())

	importBackend := &Backend{Ingestor: &Ingestor{pdCli: &mockPdClient{}}, engineMgr: em}
	require.NoError(t, importBackend.ImportEngine(ctx, engine1ID, 0, 0))
	require.Zero(t, engine.TS)
	// Simulate data written after reset; TS allocation must precede its import.
	engine.TotalSize.Store(1)
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), errors.New("PD still unavailable"))
	require.ErrorContains(t, importBackend.ImportEngine(ctx, engine1ID, 0, 0), "PD still unavailable")
	require.Zero(t, engine.TS)

	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(2), int64(0), nil)
	require.ErrorContains(t, importBackend.ImportEngine(ctx, engine1ID, 0, 0), "could not find first pair")
	require.NotZero(t, engine.TS)
	require.NotEqual(t, oldTS, engine.TS)
	value, closer, err := engine.getDB().Get(engineMetaKey)
	require.NoError(t, err)
	require.NotEmpty(t, value)
	require.NoError(t, closer.Close())
	recoveredTS := engine.TS
	require.NoError(t, engine.Close())
	reopenedDB, err := em.openEngineDB(engine1ID, false)
	require.NoError(t, err)
	engine.db.Store(reopenedDB)
	engine.engineMeta = engineMeta{}
	require.NoError(t, engine.loadEngineMeta())
	require.Equal(t, recoveredTS, engine.TS)

	engine.TotalSize.Store(0)
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(3), int64(0), nil)
	require.NoError(t, em.resetEngine(ctx, engine1ID, false))
	require.NotEqual(t, oldTS, engine.TS)
	require.NotZero(t, engine.TS)
	require.Equal(t, int64(0), engine.TotalSize.Load())
	require.Equal(t, 1, syncMapLen(&em.engines))
	_, ok = em.engines.Load(engine1ID)
	require.True(t, ok)
	require.True(t, ctrl.Satisfied())
	require.NoError(t, em.resetEngine(ctx, engine1ID, true))
	require.Zero(t, engine.TS)

	require.NoError(t, em.cleanupEngine(ctx, uuid.New()))
	require.NoError(t, em.cleanupEngine(ctx, engine1ID))
	require.Equal(t, 0, syncMapLen(&em.engines))

	// Simulate a restart after writes to an engine whose reset failed to get a TS.
	recoveryID := uuid.New()
	recoveryDB, err := em.openEngineDB(recoveryID, false)
	require.NoError(t, err)
	recoveryMeta := &engineMeta{}
	recoveryMeta.TotalSize.Store(1)
	require.NoError(t, saveEngineMetaToDB(recoveryMeta, recoveryDB))
	require.NoError(t, recoveryDB.Flush())
	require.NoError(t, recoveryDB.Close())
	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, recoveryID))
	recoveryVal, ok := em.engines.Load(recoveryID)
	require.True(t, ok)
	recoveryEngine := recoveryVal.(*Engine)
	require.Zero(t, recoveryEngine.TS)
	require.Equal(t, int64(1), recoveryEngine.TotalSize.Load())
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(4), int64(0), nil)
	require.ErrorContains(t, importBackend.ImportEngine(ctx, recoveryID, 0, 0), "could not find first pair")
	require.NotZero(t, recoveryEngine.TS)
	recoveredTS = recoveryEngine.TS
	require.NoError(t, recoveryEngine.Close())
	em.engines.Delete(recoveryID)
	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, recoveryID))
	recoveryVal, ok = em.engines.Load(recoveryID)
	require.True(t, ok)
	require.Equal(t, recoveredTS, recoveryVal.(*Engine).TS)
	require.NoError(t, em.cleanupEngine(ctx, recoveryID))

	require.True(t, isEmptyDir(backendConfig.LocalStoreDir))
	em.close()
}

func TestOpenDuplicateDBCleansUpAfterFailure(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	storeDir := path.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(storeDir, []byte("x"), 0o600))

	db, err := openDuplicateDB(storeDir)
	require.Error(t, err)
	require.Nil(t, db)
}
func TestCleanupAllLocalEnginesLogsErrorOnly(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)

	observedCore, observedLogs := observer.New(zapcore.DebugLevel)
	backendConfig := getBackendConfig(t)
	pool := newBufferPool()
	t.Cleanup(pool.Destroy)
	em, err := newEngineManager(backendConfig, storeHelper, log.Wrap(zap.New(observedCore)), pool)
	require.NoError(t, err)

	ctx := context.Background()
	engineID := uuid.New()
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))

	engineVal, ok := em.engines.Load(engineID)
	require.True(t, ok)
	engineVal.(*Engine).ingestErr.Set(errors.New("injected finishWrite error"))

	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	logEntries := observedLogs.FilterMessage("cleanup all local engines failed").All()
	require.Len(t, logEntries, 1)
	require.Contains(t, logEntries[0].ContextMap()["error"], "injected finishWrite error")

	em.close()
}
