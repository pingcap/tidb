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
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	engine1ID := uuid.New()
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engine1ID))
	require.Equal(t, 1, syncMapLen(&em.engines))
	_, ok := em.engines.Load(engine1ID)
	require.True(t, ok)
	require.True(t, ctrl.Satisfied())
	require.Len(t, em.engineFileSizes(), 1)

	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engine1ID))
	require.Equal(t, 0, int(em.getImportedKVCount(engine1ID)))
	// close non-existent engine
	require.ErrorContains(t, em.closeEngine(ctx, &backend.EngineConfig{}, uuid.New()), "does not exist")

	// reset non-existent engine should work
	require.NoError(t, em.resetEngine(ctx, uuid.New(), false))
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.resetEngine(ctx, engine1ID, false))
	require.Equal(t, 1, syncMapLen(&em.engines))
	_, ok = em.engines.Load(engine1ID)
	require.True(t, ok)
	require.True(t, ctrl.Satisfied())

	require.NoError(t, em.cleanupEngine(ctx, uuid.New()))
	require.NoError(t, em.cleanupEngine(ctx, engine1ID))
	require.Equal(t, 0, syncMapLen(&em.engines))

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
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)

	observedCore, observedLogs := observer.New(zapcore.DebugLevel)
	backendConfig := getBackendConfig(t)
	pool := newBufferPool()
	t.Cleanup(pool.Destroy)
	em, err := newEngineManager(backendConfig, storeHelper, log.Wrap(zap.New(observedCore)), pool)
	require.NoError(t, err)
	defer em.close()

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

	// Partial open failure (e.g. PD GetTS error) closes Pebble without publishing a
	// half-initialized engine, preserves KeepSortDir files, and lets retries reopen cleanly.
	partialID := uuid.New()
	sstDir := engineSSTDir(backendConfig.LocalStoreDir, partialID)
	require.NoError(t, os.MkdirAll(sstDir, 0o750))
	sentinelSST := path.Join(sstDir, "existing.sst")
	require.NoError(t, os.WriteFile(sentinelSST, []byte("sst"), 0o600))

	healthyID := uuid.New()
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, healthyID))
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), errors.New("pd get ts failed"))
	require.ErrorContains(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, partialID), "pd get ts failed")
	_, ok = em.engines.Load(partialID)
	require.False(t, ok)
	require.FileExists(t, sentinelSST)

	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, partialID))
	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	// If an engine entry already exists in em.engines (loaded == true) and reopen fails,
	// openEngine clears engine.db before unlocking so db is closed once, flush/cleanup
	// return errorEngineClosed instead of dereferencing nil db, and retry succeeds.
	loadedID := uuid.New()
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, loadedID))
	existingVal, ok := em.engines.Load(loadedID)
	require.True(t, ok)
	existing := existingVal.(*Engine)
	require.NoError(t, existing.Close())

	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), errors.New("pd get ts failed"))
	require.ErrorContains(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, loadedID), "pd get ts failed")
	require.Nil(t, existing.getDB())
	require.ErrorIs(t, em.flushAllEngines(ctx), errorEngineClosed)

	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(2), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{KeepSortDir: true}, loadedID))
	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	var nilBackend *Backend
	nilBackend.CleanupAllLocalEngines(ctx)
	(&Backend{}).CleanupAllLocalEngines(ctx)
}
