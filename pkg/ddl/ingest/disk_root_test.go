// Copyright 2022 PingCAP, Inc.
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
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/br/pkg/mock/mocklocal"
	"github.com/pingcap/tidb/pkg/ingestor/ingestctrl"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/size"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestDiskRootBufferedUsage(t *testing.T) {
	ctx := context.Background()
	storeHelper := mocklocal.NewMockStoreHelper(gomock.NewController(t))
	storeHelper.EXPECT().GetTiKVCodec().Return(keyspace.CodecV1).AnyTimes()
	cfg := ingestctrl.BackendConfig{
		LocalStoreDir:           filepath.Join(t.TempDir(), "sorted-kv"),
		MemTableSize:            1 << 20,
		LocalWriterMemCacheSize: 1 << 20,
	}
	b, err := ingestctrl.NewBackendForTest(ctx, cfg, storeHelper)
	require.NoError(t, err)
	t.Cleanup(b.Close)
	engineID := uuid.New()
	engineCfg := generateLocalEngineConfig(1)
	require.True(t, engineCfg.Local.SkipMergeOnLowDisk)
	require.NoError(t, b.OpenEngine(ctx, engineCfg, engineID))
	t.Cleanup(func() {
		require.NoError(t, b.CloseEngine(ctx, engineCfg, engineID))
	})
	w, err := b.LocalWriter(ctx, &backend.LocalWriterConfig{}, engineID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := w.Close(ctx)
		require.NoError(t, err)
	})
	for _, key := range []string{"k2", "k1"} {
		require.NoError(t, w.AppendRows(ctx, nil, kv.MakeRowsFromKvPairs([]common.KvPair{
			{Key: []byte(key), Val: []byte("value")},
		})))
	}
	_, _, diskSize, memSize := ingestctrl.CheckDiskQuota(b, math.MaxInt64)
	require.Positive(t, memSize)
	require.Less(t, memSize, int64(899))

	quota := vardef.DDLDiskQuota.Load()
	t.Cleanup(func() { vardef.DDLDiskQuota.Store(quota) })
	vardef.DDLDiskQuota.Store(math.MaxUint64)
	d, ok := NewDiskRootImpl(cfg.LocalStoreDir).(*diskRootImpl)
	require.True(t, ok)
	d.Add(1, &litBackendCtx{backend: b})
	t.Cleanup(func() { d.Remove(1) })
	d.UpdateUsage()

	t.Run("filesystem reserves buffered output", func(t *testing.T) {
		d.capacity, d.used = 1000, 899-uint64(memSize)
		require.False(t, d.ShouldImport())
		d.used++
		require.True(t, d.ShouldImport())
	})
	t.Run("quota includes buffered output without filesystem stats", func(t *testing.T) {
		d.capacity, d.used = 0, 0
		vardef.DDLDiskQuota.Store(uint64(diskSize + memSize))
		require.False(t, d.ShouldImport())
		vardef.DDLDiskQuota.Store(uint64(diskSize + memSize - 1))
		require.True(t, d.ShouldImport())
		vardef.DDLDiskQuota.Store(math.MaxUint64)
		require.False(t, d.ShouldImport())
	})

	vardef.DDLDiskQuota.Store(math.MaxUint64)
	d.getStorageSize = func(string) (common.StorageSize, error) {
		// The filesystem snapshot predates the flush, but the writer has
		// cleared its estimate by the time the probe returns.
		sz := common.StorageSize{Capacity: 1000, Available: 101}
		require.NoError(t, b.FlushEngine(ctx, engineID))
		return sz, nil
	}
	d.UpdateUsage()
	require.True(t, d.ShouldImport())
	d.getStorageSize = common.GetStorageSize

	_, _, diskSize, memSize = ingestctrl.CheckDiskQuota(b, math.MaxInt64)
	require.Greater(t, diskSize, int64(1))
	require.Zero(t, memSize)
	for range 2 {
		d.UpdateUsage()
		d.capacity, d.used = 1000, 899
		// Flushed output is already included in filesystem usage.
		require.False(t, d.ShouldImport())
	}
}

type diskUsageTracker struct {
	diskSize uint64
	memSize  uint64
}

func (r diskUsageTracker) GetDiskUsage() (diskSize, memSize uint64) {
	return r.diskSize, r.memSize
}

func TestDiskRootAggregatesBufferedUsage(t *testing.T) {
	quota := vardef.DDLDiskQuota.Load()
	t.Cleanup(func() { vardef.DDLDiskQuota.Store(quota) })
	d, ok := NewDiskRootImpl(t.TempDir()).(*diskRootImpl)
	require.True(t, ok)
	d.Add(1, diskUsageTracker{diskSize: 100, memSize: 10})
	t.Cleanup(func() { d.Remove(1) })

	t.Run("two backends", func(t *testing.T) {
		d.Add(2, diskUsageTracker{diskSize: 200, memSize: 30})
		t.Cleanup(func() { d.Remove(2) })
		d.UpdateUsage()
		d.capacity, d.used = 1000, 859
		vardef.DDLDiskQuota.Store(340)
		require.False(t, d.ShouldImport())
		require.Equal(t, "disk usage: 859/1000, backend usage: 300, estimated buffered output: 40", d.UsageInfo())
		d.used++
		require.True(t, d.ShouldImport())
		d.used--
		vardef.DDLDiskQuota.Store(339)
		require.True(t, d.ShouldImport())
	})

	d.UpdateUsage()
	d.capacity, d.used = 1000, 860
	vardef.DDLDiskQuota.Store(110)
	require.False(t, d.ShouldImport())
	vardef.DDLDiskQuota.Store(109)
	require.True(t, d.ShouldImport())
}

func TestDiskRootConcurrentPreCheck(t *testing.T) {
	d, ok := NewDiskRootImpl(t.TempDir()).(*diskRootImpl)
	require.True(t, ok)
	d.getStorageSize = func(string) (common.StorageSize, error) {
		return common.StorageSize{Capacity: 1000, Available: 99}, nil
	}

	// Exercise the low-disk warning while another job updates the counters.
	var wg sync.WaitGroup
	wg.Go(d.UpdateUsage)
	err := d.PreCheckUsage()
	wg.Wait()
	if runtime.GOOS == "darwin" {
		require.NoError(t, err)
	} else {
		require.True(t, dbterror.ErrIngestCheckEnvFailed.Equal(err))
	}
}

func TestRiskOfDiskFull(t *testing.T) {
	require.Equal(t, uint64(10), common.MinFreeDiskBytes(100))
	require.Equal(t, uint64(11), common.MinFreeDiskBytes(101))
	require.False(t, riskOfDiskFull(11, 100))
	require.False(t, riskOfDiskFull(10, 100))
	require.True(t, riskOfDiskFull(9, 100))
	require.False(t, riskOfDiskFull(11, 101))
	require.True(t, riskOfDiskFull(10, 101))
}

func TestCheckLocalSortDiskSpace(t *testing.T) {
	const execID = "10.0.1.8:4000"
	tests := []struct {
		name    string
		check   localSortDiskSpaceCheck
		wantErr bool
		errMsgs []string
		notMsgs []string
	}{
		{
			name: "enough space",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          7 * size.GB,
				totalCapacityBytes:      20 * size.GB,
				currentTaskRuntimeSlots: 2,
			},
		},
		{
			name: "available space equal to required space",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          6 * size.GB,
				totalCapacityBytes:      20 * size.GB,
				currentTaskRuntimeSlots: 2,
			},
			wantErr: true,
			errMsgs: []string{
				"6442450944 bytes available; available free disk space must be greater than 6442450944 bytes",
			},
			notMsgs: []string{
				"6442450944 bytes required",
			},
		},
		{
			name: "above 10 percent but insufficient for current task",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          2 * size.GB,
				totalCapacityBytes:      10 * size.GB,
				currentTaskRuntimeSlots: 1,
			},
			wantErr: true,
		},
		{
			name: "quota cap leaves enough space",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          121 * size.GB,
				totalCapacityBytes:      200 * size.GB,
				currentTaskRuntimeSlots: 60,
			},
		},
		{
			name: "quota cap still short",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          120 * size.GB,
				totalCapacityBytes:      200 * size.GB,
				currentTaskRuntimeSlots: 60,
			},
			wantErr: true,
		},
		{
			name: "user-facing error",
			check: localSortDiskSpaceCheck{
				execID:                  execID,
				sortPath:                "/tmp/local-sort",
				availableBytes:          size.GB,
				totalCapacityBytes:      size.GB,
				currentTaskRuntimeSlots: 1,
			},
			wantErr: true,
			errMsgs: []string{
				"insufficient free disk space on TiDB node 10.0.1.8:4000 at /tmp/local-sort: 1073741824 bytes available; available free disk space must be greater than 2254857831 bytes",
				"the add-index job cannot start because low disk space would degrade SST ingestion",
				"Free disk space on this TiDB node by removing unnecessary logs or files",
			},
			notMsgs: []string{
				"runtime slots",
				"bytes per slot",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkLocalSortDiskSpace(tt.check)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, msg := range tt.errMsgs {
				require.ErrorContains(t, err, msg)
			}
			for _, msg := range tt.notMsgs {
				require.NotContains(t, err.Error(), msg)
			}
		})
	}
	require.EqualValues(t, 2*size.GB, localSortHeadroomBytesPerSlot)
}

func TestCheckLocalSortDiskSpaceErrorClassification(t *testing.T) {
	t.Run("probe failure is not ErrIngestCheckEnvFailed", func(t *testing.T) {
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceProbeFailed", "return"))
		t.Cleanup(func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceProbeFailed"))
		})
		err := CheckLocalSortDiskSpace("10.0.1.8:4000", 1)
		require.ErrorContains(t, err, "mock local sort disk probe failed")
		require.False(t, dbterror.ErrIngestCheckEnvFailed.Equal(err))
	})
	t.Run("confirmed insufficient space is ErrIngestCheckEnvFailed", func(t *testing.T) {
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceInsufficient", "return"))
		t.Cleanup(func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceInsufficient"))
		})
		err := CheckLocalSortDiskSpace("10.0.1.8:4000", 1)
		require.True(t, dbterror.ErrIngestCheckEnvFailed.Equal(err))
		require.ErrorContains(t, err, "mock insufficient local sort disk space")
	})
}
