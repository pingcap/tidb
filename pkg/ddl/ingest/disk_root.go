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
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	lcom "github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/size"
	"go.uber.org/zap"
)

// ResourceTracker reports backend disk usage and estimated buffered output in bytes.
type ResourceTracker interface {
	// memSize estimates the disk space needed for buffered writes, not allocated memory.
	GetDiskUsage() (diskSize, memSize uint64)
}

// DiskRoot is used to track the disk usage for the lightning backfill process.
type DiskRoot interface {
	Add(id int64, tracker ResourceTracker)
	Remove(id int64)
	Count() int

	UpdateUsage()
	ShouldImport() bool
	UsageInfo() string
	PreCheckUsage() error
	StartupCheck() error
}

const (
	// localSortHeadroomBytesPerSlot is a heuristic admission allowance per runtime
	// slot, not an estimate of total task growth. TiDB nodes typically have 2 GiB
	// memory per CPU slot, and local sort flushes a similar-sized batch.
	localSortHeadroomBytesPerSlot = 2 * size.GB
)

// diskRootImpl implements DiskRoot interface.
type diskRootImpl struct {
	getStorageSize func(string) (lcom.StorageSize, error)
	path           string
	capacity       uint64
	used           uint64
	bcUsed         uint64
	// bcPending estimates the disk space needed to flush buffered writes.
	bcPending uint64
	mu        sync.RWMutex
	items     map[int64]ResourceTracker
	updating  atomic.Bool
}

// NewDiskRootImpl creates a new DiskRoot.
func NewDiskRootImpl(path string) DiskRoot {
	return &diskRootImpl{
		getStorageSize: lcom.GetStorageSize,
		path:           path,
		items:          make(map[int64]ResourceTracker),
	}
}

// TrackerCountForTest is only used for test.
var TrackerCountForTest = atomic.Int64{}

// Add adds a tracker to disk root.
func (d *diskRootImpl) Add(id int64, tracker ResourceTracker) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.items[id] = tracker
	TrackerCountForTest.Add(1)
}

// Remove removes a tracker from disk root.
func (d *diskRootImpl) Remove(id int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.items, id)
	TrackerCountForTest.Add(-1)
}

// Count is only used for test.
func (d *diskRootImpl) Count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.items)
}

// UpdateUsage implements DiskRoot interface.
func (d *diskRootImpl) UpdateUsage() {
	if !d.updating.CompareAndSwap(false, true) {
		return
	}
	defer d.updating.Store(false)

	// Sample buffers before the filesystem so an SST flushed between the
	// two reads is counted at least once. Keep the probe outside the lock.
	d.mu.RLock()
	var totalUsage, totalPending uint64
	for _, tracker := range d.items {
		diskSize, memSize := tracker.GetDiskUsage()
		totalUsage += diskSize
		totalPending += memSize
	}
	d.mu.RUnlock()

	var capacity, used uint64
	sz, err := d.getStorageSize(d.path)
	if err != nil {
		logutil.DDLIngestLogger().Error(LitErrGetStorageQuota, zap.Error(err))
	} else {
		capacity, used = sz.Capacity, sz.Capacity-sz.Available
	}

	d.mu.Lock()
	d.bcUsed = totalUsage
	d.bcPending = totalPending
	d.capacity = capacity
	d.used = used
	d.mu.Unlock()
}

// ShouldImport implements DiskRoot interface.
func (d *diskRootImpl) ShouldImport() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.bcUsed+d.bcPending > vardef.DDLDiskQuota.Load() {
		logutil.DDLIngestLogger().Info("disk usage is over quota",
			zap.Uint64("quota", vardef.DDLDiskQuota.Load()),
			zap.String("usage", d.usageInfo()))
		return true
	}
	if d.used == 0 && d.capacity == 0 {
		return false
	}
	// d.used already includes backend files. Writing an SST and clearing the
	// writer's estimate after close are not atomic, so d.used and d.bcPending
	// can count the same bytes during a flush. We accept an early partial import
	// to reduce the risk of filling the disk.
	if float64(d.used+d.bcPending) >= float64(d.capacity)*lcom.DiskCapacityThreshold {
		logutil.DDLIngestLogger().Warn("estimated disk usage after flushing buffered data reaches 90%, "+
			"this may degrade the performance, "+
			"please make sure the disk available space is larger than @@tidb_ddl_disk_quota before adding index",
			zap.String("usage", d.usageInfo()))
		return true
	}
	return false
}

// UsageInfo implements DiskRoot interface.
func (d *diskRootImpl) UsageInfo() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.usageInfo()
}

func (d *diskRootImpl) usageInfo() string {
	return fmt.Sprintf("disk usage: %d/%d, backend usage: %d, estimated buffered output: %d",
		d.used, d.capacity, d.bcUsed, d.bcPending)
}

// PreCheckUsage implements DiskRoot interface.
func (d *diskRootImpl) PreCheckUsage() error {
	failpoint.Inject("mockIngestCheckEnvFailed", func(_ failpoint.Value) {
		failpoint.Return(dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("mock error"))
	})
	err := os.MkdirAll(d.path, 0700)
	if err != nil {
		return dbterror.ErrIngestCheckEnvFailed.FastGenByArgs(err.Error())
	}
	sz, err := d.getStorageSize(d.path)
	if err != nil {
		return dbterror.ErrIngestCheckEnvFailed.FastGenByArgs(err.Error())
	}
	if riskOfDiskFull(sz.Available, sz.Capacity) {
		logutil.DDLIngestLogger().Warn("available disk space is less than 10%, cannot use ingest mode",
			zap.String("sort path", d.path),
			zap.String("usage", d.UsageInfo()))
		if runtime.GOOS == "darwin" {
			// darwin's disk is too expensive and we only use it in the development environment. so we ignore the error.
			return nil
		}
		msg := fmt.Sprintf("no enough space in %s", d.path)
		return dbterror.ErrIngestCheckEnvFailed.FastGenByArgs(msg)
	}
	return nil
}

// StartupCheck implements DiskRoot interface.
func (d *diskRootImpl) StartupCheck() error {
	sz, err := d.getStorageSize(d.path)
	if err != nil {
		return errors.Trace(err)
	}
	quota := vardef.DDLDiskQuota.Load()
	if sz.Available < quota {
		return errors.Errorf("the available disk space(%d) in %s should be greater than @@tidb_ddl_disk_quota(%d)",
			sz.Available, d.path, quota)
	}
	return nil
}

func riskOfDiskFull(available, capacity uint64) bool {
	return available < lcom.MinFreeDiskBytes(capacity)
}

// CheckLocalSortDiskSpace performs a best-effort precheck of the current task's
// disk headroom before local sort starts, reducing the risk of frequent small
// SST imports when the local disk has little free space.
// If the ingest temp directory is missing, this function creates it.
// Failures to create the directory or measure filesystem size are returned as
// plain errors so DXF can retry them from StepExecutor.Init. Confirmed
// insufficient space is returned as ErrIngestCheckEnvFailed and is fatal.
func CheckLocalSortDiskSpace(execID string, currentTaskRuntimeSlots int) error {
	failpoint.Inject("mockLocalSortDiskSpaceProbeFailed", func(_ failpoint.Value) {
		failpoint.Return(errors.New("mock local sort disk probe failed"))
	})
	failpoint.Inject("mockLocalSortDiskSpaceInsufficient", func(_ failpoint.Value) {
		failpoint.Return(dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("mock insufficient local sort disk space"))
	})
	sortPath, err := GenIngestTempDataDir()
	if err != nil {
		return errors.Trace(err)
	}
	sz, err := lcom.GetStorageSize(sortPath)
	if err != nil {
		return errors.Trace(err)
	}

	err = checkLocalSortDiskSpace(localSortDiskSpaceCheck{
		execID:                  execID,
		sortPath:                sortPath,
		availableBytes:          sz.Available,
		totalCapacityBytes:      sz.Capacity,
		currentTaskRuntimeSlots: currentTaskRuntimeSlots,
	})
	if err != nil && runtime.GOOS == "darwin" && dbterror.ErrIngestCheckEnvFailed.Equal(err) {
		// darwin's disk is too expensive and we only use it in the development environment. so we ignore the error.
		return nil
	}
	return err
}

type localSortDiskSpaceCheck struct {
	execID                  string
	sortPath                string
	availableBytes          uint64
	totalCapacityBytes      uint64
	currentTaskRuntimeSlots int
}

func checkLocalSortDiskSpace(p localSortDiskSpaceCheck) error {
	// Cap the headroom at tidb_ddl_disk_quota because exceeding the quota
	// triggers an import that releases local disk space.
	currentTaskHeadroomBytes := min(
		uint64(p.currentTaskRuntimeSlots)*localSortHeadroomBytesPerSlot,
		vardef.DDLDiskQuota.Load(),
	)
	freeThresholdBytes := lcom.MinFreeDiskBytes(p.totalCapacityBytes) + currentTaskHeadroomBytes
	if p.availableBytes > freeThresholdBytes {
		logutil.DDLIngestLogger().Info("local sort disk space check passed",
			zap.Uint64("freeDiskThresholdBytes", freeThresholdBytes),
			zap.Uint64("availableBytes", p.availableBytes),
			zap.String("sortPath", p.sortPath),
			zap.Uint64("totalCapacityBytes", p.totalCapacityBytes),
			zap.Int("currentTaskRuntimeSlots", p.currentTaskRuntimeSlots),
			zap.Uint64("currentTaskHeadroomBytes", currentTaskHeadroomBytes),
			zap.Uint64("localSortHeadroomBytesPerSlot", localSortHeadroomBytesPerSlot))
		return nil
	}

	return dbterror.ErrIngestCheckEnvFailed.FastGenByArgs(
		fmt.Sprintf(
			"insufficient free disk space on TiDB node %s at %s: %d bytes available; available free disk space must be greater than %d bytes; the add-index job cannot start because low disk space would degrade SST ingestion. Free disk space on this TiDB node by removing unnecessary logs or files",
			p.execID,
			p.sortPath,
			p.availableBytes,
			freeThresholdBytes,
		),
	)
}
