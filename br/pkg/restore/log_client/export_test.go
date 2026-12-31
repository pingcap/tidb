// Copyright 2024 PingCAP, Inc.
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

package logclient

import (
	"context"
	"sync/atomic"

	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/checkpoint"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/restore"
	"github.com/pingcap/tidb/br/pkg/restore/internal/rawkv"
	"github.com/pingcap/tidb/br/pkg/stream"
	"github.com/pingcap/tidb/br/pkg/utils/iter"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
)

var (
	FilterFilesByRegion            = filterFilesByRegion
	LogRestoreConcurrencyForStores = logRestoreConcurrencyForStores
)

func (metaname *MetaName) Meta() Meta {
	return metaname.meta
}

func NewMetaName(meta Meta, name string) *MetaName {
	return &MetaName{meta: meta, name: name}
}

func NewMigrationBuilder(shiftStartTS, startTS, restoredTS uint64) *WithMigrationsBuilder {
	return &WithMigrationsBuilder{
		shiftStartTS: shiftStartTS,
		startTS:      startTS,
		restoredTS:   restoredTS,
	}
}

func (m *MetaWithMigrations) StoreId() int64 {
	return m.meta.StoreId
}

func (m *MetaWithMigrations) Meta() *backuppb.Metadata {
	return m.meta
}

func (m *PhysicalWithMigrations) PhysicalLength() uint64 {
	return m.physical.Item.Length
}

func (m *PhysicalWithMigrations) Physical() *backuppb.DataFileGroup {
	return m.physical.Item
}

func (rc *LogClient) TEST_saveIDMap(
	ctx context.Context,
	m *stream.TableMappingManager,
	logCheckpointMetaManager checkpoint.LogMetaManagerT,
	routeFingerprint ...string,
) error {
	fingerprint := ""
	if len(routeFingerprint) > 0 {
		fingerprint = routeFingerprint[0]
	}
	return rc.SaveIdMapWithFailPoints(ctx, m, logCheckpointMetaManager, fingerprint)
}

func (rc *LogClient) TEST_initSchemasMap(
	ctx context.Context,
	restoreTS uint64,
	logCheckpointMetaManager checkpoint.LogMetaManagerT,
) ([]*backuppb.PitrDBMap, error) {
	backupMeta, err := rc.loadSchemasMap(ctx, restoreTS, logCheckpointMetaManager, false)
	if err != nil {
		return nil, err
	}
	return backupMeta.GetDbMaps(), nil
}

// readStreamMetaByTS is used for streaming task. collect all meta file by TS, it is for test usage.
func (lm *LogFileManager) ReadStreamMeta(ctx context.Context) ([]*MetaName, error) {
	metas, err := lm.streamingMeta(ctx)
	if err != nil {
		return nil, err
	}
	r := iter.CollectAll(ctx, metas)
	if r.Err != nil {
		return nil, errors.Trace(r.Err)
	}
	return r.Item, nil
}

func TEST_NewLogClient(clusterID, startTS, restoreTS, upstreamClusterID uint64, dom *domain.Domain, se glue.Session) *LogClient {
	return &LogClient{
		dom:               dom,
		unsafeSession:     se,
		upstreamClusterID: upstreamClusterID,
		restoreID:         0,
		checkRequirements: true,
		LogFileManager: &LogFileManager{
			startTS:   startTS,
			restoreTS: restoreTS,
		},
		clusterID: clusterID,
	}
}

// TEST_NewLogClientWithStorage returns a minimal LogClient whose only
// dependency is the storage. It is intended for tests that exercise
// storage-level behavior (lock acquisition, migration loading) and do
// not need the full domain / session / checkpoint wiring.
func TEST_NewLogClientWithStorage(s storeapi.Storage) *LogClient {
	return &LogClient{storage: s}
}

func (rc *LogClient) TEST_SetRawKVBatchClient(writer *rawkv.RawKVBatchClient) {
	rc.rawKVClient = writer
}

func (rc *LogClient) SetUseCheckpoint() {
	rc.useCheckpoint = true
}

func TEST_NewLogFileManager(startTS, restoreTS, shiftStartTS uint64, helper streamMetadataHelper) *LogFileManager {
	return &LogFileManager{
		startTS:      startTS,
		restoreTS:    restoreTS,
		shiftStartTS: shiftStartTS,
		helper:       helper,
	}
}

func TEST_CountReadableMetaKVFiles(files []*backuppb.DataFileInfo) int {
	return countReadableMetaKVFiles(files)
}

func TEST_EstimateCompactedSSTFlowControl(
	backupFileSets restore.BatchBackupFileSet,
	storeCount uint,
	replicaCount uint,
	snapshotRestoreBytes uint64,
	checkpointCompactedSSTBytes uint64,
) (uint64, uint64, uint64, uint64, uint64) {
	estimate := estimateCompactedSSTFlowControl(
		backupFileSets,
		snapshotRestoreBytes,
		checkpointCompactedSSTBytes,
		storeCount,
		replicaCount,
	)
	return estimate.snapshotRestoreBytes,
		estimate.compactedSSTBytes,
		estimate.l6BytesPerStore,
		estimate.l5BytesPerStore,
		estimate.pendingBytes
}

func TEST_EstimatePendingCompactionBytes(l6BytesPerStore, l5BytesPerStore uint64) uint64 {
	return estimatePendingCompactionBytes(l6BytesPerStore, l5BytesPerStore)
}

func TEST_CompactedSSTFlowControlTarget(
	softConfig, hardConfig []string,
	pendingBytes uint64,
) (uint64, uint64) {
	originConfig := &compactedSSTFlowControlConfig{
		soft: make([]tikvConfigValue, 0, len(softConfig)),
		hard: make([]tikvConfigValue, 0, len(hardConfig)),
	}
	for _, value := range softConfig {
		originConfig.soft = append(originConfig.soft, tikvConfigValue{value: value})
	}
	for _, value := range hardConfig {
		originConfig.hard = append(originConfig.hard, tikvConfigValue{value: value})
	}
	return compactedSSTFlowControlTarget(originConfig, pendingBytes)
}

func TEST_MaxReplicaFromReplicateConfig(resp map[string]any, err error) uint {
	return maxReplicaFromReplicateConfig(resp, err)
}

func TEST_LiveTiKVStoreCount(stores []*metapb.Store) uint {
	return liveTiKVStoreCount(stores)
}

func TEST_AllTiKVConfigsAtLeast(values []string, target uint64) bool {
	configs := make([]tikvConfigValue, 0, len(values))
	for _, value := range values {
		configs = append(configs, tikvConfigValue{value: value})
	}
	return allTiKVConfigsAtLeast(configs, target)
}

func TEST_FormatBytes(bytes uint64) string {
	return formatBytes(bytes)
}

type FakeStreamMetadataHelper struct {
	streamMetadataHelper

	Data      []byte
	ReadGate  <-chan struct{}
	active    atomic.Int32
	maxActive atomic.Int32
}

func (helper *FakeStreamMetadataHelper) ActiveReadCount() int32 {
	return helper.active.Load()
}

func (helper *FakeStreamMetadataHelper) MaxActiveReadCount() int32 {
	return helper.maxActive.Load()
}

func (helper *FakeStreamMetadataHelper) ReadFile(
	ctx context.Context,
	path string,
	offset uint64,
	length uint64,
	rawLength uint64,
	compressionType backuppb.CompressionType,
	storage storeapi.Storage,
	encryptionInfo *encryptionpb.FileEncryptionInfo,
) ([]byte, error) {
	active := helper.active.Add(1)
	for {
		maxActive := helper.maxActive.Load()
		if active <= maxActive || helper.maxActive.CompareAndSwap(maxActive, active) {
			break
		}
	}
	defer helper.active.Add(-1)
	if helper.ReadGate != nil {
		<-helper.ReadGate
	}
	return helper.Data[offset : offset+length], nil
}

func (w *WithMigrations) AddIngestedSSTs(extPath string) {
	w.fullBackups = append(w.fullBackups, extPath)
}

func (w *WithMigrations) SetRestoredTS(ts uint64) {
	w.restoredTS = ts
}

func (w *WithMigrations) SetStartTS(ts uint64) {
	w.startTS = ts
}

func (w *WithMigrations) CompactionDirs() []string {
	return w.compactionDirs
}
