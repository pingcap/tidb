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

package ingestctrl

import (
	"context"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/br/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/redact"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
)

var (
	// ForcePartitionRegionThreshold is the threshold of regions to force partition range.
	// It is exported for testing.
	ForcePartitionRegionThreshold = 100
)

func getRegionSplitKeys(
	ctx context.Context,
	engine engineapi.Engine,
	sizeLimit int64,
	keysLimit int64,
) ([][]byte, error) {
	startKey, endKey, err := engine.GetKeyRange()
	if err != nil {
		return nil, err
	}
	if startKey == nil {
		return nil, errors.New("could not find first pair")
	}

	engineFileTotalSize, engineFileLength := engine.KVStatistics()

	if engineFileTotalSize <= sizeLimit && engineFileLength <= keysLimit {
		return [][]byte{startKey, endKey}, nil
	}

	logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("engine", engine.ID()))
	keys, err := engine.GetRegionSplitKeys()
	logger.Info("split engine key ranges",
		zap.Int64("totalSize", engineFileTotalSize),
		zap.Int64("totalCount", engineFileLength),
		logutil.Key("startKey", startKey), logutil.Key("endKey", endKey),
		zap.Int("len(keys)", len(keys)), zap.Error(err))
	return keys, err
}

// verifyImportedStatistics compares the imported KV count with the external
// engine's loaded count after deduplication. Local engines are not checked here.
func verifyImportedStatistics(e engineapi.Engine, importedKVCount int64) error {
	if extEngine, ok := e.(*globalsort.Engine); ok {
		failpoint.Inject("skipOnDuplicateKeyCheck", func(_ failpoint.Value) {
			failpoint.Return(nil)
		})
		// LoadIngestData accumulates the expected count across all batches.
		expectedKVCount := extEngine.GetTotalLoadedKVsCount()
		if importedKVCount != expectedKVCount {
			return errors.Errorf("imported length mismatch, expected %d, got %d", expectedKVCount, importedKVCount)
		}
	}
	return nil
}

// IngestExternalEngine ingests an external engine created by
// globalsort.NewExternalEngine to TiKV.
func (local *Ingestor) IngestExternalEngine(
	ctx context.Context,
	e *globalsort.Engine,
	regionSplitSize, regionSplitKeys int64,
) error {
	regionSplitSize, regionSplitKeys = local.adjustRegionSplitSizeKeys(ctx, regionSplitSize, regionSplitKeys)
	return local.ingestEngine(ctx, e, regionSplitSize, regionSplitKeys)
}

// adjustRegionSplitSizeKeys raises the given region split size and keys to the
// ones configured in TiKV if they are larger.
func (local *Ingestor) adjustRegionSplitSizeKeys(
	ctx context.Context,
	regionSplitSize, regionSplitKeys int64,
) (adjustedSize, adjustedKeys int64) {
	kvRegionSplitSize, kvRegionSplitKeys, err := GetRegionSplitSizeKeys(ctx, local.pdCli, local.tls)
	if err == nil {
		if kvRegionSplitSize > regionSplitSize {
			regionSplitSize = kvRegionSplitSize
		}
		if kvRegionSplitKeys > regionSplitKeys {
			regionSplitKeys = kvRegionSplitKeys
		}
	} else {
		tidblogutil.Logger(ctx).Warn("fail to get region split keys and size", zap.Error(err))
	}
	return regionSplitSize, regionSplitKeys
}

// ingestEngine splits and scatters regions for the engine, then writes and
// ingests its data to TiKV. It doesn't depend on how the engine is managed.
func (local *Ingestor) ingestEngine(
	ctx context.Context,
	e engineapi.Engine,
	regionSplitSize, regionSplitKeys int64,
) error {
	lfTotalSize, lfLength := e.KVStatistics()
	if lfTotalSize == 0 {
		// engine is empty, this is likes because it's a index engine but the table contains no index
		tidblogutil.Logger(ctx).Info("engine contains no kv, skip import", zap.String("engine", e.ID()))
		return nil
	}

	// split sorted file into range about regionSplitSize per file
	splitKeys, err := getRegionSplitKeys(ctx, e, regionSplitSize, regionSplitKeys)
	if err != nil {
		return err
	}
	intest.Assert(len(splitKeys) > 0)
	startKey, endKey := splitKeys[0], splitKeys[len(splitKeys)-1]

	forceSplitThreshold := ForcePartitionRegionThreshold
	cfg := local.BackendConfig.ingestionConfig()
	failpoint.InjectCall("ForcePartitionRegionThreshold", &forceSplitThreshold)
	// We only force partition range when the table is large enough (>= 100 regions).
	// This is to avoid unnecessary RPC calls for small tables.
	if kerneltype.IsClassic() && len(startKey) > 0 && len(endKey) > 0 && len(splitKeys)-1 >= forceSplitThreshold {
		tidblogutil.Logger(ctx).Info("force partition range",
			zap.String("startKey", redact.Key(startKey)),
			zap.String("endKey", redact.Key(endKey)))
		stores, err := local.pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())
		if err != nil {
			return err
		}
		lease := startPartitionRangeLease(ctx, local.importClientFactory, cfg.workerConcurrency,
			&sst.Range{Start: startKey, End: endKey}, stores)
		defer lease.close(ctx)
	}

	if cfg.pausePDSchedulerScope == config.PausePDSchedulerScopeTable {
		tidblogutil.Logger(ctx).Info("pause pd scheduler of table scope")
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		keyRange := encodeSplitKeyRange(splitKeys)
		done, err := pdutil.PauseSchedulersByKeyRange(subCtx, local.pdHTTPCli, keyRange.Start, keyRange.End)
		if err != nil {
			return errors.Trace(err)
		}
		defer func() {
			cancel()
			<-done
		}()
	}

	if cfg.raftKV2SwitchModeDuration > 0 {
		tidblogutil.Logger(ctx).Info("switch import mode of ranges",
			zap.String("startKey", redact.Key(startKey)),
			zap.String("endKey", redact.Key(endKey)))
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		done := local.switchModeBySplitKeys(subCtx, splitKeys)
		defer func() {
			cancel()
			<-done
		}()
	}

	maxReqInFlight := GetMaxIngestConcurrency()
	maxReqPerSec := GetMaxIngestPerSec()
	local.ingestLimiter.Store(newIngestLimiter(ctx, maxReqInFlight, maxReqPerSec))
	tidblogutil.Logger(ctx).Info("start import engine",
		zap.String("engine", e.ID()),
		zap.Int("region ranges", len(splitKeys)-1),
		zap.Int64("count", lfLength),
		zap.Int64("size", lfTotalSize),
		zap.Int("maxReqInFlight", maxReqInFlight),
		zap.Float64("maxReqPerSec", maxReqPerSec),
	)

	failpoint.InjectCall("ReadyForImportEngine")

	err = local.doImport(ctx, e, splitKeys, regionSplitSize, regionSplitKeys)
	if err == nil {
		importedSize, importedLength := e.ImportedStatistics()

		if err := verifyImportedStatistics(e, importedLength); err != nil {
			return err
		}

		tidblogutil.Logger(ctx).Info("import engine success",
			zap.String("engine", e.ID()),
			zap.Int64("size", lfTotalSize),
			zap.Int64("kvs", lfLength),
			zap.Int64("importedSize", importedSize),
			zap.Int64("importedCount", importedLength))
	}
	return err
}

func (local *Ingestor) newRegionJobProducer() *regionJobProducer {
	cfg := local.BackendConfig.ingestionConfig()
	return &regionJobProducer{
		generator:   regionJobGenerator{splitCli: local.splitCli, metrics: local.metrics},
		concurrency: int(cfg.workerConcurrency.Load()),
	}
}

func (local *Ingestor) doImport(ctx context.Context, engine engineapi.Engine,
	regionSplitKeys [][]byte, regionSplitSize, regionSplitKeyCnt int64) error {
	cfg := local.BackendConfig.ingestionConfig()
	var clusterID uint64
	if local.pdCli != nil {
		clusterID = local.pdCli.GetClusterID(ctx)
	}
	pipeline := regionJobPipeline{
		producer:    local.newRegionJobProducer(),
		workers:     local.newRegionJobWorkerFactory(clusterID),
		concurrency: int(cfg.workerConcurrency.Load()),
	}
	return pipeline.run(ctx, engine, regionSplitKeys, regionSplitSize, regionSplitKeyCnt)
}

// switchModeBySplitKeys keeps the range in import mode until ctx is canceled.
// Mode changes are best effort. The returned channel closes after attempting to
// restore normal mode with an independent cleanup context.
func (local *Ingestor) switchModeBySplitKeys(
	ctx context.Context,
	splitKeys [][]byte,
) <-chan struct{} {
	cfg := local.BackendConfig.ingestionConfig()
	switcher := NewTiKVModeSwitcher(local.tls.TLSConfig(), local.pdHTTPCli, tidblogutil.Logger(ctx))
	done := make(chan struct{})

	keyRange := encodeSplitKeyRange(splitKeys)

	go func() {
		defer close(done)
		ticker := time.NewTicker(cfg.raftKV2SwitchModeDuration)
		defer ticker.Stop()
		switcher.ToImportMode(ctx, keyRange)
	loop:
		for {
			select {
			case <-ctx.Done():
				break loop
			case <-ticker.C:
				switcher.ToImportMode(ctx, keyRange)
			}
		}
		// Use a new context to avoid the context is canceled by the caller.
		recoverCtx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()
		switcher.ToNormalMode(recoverCtx, keyRange)
	}()
	return done
}

// encodeSplitKeyRange encodes the outer bounds for PD and TiKV range operations.
// Empty bounds remain unbounded; splitKeys must contain at least one key.
func encodeSplitKeyRange(splitKeys [][]byte) *sst.Range {
	keyRange := &sst.Range{}
	if start := splitKeys[0]; len(start) > 0 {
		keyRange.Start = codec.EncodeBytes(nil, start)
	}
	if end := splitKeys[len(splitKeys)-1]; len(end) > 0 {
		keyRange.End = codec.EncodeBytes(nil, end)
	}
	return keyRange
}

// return the smallest []byte that is bigger than current bytes.
// special case when key is empty, empty bytes means infinity in our context, so directly return itself.
func nextKey(key []byte) []byte {
	if len(key) == 0 {
		return []byte{}
	}

	// in tikv <= 4.x, tikv will truncate the row key, so we should fetch the next valid row key
	// See: https://github.com/tikv/tikv/blob/f7f22f70e1585d7ca38a59ea30e774949160c3e8/components/raftstore/src/coprocessor/split_observer.rs#L36-L41
	// we only do this for IntHandle, which is checked by length
	if tablecodec.IsRecordKey(key) && len(key) == tablecodec.RecordRowKeyLen {
		tableID, handle, _ := tablecodec.DecodeRecordKey(key)
		nextHandle := handle.Next()
		// int handle overflow, use the next table prefix as nextKey
		if nextHandle.Compare(handle) <= 0 {
			return tablecodec.EncodeTablePrefix(tableID + 1)
		}
		return tablecodec.EncodeRowKeyWithHandle(tableID, nextHandle)
	}

	// for index key and CommonHandle, directly append a 0x00 to the key.
	res := make([]byte, 0, len(key)+1)
	res = append(res, key...)
	res = append(res, 0)
	return res
}
