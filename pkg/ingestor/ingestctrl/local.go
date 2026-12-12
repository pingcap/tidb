// Copyright 2020 PingCAP, Inc.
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
	"crypto/tls"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/lightning/pkg/errormanager"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	backendkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/oracle"
	tikvclient "github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

const (
	defaultRetryBackoffTime = 3 * time.Second
	// the lower threshold of max open files for pebble db.
	openFilesLowerThreshold = 128
)

var (
	newEtcdSafePointKV = func(addrs []string, tlsConfig *tls.Config, opts ...tikvclient.SafePointKVOpt) (tikvclient.SafePointKV, error) {
		return tikvclient.NewEtcdSafePointKV(addrs, tlsConfig, opts...)
	}
	newTiKVRPCClient = func(opts ...tikvclient.ClientOpt) tikvclient.Client {
		return tikvclient.NewRPCClient(opts...)
	}
	newTiKVStore = tikvclient.NewKVStore
	newPDClient  = pd.NewClientWithAPIContext
)

type encodingBuilder struct {
	metrics *metric.Metrics
}

// NewEncodingBuilder creates an KVEncodingBuilder with local backend implementation.
func NewEncodingBuilder(ctx context.Context) encode.EncodingBuilder {
	result := new(encodingBuilder)
	if m, ok := metric.FromContext(ctx); ok {
		result.metrics = m
	}
	return result
}

// NewEncoder creates a KV encoder.
// It implements the `backend.EncodingBuilder` interface.
func (b *encodingBuilder) NewEncoder(_ context.Context, config *encode.EncodingConfig) (encode.Encoder, error) {
	return backendkv.NewTableKVEncoder(config, b.metrics)
}

// MakeEmptyRows creates an empty KV rows.
// It implements the `backend.EncodingBuilder` interface.
func (*encodingBuilder) MakeEmptyRows() encode.Rows {
	return backendkv.MakeRowsFromKvPairs(nil)
}

// BackendConfig is the config for local backend.
type BackendConfig struct {
	// comma separated list of PD endpoints.
	PDAddr        string
	LocalStoreDir string
	// max number of cached grpc.ClientConn to a store.
	// note: this is not the limit of actual connections, each grpc.ClientConn can have one or more of it.
	MaxConnPerStore int
	// compress type when write or ingest into tikv
	ConnCompressType config.CompressionType
	// concurrency is used in these places:
	// 1. generateJobForRange parallelism, only for local engine.
	// 2. data size loaded from LoadIngestData, only for external engine.
	// 3. region job worker pool size
	WorkerConcurrency atomic.Int32
	// batch kv size when writing to TiKV
	KVWriteBatchSize       int64
	RegionSplitBatchSize   int
	RegionSplitConcurrency int
	CheckpointEnabled      bool
	// memory table size of pebble. since pebble can have multiple mem tables, the max memory used is
	// MemTableSize * MemTableStopWritesThreshold, see pebble.Options for more details.
	MemTableSize int
	// LocalWriterMemCacheSize is the memory threshold for one local writer of
	// engines. If the KV payload size exceeds LocalWriterMemCacheSize, local writer
	// will flush them into the engine.
	//
	// It has lower priority than LocalWriterConfig.Local.MemCacheSize.
	LocalWriterMemCacheSize int64
	// whether check TiKV capacity before write & ingest.
	ShouldCheckTiKV    bool
	DupeDetectEnabled  bool
	DuplicateDetectOpt common.DupDetectOpt
	TiKVWorkerURL      string
	// max write speed in bytes per second to each store(burst is allowed), 0 means no limit
	StoreWriteBWLimit int
	// When TiKV is in normal mode, ingesting too many SSTs will cause TiKV write stall.
	// To avoid this, we should check write stall before ingesting SSTs. Note that, we
	// must check both leader node and followers in client side, because followers will
	// not check write stall as long as ingest command is accepted by leader.
	ShouldCheckWriteStall bool
	// soft limit on the number of open files that can be used by pebble DB.
	// the minimum value is 128.
	MaxOpenFiles int
	KeyspaceName string
	// the scope when pause PD schedulers.
	PausePDSchedulerScope     config.PausePDSchedulerScope
	ResourceGroupName         string
	TaskType                  string
	RaftKV2SwitchModeDuration time.Duration
	// DisablePDClientRouterClient uses legacy PD region RPCs for callers that must work with older PD clusters.
	DisablePDClientRouterClient bool
	// whether disable automatic compactions of pebble db of engine.
	// deduplicate pebble db is not affected by this option.
	// see DisableAutomaticCompactions of pebble.Options for more details.
	// default true.
	DisableAutomaticCompactions bool
	BlockSize                   int
}

// NewBackendConfig creates a new BackendConfig.
func NewBackendConfig(cfg *config.Config, maxOpenFiles int, keyspaceName, resourceGroupName, taskType string, raftKV2SwitchModeDuration time.Duration) BackendConfig {
	return BackendConfig{
		PDAddr:                      cfg.TiDB.PdAddr,
		LocalStoreDir:               cfg.TikvImporter.SortedKVDir,
		MaxConnPerStore:             cfg.TikvImporter.RangeConcurrency,
		ConnCompressType:            cfg.TikvImporter.CompressKVPairs,
		WorkerConcurrency:           *atomic.NewInt32(int32(cfg.TikvImporter.RangeConcurrency) * 2),
		BlockSize:                   int(cfg.TikvImporter.BlockSize),
		KVWriteBatchSize:            int64(cfg.TikvImporter.SendKVSize),
		RegionSplitBatchSize:        cfg.TikvImporter.RegionSplitBatchSize,
		RegionSplitConcurrency:      cfg.TikvImporter.RegionSplitConcurrency,
		CheckpointEnabled:           cfg.Checkpoint.Enable,
		MemTableSize:                int(cfg.TikvImporter.EngineMemCacheSize),
		LocalWriterMemCacheSize:     int64(cfg.TikvImporter.LocalWriterMemCacheSize),
		ShouldCheckTiKV:             cfg.App.CheckRequirements,
		DupeDetectEnabled:           cfg.Conflict.Strategy != config.NoneOnDup,
		DuplicateDetectOpt:          common.DupDetectOpt{ReportErrOnDup: cfg.Conflict.Strategy == config.ErrorOnDup},
		StoreWriteBWLimit:           int(cfg.TikvImporter.StoreWriteBWLimit),
		ShouldCheckWriteStall:       cfg.Cron.SwitchMode.Duration == 0,
		MaxOpenFiles:                maxOpenFiles,
		KeyspaceName:                keyspaceName,
		PausePDSchedulerScope:       cfg.TikvImporter.PausePDSchedulerScope,
		ResourceGroupName:           resourceGroupName,
		TaskType:                    taskType,
		RaftKV2SwitchModeDuration:   raftKV2SwitchModeDuration,
		DisableAutomaticCompactions: true,
	}
}

func (c *BackendConfig) adjust() {
	c.MaxOpenFiles = max(c.MaxOpenFiles, openFilesLowerThreshold)
}

// GetWorkerConcurrency gets the current concurrency of the backend
func (c *BackendConfig) GetWorkerConcurrency() int {
	return int(c.WorkerConcurrency.Load())
}

// SetWorkerConcurrency sets the current concurrency of the backend
func (c *BackendConfig) SetWorkerConcurrency(concurrency int) {
	c.WorkerConcurrency.Store(int32(concurrency))
}

// Backend manages local engines and ingests their sorted data to TiKV.
type Backend struct {
	*Ingestor
	engineMgr *engineManager

	// Duplicate detection initializes a separate TiKV client lazily.
	tikvCli   *tikvclient.KVStore
	tikvCliMu sync.Mutex
}

var _ DiskUsage = (*Backend)(nil)

var _ StoreHelper = (*Backend)(nil)

var _ backend.Backend = (*Backend)(nil)

// NewBackend creates a local engine manager and an SST ingest controller.
// The caller retains ownership of callerOwnedCodecPDCli, including on error.
func NewBackend(
	ctx context.Context,
	tls *common.TLS,
	config BackendConfig,
	callerOwnedCodecPDCli *tikvclient.CodecPDClient,
) (*Backend, error) {
	config.adjust()
	ingestor, err := NewIngestor(ctx, tls, config, callerOwnedCodecPDCli)
	if err != nil {
		return nil, err
	}
	local := &Backend{Ingestor: ingestor}
	local.engineMgr, err = newEngineManager(config.localStorageConfig(), ingestor, ingestor.logger, ingestor.bufferPool)
	if err != nil {
		ingestor.Close()
		return nil, err
	}
	return local, nil
}

// NewBackendForTest creates a new Backend for test.
func NewBackendForTest(ctx context.Context, config BackendConfig, storeHelper StoreHelper) (*Backend, error) {
	config.adjust()

	ingestor := NewIngestorForTest(ctx, config, storeHelper)
	engineMgr, err := newEngineManager(config.localStorageConfig(), storeHelper, ingestor.logger, ingestor.bufferPool)
	if err != nil {
		ingestor.Close()
		return nil, err
	}
	local := &Backend{
		Ingestor:  ingestor,
		engineMgr: engineMgr,
	}

	return local, nil
}

// TotalMemoryConsume returns the total memory usage of the local backend.
func (local *Backend) TotalMemoryConsume() int64 {
	return local.engineMgr.totalMemoryConsume() + local.Ingestor.TotalMemoryConsume()
}

// Close releases the local engines, duplicate-check client, and ingest resources.
func (local *Backend) Close() {
	if local.engineMgr != nil {
		local.engineMgr.close()
	}
	local.tikvCliMu.Lock()
	tikvCli := local.tikvCli
	local.tikvCli = nil
	local.tikvCliMu.Unlock()
	if tikvCli != nil {
		_ = tikvCli.Close()
	}
	if local.Ingestor != nil {
		local.Ingestor.Close()
	}
}

func (local *Backend) getTiKVClient(ctx context.Context) (*tikvclient.KVStore, error) {
	local.tikvCliMu.Lock()
	defer local.tikvCliMu.Unlock()

	if local.tikvCli != nil {
		return local.tikvCli, nil
	}

	tikvCli, err := local.createDuplicateKVStore(ctx)
	if err != nil {
		return nil, err
	}
	local.tikvCli = tikvCli
	return tikvCli, nil
}

// createDuplicateKVStore transfers its private clients to the store on success.
// The caller-owned PD client is never part of this ownership chain.
func (local *Backend) createDuplicateKVStore(ctx context.Context) (_ *tikvclient.KVStore, err error) {
	var (
		spkv         tikvclient.SafePointKV
		pdCliForTiKV pd.Client
		rpcCli       tikvclient.Client
	)
	defer func() {
		if err == nil {
			return
		}
		if rpcCli != nil {
			_ = rpcCli.Close()
		}
		if pdCliForTiKV != nil {
			pdCliForTiKV.Close()
		}
		if spkv != nil {
			_ = spkv.Close()
		}
	}()

	var tlsConfig *tls.Config
	var rpcOpts []tikvclient.ClientOpt
	if local.tls != nil {
		tlsConfig = local.tls.TLSConfig()
		rpcOpts = append(rpcOpts, tikvclient.WithSecurity(local.tls.ToTiKVSecurityConfig()))
	}
	rpcOpts = append(rpcOpts, tikvclient.WithCodec(local.tikvCodec))

	// Some constructors below use their own internal contexts or timeouts.
	// Leave those as-is and pass ctx where the API accepts one.
	safePointKV, err := newEtcdSafePointKV(local.pdAddrs, tlsConfig)
	if err != nil {
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	// A failed constructor can return a typed nil interface. Register ownership
	// only after success so rollback never attempts to close a failed result.
	spkv = safePointKV
	// we have to build a separate PD client for tikv, as KVStore will manage
	// the lifecycle of input PD client, while the PD client inside this is
	// managed outside.
	apiContext := keyspace.BuildAPIContext(local.KeyspaceName)
	pdClientOptions := PDClientOptions()
	if local.DisablePDClientRouterClient {
		pdClientOptions = append(pdClientOptions, opt.WithEnableRouterClient(false))
	}
	privatePDCli, err := newPDClient(ctx, apiContext, caller.Component("lightning-local-backend"), local.pdAddrs, pdSecurityOption(local.tls), pdClientOptions...)
	if err != nil {
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	pdCliForTiKV = privatePDCli
	codecPDCli, err := NewCodecPDClient(pdCliForTiKV, local.KeyspaceName)
	if err != nil {
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	// The wrapper now owns the private PD client; rollback closes it only once.
	pdCliForTiKV = codecPDCli
	rpcCli = newTiKVRPCClient(rpcOpts...)
	tikvCli, err := newTiKVStore("lightning-local-backend", codecPDCli, spkv, rpcCli)
	if err != nil {
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	return tikvCli, nil
}

// FlushEngine ensure the written data is saved successfully, to make sure no data lose after restart
func (local *Backend) FlushEngine(ctx context.Context, engineID uuid.UUID) error {
	return local.engineMgr.flushEngine(ctx, engineID)
}

// FlushAllEngines flush all engines.
func (local *Backend) FlushAllEngines(parentCtx context.Context) (err error) {
	return local.engineMgr.flushAllEngines(parentCtx)
}

// CleanupAllLocalEngines performs best-effort cleanup for all local engines.
// Failures are logged internally and not returned to the caller.
func (local *Backend) CleanupAllLocalEngines(ctx context.Context) {
	if local == nil || local.engineMgr == nil {
		return
	}
	local.engineMgr.cleanupAllLocalEngines(ctx)
}

// RetryImportDelay returns the delay time before retrying to import a file.
func (*Backend) RetryImportDelay() time.Duration {
	return defaultRetryBackoffTime
}

// ShouldPostProcess returns true if the backend should post process the data.
func (*Backend) ShouldPostProcess() bool {
	return true
}

// OpenEngine must be called with holding mutex of Engine.
func (local *Backend) OpenEngine(ctx context.Context, cfg *backend.EngineConfig, engineUUID uuid.UUID) error {
	return local.engineMgr.openEngine(ctx, cfg, engineUUID)
}

// CloseEngine closes backend engine by uuid.
func (local *Backend) CloseEngine(ctx context.Context, cfg *backend.EngineConfig, engineUUID uuid.UUID) error {
	return local.engineMgr.closeEngine(ctx, cfg, engineUUID)
}

// ImportEngine imports a local engine to TiKV.
func (local *Backend) ImportEngine(
	ctx context.Context,
	engineUUID uuid.UUID,
	regionSplitSize, regionSplitKeys int64,
) error {
	regionSplitSize, regionSplitKeys = local.adjustRegionSplitSizeKeys(ctx, regionSplitSize, regionSplitKeys)
	localEngine := local.engineMgr.lockEngine(engineUUID, importMutexStateImport)
	if localEngine == nil {
		// skip if engine not exist. See the comment of `CloseEngine` for more detail.
		return nil
	}
	defer localEngine.unlock()
	localEngine.regionSplitSize = regionSplitSize
	localEngine.regionSplitKeyCnt = regionSplitKeys
	return local.ingestEngine(ctx, localEngine, regionSplitSize, regionSplitKeys)
}

// GetImportedKVCount returns the number of imported KV pairs of some engine.
func (local *Backend) GetImportedKVCount(engineUUID uuid.UUID) int64 {
	return local.engineMgr.getImportedKVCount(engineUUID)
}

// ResetEngineSkipAllocTS is like ResetEngine but the inner TS of the engine is
// invalid. Caller must use SetTSBeforeImportEngine to set a valid TS before import
// the engine.
func (local *Backend) ResetEngineSkipAllocTS(ctx context.Context, engineUUID uuid.UUID) error {
	return local.engineMgr.resetEngine(ctx, engineUUID, 0)
}

// SetTSBeforeImportEngine allocates a new TS for the engine before it is imported.
// This is typically called after persisting the chosen TS of the engine to make
// sure TS is not changed after task failover.
func (local *Backend) SetTSBeforeImportEngine(ctx context.Context, engineUUID uuid.UUID, ts uint64) error {
	e := local.engineMgr.lockEngine(engineUUID, importMutexStateClose)
	if e == nil {
		return errors.Errorf("engine %s not found in SetTSBeforeImportEngine", engineUUID.String())
	}
	defer e.unlock()
	if ts == 0 {
		p, l, err := local.pdCli.GetTS(ctx)
		if err != nil {
			return errors.Trace(err)
		}
		failpoint.Inject("afterSetTSBeforeImportEngine", func(_ failpoint.Value) {
			failpoint.Return(errors.Errorf("mock err"))
		})
		ts = oracle.ComposeTS(p, l)
	}
	e.engineMeta.TS = ts
	return e.saveEngineMeta()
}

// CleanupEngine cleanup the engine and reclaim the space.
func (local *Backend) CleanupEngine(ctx context.Context, engineUUID uuid.UUID) error {
	return local.engineMgr.cleanupEngine(ctx, engineUUID)
}

// GetDupeController returns a new dupe controller. ctx is used when creating
// the lazy TiKV client.
func (local *Backend) GetDupeController(ctx context.Context, dupeConcurrency int, errorMgr *errormanager.ErrorManager) (*DupeController, error) {
	tikvCli, err := local.getTiKVClient(ctx)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return &DupeController{
		splitCli:            local.splitCli,
		tikvCli:             tikvCli,
		tikvCodec:           local.tikvCodec,
		errorMgr:            errorMgr,
		dupeConcurrency:     dupeConcurrency,
		duplicateDB:         local.engineMgr.getDuplicateDB(),
		keyAdapter:          local.engineMgr.getKeyAdapter(),
		importClientFactory: local.importClientFactory,
		resourceGroupName:   local.ResourceGroupName,
		taskType:            local.TaskType,
	}, nil
}

// UnsafeImportAndReset forces the backend to import the content of an engine
// into the target and then reset the engine to empty. This method will not
// close the engine. Make sure the engine is flushed manually before calling
// this method.
func (local *Backend) UnsafeImportAndReset(ctx context.Context, engineUUID uuid.UUID, regionSplitSize, regionSplitKeys int64) error {
	failpoint.Inject("mockUnsafeImportAndResetError", func() {
		failpoint.Return(errors.New("mock unsafe import and reset error"))
	})
	// Allocate before import so a failed allocation leaves data and import counters unchanged.
	physical, logical, err := local.engineMgr.GetTS(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	nextTS := oracle.ComposeTS(physical, logical)
	// DO NOT call be.abstract.CloseEngine()! The engine should still be writable after
	// calling UnsafeImportAndReset().
	logger := log.Wrap(tidblogutil.Logger(ctx)).With(
		zap.String("engineTag", "<import-and-reset>"),
		zap.Stringer("engineUUID", engineUUID),
	)
	closedEngine := backend.NewClosedEngine(local, logger, engineUUID, 0)
	if err := closedEngine.Import(ctx, regionSplitSize, regionSplitKeys); err != nil {
		return err
	}
	return local.engineMgr.resetEngine(ctx, engineUUID, nextTS)
}

// LocalWriter returns a new local writer.
func (local *Backend) LocalWriter(ctx context.Context, cfg *backend.LocalWriterConfig, engineUUID uuid.UUID) (backend.EngineWriter, error) {
	return local.engineMgr.localWriter(ctx, cfg, engineUUID)
}

// EngineFileSizes implements DiskUsage interface.
func (local *Backend) EngineFileSizes() (res []backend.EngineFileSize) {
	return local.engineMgr.engineFileSizes()
}

// CloseEngineMgr close the engine manager.
// This function is used for test.
func (local *Backend) CloseEngineMgr() {
	local.engineMgr.close()
}
