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
	"net/http"
	"time"

	"github.com/coreos/go-semver/semver"
	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/pdutil"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/manual"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/lightning/tikv"
	"github.com/pingcap/tidb/pkg/util/engine"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	tikvclient "github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/retry"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxRetryTimes = 20
)

var (
	tikvSideFreeSpaceCheck = *semver.New("8.0.0")
)

var (
	// RunInTest indicates whether the current process is running in test.
	RunInTest bool
	// LastAlloc is the last ID allocator.
	LastAlloc atomic.Pointer[manual.Allocator]
)

var inMemTest = false

// Ingestor controls SST ingestion independently of local engine storage.
type Ingestor struct {
	pdCli     pd.Client
	pdHTTPCli pdhttp.Client
	splitCli  split.SplitClient
	pdAddrs   []string
	tls       *common.TLS
	tikvCodec tikvclient.Codec

	collector execute.Collector

	// Keep the public configuration facade for existing callers. Internal
	// operations derive ingestionConfig; local storage has its own settings.
	BackendConfig

	supportMultiIngest  bool
	importClientFactory importClientFactory

	metrics       *metric.Common
	writeLimiter  StoreWriteLimiter
	ingestLimiter atomic.Pointer[ingestLimiter]
	logger        log.Logger

	bufferPool     *membuf.Pool
	nextgenHTTPCli *http.Client
}

// ingestionConfig is derived at each operation boundary, so changes such as
// tikvSideCheckFreeSpace disabling client-side checks remain visible. Worker
// concurrency stays live during an operation; borrow its atomic rather than copy it.
type ingestionConfig struct {
	maxConnPerStore           int
	connCompressType          config.CompressionType
	workerConcurrency         *atomic.Int32
	kvWriteBatchSize          int64
	regionSplitBatchSize      int
	regionSplitConcurrency    int
	shouldCheckTiKV           bool
	tiKVWorkerURL             string
	storeWriteBWLimit         int
	shouldCheckWriteStall     bool
	pausePDSchedulerScope     config.PausePDSchedulerScope
	resourceGroupName         string
	taskType                  string
	raftKV2SwitchModeDuration time.Duration
}

func (c *BackendConfig) ingestionConfig() ingestionConfig {
	return ingestionConfig{
		maxConnPerStore:           c.MaxConnPerStore,
		connCompressType:          c.ConnCompressType,
		workerConcurrency:         &c.WorkerConcurrency,
		kvWriteBatchSize:          c.KVWriteBatchSize,
		regionSplitBatchSize:      c.RegionSplitBatchSize,
		regionSplitConcurrency:    c.RegionSplitConcurrency,
		shouldCheckTiKV:           c.ShouldCheckTiKV,
		tiKVWorkerURL:             c.TiKVWorkerURL,
		storeWriteBWLimit:         c.StoreWriteBWLimit,
		shouldCheckWriteStall:     c.ShouldCheckWriteStall,
		pausePDSchedulerScope:     c.PausePDSchedulerScope,
		resourceGroupName:         c.ResourceGroupName,
		taskType:                  c.TaskType,
		raftKV2SwitchModeDuration: c.RaftKV2SwitchModeDuration,
	}
}

const (
	pdCliMaxMsgSize = int(128 * units.MiB) // pd.ScanRegion may return a large response
)

var (
	maxCallMsgSize = []grpc.DialOption{
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(pdCliMaxMsgSize)),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(pdCliMaxMsgSize)),
	}
)

// PDClientOptions returns the PD client options required by the local backend.
func PDClientOptions() []opt.ClientOption {
	return []opt.ClientOption{
		opt.WithGRPCDialOptions(maxCallMsgSize...),
		// If the time too short, we may scatter a region many times, because
		// the interface `ScatterRegions` may time out.
		opt.WithCustomTimeoutOption(60 * time.Second),
	}
}

// NewCodecPDClient creates a codec-aware transaction PD client for the target keyspace.
func NewCodecPDClient(pdCli pd.Client, keyspaceName string) (*tikvclient.CodecPDClient, error) {
	if keyspaceName == "" {
		return tikvclient.NewCodecPDClient(tikvclient.ModeTxn, pdCli), nil
	}
	return tikvclient.NewCodecPDClientWithKeyspace(tikvclient.ModeTxn, pdCli, keyspaceName)
}

func pdSecurityOption(tls *common.TLS) pd.SecurityOption {
	if tls == nil {
		return pd.SecurityOption{}
	}
	return tls.ToPDSecurityOption()
}

// NewIngestor creates an SST ingest controller without local engine storage.
// The caller retains ownership of callerOwnedCodecPDCli, including on error.
func NewIngestor(
	ctx context.Context,
	tls *common.TLS,
	config BackendConfig,
	callerOwnedCodecPDCli *tikvclient.CodecPDClient,
) (ingestor *Ingestor, err error) {
	var (
		pdHTTPCli            pdhttp.Client
		importClientFactory  *importClientFactoryImpl
		multiIngestSupported bool
	)
	defer func() {
		if err == nil {
			return
		}
		if importClientFactory != nil {
			importClientFactory.close()
		}
		if pdHTTPCli != nil {
			pdHTTPCli.Close()
		}
	}()
	pdSvcDiscovery := callerOwnedCodecPDCli.GetServiceDiscovery()
	pdAddrs := pdSvcDiscovery.GetServiceURLs()

	pdHTTPCli = pdhttp.NewClientWithServiceDiscovery(
		"lightning",
		pdSvcDiscovery,
		pdhttp.WithTLSConfig(tls.TLSConfig()),
	).WithBackoffer(retry.InitialBackoffer(time.Second, time.Second, pdutil.PDRequestRetryTime*time.Second))
	ingestCfg := config.ingestionConfig()
	splitCli := split.NewCodecAwareClient(callerOwnedCodecPDCli, pdHTTPCli, tls.TLSConfig(), ingestCfg.regionSplitBatchSize, ingestCfg.regionSplitConcurrency)
	importClientFactory = newImportClientFactoryImpl(splitCli, tls, ingestCfg.maxConnPerStore, ingestCfg.connCompressType)

	multiIngestSupported, err = checkMultiIngestSupport(ctx, callerOwnedCodecPDCli, importClientFactory)
	if err != nil {
		return nil, common.ErrCheckMultiIngest.Wrap(err).GenWithStackByArgs()
	}

	local := newIngestor(ctx, config)
	local.pdCli = callerOwnedCodecPDCli
	local.pdHTTPCli = pdHTTPCli
	local.splitCli = splitCli
	local.pdAddrs = append([]string(nil), pdAddrs...)
	local.tls = tls
	local.tikvCodec = callerOwnedCodecPDCli.GetCodec()
	local.supportMultiIngest = multiIngestSupported
	local.importClientFactory = importClientFactory
	local.tikvSideCheckFreeSpace(ctx)

	return local, nil
}

// newIngestor initializes resources shared by production and test constructors.
func newIngestor(ctx context.Context, config BackendConfig) *Ingestor {
	ingestCfg := config.ingestionConfig()
	i := &Ingestor{
		BackendConfig: config,
		logger:        log.Wrap(tidblogutil.Logger(ctx)),
		bufferPool:    newBufferPool(),
		writeLimiter:  newStoreWriteLimiter(ingestCfg.storeWriteBWLimit),
	}
	if m, ok := metric.GetCommonMetric(ctx); ok {
		i.metrics = m
	}
	return i
}

// NewIngestorForTest creates an ingestor without network or local engine setup.
func NewIngestorForTest(ctx context.Context, config BackendConfig, storeHelper StoreHelper) *Ingestor {
	i := newIngestor(ctx, config)
	i.tikvCodec = storeHelper.GetTiKVCodec()
	return i
}

// SetCollector sets the collector for ingest metering.
func (local *Ingestor) SetCollector(c execute.Collector) {
	local.collector = c
}

// TotalMemoryConsume returns memory cached by the ingest worker buffer pool.
func (local *Ingestor) TotalMemoryConsume() int64 {
	if local.bufferPool == nil {
		return 0
	}
	return local.bufferPool.TotalSize()
}

func checkMultiIngestSupport(ctx context.Context, pdCli pd.Client, factory importClientFactory) (bool, error) {
	stores, err := pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())
	if err != nil {
		return false, errors.Trace(err)
	}

	hasTiFlash := false
	for _, s := range stores {
		if s.State == metapb.StoreState_Up && engine.IsTiFlash(s) {
			hasTiFlash = true
			break
		}
	}

	for _, s := range stores {
		// skip stores that are not online
		if s.State != metapb.StoreState_Up || engine.IsTiFlash(s) {
			continue
		}
		var err error
		for i := range maxRetryTimes {
			if i > 0 {
				select {
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					return false, ctx.Err()
				}
			}
			client, err1 := factory.create(ctx, s.Id)
			if err1 != nil {
				err = err1
				tidblogutil.Logger(ctx).Warn("get import client failed", zap.Error(err), zap.String("store", s.Address))
				continue
			}
			_, err = client.MultiIngest(ctx, &sst.MultiIngestRequest{})
			if err == nil {
				break
			}
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.Unimplemented {
					tidblogutil.Logger(ctx).Info("multi ingest not support", zap.Any("unsupported store", s))
					return false, nil
				}
			}
			tidblogutil.Logger(ctx).Warn("check multi ingest support failed", zap.Error(err), zap.String("store", s.Address),
				zap.Int("retry", i))
		}
		if err != nil {
			// if the cluster contains no TiFlash store, we don't need the multi-ingest feature,
			// so in this condition, downgrade the logic instead of return an error.
			if hasTiFlash {
				return false, errors.Trace(err)
			}
			tidblogutil.Logger(ctx).Warn("check multi failed all retry, fallback to false", log.ShortError(err))
			return false, nil
		}
	}

	tidblogutil.Logger(ctx).Info("multi ingest support")
	return true, nil
}

func (local *Ingestor) tikvSideCheckFreeSpace(ctx context.Context) {
	if !local.ShouldCheckTiKV {
		return
	}
	err := tikv.ForTiKVVersions(
		ctx,
		local.pdHTTPCli,
		func(version *semver.Version, addrMsg string) error {
			if version.Compare(tikvSideFreeSpaceCheck) < 0 {
				return errors.Errorf(
					"%s has version %s, it does not support server side free space check",
					addrMsg, version,
				)
			}
			return nil
		},
	)
	if err == nil {
		local.logger.Info("TiKV server side free space check is enabled, so lightning will turn it off")
		local.ShouldCheckTiKV = false
	} else {
		local.logger.Info("", zap.Error(err))
	}
}

// Close releases the resources owned by the ingestor. The caller-owned PD
// client and external engines remain the caller's responsibility.
func (local *Ingestor) Close() {
	if local.importClientFactory != nil {
		local.importClientFactory.close()
	}
	if local.pdHTTPCli != nil {
		local.pdHTTPCli.Close()
	}
	if local.nextgenHTTPCli != nil {
		local.nextgenHTTPCli.CloseIdleConnections()
	}
	if local.bufferPool != nil {
		local.bufferPool.Destroy()
		local.bufferPool = nil
	}
}

// GetTS implements StoreHelper interface.
func (local *Ingestor) GetTS(ctx context.Context) (physical, logical int64, err error) {
	return local.pdCli.GetTS(ctx)
}

// GetTiKVCodec implements StoreHelper interface.
func (local *Ingestor) GetTiKVCodec() tikvclient.Codec {
	return local.tikvCodec
}

func newBufferPool() *membuf.Pool {
	alloc := manual.Allocator{}
	if RunInTest {
		alloc.RefCnt = new(atomic.Int64)
		LastAlloc.Store(&alloc)
	}
	var opts = make([]membuf.Option, 0, 1)
	if !inMemTest {
		// otherwise, we use the default allocator that can be tracked by golang runtime.
		opts = append(opts, membuf.WithAllocator(alloc))
	}
	return membuf.NewPool(opts...)
}

// UpdateWriteSpeedLimit updates the write limiter of the backend.
func (local *Ingestor) UpdateWriteSpeedLimit(limit int) {
	local.writeLimiter.UpdateLimit(limit)
}

// GetWriteSpeedLimit returns the speed of the write limiter.
func (local *Ingestor) GetWriteSpeedLimit() int {
	return local.writeLimiter.Limit()
}
