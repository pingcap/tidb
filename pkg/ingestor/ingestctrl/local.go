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
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/hex"
	"math"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-semver/semver"
	"github.com/docker/go-units"
	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/br/pkg/pdutil"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/br/pkg/version"
	"github.com/pingcap/tidb/lightning/pkg/errormanager"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	backendkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/manual"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/lightning/tikv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/engine"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/redact"
	"github.com/tikv/client-go/v2/oracle"
	tikvclient "github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/client/pkg/retry"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

const (
	dialTimeout             = 5 * time.Minute
	maxRetryTimes           = 20
	defaultRetryBackoffTime = 3 * time.Second

	gRPCKeepAliveTime    = 10 * time.Minute
	gRPCKeepAliveTimeout = 5 * time.Minute
	gRPCBackOffMaxDelay  = 10 * time.Minute

	propRangeIndex = "tikv.range_index"

	defaultPropSizeIndexDistance = 4 * units.MiB
	defaultPropKeysIndexDistance = 40 * 1024

	// the lower threshold of max open files for pebble db.
	openFilesLowerThreshold = 128

	duplicateDBName = "duplicates"
	scanRegionLimit = 128
)

var (
	// Local backend is compatible with TiDB [4.0.0, NextMajorVersion).
	localMinTiDBVersion    = *semver.New("4.0.0")
	localMinTiKVVersion    = *semver.New("4.0.0")
	localMinPDVersion      = *semver.New("4.0.0")
	localMaxTiDBVersion    = version.NextMajorVersion()
	localMaxTiKVVersion    = version.NextMajorVersion()
	localMaxPDVersion      = version.NextMajorVersion()
	tiFlashMinVersion      = *semver.New("4.0.5")
	tikvSideFreeSpaceCheck = *semver.New("8.0.0")

	errorEngineClosed     = errors.New("engine is closed")
	maxRetryBackoffSecond = 30

	// MaxWriteAndIngestRetryTimes is the max retry times for write and ingest.
	// A large retry times is for tolerating tikv cluster failures.
	MaxWriteAndIngestRetryTimes = 30

	// Unlimited RPC receive message size for TiKV importer
	unlimitedRPCRecvMsgSize = math.MaxInt32

	// ForcePartitionRegionThreshold is the threshold of regions to force partition range.
	// It is exported for testing.
	ForcePartitionRegionThreshold = 100

	newEtcdSafePointKV = func(addrs []string, tlsConfig *tls.Config, opts ...tikvclient.SafePointKVOpt) (tikvclient.SafePointKV, error) {
		return tikvclient.NewEtcdSafePointKV(addrs, tlsConfig, opts...)
	}
	newTiKVRPCClient = func(opts ...tikvclient.ClientOpt) tikvclient.Client {
		return tikvclient.NewRPCClient(opts...)
	}
	newTiKVStore = tikvclient.NewKVStore
	newPDClient  = pd.NewClientWithAPIContext
)

// importClientFactory is factory to create new import client for specific store.
type importClientFactory interface {
	create(ctx context.Context, storeID uint64) (sst.ImportSSTClient, error)
	close()
}

type importClientFactoryImpl struct {
	conns           *common.GRPCConns
	splitCli        split.SplitClient
	tls             *common.TLS
	tcpConcurrency  int
	compressionType config.CompressionType
}

func newImportClientFactoryImpl(
	splitCli split.SplitClient,
	tls *common.TLS,
	tcpConcurrency int,
	compressionType config.CompressionType,
) *importClientFactoryImpl {
	return &importClientFactoryImpl{
		conns:           common.NewGRPCConns(),
		splitCli:        splitCli,
		tls:             tls,
		tcpConcurrency:  tcpConcurrency,
		compressionType: compressionType,
	}
}

func (f *importClientFactoryImpl) makeConn(ctx context.Context, storeID uint64) (*grpc.ClientConn, error) {
	store, err := f.splitCli.GetStore(ctx, storeID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	var opts []grpc.DialOption
	if f.tls.TLSConfig() != nil {
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(f.tls.TLSConfig())))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	bfConf := backoff.DefaultConfig
	bfConf.MaxDelay = gRPCBackOffMaxDelay
	// we should use peer address for tiflash. for tikv, peer address is empty
	addr := store.GetPeerAddress()
	if addr == "" {
		addr = store.GetAddress()
	}
	opts = append(opts,
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(unlimitedRPCRecvMsgSize)),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: bfConf}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                gRPCKeepAliveTime,
			Timeout:             gRPCKeepAliveTimeout,
			PermitWithoutStream: true,
		}),
	)
	switch f.compressionType {
	case config.CompressionNone:
		// do nothing
	case config.CompressionGzip:
		// Use custom compressor/decompressor to speed up compression/decompression.
		// Note that here we don't use grpc.UseCompressor option although it's the recommended way.
		// Because gprc-go uses a global registry to store compressor/decompressor, we can't make sure
		// the compressor/decompressor is not registered by other components.
		opts = append(opts, grpc.WithCompressor(&gzipCompressor{}), grpc.WithDecompressor(&gzipDecompressor{}))
	default:
		return nil, common.ErrInvalidConfig.GenWithStack("unsupported compression type %s", f.compressionType)
	}

	failpoint.Inject("LoggingImportBytes", func() {
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, target string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", target)
			if err != nil {
				return nil, err
			}
			return &loggingConn{Conn: conn}, nil
		}))
	})

	conn, err := grpc.DialContext(ctx, addr, opts...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return conn, nil
}

func (f *importClientFactoryImpl) getGrpcConn(ctx context.Context, storeID uint64) (*grpc.ClientConn, error) {
	return f.conns.GetGrpcConn(ctx, storeID, f.tcpConcurrency,
		func(ctx context.Context) (*grpc.ClientConn, error) {
			return f.makeConn(ctx, storeID)
		})
}

// create creates a new import client for specific store.
func (f *importClientFactoryImpl) create(ctx context.Context, storeID uint64) (sst.ImportSSTClient, error) {
	conn, err := f.getGrpcConn(ctx, storeID)
	if err != nil {
		return nil, err
	}
	return sst.NewImportSSTClient(conn), nil
}

// close closes the factory.
func (f *importClientFactoryImpl) close() {
	f.conns.Close()
}

type loggingConn struct {
	net.Conn
}

// Write implements net.Conn.Write
func (c loggingConn) Write(b []byte) (int, error) {
	log.L().Debug("import write", zap.Int("bytes", len(b)))
	return c.Conn.Write(b)
}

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

type targetInfoGetter struct {
	tls       *common.TLS
	targetDB  *sql.DB
	pdHTTPCli pdhttp.Client
}

// NewTargetInfoGetter creates an TargetInfoGetter with local backend
// implementation. `pdHTTPCli` should not be nil when need to check component
// versions in CheckRequirements.
func NewTargetInfoGetter(
	tls *common.TLS,
	db *sql.DB,
	pdHTTPCli pdhttp.Client,
) backend.TargetInfoGetter {
	return &targetInfoGetter{
		tls:       tls,
		targetDB:  db,
		pdHTTPCli: pdHTTPCli,
	}
}

// FetchRemoteDBModels implements the `backend.TargetInfoGetter` interface.
func (g *targetInfoGetter) FetchRemoteDBModels(ctx context.Context) ([]*model.DBInfo, error) {
	return tikv.FetchRemoteDBModelsFromTLS(ctx, g.tls)
}

// FetchRemoteTableModels obtains the models of all tables given the schema name.
// It implements the `TargetInfoGetter` interface.
func (g *targetInfoGetter) FetchRemoteTableModels(
	ctx context.Context,
	schemaName string,
	tableNames []string,
) (map[string]*model.TableInfo, error) {
	allTablesInDB, err := tikv.FetchRemoteTableModelsFromTLS(ctx, g.tls, schemaName)
	if err != nil {
		return nil, errors.Trace(err)
	}

	tableNamesSet := make(map[string]struct{}, len(tableNames))
	for _, name := range tableNames {
		tableNamesSet[strings.ToLower(name)] = struct{}{}
	}
	ret := make(map[string]*model.TableInfo, len(tableNames))
	for _, tbl := range allTablesInDB {
		if _, ok := tableNamesSet[tbl.Name.L]; ok {
			ret[tbl.Name.L] = tbl
		}
	}
	return ret, nil
}

// CheckRequirements performs the check whether the backend satisfies the version requirements.
// It implements the `TargetInfoGetter` interface.
func (g *targetInfoGetter) CheckRequirements(ctx context.Context, checkCtx *backend.CheckCtx) error {
	// TODO: support lightning via SQL
	versionStr, err := version.FetchVersion(ctx, g.targetDB)
	if err != nil {
		return errors.Trace(err)
	}
	if err := checkTiDBVersion(ctx, versionStr, localMinTiDBVersion, localMaxTiDBVersion); err != nil {
		return err
	}
	if g.pdHTTPCli == nil {
		return common.ErrUnknown.GenWithStack("pd HTTP client is required for component version check in local backend")
	}
	if err := tikv.CheckPDVersion(ctx, g.pdHTTPCli, localMinPDVersion, localMaxPDVersion); err != nil {
		return err
	}
	if err := tikv.CheckTiKVVersion(ctx, g.pdHTTPCli, localMinTiKVVersion, localMaxTiKVVersion); err != nil {
		return err
	}

	serverInfo := version.ParseServerInfo(versionStr)
	return checkTiFlashVersion(ctx, g.targetDB, checkCtx, *serverInfo.ServerVersion)
}

func checkTiDBVersion(_ context.Context, versionStr string, requiredMinVersion, requiredMaxVersion semver.Version) error {
	return version.CheckTiDBVersion(versionStr, requiredMinVersion, requiredMaxVersion)
}

var tiFlashReplicaQuery = "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TIFLASH_REPLICA WHERE REPLICA_COUNT > 0;"

// TiFlashReplicaQueryForTest is only used for tests.
var TiFlashReplicaQueryForTest = tiFlashReplicaQuery

type tblName struct {
	schema string
	name   string
}

type tblNames []tblName

// String implements fmt.Stringer
func (t tblNames) String() string {
	var b strings.Builder
	b.WriteByte('[')
	for i, n := range t {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(common.UniqueTable(n.schema, n.name))
	}
	b.WriteByte(']')
	return b.String()
}

// CheckTiFlashVersionForTest is only used for tests.
var CheckTiFlashVersionForTest = checkTiFlashVersion

// check TiFlash replicas.
// local backend doesn't support TiFlash before tidb v4.0.5
func checkTiFlashVersion(ctx context.Context, db *sql.DB, checkCtx *backend.CheckCtx, tidbVersion semver.Version) error {
	if tidbVersion.Compare(tiFlashMinVersion) >= 0 {
		return nil
	}

	exec := common.SQLWithRetry{
		DB:     db,
		Logger: log.Wrap(tidblogutil.Logger(ctx)),
	}

	res, err := exec.QueryStringRows(ctx, "fetch tiflash replica info", tiFlashReplicaQuery)
	if err != nil {
		return errors.Annotate(err, "fetch tiflash replica info failed")
	}

	tiFlashTablesMap := make(map[tblName]struct{}, len(res))
	for _, tblInfo := range res {
		name := tblName{schema: tblInfo[0], name: tblInfo[1]}
		tiFlashTablesMap[name] = struct{}{}
	}

	tiFlashTables := make(tblNames, 0)
	for _, dbMeta := range checkCtx.DBMetas {
		for _, tblMeta := range dbMeta.Tables {
			if len(tblMeta.DataFiles) == 0 {
				continue
			}
			name := tblName{schema: tblMeta.DB, name: tblMeta.Name}
			if _, ok := tiFlashTablesMap[name]; ok {
				tiFlashTables = append(tiFlashTables, name)
			}
		}
	}

	if len(tiFlashTables) > 0 {
		helpInfo := "Please either upgrade TiDB to version >= 4.0.5 or add TiFlash replica after load data."
		return errors.Errorf("lightning local backend doesn't support TiFlash in this TiDB version. conflict tables: %s. "+helpInfo, tiFlashTables)
	}
	return nil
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

	BackendConfig

	supportMultiIngest  bool
	importClientFactory importClientFactory

	metrics       *metric.Common
	writeLimiter  StoreWriteLimiter
	ingestLimiter atomic.Pointer[ingestLimiter]
	logger        log.Logger

	bufferPool       *membuf.Pool
	nextgenHTTPCliMu sync.Mutex
	nextgenHTTPCli   *http.Client
	splitConfMu      sync.Mutex
	splitConfLoaded  bool
	cachedSplitSize  int64
	cachedSplitKeys  int64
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
	splitCli := split.NewCodecAwareClient(callerOwnedCodecPDCli, pdHTTPCli, tls.TLSConfig(), config.RegionSplitBatchSize, config.RegionSplitConcurrency)
	importClientFactory = newImportClientFactoryImpl(splitCli, tls, config.MaxConnPerStore, config.ConnCompressType)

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
	i := &Ingestor{
		BackendConfig: config,
		logger:        log.Wrap(tidblogutil.Logger(ctx)),
		bufferPool:    newBufferPool(),
		writeLimiter:  newStoreWriteLimiter(config.StoreWriteBWLimit),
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
	local.engineMgr, err = newEngineManager(config, ingestor, ingestor.logger, ingestor.bufferPool)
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
	engineMgr, err := newEngineManager(config, storeHelper, ingestor.logger, ingestor.bufferPool)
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

// SetCollector sets the collector for ingest metering.
func (local *Ingestor) SetCollector(c execute.Collector) {
	local.collector = c
}

// TotalMemoryConsume returns the total memory usage of the local backend.
func (local *Backend) TotalMemoryConsume() int64 {
	return local.engineMgr.totalMemoryConsume() + local.Ingestor.TotalMemoryConsume()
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

func (local *Backend) getTiKVClient(ctx context.Context) (*tikvclient.KVStore, error) {
	local.tikvCliMu.Lock()
	defer local.tikvCliMu.Unlock()

	if local.tikvCli != nil {
		return local.tikvCli, nil
	}

	var tlsConfig *tls.Config
	var rpcOpts []tikvclient.ClientOpt
	if local.tls != nil {
		tlsConfig = local.tls.TLSConfig()
		rpcOpts = append(rpcOpts, tikvclient.WithSecurity(local.tls.ToTiKVSecurityConfig()))
	}
	rpcOpts = append(rpcOpts, tikvclient.WithCodec(local.tikvCodec))

	// Some constructors below use their own internal contexts or timeouts.
	// Leave those as-is and pass ctx where the API accepts one.
	spkv, err := newEtcdSafePointKV(local.pdAddrs, tlsConfig)
	if err != nil {
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	// we have to build a separate PD client for tikv, as KVStore will manage
	// the lifecycle of input PD client, while the PD client inside this is
	// managed outside.
	apiContext := keyspace.BuildAPIContext(local.KeyspaceName)
	pdClientOptions := PDClientOptions()
	if local.DisablePDClientRouterClient {
		pdClientOptions = append(pdClientOptions, opt.WithEnableRouterClient(false))
	}
	pdCliForTiKV, err := newPDClient(ctx, apiContext, caller.Component("lightning-local-backend"), local.pdAddrs, pdSecurityOption(local.tls), pdClientOptions...)
	if err != nil {
		_ = spkv.Close()
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	codecPDCli, err := NewCodecPDClient(pdCliForTiKV, local.KeyspaceName)
	if err != nil {
		pdCliForTiKV.Close()
		_ = spkv.Close()
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	rpcCli := newTiKVRPCClient(rpcOpts...)
	tikvCli, err := newTiKVStore("lightning-local-backend", codecPDCli, spkv, rpcCli)
	if err != nil {
		if rpcCli != nil {
			_ = rpcCli.Close()
		}
		if spkv != nil {
			_ = spkv.Close()
		}
		codecPDCli.Close()
		return nil, common.ErrCreateKVClient.Wrap(err).GenWithStackByArgs()
	}
	local.tikvCli = tikvCli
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

// forceTableSplitRange turns on force_partition_range for importing.
// See https://github.com/tikv/tikv/pull/18866 for detail.
// It returns a resetter to turn off.
func (local *Ingestor) forceTableSplitRange(ctx context.Context,
	startKey, endKey kv.Key, stores []*metapb.Store) (resetter func()) {
	subctx, cancel := context.WithCancel(ctx)
	var wg util.WaitGroupWrapper
	clients := make([]sst.ImportSSTClient, 0, len(stores))
	storeAddrs := make([]string, 0, len(stores))
	const ttlSecond = uint64(3600) // default 1 hour
	addReq := &sst.AddPartitionRangeRequest{
		Range: &sst.Range{
			Start: startKey,
			End:   endKey,
		},
		TtlSeconds: ttlSecond,
	}
	removeReq := &sst.RemovePartitionRangeRequest{
		Range: &sst.Range{
			Start: startKey,
			End:   endKey,
		},
	}

	for _, store := range stores {
		if store.StatusAddress == "" || engine.IsTiFlash(store) {
			continue
		}
		importCli, err := local.importClientFactory.create(subctx, store.Id)
		if err != nil {
			tidblogutil.Logger(subctx).Warn("create import client failed", zap.Error(err), zap.String("store", store.StatusAddress))
			continue
		}
		clients = append(clients, importCli)
		storeAddrs = append(storeAddrs, store.StatusAddress)
	}

	addTableSplitRange := func() {
		var (
			firstErr      error
			mu            sync.Mutex
			successStores = make([]string, 0, len(clients))
			failedStores  = make([]string, 0, len(clients))
		)
		concurrency := int(local.WorkerConcurrency.Load())
		if concurrency <= 0 {
			concurrency = 1
		}
		eg, _ := util.NewErrorGroupWithRecoverWithCtx(subctx)
		eg.SetLimit(concurrency)
		for i, c := range clients {
			client, addr := c, storeAddrs[i]
			eg.Go(func() error {
				failpoint.InjectCall("AddPartitionRangeForTable")
				_, err := client.AddForcePartitionRange(subctx, addReq)
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					successStores = append(successStores, addr)
				} else {
					failedStores = append(failedStores, addr)
					if firstErr == nil {
						firstErr = err
					}
				}
				return nil
			})
		}
		_ = eg.Wait()
		tidblogutil.Logger(subctx).Info("call AddForcePartitionRange",
			zap.Strings("success stores", successStores),
			zap.Strings("failed stores", failedStores),
			zap.Error(firstErr),
		)
	}

	addTableSplitRange()
	wg.Run(func() {
		timeout := time.Duration(ttlSecond) * time.Second / 5 // 12min
		ticker := time.NewTicker(timeout)
		defer ticker.Stop()
		for {
			select {
			case <-subctx.Done():
				return
			case <-ticker.C:
				addTableSplitRange()
			}
		}
	})

	resetter = func() {
		cancel()
		wg.Wait()

		var (
			firstErr      error
			mu            sync.Mutex
			successStores = make([]string, 0, len(clients))
			failedStores  = make([]string, 0, len(clients))
		)
		concurrency := int(local.WorkerConcurrency.Load())
		if concurrency <= 0 {
			concurrency = 1
		}
		eg, _ := util.NewErrorGroupWithRecoverWithCtx(ctx)
		eg.SetLimit(concurrency)
		for i, c := range clients {
			client, addr := c, storeAddrs[i]
			eg.Go(func() error {
				failpoint.InjectCall("RemovePartitionRangeRequest")
				_, err := client.RemoveForcePartitionRange(ctx, removeReq)
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					successStores = append(successStores, addr)
				} else {
					failedStores = append(failedStores, addr)
					if firstErr == nil {
						firstErr = err
					}
				}
				return nil
			})
		}
		_ = eg.Wait()
		tidblogutil.Logger(ctx).Info("call RemoveForcePartitionRange",
			zap.Strings("success stores", successStores),
			zap.Strings("failed stores", failedStores),
			zap.Error(firstErr),
		)
	}
	return resetter
}

func splitRangeBySizeProps(fullRange engineapi.Range, sizeProps *sizeProperties, sizeLimit int64, keysLimit int64) []engineapi.Range {
	ranges := make([]engineapi.Range, 0, sizeProps.totalSize/uint64(sizeLimit))
	curSize := uint64(0)
	curKeys := uint64(0)
	curKey := fullRange.Start

	sizeProps.iter(func(p *rangeProperty) bool {
		if bytes.Compare(p.Key, curKey) <= 0 {
			return true
		}
		if bytes.Compare(p.Key, fullRange.End) > 0 {
			return false
		}
		curSize += p.Size
		curKeys += p.Keys
		if int64(curSize) >= sizeLimit || int64(curKeys) >= keysLimit {
			ranges = append(ranges, engineapi.Range{Start: curKey, End: p.Key})
			curKey = p.Key
			curSize = 0
			curKeys = 0
		}
		return true
	})

	if bytes.Compare(curKey, fullRange.End) < 0 {
		// If the remaining range is too small, append it to last range.
		if len(ranges) > 0 && curKeys == 0 {
			ranges[len(ranges)-1].End = fullRange.End
		} else {
			ranges = append(ranges, engineapi.Range{Start: curKey, End: fullRange.End})
		}
	}
	return ranges
}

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

// prepareAndSendJob will read the engine to get estimated key range, then split
// and scatter regions for these range and send region jobs to jobToWorkerCh.
func (local *Ingestor) prepareAndSendJob(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
	jobToWorkerCh chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	lfTotalSize, lfLength := engine.KVStatistics()
	splitRangesBatch := GetMaxBatchSplitRanges()
	maxRangesPerSec := GetMaxSplitRangePerSec()

	tidblogutil.Logger(ctx).Info("import engine ranges",
		zap.Int("len(regionSplitKeys)", len(regionSplitKeys)),
		zap.Int("splitRangesBatch", splitRangesBatch),
		zap.Float64("splitRangePerSec", maxRangesPerSec),
	)

	// if all the kv can fit in one region, skip split regions. TiDB will split one region for
	// the table when table is created.
	needSplit := len(regionSplitKeys) > 2 || lfTotalSize > regionSplitSize || lfLength > regionSplitKeyCnt
	// split region by given ranges
	failpoint.Inject("forceSplitRegion", func(_ failpoint.Value) {
		needSplit = true
	})
	if needSplit {
		var err error
		logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("uuid", engine.ID())).Begin(zap.InfoLevel, "split and scatter ranges")
		backOffTime := 10 * time.Second
		maxbackoffTime := 120 * time.Second
		for i := range maxRetryTimes {
			failpoint.Inject("skipSplitAndScatter", func() {
				failpoint.Break()
			})

			err = local.splitAndScatterRegionInBatches(ctx, regionSplitKeys, splitRangesBatch, maxRangesPerSec)
			if err == nil || common.IsContextCanceledError(err) {
				break
			}

			tidblogutil.Logger(ctx).Warn("split and scatter failed in retry", zap.String("engine ID", engine.ID()),
				log.ShortError(err), zap.Int("retry", i))
			select {
			case <-time.After(backOffTime):
			case <-ctx.Done():
				return ctx.Err()
			}
			backOffTime *= 2
			if backOffTime > maxbackoffTime {
				backOffTime = maxbackoffTime
			}
		}
		logger.End(zap.ErrorLevel, err)
		if err != nil {
			return err
		}
	}

	return local.generateAndSendJob(
		ctx,
		engine,
		regionSplitSize,
		regionSplitKeyCnt,
		jobToWorkerCh,
		jobWg,
	)
}

// generateAndSendJob scans the region in ranges and send region jobs to jobToWorkerCh.
func (local *Ingestor) generateAndSendJob(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitSize, regionSplitKeys int64,
	jobToWorkerCh chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)

	dataAndRangeCh := make(chan engineapi.DataAndRanges)
	conn := int(local.WorkerConcurrency.Load())
	if _, ok := engine.(*globalsort.Engine); ok {
		// currently external engine will generate a large IngestData, se we lower the
		// concurrency to pass backpressure to the LoadIngestData goroutine to avoid OOM
		conn = 1
	}
	for range conn {
		eg.Go(func() error {
			for {
				select {
				case <-egCtx.Done():
					return nil
				case p, ok := <-dataAndRangeCh:
					if !ok {
						return nil
					}

					failpoint.Inject("beforeGenerateJob", nil)
					failpoint.Inject("sendDummyJob", func(_ failpoint.Value) {
						// this is used to trigger worker failure, used together
						// with WriteToTiKVNotEnoughDiskSpace
						jobToWorkerCh <- &regionJob{}
						time.Sleep(5 * time.Second)
					})
					jobs, err := local.generateJobForRange(egCtx, p.Data, p.SortedRanges, regionSplitSize, regionSplitKeys)
					if err != nil {
						if common.IsContextCanceledError(err) {
							return nil
						}
						return err
					}
					// All jobs must be ref'd before sending any job to jobToWorkerCh.
					// Jobs run asynchronously after they are sent. If an earlier job finishes
					// before later jobs increase their refs, the ingest data can be released
					// when its ref count drops to zero.
					for _, job := range jobs {
						job.ref(jobWg)
					}
					for i, job := range jobs {
						select {
						case <-egCtx.Done():
							for _, unsentJob := range jobs[i:] {
								// These jobs are not put into jobToWorkerCh.
								unsentJob.done(jobWg)
							}
							// if the context is canceled, it means worker has error.
							return nil
						case jobToWorkerCh <- job:
						}
					}
				}
			}
		})
	}

	eg.Go(func() error {
		err := engine.LoadIngestData(egCtx, dataAndRangeCh)
		if err != nil {
			return errors.Trace(err)
		}
		close(dataAndRangeCh)
		return nil
	})

	return eg.Wait()
}

// fakeRegionJobs is used in test, the injected job can be found by (startKey, endKey).
var fakeRegionJobs map[[2]string]struct {
	jobs []*regionJob
	err  error
}

// generateJobForRange will scan the region in `keyRange` and generate region jobs.
// It will retry internally when scan region meet error.
func (local *Ingestor) generateJobForRange(
	ctx context.Context,
	data engineapi.IngestData,
	sortedJobRanges []engineapi.Range,
	regionSplitSize, regionSplitKeys int64,
) ([]*regionJob, error) {
	startOfAllRanges, endOfAllRanges := sortedJobRanges[0].Start, sortedJobRanges[len(sortedJobRanges)-1].End

	failpoint.Inject("fakeRegionJobs", func() {
		if ctx.Err() != nil {
			failpoint.Return(nil, ctx.Err())
		}
		key := [2]string{string(startOfAllRanges), string(endOfAllRanges)}
		injected := fakeRegionJobs[key]
		// overwrite the stage to regionScanned, because some time same sortedJobRanges
		// will be generated more than once.
		for _, job := range injected.jobs {
			job.stage = regionScanned
		}
		failpoint.Return(injected.jobs, injected.err)
	})

	pairStart, pairEnd, err := data.GetFirstAndLastKey(startOfAllRanges, endOfAllRanges)
	if err != nil {
		return nil, err
	}
	if pairStart == nil {
		logFn := tidblogutil.Logger(ctx).Info
		if _, ok := data.(*globalsort.MemoryIngestData); ok {
			logFn = tidblogutil.Logger(ctx).Warn
		}
		logFn("There is no pairs in range",
			logutil.Key("startOfAllRanges", startOfAllRanges),
			logutil.Key("endOfAllRanges", endOfAllRanges))
		// trigger cleanup
		data.IncRef()
		data.DecRef()
		return nil, nil
	}

	startKey := pairStart
	endKey := nextKey(pairEnd)
	regions, err := split.PaginateScanRegionWithCodecAware(ctx, local.splitCli, startKey, endKey, scanRegionLimit)
	if err != nil {
		tidblogutil.Logger(ctx).Error("scan region failed",
			log.ShortError(err), zap.Int("region_len", len(regions)),
			logutil.Key("startKey", startKey),
			logutil.Key("endKey", endKey))
		return nil, err
	}

	jobs := newRegionJobs(regions, data, sortedJobRanges, regionSplitSize, regionSplitKeys, local.metrics)
	tidblogutil.Logger(ctx).Info("generate region jobs",
		zap.Int("len(jobs)", len(jobs)),
		zap.String("startOfAllRanges", hex.EncodeToString(startOfAllRanges)),
		zap.String("endOfAllRanges", hex.EncodeToString(endOfAllRanges)),
		zap.String("startKeyOfFirstRegion", hex.EncodeToString(regions[0].Region.GetStartKey())),
		zap.String("endKeyOfLastRegion", hex.EncodeToString(regions[len(regions)-1].Region.GetEndKey())),
	)
	return jobs, nil
}

func checkDiskAvail(ctx context.Context, store *pdhttp.StoreInfo) error {
	logger := log.Wrap(tidblogutil.Logger(ctx))
	capacity, err := units.RAMInBytes(store.Status.Capacity)
	if err != nil {
		logger.Warn("failed to parse capacity",
			zap.String("capacity", store.Status.Capacity), zap.Error(err))
		return nil
	}
	if capacity <= 0 {
		// PD will return a zero value StoreInfo if heartbeat is not received after
		// startup, skip temporarily.
		return nil
	}
	available, err := units.RAMInBytes(store.Status.Available)
	if err != nil {
		logger.Warn("failed to parse available",
			zap.String("available", store.Status.Available), zap.Error(err))
		return nil
	}
	ratio := available * 100 / capacity
	if ratio < 10 {
		storeType := "TiKV"
		if engine.IsTiFlashHTTPResp(&store.Store) {
			storeType = "TiFlash"
		}
		return errdef.ErrKVDiskFull.GenWithStack("the remaining storage capacity of %s(%s) is less than 10%%; please increase the storage capacity of %s and try again",
			storeType, store.Store.Address, storeType)
	}
	return nil
}

// verifyImportedStatistics verifies the imported statistics for external engines.
// It checks if OnDuplicateKeyRecord or OnDuplicateKeyRemove is used (which are not yet implemented),
// and verifies that the imported KV count matches the expected one.
func verifyImportedStatistics(e engineapi.Engine, importedKVCount int64) error {
	// Check if OnDuplicateKeyRecord or OnDuplicateKeyRemove is used.
	// These options are not yet implemented for local backend, so we skip
	// the statistics verification and return an error to remind future
	// implementers to add support for this check.
	if extEngine, ok := e.(*globalsort.Engine); ok {
		failpoint.Inject("skipOnDuplicateKeyCheck", func(_ failpoint.Value) {
			failpoint.Return(nil)
		})
		// Verify the imported statistics after import.
		// For external engine, use the total number of KVs loaded in LoadIngestData
		// (i.e., len(e.memKVsAndBuffers.kvs) across all batches) as the expected count.
		expectedKVCount := extEngine.GetTotalLoadedKVsCount()
		if importedKVCount != expectedKVCount {
			return errors.Errorf("imported length mismatch, expected %d, got %d", expectedKVCount, importedKVCount)
		}
	}
	return nil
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

// IngestExternalEngine ingests an external engine created by
// globalsort.NewExternalEngine to TiKV.
func (local *Ingestor) IngestExternalEngine(
	ctx context.Context,
	e *globalsort.Engine,
	regionSplitSize, regionSplitKeys int64,
) error {
	return local.IngestEngine(ctx, e, regionSplitSize, regionSplitKeys)
}

// IngestEngine ingests any engineapi.Engine (external or in-memory) to TiKV.
func (local *Ingestor) IngestEngine(
	ctx context.Context,
	e engineapi.Engine,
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
	local.splitConfMu.Lock()
	loaded := local.splitConfLoaded
	kvRegionSplitSize, kvRegionSplitKeys := local.cachedSplitSize, local.cachedSplitKeys
	local.splitConfMu.Unlock()

	if !loaded {
		var err error
		kvRegionSplitSize, kvRegionSplitKeys, err = GetRegionSplitSizeKeys(ctx, local.pdCli, local.tls)
		if err != nil {
			tidblogutil.Logger(ctx).Warn("fail to get region split keys and size", zap.Error(err))
			return regionSplitSize, regionSplitKeys
		}
		local.splitConfMu.Lock()
		local.cachedSplitSize = kvRegionSplitSize
		local.cachedSplitKeys = kvRegionSplitKeys
		local.splitConfLoaded = true
		local.splitConfMu.Unlock()
	}
	if kvRegionSplitSize > regionSplitSize {
		regionSplitSize = kvRegionSplitSize
	}
	if kvRegionSplitKeys > regionSplitKeys {
		regionSplitKeys = kvRegionSplitKeys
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
		removeTableSplitRange := local.forceTableSplitRange(ctx, startKey, endKey, stores)
		defer removeTableSplitRange()
	}

	// Skip PD scheduler pause/resume HTTP round-trips for small single-region ingests
	// that do not split any region and finish in milliseconds.
	if local.PausePDSchedulerScope == config.PausePDSchedulerScopeTable &&
		(len(splitKeys) > 2 || lfTotalSize > 64*units.MiB) {
		tidblogutil.Logger(ctx).Info("pause pd scheduler of table scope")
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		var startKey, endKey []byte
		if len(splitKeys[0]) > 0 {
			startKey = codec.EncodeBytes(nil, splitKeys[0])
		}
		if len(splitKeys[len(splitKeys)-1]) > 0 {
			endKey = codec.EncodeBytes(nil, splitKeys[len(splitKeys)-1])
		}
		done, err := pdutil.PauseSchedulersByKeyRange(subCtx, local.pdHTTPCli, startKey, endKey)
		if err != nil {
			return errors.Trace(err)
		}
		defer func() {
			cancel()
			<-done
		}()
	}

	if local.BackendConfig.RaftKV2SwitchModeDuration > 0 {
		tidblogutil.Logger(ctx).Info("switch import mode of ranges",
			zap.String("startKey", redact.Key(startKey)),
			zap.String("endKey", redact.Key(endKey)))
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		done, err := local.switchModeBySplitKeys(subCtx, splitKeys)
		if err != nil {
			return errors.Trace(err)
		}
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

// expose these variables to unit test.
var (
	testJobToWorkerCh = make(chan *regionJob)
	testJobWg         *sync.WaitGroup
)

func (local *Ingestor) doImport(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
) error {
	/*
	 ┌─────────────────┐                   ┌─────────────┐   ┌────────────┐
	 │prepareAndSendJob├───jobToWorkerCh──→│storeBalancer├──→│ workerpool │
	 └─────────────────┘         ↑         └─────────────┘   └─────┬──────┘
	                             │            (optional)           ↓
	                             │                          jobFromWorkerCh
	                             │                                 │
	                             │                                 ↓
	                    ┌────────┴─────────┐                ┌──────┴────────┐
	                    │ regionJobRetryer │←───────────────┤  dispatcher   │──→done
	                    └──────────────────┘                └───────────────┘
	*/

	// Above is the happy path workflow of region jobs. A job is generated by
	// prepareAndSendJob and terminated to "done" state by dispatchJobGoroutine. We
	// maintain an invariant that the number of generated jobs (after job.ref())
	// minus the number of "done" jobs (after job.done()) equals to jobWg. So we can
	// use jobWg to wait for all jobs to be finished.
	//
	// To handle the error case, we still maintain the invariant, but the workflow
	// becomes a bit more complex. When an error occurs, the corresponding component
	// need to convert the job to "done" state, or send all its owned jobs to next
	// components. The exit order is important because if the next component is
	// exited before the owner component, deadlock will happen.
	//
	// All components (except worker pool) are spawned by workGroup so the main goroutine
	// can wait all components to exit. Worker pool uses the subcontext of workerCtx, so it
	// can perceive the error from other components. Besides, it will also spawn a goroutine
	// in the workGroup to notify the error from itself.
	//
	// The exit order in happy path is:
	//
	// 1. prepareAndSendJob is finished, its goroutine will wait all jobs are
	// finished by jobWg.Wait(). Then the worker pool will be closed, and close
	// the output channel of this pool while quit the internal goroutine.
	//
	// 2. one-by-one, when each component see its input channel is closed, it knows
	// the workflow is finished. It will exit and close the output channel which is the
	// input channel of the next component.
	//
	// 3. Now all components are exited, the main goroutine can exit after
	// workGroup.Wait().
	//
	// Component exit order in error case is:
	//
	// 1. Error occurs in worker pool
	//      1.1 The subcontext will be canceled and cause its goroutine to exit.
	//      1.2 The error is then broadcasted to the workGroup.
	//      1.3 All other components exit due to canceled context. No need to close channels.
	//
	// 2. Error occurs in other components (e.g. retryer, dispatcher)
	//      2.1 The error component exits and causes workGroup's context to be canceled.
	//      2.2 All other components will exit because of the canceled context. No need to
	//          close channels.
	//      2.3 The worker pool will exit due to the canceled context too, we also need to
	//          wait these workers to exit in the main goroutine.
	//      2.4 The main goroutine can see the error and exit after workGroup.Wait().

	var (
		// workGroup is used to run all components in the workflow.
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(ctx)
		// jobToWorkerCh and jobFromWorkerCh are unbuffered so jobs will not be
		// owned by them.
		jobToWorkerCh   = make(chan *regionJob)
		jobFromWorkerCh = make(chan *regionJob)
		jobWg           sync.WaitGroup
		balancer        *storeBalancer
	)

	// storeBalancer does not have backpressure, it should not be used with external
	// engine to avoid OOM.
	if _, ok := engine.(*Engine); ok {
		balancer = newStoreBalancer(jobToWorkerCh, &jobWg)
		workGroup.Go(func() error {
			return balancer.run(workerCtx)
		})
	}

	failpoint.Inject("injectVariables", func() {
		jobToWorkerCh = testJobToWorkerCh
		testJobWg = &jobWg
	})

	retryer := newRegionJobRetryer(workerCtx, jobToWorkerCh, &jobWg)
	workGroup.Go(func() error {
		retryer.run()
		// below worker pool and job generation routine returns wctx.OperatorErr
		// which reports only business errors. Its context is also canceled on
		// normal exit, so reporting parent-context cancellation there would require
		// distinguishing cancellation sources. the dispatcher doesn't always
		// notify parent context error. to make sure the error group can return
		// context error when parent context canceled, we return it here.
		return ctx.Err()
	})

	// dispatcher sends done jobs to retryer or marks them done.
	dispatcher := newDispatcher(workerCtx, jobFromWorkerCh, &jobWg, retryer)
	workGroup.Go(func() error {
		return dispatcher.run()
	})

	var clusterID uint64
	if local.pdCli != nil {
		clusterID = local.pdCli.GetClusterID(ctx)
	}

	// Workers must use wctx so OnError cancels their in-flight work before
	// Release waits for them to exit.
	wctx := workerpool.NewContext(workerCtx)
	pool := getRegionJobWorkerPool(
		wctx, &jobWg,
		local, balancer,
		jobToWorkerCh, jobFromWorkerCh,
		clusterID,
	)

	if e, ok := engine.(*globalsort.Engine); ok {
		e.SetWorkerPool(pool)
	}

	failpoint.Inject("skipStartWorker", func() {
		failpoint.Goto("afterStartWorker")
	})

	pool.Start(wctx)

	failpoint.Label("afterStartWorker")

	workGroup.Go(func() error {
		<-wctx.Done()
		failpoint.InjectCall("beforeReleaseRegionJobWorkerPool")
		pool.Release()
		operatorErr := wctx.OperatorErr()
		if operatorErr == nil && workerCtx.Err() == nil {
			dispatcher.markAllJobsSucceeded()
		}
		return operatorErr
	})

	workGroup.Go(func() error {
		err := local.prepareAndSendJob(
			workerCtx,
			engine,
			regionSplitKeys,
			regionSplitSize,
			regionSplitKeyCnt,
			jobToWorkerCh,
			&jobWg,
		)
		if err != nil {
			return err
		}

		jobWg.Wait()
		if balancer != nil {
			intest.AssertFunc(func() bool {
				allZero := true
				balancer.storeLoadMap.Range(func(_, value any) bool {
					if value.(int) != 0 {
						allZero = false
						return false
					}
					return true
				})
				return allZero
			})
		}

		wctx.Cancel()
		return wctx.OperatorErr()
	})

	err := workGroup.Wait()
	if err != nil && !common.IsContextCanceledError(err) {
		tidblogutil.Logger(ctx).Error("do import meets error", zap.Error(err))
	}
	return err
}

func (local *Ingestor) newRegionJobWorker(
	ctx context.Context,
	clusterID uint64,
	toCh, jobFromWorkerCh chan *regionJob,
	jobWg *sync.WaitGroup,
	afterExecuteJob func([]*metapb.Peer),
) regionJobWorker {
	base := &regionJobBaseWorker{
		ctx:              ctx,
		jobInCh:          toCh,
		jobOutCh:         jobFromWorkerCh,
		jobWg:            jobWg,
		afterRunJobFn:    afterExecuteJob,
		regenerateJobsFn: local.generateJobForRange,
	}
	if kerneltype.IsNextGen() {
		tlsConfig := local.tls.TLSConfig()
		local.nextgenHTTPCliMu.Lock()
		if local.nextgenHTTPCli == nil {
			httpCli := util.ClientWithTLS(tlsConfig)
			if tr, ok := httpCli.Transport.(*http.Transport); ok {
				tr.MaxIdleConns = 128
				tr.MaxIdleConnsPerHost = 64
				tr.WriteBufferSize = 256 * 1024
				tr.ReadBufferSize = 64 * 1024
			}
			local.nextgenHTTPCli = httpCli
		}
		httpCli := local.nextgenHTTPCli
		local.nextgenHTTPCliMu.Unlock()
		isHTTPS := tlsConfig != nil
		cloudW := &objStoreRegionJobWorker{
			ingestCli:      ingestcli.NewClient(local.TiKVWorkerURL, clusterID, isHTTPS, httpCli, local.splitCli),
			writeBatchSize: local.KVWriteBatchSize,
			bufPool:        local.bufferPool,
			collector:      local.collector,
		}
		base.writeFn = cloudW.write
		base.ingestFn = cloudW.ingest
		base.preRunJobFn = cloudW.preRunJob
		cloudW.regionJobBaseWorker = base
		return cloudW
	}

	opWorker := &blkStoreRegionJobWorker{
		checkTiKVSpace: local.ShouldCheckTiKV,
		pdHTTPCli:      local.pdHTTPCli,
	}
	base.writeFn = local.doWrite
	base.ingestFn = local.ingest
	base.preRunJobFn = opWorker.preRunJob
	opWorker.regionJobBaseWorker = base
	return opWorker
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

func engineSSTDir(storeDir string, engineUUID uuid.UUID) string {
	return filepath.Join(storeDir, engineUUID.String()+".sst")
}

// LocalWriter returns a new local writer.
func (local *Backend) LocalWriter(ctx context.Context, cfg *backend.LocalWriterConfig, engineUUID uuid.UUID) (backend.EngineWriter, error) {
	return local.engineMgr.localWriter(ctx, cfg, engineUUID)
}

// switchModeBySplitKeys will switch tikv mode for regions in the specific keys
// for multirocksdb. This function will spawn a goroutine to keep switch mode
// periodically until the context is done. The return done channel is used to
// notify the caller that the background goroutine is exited.
func (local *Ingestor) switchModeBySplitKeys(
	ctx context.Context,
	splitKeys [][]byte,
) (<-chan struct{}, error) {
	switcher := NewTiKVModeSwitcher(local.tls.TLSConfig(), local.pdHTTPCli, tidblogutil.Logger(ctx))
	done := make(chan struct{})

	keyRange := &sst.Range{}
	if len(splitKeys[0]) > 0 {
		keyRange.Start = codec.EncodeBytes(nil, splitKeys[0])
	}
	if len(splitKeys[len(splitKeys)-1]) > 0 {
		keyRange.End = codec.EncodeBytes(nil, splitKeys[len(splitKeys)-1])
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(local.BackendConfig.RaftKV2SwitchModeDuration)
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
	return done, nil
}

func openLocalWriter(cfg *backend.LocalWriterConfig, engine *Engine, tikvCodec tikvclient.Codec, cacheSize int64, kvBuffer *membuf.Buffer) (*Writer, error) {
	// pre-allocate a long enough buffer to avoid a lot of runtime.growslice
	// this can help save about 3% of CPU.
	var preAllocWriteBatch []common.KvPair
	if !cfg.Local.IsKVSorted {
		preAllocWriteBatch = make([]common.KvPair, units.MiB)
		// we want to keep the cacheSize as the whole limit of this local writer, but the
		// main memory usage comes from two member: kvBuffer and writeBatch, so we split
		// ~10% to writeBatch for !IsKVSorted, which means we estimate the average length
		// of KV pairs are 9 times than the size of common.KvPair (9*72B = 648B).
		cacheSize = cacheSize * 9 / 10
	}
	w := &Writer{
		engine:             engine,
		memtableSizeLimit:  cacheSize,
		kvBuffer:           kvBuffer,
		isKVSorted:         cfg.Local.IsKVSorted,
		isWriteBatchSorted: true,
		tikvCodec:          tikvCodec,
		writeBatch:         preAllocWriteBatch,
	}
	engine.localWriters.Store(w, nil)
	return w, nil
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

// EngineFileSizes implements DiskUsage interface.
func (local *Backend) EngineFileSizes() (res []backend.EngineFileSize) {
	return local.engineMgr.engineFileSizes()
}

// GetTS implements StoreHelper interface.
func (local *Ingestor) GetTS(ctx context.Context) (physical, logical int64, err error) {
	return local.pdCli.GetTS(ctx)
}

// GetTiKVCodec implements StoreHelper interface.
func (local *Ingestor) GetTiKVCodec() tikvclient.Codec {
	return local.tikvCodec
}

// CloseEngineMgr close the engine manager.
// This function is used for test.
func (local *Backend) CloseEngineMgr() {
	local.engineMgr.close()
}

var getSplitConfFromStoreFunc = getSplitConfFromStore

// return region split size, region split keys, error
func getSplitConfFromStore(ctx context.Context, host string, tls *common.TLS) (
	splitSize int64, regionSplitKeys int64, err error) {
	var (
		nested struct {
			Coprocessor struct {
				RegionSplitSize string `json:"region-split-size"`
				RegionSplitKeys int64  `json:"region-split-keys"`
			} `json:"coprocessor"`
		}
	)
	if err := tls.WithHost(host).GetJSON(ctx, "/config", &nested); err != nil {
		return 0, 0, errors.Trace(err)
	}
	splitSize, err = units.FromHumanSize(nested.Coprocessor.RegionSplitSize)
	if err != nil {
		return 0, 0, errors.Trace(err)
	}

	return splitSize, nested.Coprocessor.RegionSplitKeys, nil
}

// GetRegionSplitSizeKeys return region split size, region split keys, error
func GetRegionSplitSizeKeys(ctx context.Context, cli pd.Client, tls *common.TLS) (
	regionSplitSize int64, regionSplitKeys int64, err error) {
	stores, err := cli.GetAllStores(ctx, opt.WithExcludeTombstone())
	if err != nil {
		return 0, 0, err
	}
	for _, store := range stores {
		if store.StatusAddress == "" || engine.IsTiFlash(store) {
			continue
		}
		serverInfo := infoschema.ServerInfo{
			Address:    store.Address,
			StatusAddr: store.StatusAddress,
		}
		serverInfo.ResolveLoopBackAddr()
		regionSplitSize, regionSplitKeys, err := getSplitConfFromStoreFunc(ctx, serverInfo.StatusAddr, tls)
		if err == nil {
			return regionSplitSize, regionSplitKeys, nil
		}
		tidblogutil.Logger(ctx).Warn("get region split size and keys failed", zap.Error(err), zap.String("store", serverInfo.StatusAddr))
	}
	return 0, 0, errors.New("get region split size and keys failed")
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
