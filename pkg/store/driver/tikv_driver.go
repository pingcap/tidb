// Copyright 2021 PingCAP, Inc.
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

package driver

import (
	"context"
	"crypto/tls"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	deadlockpb "github.com/pingcap/kvproto/pkg/deadlock"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metaservice"
	"github.com/pingcap/tidb/pkg/metrics"
	metricscommon "github.com/pingcap/tidb/pkg/metrics/common"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/copr"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
	txn_driver "github.com/pingcap/tidb/pkg/store/driver/txn"
	"github.com/pingcap/tidb/pkg/store/gcworker"
	"github.com/pingcap/tidb/pkg/util/diagclient"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	pdmetrics "github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

type storeCache struct {
	sync.Mutex    // Protects both maps, not store initialization or teardown.
	cache         map[string]*tikvStore
	keyspaceLocks map[string]*keyspaceLock
}

type keyspaceLock struct {
	mu    sync.Mutex
	users int // Holders and waiters, protected by storeCache.Mutex.
}

var mc storeCache
var pdMetricsOnce sync.Once

func init() {
	mc.cache = make(map[string]*tikvStore)
	mc.keyspaceLocks = make(map[string]*keyspaceLock)

	// Setup the Hooks to dynamic control global resource controller.
	variable.EnableGlobalResourceControlFunc = tikv.EnableResourceControl
	variable.DisableGlobalResourceControlFunc = tikv.DisableResourceControl
}

// lockKeyspace serializes initialization and teardown for a keyspace name. Cache
// UUIDs include the name, so endpoint aliases also share this lifecycle lock.
// Equal names in different clusters are conservatively serialized.
func (c *storeCache) lockKeyspace(name string) func() {
	c.Lock()
	lock := c.keyspaceLocks[name]
	if lock == nil {
		lock = &keyspaceLock{}
		c.keyspaceLocks[name] = lock
	}
	lock.users++
	c.Unlock()

	// Never wait for a keyspace while holding the cache mutex.
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		c.Lock()
		lock.users--
		if lock.users == 0 {
			delete(c.keyspaceLocks, name)
		}
		c.Unlock()
	}
}

// ListCachedStores returns a snapshot of fully initialized, registered TiKV stores.
// A returned store can be closed after the snapshot is taken.
func ListCachedStores() []kv.Storage {
	mc.Lock()
	defer mc.Unlock()
	out := make([]kv.Storage, 0, len(mc.cache))
	for _, s := range mc.cache {
		out = append(out, s)
	}
	return out
}

// Option is a function that changes some config of Driver
type Option func(*TiKVDriver)

// WithSecurity changes the config.Security used by tikv driver.
func WithSecurity(s config.Security) Option {
	return func(c *TiKVDriver) {
		c.security = s
	}
}

// WithTiKVClientConfig changes the config.TiKVClient used by tikv driver.
func WithTiKVClientConfig(client config.TiKVClient) Option {
	return func(c *TiKVDriver) {
		c.tikvConfig = client
	}
}

// WithTxnLocalLatches changes the config.TxnLocalLatches used by tikv driver.
func WithTxnLocalLatches(t config.TxnLocalLatches) Option {
	return func(c *TiKVDriver) {
		c.txnLocalLatches = t
	}
}

// WithPDClientConfig changes the config.PDClient used by tikv driver.
func WithPDClientConfig(client config.PDClient) Option {
	return func(c *TiKVDriver) {
		c.pdConfig = client
	}
}

// TiKVDriver implements engine TiKV.
type TiKVDriver struct {
	pdConfig        config.PDClient
	security        config.Security
	tikvConfig      config.TiKVClient
	txnLocalLatches config.TxnLocalLatches
}

// Open opens or creates an TiKV storage with given path using global config.
// Path example: tikv://etcd-node1:port,etcd-node2:port?cluster=1&disableGC=false
func (d *TiKVDriver) Open(path string) (kv.Storage, error) {
	return d.OpenWithOptions(path)
}

func (d *TiKVDriver) setDefaultAndOptions(options ...Option) {
	tidbCfg := config.GetGlobalConfig()
	d.pdConfig = tidbCfg.PDClient
	d.security = tidbCfg.Security
	d.tikvConfig = tidbCfg.TiKVClient
	d.txnLocalLatches = tidbCfg.TxnLocalLatches
	for _, f := range options {
		f(d)
	}
}

// OpenWithOptions is used by other program that use tidb as a library, to avoid modifying GlobalConfig
// unspecified options will be set to global config
func (d *TiKVDriver) OpenWithOptions(path string, options ...Option) (kv.Storage, error) {
	return d.openWithOptions(path, pd.NewClientWithAPIContext, options...)
}

func (*TiKVDriver) openWithOptions(
	path string,
	newPDClient func(context.Context, pd.APIContext, caller.Component, []string, pd.SecurityOption, ...opt.ClientOption) (pd.Client, error),
	options ...Option,
) (resStore kv.Storage, err error) {
	pdAddrsInConfigPath, disableGC, keyspaceName, err := config.ParsePath(path)
	if err != nil {
		return nil, errors.Trace(err)
	}
	unlock := mc.lockKeyspace(keyspaceName)
	// Error cleanup below must complete before another open can acquire the lock.
	defer unlock()
	// Drivers are registered once and can serve concurrent opens.
	driver := TiKVDriver{}
	driver.setDefaultAndOptions(options...)

	var (
		pdCli pd.Client
		spkv  *tikv.EtcdSafePointKV
		s     *tikv.KVStore

		metaServiceInfo *metaservice.Info
		pdAddrs         []string
	)
	defer func() {
		if err != nil {
			failpoint.InjectCall("beforeOpenWithOptionsCleanup", keyspaceName)
			if s != nil {
				// if store is created, it will close spkv and pdCli inside
				_ = s.Close()
				return
			}
			if spkv != nil {
				_ = spkv.Close()
			}
			if pdCli != nil {
				pdCli.Close()
			}
		}
	}()

	pdCli, err = driver.newPDClient(pdAddrsInConfigPath, keyspaceName, newPDClient)
	if err != nil {
		return nil, errors.Trace(err)
	}
	pdCli = util.InterceptedPDClient{Client: pdCli}

	// FIXME: uuid will be a very long and ugly string, simplify it.
	clusterID := pdCli.GetClusterID(context.TODO())
	uuid := fmt.Sprintf("tikv-%v/%s", clusterID, keyspaceName)
	mc.Lock()
	cachedStore, ok := mc.cache[uuid]
	mc.Unlock()
	if ok {
		pdCli.Close()
		return cachedStore, nil
	}

	tlsConfig, err := driver.security.ToTLSConfig()
	if err != nil {
		return nil, errors.Trace(err)
	}

	// ---------------- keyspace logic  ----------------
	var pdClient *tikv.CodecPDClient

	if keyspaceName == "" {
		logutil.BgLogger().Info("using API V1.")
		pdClient = tikv.NewCodecPDClient(tikv.ModeTxn, pdCli)
	} else {
		logutil.BgLogger().Info("using API V2.", zap.String("keyspaceName", keyspaceName))
		pdClient, err = tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, pdCli, keyspaceName)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	codec := pdClient.GetCodec()
	rpcClient := diagclient.WrapKV(tikv.NewRPCClient(
		tikv.WithSecurity(driver.security),
		tikv.WithCodec(codec),
	))

	safePointSetup, err := newSafePointKV(pdCli, codec, tlsConfig)
	if err != nil {
		return nil, errors.Trace(err)
	}
	metaServiceInfo = safePointSetup.metaServiceInfo
	pdAddrs = safePointSetup.pdAddrs
	spkv = safePointSetup.spkv

	s, err = tikv.NewKVStore(
		uuid,
		pdClient,
		spkv,
		&injectTraceClient{Client: rpcClient},
		tikv.WithPDHTTPClient(
			"tikv-driver",
			pdAddrs,
			pdhttp.WithTLSConfig(tlsConfig),
			pdhttp.WithMetrics(metrics.PDAPIRequestCounter, metrics.PDAPIExecutionHistogram),
		),
	)
	if err != nil {
		return nil, errors.Trace(err)
	}

	// ---------------- keyspace logic  ----------------
	if driver.txnLocalLatches.Enabled {
		s.EnableTxnLocalLatches(driver.txnLocalLatches.Capacity)
	}
	coprCacheConfig := &config.GetGlobalConfig().TiKVClient.CoprCache
	coprStore, err := copr.NewStore(s, coprCacheConfig)
	if err != nil {
		return nil, errors.Trace(err)
	}

	store := &tikvStore{
		KVStore:   s,
		tlsConfig: tlsConfig,
		memCache:  kv.NewCacheDB(),
		enableGC:  !disableGC,
		coprStore: coprStore,
		codec:     codec,
		clusterID: clusterID,
		keyspace:  keyspaceName,

		metaServiceInfo: metaServiceInfo,
	}

	mc.Lock()
	mc.cache[uuid] = store
	mc.Unlock()
	return store, nil
}

type safePointKVSetup struct {
	metaServiceInfo *metaservice.Info
	pdAddrs         []string
	groupAddrs      []string
	spkv            *tikv.EtcdSafePointKV
}

func newSafePointKV(
	pdCli pd.Client,
	codec tikv.Codec,
	tlsConfig *tls.Config,
) (safePointKVSetup, error) {
	metaServiceInfo, groupAddrs, err := metaservice.GetInfoAndGroupAddrs(
		context.Background(), pdCli, codec.GetKeyspaceMeta())
	if err != nil {
		return safePointKVSetup{}, errors.Trace(err)
	}
	spkv, err := tikv.NewEtcdSafePointKV(groupAddrs, tlsConfig)
	if err != nil {
		return safePointKVSetup{}, errors.Trace(err)
	}
	return safePointKVSetup{
		metaServiceInfo: metaServiceInfo,
		pdAddrs:         metaServiceInfo.PDAddrs,
		groupAddrs:      groupAddrs,
		spkv:            spkv,
	}, nil
}

func (d *TiKVDriver) newPDClient(
	pdAddrs []string,
	keyspaceName string,
	newClient func(context.Context, pd.APIContext, caller.Component, []string, pd.SecurityOption, ...opt.ClientOption) (pd.Client, error),
) (pd.Client, error) {
	apiCtx := pd.NewAPIContextV1()
	if len(keyspaceName) > 0 {
		apiCtx = pd.NewAPIContextV2(keyspaceName)
	}

	pdClientOptions := d.pdClientOptions()
	if diagnosticmode.Enabled() {
		pdClientOptions = append(pdClientOptions, diagclient.PDClientOption())
	}
	// PD's initializer marks metrics initialized before populating shared globals.
	// Finish initialization before concurrent constructors can read those globals.
	pdMetricsOnce.Do(func() {
		pdmetrics.InitAndRegisterMetrics(metricscommon.GetConstLabels())
	})
	var pdCli pd.Client
	failpoint.InjectCall("mockOpenWithOptionsPDClient", &pdCli)
	if pdCli != nil {
		return pdCli, nil
	}
	return newClient(context.Background(), apiCtx, "tidb-tikv-driver", pdAddrs,
		pd.SecurityOption{
			CAPath:   d.security.ClusterSSLCA,
			CertPath: d.security.ClusterSSLCert,
			KeyPath:  d.security.ClusterSSLKey,
		},
		pdClientOptions...)
}

func (d *TiKVDriver) pdClientOptions() []opt.ClientOption {
	tsoBatchWaitInterval := time.Duration(float64(time.Millisecond) * vardef.DefTiDBTSOClientBatchMaxWaitTime)
	tsoRPCConcurrency := vardef.TSOClientRPCModeToConcurrency(vardef.DefTiDBTSOClientRPCMode)
	if tsoRPCConcurrency == 0 {
		logutil.BgLogger().Warn("invalid TiDB default for PD client TSO RPC mode; using PD client default",
			zap.String("variable", vardef.TiDBTSOClientRPCMode),
			zap.String("value", vardef.DefTiDBTSOClientRPCMode))
	}
	opts := make([]opt.ClientOption, 0, 9)
	opts = append(opts,
		opt.ClientOption(func(o *opt.Option) {
			if err := o.SetMaxTSOBatchWaitInterval(tsoBatchWaitInterval); err != nil {
				logutil.BgLogger().Warn("invalid TiDB default for PD client TSO batch wait interval; using PD client default",
					zap.String("variable", vardef.TiDBTSOClientBatchMaxWaitTime),
					zap.Float64("value_ms", vardef.DefTiDBTSOClientBatchMaxWaitTime),
					zap.Error(err))
			}
		}),
		opt.ClientOption(func(o *opt.Option) {
			o.SetEnableTSOFollowerProxy(vardef.DefTiDBEnableTSOFollowerProxy)
		}),
		opt.WithEnableFollowerHandle(vardef.DefPDEnableFollowerHandleRegion),
	)
	if tsoRPCConcurrency != 0 {
		opts = append(opts, opt.ClientOption(func(o *opt.Option) {
			o.SetTSOClientRPCConcurrency(tsoRPCConcurrency)
		}))
	}
	opts = append(opts,
		opt.WithEnableRouterClient(vardef.DefTiDBEnableBatchQueryRegion),
		opt.WithGRPCDialOptions(
			// keep the same with etcd, see
			// https://github.com/etcd-io/etcd/blob/5704c6148d798ea444db26a966394406d8c10526/server/etcdserver/api/v3rpc/grpc.go#L34
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(math.MaxInt32)),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:    time.Duration(d.tikvConfig.GrpcKeepAliveTime) * time.Second,
				Timeout: time.Duration(d.tikvConfig.GrpcKeepAliveTimeout) * time.Second,
			}),
		),
		opt.WithCustomTimeoutOption(time.Duration(d.pdConfig.PDServerTimeout)*time.Second),
		opt.WithForwardingOption(config.GetGlobalConfig().EnableForwarding),
	)
	if labels := metricscommon.GetConstLabels(); len(labels) > 0 {
		opts = append(opts, opt.WithMetricsLabels(labels))
	}
	return opts
}

type tikvStore struct {
	*tikv.KVStore
	tlsConfig *tls.Config
	memCache  kv.MemManager // this is used to query from memory
	enableGC  bool
	gcWorker  *gcworker.GCWorker
	coprStore *copr.Store
	codec     tikv.Codec
	opts      sync.Map
	clusterID uint64
	keyspace  string
	closed    bool // Protected by the keyspace lifecycle lock.

	metaServiceInfo *metaservice.Info
}

// GetOption wraps around sync.Map.
func (s *tikvStore) GetOption(k any) (any, bool) {
	return s.opts.Load(k)
}

// SetOption wraps around sync.Map.
func (s *tikvStore) SetOption(k, v any) {
	if v == nil {
		s.opts.Delete(k)
	} else {
		s.opts.Store(k, v)
	}
}

// Name gets the name of the storage engine
func (s *tikvStore) Name() string {
	return "TiKV"
}

// Describe returns of brief introduction of the storage
func (s *tikvStore) Describe() string {
	return "TiKV is a distributed transactional key-value database"
}

var ldflagGetEtcdAddrsFromConfig = "0" // 1:Yes, otherwise:No

// EtcdAddrs returns the etcd-compatible metadata endpoints for the current keyspace.
func (s *tikvStore) EtcdAddrs() ([]string, error) {
	if ldflagGetEtcdAddrsFromConfig == "1" {
		// For automated test purpose.
		// To manipulate connection to etcd by mandatorily setting path to a proxy.
		cfg := config.GetGlobalConfig()
		return strings.Split(cfg.Path, ","), nil
	}
	metaServiceInfo, err := s.getMetaServiceInfo()
	if err != nil {
		return nil, errors.Annotate(err, "get meta service info")
	}
	return metaServiceInfo.GroupAddrs(), nil
}

// GetPDAddrs returns PD addresses for PD-aware callers.
func (s *tikvStore) GetPDAddrs() ([]string, error) {
	return metaservice.GetPDAddrs(context.Background(), s.GetPDClient(), false)
}

// getMetaServiceInfo returns the cached or lazily built keyspace meta service info.
func (s *tikvStore) getMetaServiceInfo() (*metaservice.Info, error) {
	if s.metaServiceInfo != nil {
		return s.metaServiceInfo, nil
	}
	metaServiceInfo, err := metaservice.FetchInfo(context.Background(), s.GetPDClient(), s.codec.GetKeyspaceMeta())
	if err != nil {
		return nil, errors.Annotate(err, "build meta service info")
	}
	s.metaServiceInfo = metaServiceInfo
	return metaServiceInfo, nil
}

// TLSConfig returns the tls config to connect to etcd.
func (s *tikvStore) TLSConfig() *tls.Config {
	return s.tlsConfig
}

// StartGCWorker starts GC worker, it's called in BootstrapSession, don't call this function more than once.
func (s *tikvStore) StartGCWorker() error {
	if !s.enableGC {
		return nil
	}

	gcWorker, err := gcworker.NewGCWorker(s, s.GetPDClient())
	if err != nil {
		return derr.ToTiDBErr(err)
	}
	gcWorker.Start()
	s.gcWorker = gcWorker
	return nil
}

func (s *tikvStore) GetClient() kv.Client {
	return s.coprStore.GetClient()
}

func (s *tikvStore) GetMPPClient() kv.MPPClient {
	return s.coprStore.GetMPPClient()
}

// Close and unregister the store.
func (s *tikvStore) Close() error {
	unlock := mc.lockKeyspace(s.keyspace)
	defer unlock()
	// Cached stores can have multiple owners, so Close must be idempotent.
	if s.closed {
		return nil
	}
	s.closed = true
	mc.Lock()
	// A stale store must not unregister its replacement.
	if mc.cache[s.UUID()] == s {
		delete(mc.cache, s.UUID())
	}
	mc.Unlock()
	if s.gcWorker != nil {
		s.gcWorker.Close()
	}
	s.coprStore.Close()
	err := s.KVStore.Close()
	return derr.ToTiDBErr(err)
}

// GetMemCache return memory manager of the storage
func (s *tikvStore) GetMemCache() kv.MemManager {
	return s.memCache
}

// Begin a global transaction.
func (s *tikvStore) Begin(opts ...tikv.TxnOption) (kv.Transaction, error) {
	txn, err := s.KVStore.Begin(opts...)
	if err != nil {
		return nil, derr.ToTiDBErr(err)
	}
	return txn_driver.NewTiKVTxn(txn), err
}

// GetSnapshot gets a snapshot that is able to read any data which data is <= ver.
// if ver is MaxVersion or > current max committed version, we will use current version for this snapshot.
func (s *tikvStore) GetSnapshot(ver kv.Version) kv.Snapshot {
	return txn_driver.NewSnapshot(s.KVStore.GetSnapshot(ver.Ver))
}

// CurrentVersion returns current max committed version with the given txnScope (local or global).
func (s *tikvStore) CurrentVersion(txnScope string) (kv.Version, error) {
	ver, err := s.KVStore.CurrentTimestamp(txnScope)
	return kv.NewVersion(ver), derr.ToTiDBErr(err)
}

// ShowStatus returns the specified status of the storage
func (s *tikvStore) ShowStatus(ctx context.Context, key string) (any, error) {
	return nil, kv.ErrNotImplemented
}

// GetLockWaits get return lock waits info
func (s *tikvStore) GetLockWaits() ([]*deadlockpb.WaitForEntry, error) {
	stores := s.GetRegionCache().GetStoresByType(tikvrpc.TiKV)
	//nolint: prealloc
	var result []*deadlockpb.WaitForEntry
	for _, store := range stores {
		resp, err := s.GetTiKVClient().SendRequest(context.TODO(), store.GetAddr(), tikvrpc.NewRequest(tikvrpc.CmdLockWaitInfo, &kvrpcpb.GetLockWaitInfoRequest{}), time.Second*30)
		if err != nil {
			logutil.BgLogger().Warn("query lock wait info failed", zap.Error(err))
			continue
		}
		if resp.Resp == nil {
			logutil.BgLogger().Warn("lock wait info from store is nil")
			continue
		}
		entries := resp.Resp.(*kvrpcpb.GetLockWaitInfoResponse).Entries
		result = append(result, entries...)
	}
	return result, nil
}

func (s *tikvStore) GetCodec() tikv.Codec {
	return s.codec
}

func (s *tikvStore) GetClusterID() uint64 {
	return s.clusterID
}

func (s *tikvStore) GetKeyspace() string {
	return s.keyspace
}

// injectTraceClient injects trace info to the tikv request
type injectTraceClient struct {
	tikv.Client
}

// SendRequest sends Request.
func (c *injectTraceClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if info := tracing.TraceInfoFromContext(ctx); info != nil {
		source := req.Context.SourceStmt
		if source == nil {
			source = &kvrpcpb.SourceStmt{}
			req.Context.SourceStmt = source
		}
		source.ConnectionId = info.ConnectionID
		source.SessionAlias = info.SessionAlias
	}
	traceevent.CheckFlightRecorderDumpTrigger(ctx, "dump_trigger.suspicious_event.dev_debug", func(config *traceevent.DumpTriggerConfig) bool {
		return config.Event.DevDebug.Type == traceevent.DevDebugTypeSendRequestTraceIDMissing
	})
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

// SendRequestAsync sends Request asynchronously.
func (c *injectTraceClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	if info := tracing.TraceInfoFromContext(ctx); info != nil {
		source := req.Context.SourceStmt
		if source == nil {
			source = &kvrpcpb.SourceStmt{}
			req.Context.SourceStmt = source
		}
		source.ConnectionId = info.ConnectionID
		source.SessionAlias = info.SessionAlias
	}
	c.Client.SendRequestAsync(ctx, addr, req, cb)
}
