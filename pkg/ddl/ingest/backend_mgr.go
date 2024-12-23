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
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	ddllogutil "github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ingestor/ingestctrl"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
<<<<<<< HEAD
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/pd/client/pkg/caller"
=======
	sd "github.com/tikv/pd/client/servicediscovery"
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

<<<<<<< HEAD
// ResignOwnerForTest is only used for test.
var ResignOwnerForTest = atomic.NewBool(false)

// NewBackendCtxBuilder creates a BackendCtxBuilder.
func NewBackendCtxBuilder(ctx context.Context, store kv.Storage, job *model.Job) *BackendCtxBuilder {
	return &BackendCtxBuilder{
		ctx:   ctx,
		store: store,
		job:   job,
=======
// BackendCtxMgr is used to manage the BackendCtx.
type BackendCtxMgr interface {
	// CheckMoreTasksAvailable checks if it can run more ingest backfill tasks.
	CheckMoreTasksAvailable() (bool, error)
	// Register uses jobID to identify the BackendCtx. If there's already a
	// BackendCtx with the same jobID, it will be returned. Otherwise, a new
	// BackendCtx will be created and returned.
	Register(
		ctx context.Context,
		jobID int64,
		hasUnique bool,
		etcdClient *clientv3.Client,
		pdSvcDiscovery sd.ServiceDiscovery,
		resourceGroupName string,
		importConc int,
		maxWriteSpeed int,
		initTS uint64,
	) (BackendCtx, error)
	Unregister(jobID int64)
	// EncodeJobSortPath encodes the job ID to the local disk sort path.
	EncodeJobSortPath(jobID int64) string
	// Load returns the registered BackendCtx with the given jobID.
	Load(jobID int64) (BackendCtx, bool)
}

// litBackendCtxMgr manages multiple litBackendCtx for each DDL job. Each
// litBackendCtx can use some local disk space and memory resource which are
// controlled by litBackendCtxMgr.
type litBackendCtxMgr struct {
	// the lifetime of entries in backends should cover all other resources so it can
	// be used as a lightweight indicator when interacts with other resources.
	// Currently, the entry must be created not after disk folder is created and
	// memory usage is tracked, and vice versa when considering deletion.
	backends struct {
		mu sync.RWMutex
		m  map[int64]*litBackendCtx
	}
	// all disk resources of litBackendCtx should be used under path. Currently the
	// hierarchy is ${path}/${jobID} for each litBackendCtx.
	path     string
	memRoot  MemRoot
	diskRoot DiskRoot
}

// NewLitBackendCtxMgr creates a new litBackendCtxMgr.
func NewLitBackendCtxMgr(path string, memQuota uint64) BackendCtxMgr {
	mgr := &litBackendCtxMgr{
		path: path,
	}
	mgr.backends.m = make(map[int64]*litBackendCtx, 4)
	mgr.memRoot = NewMemRootImpl(int64(memQuota), mgr)
	mgr.diskRoot = NewDiskRootImpl(path, mgr)
	LitMemRoot = mgr.memRoot
	litDiskRoot = mgr.diskRoot
	litDiskRoot.UpdateUsage()
	err := litDiskRoot.StartupCheck()
	if err != nil {
		ddllogutil.DDLIngestLogger().Warn("ingest backfill may not be available", zap.Error(err))
	}
	return mgr
}

// CheckMoreTasksAvailable implements BackendCtxMgr.CheckMoreTaskAvailable interface.
func (m *litBackendCtxMgr) CheckMoreTasksAvailable() (bool, error) {
	if err := m.diskRoot.PreCheckUsage(); err != nil {
		ddllogutil.DDLIngestLogger().Info("ingest backfill is not available", zap.Error(err))
		return false, err
	}
	return true, nil
}

// ResignOwnerForTest is only used for test.
var ResignOwnerForTest = atomic.NewBool(false)

// Register creates a new backend and registers it to the backend context.
func (m *litBackendCtxMgr) Register(
	ctx context.Context,
	jobID int64,
	hasUnique bool,
	etcdClient *clientv3.Client,
	pdSvcDiscovery sd.ServiceDiscovery,
	resourceGroupName string,
	concurrency int,
	maxWriteSpeed int,
	initTS uint64,
) (BackendCtx, error) {
	bc, exist := m.Load(jobID)
	if exist {
		return bc, nil
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
	}
}

// BackendCtxBuilder is the builder of BackendCtx.
type BackendCtxBuilder struct {
	ctx   context.Context
	store kv.Storage
	job   *model.Job

	etcdClient *clientv3.Client
	importTS   uint64

	// For normal checkpoint manager
	sessPool   *sess.Pool
	physicalID int64

	// For distributed task checkpoint manager
	subtaskID   int64
	updateFunc  func(context.Context, int64, any) error
	getFunc     func(context.Context, int64) (string, error)
	useDistTask bool

	checkDup bool
}

// WithImportDistributedLock needs a etcd client to maintain a distributed lock during partial import.
func (b *BackendCtxBuilder) WithImportDistributedLock(etcdCli *clientv3.Client, importTS uint64) *BackendCtxBuilder {
	b.etcdClient = etcdCli
	b.importTS = importTS
	return b
}

// WithCheckpointManagerParam only is used by non-DXF local ingest mode.
func (b *BackendCtxBuilder) WithCheckpointManagerParam(
	sessPool *sess.Pool,
	physicalID int64,
) *BackendCtxBuilder {
	b.sessPool = sessPool
	b.physicalID = physicalID
	return b
}

// WithDistTaskCheckpointManagerParam is used by DXF distributed task mode.
func (b *BackendCtxBuilder) WithDistTaskCheckpointManagerParam(
	subtaskID int64,
	physicalID int64,
	updateFunc func(context.Context, int64, any) error,
	getFunc func(context.Context, int64) (string, error),
) *BackendCtxBuilder {
	b.subtaskID = subtaskID
	b.physicalID = physicalID
	b.updateFunc = updateFunc
	b.getFunc = getFunc
	b.useDistTask = true
	return b
}

// ForDuplicateCheck marks this backend context is only used for duplicate check.
// TODO(tangenta): remove this after we don't rely on the backend to do duplicate check.
func (b *BackendCtxBuilder) ForDuplicateCheck() *BackendCtxBuilder {
	b.checkDup = true
	return b
}

// BackendCounterForTest is only used in test.
var BackendCounterForTest = atomic.Int64{}

// Build builds a BackendCtx.
func (b *BackendCtxBuilder) Build(cfg *ingestctrl.BackendConfig, bd *ingestctrl.Backend) (BackendCtx, error) {
	ctx, store, job := b.ctx, b.store, b.job
	jobSortPath, err := genJobSortPath(job.ID, b.checkDup)
	if err != nil {
		return nil, err
	}
	intest.Assert(
		job.Type == model.ActionAddPrimaryKey ||
			job.Type == model.ActionAddIndex ||
			job.Type == model.ActionModifyColumn,
	)
	intest.Assert(job.ReorgMeta != nil)

	failpoint.Inject("beforeCreateLocalBackend", func() {
		ResignOwnerForTest.Store(true)
	})

	//nolint: forcetypeassert
	pdCli := store.(tikv.Storage).GetRegionCache().PDClient().WithCallerComponent(caller.Ddl)
	var cpOp CheckpointOperator

	// Create checkpoint manager based on the configuration
	if b.useDistTask {
		// Use distributed task checkpoint manager
		cpOp, err = NewCheckpointManagerForDistTask(
			ctx,
			b.subtaskID,
			b.physicalID,
			jobSortPath,
			pdCli,
			b.updateFunc,
			b.getFunc,
		)
		if err != nil {
			logutil.Logger(ctx).Warn("create distributed task checkpoint manager failed",
				zap.Int64("jobID", job.ID),
				zap.Int64("subtaskID", b.subtaskID),
				zap.Error(err))
			return nil, err
		}
	} else {
		// Use normal checkpoint manager
		if b.sessPool != nil {
			cpOp, err = NewCheckpointManager(ctx, b.sessPool, b.physicalID, job.ID, jobSortPath, pdCli)
			if err != nil {
				logutil.Logger(ctx).Warn("create checkpoint manager failed",
					zap.Int64("jobID", job.ID),
					zap.Error(err))
				return nil, err
			}
		}
	}

	var mockBackend BackendCtx
	// Wrap cpOp for failpoint.Call: reflect can't take a zero (nil interface) argument.
	fpCpOp := cpOp
	if fpCpOp == nil {
		var nilMgr *CheckpointManager
		fpCpOp = nilMgr // typed-nil that implements CheckpointOperator
	}
	failpoint.InjectCall("mockNewBackendContext", b.job, fpCpOp, &mockBackend)
	if mockBackend != nil {
		BackendCounterForTest.Inc()
		return mockBackend, nil
	}

	bCtx := newBackendContext(ctx, job.ID, bd, cfg,
		defaultImportantVariables, LitMemRoot, b.etcdClient, job.RealStartTS, b.importTS, cpOp)

	LitDiskRoot.Add(job.ID, bCtx)
	BackendCounterForTest.Add(1)
	return bCtx, nil
}

func genJobSortPath(jobID int64, checkDup bool) (string, error) {
	sortPath, err := GenIngestTempDataDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(sortPath, encodeBackendTag(jobID, checkDup)), nil
}

<<<<<<< HEAD
// CreateLocalBackend creates a local backend for adding index.
func CreateLocalBackend(ctx context.Context, store kv.Storage, job *model.Job, hasUnique, checkDup bool, adjustedWorkerConcurrency int) (*ingestctrl.BackendConfig, *ingestctrl.Backend, error) {
	ctx = logutil.WithLogger(ctx, logutil.Logger(ctx))
	jobSortPath, err := genJobSortPath(job.ID, checkDup)
	if err != nil {
		return nil, nil, err
	}
	intest.Assert(job.Type == model.ActionAddPrimaryKey ||
		job.Type == model.ActionAddIndex ||
		job.Type == model.ActionModifyColumn)
	intest.Assert(job.ReorgMeta != nil)

	resGroupName := job.ReorgMeta.ResourceGroupName
	concurrency := job.ReorgMeta.GetConcurrency()
	maxWriteSpeed := job.ReorgMeta.GetMaxWriteSpeed()
	cfg := genConfig(ctx, jobSortPath, LitMemRoot, hasUnique, resGroupName, store.GetKeyspace(), concurrency, maxWriteSpeed, job.ReorgMeta.UseCloudStorage)
	if adjustedWorkerConcurrency > 0 {
		cfg.WorkerConcurrency.Store(int32(adjustedWorkerConcurrency))
	}

=======
func createLocalBackend(
	ctx context.Context,
	cfg *local.BackendConfig,
	pdSvcDiscovery sd.ServiceDiscovery,
) (*local.Backend, error) {
>>>>>>> 14a469ab9d4 (*: upgrade the PD client to adopt the latest refactor (#58440))
	tidbCfg := config.GetGlobalConfig()
	tls, err := common.NewTLS(
		tidbCfg.Security.ClusterSSLCA,
		tidbCfg.Security.ClusterSSLCert,
		tidbCfg.Security.ClusterSSLKey,
		net.JoinHostPort("127.0.0.1", strconv.Itoa(int(tidbCfg.Status.StatusPort))),
		nil, nil, nil,
	)
	if err != nil {
		logutil.Logger(ctx).Error(LitErrCreateBackendFail, zap.Error(err))
		return nil, nil, err
	}

	ddllogutil.DDLIngestLogger().Info("create local backend for adding index",
		zap.String("sortDir", cfg.LocalStoreDir),
		zap.String("keyspaceName", cfg.KeyspaceName),
		zap.Int64("job ID", job.ID),
		zap.Int64("current memory usage", LitMemRoot.CurrentUsage()),
		zap.Int64("max memory quota", LitMemRoot.MaxMemoryQuota()),
		zap.Bool("has unique index", hasUnique),
		zap.Bool("checking duplicate", checkDup))

	//nolint: forcetypeassert
	pdCli := store.(kv.StorageWithPD).GetPDClient().(*tikv.CodecPDClient)
	be, err := ingestctrl.NewBackend(ctx, tls, *cfg, pdCli)
	return cfg, be, err
}

const checkpointUpdateInterval = 10 * time.Minute

func newBackendContext(
	ctx context.Context,
	jobID int64,
	be *ingestctrl.Backend,
	cfg *ingestctrl.BackendConfig,
	vars map[string]string,
	memRoot MemRoot,
	etcdClient *clientv3.Client,
	initTS, importTS uint64,
	cpOp CheckpointOperator,
) *litBackendCtx {
	bCtx := &litBackendCtx{
		engines:        make(map[int64]*engineInfo, 10),
		memRoot:        memRoot,
		jobID:          jobID,
		backend:        be,
		ctx:            ctx,
		cfg:            cfg,
		sysVars:        vars,
		updateInterval: checkpointUpdateInterval,
		etcdClient:     etcdClient,
		initTS:         initTS,
		importTS:       importTS,
		checkpointMgr:  cpOp,
	}
	bCtx.timeOfLastFlush.Store(time.Now())
	return bCtx
}

// encodeBackendTag encodes the job ID to backend tag.
// The backend tag is also used as the file name of the local index data files.
func encodeBackendTag(jobID int64, checkDup bool) string {
	if checkDup {
		return fmt.Sprintf("%d-dup", jobID)
	}
	return strconv.FormatInt(jobID, 10)
}

// decodeBackendTag decodes the backend tag to job ID.
func decodeBackendTag(name string) (int64, error) {
	return strconv.ParseInt(name, 10, 64)
}
