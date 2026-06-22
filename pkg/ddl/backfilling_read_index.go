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

package ddl

import (
	"context"
	"encoding/hex"
	"encoding/json"
	goerrors "errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/disttask/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/disttask/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/disttask/operator"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/external"
	"github.com/pingcap/tidb/pkg/lightning/backend/local"
	lightningmetric "github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

type readIndexStepExecutor struct {
	taskexecutor.BaseStepExecutor
	d       *ddl
	job     *model.Job
	indexes []*model.IndexInfo
	ptbl    table.PhysicalTable
	jc      *ReorgContext

	avgRowSize       int
	cloudStorageURI  string
	remoteSort       bool
	spfreshRoutePlan *backend.SPFreshBuildRoutePlan

	curRowCount *atomic.Int64

	subtaskSummary sync.Map // subtaskID => readIndexSummary
	backendCfg     *local.BackendConfig
	backend        *local.Backend
	// pipeline of current running subtask, it's nil when no subtask is running.
	currPipe atomic.Pointer[operator.AsyncPipeline]
}

type readIndexSummary struct {
	metaGroups []*external.SortedKVMeta
	mu         sync.Mutex
}

func newReadIndexExecutor(
	d *ddl,
	job *model.Job,
	indexes []*model.IndexInfo,
	ptbl table.PhysicalTable,
	jc *ReorgContext,
	cloudStorageURI string,
	avgRowSize int,
	remoteSort bool,
	spfreshRoutePlan *backend.SPFreshBuildRoutePlan,
) (*readIndexStepExecutor, error) {
	return &readIndexStepExecutor{
		d:                d,
		job:              job,
		indexes:          indexes,
		ptbl:             ptbl,
		jc:               jc,
		cloudStorageURI:  cloudStorageURI,
		avgRowSize:       avgRowSize,
		remoteSort:       remoteSort || spfreshRoutePlan != nil,
		spfreshRoutePlan: spfreshRoutePlan.Clone(),
		curRowCount:      &atomic.Int64{},
	}, nil
}

func hasUniqueIndex(indexes []*model.IndexInfo) bool {
	for _, idx := range indexes {
		if idx.Unique {
			return true
		}
	}
	return false
}

func hasSPFreshIndex(indexes []*model.IndexInfo) bool {
	for _, idx := range indexes {
		if isSPFreshVectorIndex(idx) {
			return true
		}
	}
	return false
}

func (r *readIndexStepExecutor) Init(ctx context.Context) error {
	logutil.DDLLogger().Info("read index executor init subtask exec env")
	cfg := config.GetGlobalConfig()
	if cfg.Store == "tikv" && !hasSPFreshIndex(r.indexes) {
		cfg, bd, err := ingest.CreateLocalBackend(ctx, r.d.store, r.job, hasUniqueIndex(r.indexes), false, 0)
		if err != nil {
			return errors.Trace(err)
		}
		r.backendCfg = cfg
		r.backend = bd
	}
	return nil
}

func (r *readIndexStepExecutor) runGlobalPipeline(
	ctx context.Context,
	wctx *workerpool.Context,
	subtask *proto.Subtask,
	sm *BackfillSubTaskMeta,
	concurrency int,
) error {
	pipe, err := r.buildExternalStorePipeline(wctx, subtask.TaskID, subtask.ID, sm, concurrency)
	if err != nil {
		return err
	}

	r.currPipe.Store(pipe)
	defer func() {
		r.currPipe.Store(nil)
	}()

	if err = executeAndClosePipeline(wctx, pipe, nil, nil, r.avgRowSize); err != nil {
		return errors.Trace(err)
	}
	return r.onFinished(ctx, subtask)
}

func (r *readIndexStepExecutor) runLocalPipeline(
	ctx context.Context,
	wctx *workerpool.Context,
	subtask *proto.Subtask,
	sm *BackfillSubTaskMeta,
	concurrency int,
) error {
	if r.isRemoteSort() {
		if _, err := singleSPFreshReadIndex(r.indexes); err != nil {
			return err
		}
	}
	// TODO(tangenta): support checkpoint manager that interact with subtask table.
	metric := metrics.RegisterLightningCommonMetricsForDDL(r.job.ID)
	ctx = lightningmetric.WithCommonMetric(ctx, metric)
	bCtx, err := r.buildLocalBackendCtx(ctx, subtask, sm)
	if err != nil {
		return err
	}
	defer bCtx.Close()
	pipe, err := r.buildLocalStorePipeline(wctx, bCtx, sm, concurrency)
	if err != nil {
		return err
	}
	r.currPipe.Store(pipe)
	defer func() {
		r.currPipe.Store(nil)
	}()
	err = executeAndClosePipeline(wctx, pipe, nil, nil, r.avgRowSize)
	if err != nil {
		cleanupOpt := ingest.OptCleanData
		if r.isRemoteSort() {
			// Keep flushed remote-backend task state for the later write&ingest step.
			cleanupOpt = ingest.OptCloseEngines
		}
		err1 := bCtx.FinishAndUnregisterEngines(cleanupOpt)
		if err1 != nil {
			logutil.DDLLogger().Warn("read index executor unregister engine failed", zap.Error(err1))
		}
		return err
	}

	if r.isRemoteSort() {
		return r.finishRemoteSortReadIndex(ctx, subtask, sm, bCtx)
	}

	if err = bCtx.FinishAndUnregisterEngines(ingest.OptCleanData | ingest.OptCheckDup); err != nil {
		return errors.Trace(err)
	}
	return r.onFinished(ctx, subtask)
}

func (r *readIndexStepExecutor) buildLocalBackendCtx(
	ctx context.Context,
	subtask *proto.Subtask,
	sm *BackfillSubTaskMeta,
) (ingest.BackendCtx, error) {
	builder := ingest.NewBackendCtxBuilder(ctx, r.d.store, r.job)
	if !r.isRemoteSort() {
		builder = builder.WithImportDistributedLock(r.d.etcdCli, sm.TS)
	}
	if hasSPFreshIndex(r.indexes) {
		if r.spfreshRoutePlan == nil {
			return nil, errors.New("SPFresh remote read-index requires build route plan")
		}
		builder = builder.WithRemoteBackend(hasUniqueIndex(r.indexes), 0)
		builder = builder.WithSPFreshReadSubtaskOrdinal(int64(subtask.Ordinal))
		builder = builder.WithSPFreshBuildRoutePlan(r.spfreshRoutePlan)
	}
	return builder.Build(r.backendCfg, r.backend)
}

func (r *readIndexStepExecutor) RunSubtask(ctx context.Context, subtask *proto.Subtask) (retErr error) {
	logutil.DDLLogger().Info("read index executor run subtask",
		zap.Bool("use cloud", r.isGlobalSort()),
		zap.Bool("use remote", r.isRemoteSort()))
	defer func() {
		retErr = r.runSubtaskResult(retErr)
	}()

	r.subtaskSummary.Store(subtask.ID, &readIndexSummary{
		metaGroups: make([]*external.SortedKVMeta, len(r.indexes)),
	})

	var err error
	failpoint.InjectCall("beforeReadIndexStepExecRunSubtask", &err)
	if err != nil {
		return err
	}

	sm, err := decodeBackfillSubTaskMeta(ctx, r.cloudStorageURI, subtask.Meta)
	if err != nil {
		return err
	}

	wctx := workerpool.NewContext(ctx)
	defer wctx.Cancel()
	r.curRowCount.Store(0)

	concurrency := int(r.GetResource().CPU.Capacity())
	if r.isGlobalSort() {
		return r.runGlobalPipeline(ctx, wctx, subtask, sm, concurrency)
	}
	return r.runLocalPipeline(ctx, wctx, subtask, sm, concurrency)
}

func (r *readIndexStepExecutor) runSubtaskResult(err error) error {
	if err != nil && r.isRemoteSort() {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			"SPFresh remote read-index retry after failure: remote build PUT is not idempotent; original error: " + err.Error(),
		)
	}
	return err
}

func (r *readIndexStepExecutor) RealtimeSummary() *execute.SubtaskSummary {
	return &execute.SubtaskSummary{
		RowCount: r.curRowCount.Load(),
	}
}

func (r *readIndexStepExecutor) Cleanup(ctx context.Context) error {
	tidblogutil.Logger(ctx).Info("read index executor cleanup subtask exec env")
	if r.backend != nil {
		r.backend.Close()
	}
	return nil
}

func (r *readIndexStepExecutor) TaskMetaModified(_ context.Context, newMeta []byte) error {
	newTaskMeta := &BackfillTaskMeta{}
	if err := json.Unmarshal(newMeta, newTaskMeta); err != nil {
		return errors.Trace(err)
	}
	newBatchSize := newTaskMeta.Job.ReorgMeta.GetBatchSizeOrDefault(int(variable.GetDDLReorgBatchSize()))
	if newBatchSize != r.job.ReorgMeta.GetBatchSizeOrDefault(int(variable.GetDDLReorgBatchSize())) {
		r.job.ReorgMeta.SetBatchSize(newBatchSize)
	}
	// Only local sort need modify write speed in this step.
	if !r.isGlobalSort() {
		newMaxWriteSpeed := newTaskMeta.Job.ReorgMeta.GetMaxWriteSpeedOrDefault()
		if newMaxWriteSpeed != r.job.ReorgMeta.GetMaxWriteSpeedOrDefault() {
			r.job.ReorgMeta.SetMaxWriteSpeed(newMaxWriteSpeed)
			if r.backend != nil {
				r.backend.UpdateWriteSpeedLimit(newMaxWriteSpeed)
			}
		}
	}
	return nil
}

func (r *readIndexStepExecutor) ResourceModified(_ context.Context, newResource *proto.StepResource) error {
	pipe := r.currPipe.Load()
	if pipe == nil {
		// let framework retry
		return goerrors.New("no subtask running")
	}
	reader, writer := pipe.GetReaderAndWriter()
	targetReaderCnt, targetWriterCnt := expectedIngestWorkerCnt(int(newResource.CPU.Capacity()), r.avgRowSize)
	currentReaderCnt, currentWriterCnt := reader.GetWorkerPoolSize(), writer.GetWorkerPoolSize()
	if int32(targetReaderCnt) != currentReaderCnt {
		reader.TuneWorkerPoolSize(int32(targetReaderCnt), true)
	}
	if int32(targetWriterCnt) != currentWriterCnt {
		writer.TuneWorkerPoolSize(int32(targetWriterCnt), true)
	}
	return nil
}

func (r *readIndexStepExecutor) onFinished(ctx context.Context, subtask *proto.Subtask) error {
	failpoint.InjectCall("mockDMLExecutionAddIndexSubTaskFinish", r.backend)
	if !r.isGlobalSort() {
		return nil
	}
	// Rewrite the subtask meta to record statistics.
	sm, err := decodeBackfillSubTaskMeta(ctx, r.cloudStorageURI, subtask.Meta)
	if err != nil {
		return err
	}
	sum, _ := r.subtaskSummary.LoadAndDelete(subtask.ID)
	s := sum.(*readIndexSummary)
	sm.MetaGroups = s.metaGroups
	sm.EleIDs = make([]int64, 0, len(r.indexes))
	for _, index := range r.indexes {
		sm.EleIDs = append(sm.EleIDs, index.ID)
	}

	all := external.SortedKVMeta{}
	for _, g := range s.metaGroups {
		all.Merge(g)
	}
	tidblogutil.Logger(ctx).Info("get key boundary on subtask finished",
		zap.String("start", hex.EncodeToString(all.StartKey)),
		zap.String("end", hex.EncodeToString(all.EndKey)),
		zap.Int("fileCount", len(all.MultipleFilesStats)),
		zap.Uint64("totalKVSize", all.TotalKVSize))

	// write external meta to storage when using global sort
	if r.isGlobalSort() {
		if err := writeExternalBackfillSubTaskMeta(ctx, r.cloudStorageURI, sm, external.SubtaskMetaPath(subtask.TaskID, subtask.ID)); err != nil {
			return err
		}
	}

	meta, err := sm.Marshal()
	if err != nil {
		return err
	}
	subtask.Meta = meta
	return nil
}

type spfreshBuildReadSummaryProvider interface {
	SPFreshBuildReadSummaryForIndex(indexID int64) (ingest.SPFreshBuildReadSummary, bool)
}

func (r *readIndexStepExecutor) finishRemoteSortReadIndex(
	ctx context.Context,
	subtask *proto.Subtask,
	sm *BackfillSubTaskMeta,
	backendCtx ingest.BackendCtx,
) error {
	if _, err := singleSPFreshReadIndex(r.indexes); err != nil {
		return err
	}
	if err := backendCtx.FinishAndUnregisterEngines(ingest.OptCloseEngines); err != nil {
		return errors.Trace(err)
	}
	if r.spfreshRoutePlan == nil {
		return nil
	}
	return r.onRemoteSortFinished(ctx, subtask, sm, backendCtx)
}

func (r *readIndexStepExecutor) onRemoteSortFinished(
	ctx context.Context,
	subtask *proto.Subtask,
	sm *BackfillSubTaskMeta,
	backendCtx ingest.BackendCtx,
) error {
	index, err := singleSPFreshReadIndex(r.indexes)
	if err != nil {
		return err
	}
	provider, ok := backendCtx.(spfreshBuildReadSummaryProvider)
	if !ok {
		return errors.New("SPFresh build read summary is unavailable")
	}
	summary, ok := provider.SPFreshBuildReadSummaryForIndex(index.ID)
	if !ok {
		return errors.Errorf("SPFresh build read summary is missing for index %d", index.ID)
	}
	buildShards, err := r.finishedSPFreshBuildShards(summary)
	if err != nil {
		return err
	}
	sm.SPFreshBuildRead = &SPFreshBuildReadRef{
		IndexBuildID:       summary.IndexBuildID,
		ReadSubtaskOrdinal: summary.ReadSubtaskOrdinal,
		KeyspaceID:         summary.KeyspaceID,
		JobID:              summary.JobID,
		PhysicalTableID:    summary.PhysicalTableID,
		IndexID:            summary.IndexID,
		BaseSnapshotTS:     summary.BaseSnapshotTS,
		PutChunks:          summary.PutChunks,
		PutBytes:           summary.PutBytes,
		BuildShards:        buildShards,
	}
	meta, err := sm.Marshal()
	if err != nil {
		return err
	}
	subtask.Meta = meta
	return nil
}

func (r *readIndexStepExecutor) finishedSPFreshBuildShards(
	summary ingest.SPFreshBuildReadSummary,
) ([]SPFreshBuildShardOwner, error) {
	if summary.PutChunks == 0 && summary.PutBytes == 0 {
		return nil, nil
	}
	if len(summary.BuildShards) == 0 {
		return nil, errors.Errorf(
			"SPFresh build %s read subtask %d wrote %d chunks but has no shard owners",
			summary.IndexBuildID, summary.ReadSubtaskOrdinal, summary.PutChunks,
		)
	}
	return cloneSPFreshBuildShardOwners(summary.BuildShards), nil
}

func singleSPFreshReadIndex(indexes []*model.IndexInfo) (*model.IndexInfo, error) {
	if len(indexes) != 1 {
		return nil, errors.New("read-index SPFresh build metadata supports one SPFresh index and no other indexes")
	}
	index := indexes[0]
	if !isSPFreshVectorIndex(index) {
		return nil, errors.New("read-index SPFresh build metadata requires an SPFresh index")
	}
	return index, nil
}

func (r *readIndexStepExecutor) isGlobalSort() bool {
	return len(r.cloudStorageURI) > 0
}

func (r *readIndexStepExecutor) isRemoteSort() bool {
	return r.remoteSort || r.spfreshRoutePlan != nil
}

func (r *readIndexStepExecutor) getTableStartEndKey(sm *BackfillSubTaskMeta) (
	start, end kv.Key, tbl table.PhysicalTable, err error) {
	if parTbl, ok := r.ptbl.(table.PartitionedTable); ok {
		pid := sm.PhysicalTableID
		tbl = parTbl.GetPartition(pid)
		if len(sm.RowStart) == 0 {
			// Handle upgrade compatibility
			currentVer, err1 := getValidCurrentVersion(r.d.store)
			if err1 != nil {
				return nil, nil, nil, errors.Trace(err1)
			}
			start, end, err = getTableRange(r.jc, r.d.store, parTbl.GetPartition(pid), currentVer.Ver, r.job.Priority)
			if err != nil {
				logutil.DDLLogger().Error("get table range error",
					zap.Error(err))
				return nil, nil, nil, err
			}
			return start, end, tbl, nil
		}
	} else {
		tbl = r.ptbl
	}
	return sm.RowStart, sm.RowEnd, tbl, nil
}

func (r *readIndexStepExecutor) buildLocalStorePipeline(
	wctx *workerpool.Context,
	backendCtx ingest.BackendCtx,
	sm *BackfillSubTaskMeta,
	concurrency int,
) (*operator.AsyncPipeline, error) {
	start, end, tbl, err := r.getTableStartEndKey(sm)
	if err != nil {
		return nil, err
	}
	d := r.d
	indexIDs := make([]int64, 0, len(r.indexes))
	uniques := make([]bool, 0, len(r.indexes))
	var idxNames strings.Builder
	for _, index := range r.indexes {
		indexIDs = append(indexIDs, index.ID)
		uniques = append(uniques, index.Unique)
		if idxNames.Len() > 0 {
			idxNames.WriteByte('+')
		}
		idxNames.WriteString(index.Name.O)
	}
	engines, err := backendCtx.Register(indexIDs, uniques, r.ptbl)
	if err != nil {
		tidblogutil.Logger(wctx).Error("cannot register new engine",
			zap.Error(err),
			zap.Int64("job ID", r.job.ID),
			zap.Int64s("index IDs", indexIDs))
		return nil, err
	}
	rowCntListener := newDistTaskRowCntListener(r.curRowCount, r.job.SchemaName, tbl.Meta().Name.O, idxNames.String())
	return NewAddIndexIngestPipeline(
		wctx,
		d.store,
		d.sessPool,
		backendCtx,
		engines,
		r.job.ID,
		tbl,
		r.indexes,
		start,
		end,
		r.job.ReorgMeta,
		r.avgRowSize,
		concurrency,
		rowCntListener,
	)
}

func (r *readIndexStepExecutor) buildExternalStorePipeline(
	wctx *workerpool.Context,
	taskID int64,
	subtaskID int64,
	sm *BackfillSubTaskMeta,
	concurrency int,
) (*operator.AsyncPipeline, error) {
	start, end, tbl, err := r.getTableStartEndKey(sm)
	if err != nil {
		return nil, err
	}

	d := r.d
	onClose := func(summary *external.WriterSummary) {
		sum, _ := r.subtaskSummary.Load(subtaskID)
		s := sum.(*readIndexSummary)
		s.mu.Lock()
		kvMeta := s.metaGroups[summary.GroupOffset]
		if kvMeta == nil {
			kvMeta = &external.SortedKVMeta{}
			s.metaGroups[summary.GroupOffset] = kvMeta
		}
		kvMeta.MergeSummary(summary)
		s.mu.Unlock()
	}
	var idxNames strings.Builder
	for _, idx := range r.indexes {
		if idxNames.Len() > 0 {
			idxNames.WriteByte('+')
		}
		idxNames.WriteString(idx.Name.O)
	}
	rowCntListener := newDistTaskRowCntListener(r.curRowCount, r.job.SchemaName, tbl.Meta().Name.O, idxNames.String())
	return NewWriteIndexToExternalStoragePipeline(
		wctx,
		d.store,
		r.cloudStorageURI,
		r.d.sessPool,
		taskID,
		subtaskID,
		tbl,
		r.indexes,
		start,
		end,
		onClose,
		r.job.ReorgMeta,
		r.avgRowSize,
		concurrency,
		r.GetResource(),
		rowCntListener,
	)
}

type distTaskRowCntListener struct {
	EmptyRowCntListener
	totalRowCount *atomic.Int64
	counter       prometheus.Counter
}

func newDistTaskRowCntListener(totalRowCnt *atomic.Int64, dbName, tblName, idxName string) *distTaskRowCntListener {
	counter := metrics.GetBackfillTotalByLabel(metrics.LblAddIdxRate, dbName, tblName, idxName)
	return &distTaskRowCntListener{
		totalRowCount: totalRowCnt,
		counter:       counter,
	}
}

func (d *distTaskRowCntListener) Written(rowCnt int) {
	d.totalRowCount.Add(int64(rowCnt))
	d.counter.Add(float64(rowCnt))
}
