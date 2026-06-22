// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ddl

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/br/pkg/storage"
	tidbconfig "github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/disttask/framework/handle"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/disttask/framework/scheduler"
	diststorage "github.com/pingcap/tidb/pkg/disttask/framework/storage"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/external"
	"github.com/pingcap/tidb/pkg/lightning/backend/local"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/store/helper"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/backoff"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

// LitBackfillScheduler wraps BaseScheduler.
type LitBackfillScheduler struct {
	*scheduler.BaseScheduler
	d          *ddl
	GlobalSort bool
	RemoteSort bool
}

var _ scheduler.Extension = (*LitBackfillScheduler)(nil)

func newLitBackfillScheduler(ctx context.Context, d *ddl, task *proto.Task, param scheduler.Param) scheduler.Scheduler {
	sch := LitBackfillScheduler{
		d:             d,
		BaseScheduler: scheduler.NewBaseScheduler(ctx, task, param),
	}
	return &sch
}

// NewBackfillingSchedulerForTest creates a new backfillingSchedulerExt, only used for test now.
func NewBackfillingSchedulerForTest(d DDL) (scheduler.Extension, error) {
	ddl, ok := d.(*ddl)
	if !ok {
		return nil, errors.New("The getDDL result should be the type of *ddl")
	}
	return &LitBackfillScheduler{
		d: ddl,
	}, nil
}

// Init implements BaseScheduler interface.
func (sch *LitBackfillScheduler) Init() (err error) {
	taskMeta := &BackfillTaskMeta{}
	if err = json.Unmarshal(sch.BaseScheduler.GetTask().Meta, taskMeta); err != nil {
		return errors.Annotate(err, "unmarshal task meta failed")
	}
	if taskMeta.SPFreshBuildRoutePlan != nil {
		if err := taskMeta.SPFreshBuildRoutePlan.Validate(); err != nil {
			return errors.Annotate(err, "invalid SPFresh build route plan")
		}
		sch.RemoteSort = true
	}
	// The SPFresh route plan is the durable routing model. A stale
	// CloudStorageURI must not send routed SPFresh builds through global sort.
	sch.GlobalSort = len(taskMeta.CloudStorageURI) > 0 && !sch.RemoteSort
	sch.BaseScheduler.Extension = sch
	return sch.BaseScheduler.Init()
}

// Close implements BaseScheduler interface.
func (sch *LitBackfillScheduler) Close() {
	sch.BaseScheduler.Close()
}

// OnTick implements scheduler.Extension interface.
func (*LitBackfillScheduler) OnTick(_ context.Context, _ *proto.Task) {
}

// OnNextSubtasksBatch generate batch of next step's plan.
func (sch *LitBackfillScheduler) OnNextSubtasksBatch(
	ctx context.Context,
	taskHandle diststorage.TaskHandle,
	task *proto.Task,
	execIDs []string,
	nextStep proto.Step,
) (subtaskMeta [][]byte, err error) {
	logger := logutil.DDLLogger().With(
		zap.Stringer("type", task.Type),
		zap.Int64("task-id", task.ID),
		zap.String("curr-step", proto.Step2Str(task.Type, task.Step)),
		zap.String("next-step", proto.Step2Str(task.Type, nextStep)),
	)
	var backfillMeta BackfillTaskMeta
	if err := json.Unmarshal(task.Meta, &backfillMeta); err != nil {
		return nil, err
	}
	job := &backfillMeta.Job
	tblInfo, err := getTblInfo(ctx, sch.d, job)
	if err != nil {
		return nil, err
	}
	logger.Info("on next subtasks batch")
	storeWithPD := sch.d.store.(kv.StorageWithPD)
	// TODO: use planner.
	switch nextStep {
	case proto.BackfillStepReadIndex:
		if tblInfo.Partition != nil {
			return generatePartitionPlan(ctx, storeWithPD, tblInfo)
		}
		return generateNonPartitionPlan(ctx, sch.d, tblInfo, job, backfillMeta.EleIDs, sch.GlobalSort, sch.RemoteSort, len(execIDs), backfillMeta.SPFreshBuildRoutePlan, logger)
	case proto.BackfillStepMergeSort:
		return generateMergePlan(ctx, taskHandle, task, len(execIDs), backfillMeta.CloudStorageURI, logger)
	case proto.BackfillStepWriteAndIngest:
		if sch.GlobalSort {
			failpoint.Inject("mockWriteIngest", func() {
				m := &BackfillSubTaskMeta{
					MetaGroups: []*external.SortedKVMeta{},
				}
				metaBytes, _ := m.Marshal()
				metaArr := make([][]byte, 0, 16)
				metaArr = append(metaArr, metaBytes)
				failpoint.Return(metaArr, nil)
			})
			return generateGlobalSortIngestPlan(
				ctx,
				storeWithPD,
				taskHandle,
				task,
				backfillMeta.CloudStorageURI,
				logger)
		}
		if sch.RemoteSort {
			return generateRemoteIngestPlan(ctx, taskHandle, task)
		}
		return nil, nil
	default:
		return nil, nil
	}
}

// GetNextStep implements scheduler.Extension interface.
func (sch *LitBackfillScheduler) GetNextStep(task *proto.TaskBase) proto.Step {
	switch task.Step {
	case proto.StepInit:
		return proto.BackfillStepReadIndex
	case proto.BackfillStepReadIndex:
		if sch.GlobalSort {
			return proto.BackfillStepMergeSort
		}
		if sch.RemoteSort {
			return proto.BackfillStepWriteAndIngest
		}
		return proto.StepDone
	case proto.BackfillStepMergeSort:
		return proto.BackfillStepWriteAndIngest
	case proto.BackfillStepWriteAndIngest:
		return proto.StepDone
	default:
		return proto.StepDone
	}
}

func skipMergeSort(stats []external.MultipleFilesStat, concurrency int) bool {
	failpoint.Inject("forceMergeSort", func() {
		failpoint.Return(false)
	})
	return external.GetMaxOverlappingTotal(stats) <= external.GetAdjustedMergeSortOverlapThreshold(concurrency)
}

// OnDone implements scheduler.Extension interface.
func (sch *LitBackfillScheduler) OnDone(ctx context.Context, _ diststorage.TaskHandle, task *proto.Task) error {
	if task == nil || len(task.Meta) == 0 {
		return nil
	}
	var taskMeta BackfillTaskMeta
	if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
		logutil.DDLLogger().Warn("skip SPFresh build cleanup for invalid backfill task meta",
			zap.Int64("taskID", task.ID),
			zap.Error(err))
		return nil
	}
	if taskMeta.SPFreshBuildRoutePlan == nil {
		return nil
	}
	if sch == nil || sch.d == nil {
		logutil.DDLLogger().Warn("skip SPFresh build cleanup without DDL context",
			zap.Int64("taskID", task.ID),
			zap.Int64("jobID", taskMeta.Job.ID))
		return nil
	}
	cleanupSPFreshBuildTasksForCompletedBackfill(ctx, sch.d.store, &taskMeta, logutil.DDLLogger())
	return nil
}

// GetEligibleInstances implements scheduler.Extension interface.
func (*LitBackfillScheduler) GetEligibleInstances(_ context.Context, _ *proto.Task) ([]string, error) {
	return nil, nil
}

// IsRetryableErr implements scheduler.Extension interface.
func (*LitBackfillScheduler) IsRetryableErr(error) bool {
	return true
}

// ModifyMeta implements scheduler.Extension interface.
func (sch *LitBackfillScheduler) ModifyMeta(oldMeta []byte, modifies []proto.Modification) ([]byte, error) {
	taskMeta := &BackfillTaskMeta{}
	if err := json.Unmarshal(oldMeta, taskMeta); err != nil {
		return nil, errors.Trace(err)
	}
	for _, m := range modifies {
		switch m.Type {
		case proto.ModifyBatchSize:
			taskMeta.Job.ReorgMeta.SetBatchSize(int(m.To))
		case proto.ModifyMaxWriteSpeed:
			taskMeta.Job.ReorgMeta.SetMaxWriteSpeed(int(m.To))
		default:
			logutil.DDLLogger().Warn("invalid modify type",
				zap.Int64("taskId", sch.GetTask().ID), zap.Stringer("modify", m))
		}
	}
	return json.Marshal(taskMeta)
}

func getTblInfo(ctx context.Context, d *ddl, job *model.Job) (tblInfo *model.TableInfo, err error) {
	err = kv.RunInNewTxn(ctx, d.store, true, func(_ context.Context, txn kv.Transaction) error {
		tblInfo, err = meta.NewMutator(txn).GetTable(job.SchemaID, job.TableID)
		return err
	})
	if err != nil {
		return nil, err
	}

	return tblInfo, nil
}

const (
	scanRegionBackoffBase = 200 * time.Millisecond
	scanRegionBackoffMax  = 2 * time.Second
)

func generatePartitionPlan(
	ctx context.Context,
	store kv.StorageWithPD,
	tblInfo *model.TableInfo,
) (metas [][]byte, err error) {
	defs := tblInfo.Partition.Definitions
	physicalIDs := make([]int64, len(defs))
	for i := range defs {
		physicalIDs[i] = defs[i].ID
	}

	subTaskMetas := make([][]byte, 0, len(physicalIDs))
	for _, physicalID := range physicalIDs {
		// It should be different for each subtask to determine if there are duplicate entries.
		importTS, err := allocNewTS(ctx, store)
		if err != nil {
			return nil, err
		}
		subTaskMeta := &BackfillSubTaskMeta{
			PhysicalTableID: physicalID,
			TS:              importTS,
		}

		metaBytes, err := json.Marshal(subTaskMeta)
		if err != nil {
			return nil, err
		}

		subTaskMetas = append(subTaskMetas, metaBytes)
	}
	return subTaskMetas, nil
}

func generateNonPartitionPlan(
	ctx context.Context,
	d *ddl,
	tblInfo *model.TableInfo,
	job *model.Job,
	eleIDs []int64,
	useCloud bool,
	useRemoteSort bool,
	nodeCnt int,
	spfreshRoutePlan *backend.SPFreshBuildRoutePlan,
	logger *zap.Logger,
) (metas [][]byte, err error) {
	tbl, err := getTable(d.ddlCtx.getAutoIDRequirement(), job.SchemaID, tblInfo)
	if err != nil {
		return nil, err
	}
	ver, err := getValidCurrentVersion(d.store)
	if err != nil {
		return nil, errors.Trace(err)
	}

	startKey, endKey, err := getTableRange(d.jobContext(job.ID, job.ReorgMeta), d.store, tbl.(table.PhysicalTable), ver.Ver, job.Priority)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if startKey == nil && endKey == nil {
		if spfreshRoutePlan != nil {
			return nil, nil
		}
		if err := bootstrapEmptySPFreshIndexes(ctx, d.store, tblInfo, job, eleIDs, ver.Ver, logger); err != nil {
			return nil, errors.Trace(err)
		}
		return nil, nil
	}

	subTaskMetas := make([][]byte, 0, 4)
	backoffer := backoff.NewExponential(scanRegionBackoffBase, 2, scanRegionBackoffMax)
	err = handle.RunWithRetry(ctx, 8, backoffer, logutil.DDLLogger(), func(_ context.Context) (bool, error) {
		regionCache := d.store.(helper.Storage).GetRegionCache()
		recordRegionMetas, err := regionCache.LoadRegionsInKeyRange(tikv.NewBackofferWithVars(context.Background(), 20000, nil), startKey, endKey)
		if err != nil {
			return false, err
		}
		sort.Slice(recordRegionMetas, func(i, j int) bool {
			return bytes.Compare(recordRegionMetas[i].StartKey(), recordRegionMetas[j].StartKey()) < 0
		})

		// Check if regions are continuous.
		shouldRetry := false
		cur := recordRegionMetas[0]
		for _, m := range recordRegionMetas[1:] {
			if !bytes.Equal(cur.EndKey(), m.StartKey()) {
				shouldRetry = true
				break
			}
			cur = m
		}

		if shouldRetry {
			return true, nil
		}

		regionBatch := CalculateRegionBatch(len(recordRegionMetas), nodeCnt, !useCloud, useRemoteSort)
		logger.Info("calculate region batch",
			zap.Int("totalRegionCnt", len(recordRegionMetas)),
			zap.Int("regionBatch", regionBatch),
			zap.Int("instanceCnt", nodeCnt),
			zap.Bool("useCloud", useCloud),
		)

		for i := 0; i < len(recordRegionMetas); i += regionBatch {
			// It should be different for each subtask to determine if there are duplicate entries.
			importTS, err := allocNewTS(ctx, d.store.(kv.StorageWithPD))
			if err != nil {
				return true, nil
			}
			end := i + regionBatch
			if end > len(recordRegionMetas) {
				end = len(recordRegionMetas)
			}
			batch := recordRegionMetas[i:end]
			subTaskMeta := &BackfillSubTaskMeta{
				RowStart: batch[0].StartKey(),
				RowEnd:   batch[len(batch)-1].EndKey(),
				TS:       importTS,
			}
			if i == 0 {
				subTaskMeta.RowStart = startKey
			}
			if end == len(recordRegionMetas) {
				subTaskMeta.RowEnd = endKey
			}
			metaBytes, err := subTaskMeta.Marshal()
			if err != nil {
				return false, err
			}
			subTaskMetas = append(subTaskMetas, metaBytes)
		}
		return false, nil
	})
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(subTaskMetas) == 0 {
		return nil, errors.Errorf("regions are not continuous")
	}
	return subTaskMetas, nil
}

func bootstrapEmptySPFreshIndexes(
	ctx context.Context,
	store kv.Storage,
	tblInfo *model.TableInfo,
	job *model.Job,
	eleIDs []int64,
	baseSnapshotTS uint64,
	logger *zap.Logger,
) (err error) {
	if job == nil {
		return errors.New("empty SPFresh bootstrap requires job metadata")
	}
	indexInfos, err := resolveBackfillIndexInfos(job.ID, job.TableID, eleIDs, tblInfo.Indices)
	if err != nil {
		return err
	}
	return bootstrapSkippedSPFreshBackfillIndexes(ctx, store, tblInfo, job, indexInfos, baseSnapshotTS, logger)
}

func bootstrapSkippedSPFreshBackfillIndexes(
	ctx context.Context,
	store kv.Storage,
	tblInfo *model.TableInfo,
	job *model.Job,
	indexInfos []*model.IndexInfo,
	baseSnapshotTS uint64,
	logger *zap.Logger,
) (err error) {
	indexIDs := collectSPFreshIndexIDsFromIndexInfos(indexInfos)
	if len(indexIDs) == 0 {
		return nil
	}
	if job == nil {
		return errors.New("empty SPFresh bootstrap requires job metadata")
	}
	if !tidbconfig.EnableRemoteBackend() {
		return dbterror.ErrUnsupportedIndexType.FastGen("SPFresh vector index requires remote backend; set tikv-api-service-addrs")
	}
	workerAddr, err := selectSPFreshBootstrapOwnerForTable(store, tblInfo, indexIDs)
	if err != nil {
		return err
	}
	failpoint.InjectCall("mockBootstrapEmptySPFreshIndexes", workerAddr, indexIDs, baseSnapshotTS, &err)
	if err != nil {
		return err
	}
	failpoint.Inject("MockBootstrapEmptySPFreshIndexes", func(val failpoint.Value) {
		if val.(bool) {
			failpoint.Return(nil)
		}
	})
	logger.Info("bootstrap empty SPFresh indexes",
		zap.Int64("job ID", job.ID),
		zap.Int64("table ID", tblInfo.ID),
		zap.Int64s("index IDs", indexIDs),
		zap.Uint64("base snapshot TS", baseSnapshotTS))
	return bootstrapSPFreshReadyIndexes(
		ctx,
		store,
		workerAddr,
		tblInfo,
		indexIDs,
		baseSnapshotTS,
	)
}

// CalculateRegionBatch is exported for test.
func CalculateRegionBatch(totalRegionCnt int, nodeCnt int, useLocalDisk, useRemoteSort bool) int {
	failpoint.Inject("mockRegionBatch", func(val failpoint.Value) {
		failpoint.Return(val.(int))
	})
	if useLocalDisk && useRemoteSort {
		return max(1, min(4, totalRegionCnt))
	}
	var regionBatch int
	if useLocalDisk {
		// We want to avoid too may partial imports when using local disk. So we
		// limit the node count to 3 so that at most 3 partial imports if disk
		// space is enough.
		nodeCnt = min(3, nodeCnt)
	}
	avgTasksPerInstance := (totalRegionCnt + nodeCnt - 1) / nodeCnt // ceiling
	if useLocalDisk {
		// Special handling for small table, in this case, we want to do it on
		// one node. 100 region data is about 10GiB.
		regionBatch = min(max(100, avgTasksPerInstance), totalRegionCnt)
	} else {
		// For cloud storage, each subtask should contain no more than 4000 regions.
		regionBatch = min(4000, avgTasksPerInstance)
	}
	return regionBatch
}

func generateRemoteIngestPlan(
	ctx context.Context,
	taskHandle diststorage.TaskHandle,
	task *proto.Task,
) ([][]byte, error) {
	var readAccumulator spfreshBuildReadAccumulator
	var mergeErr error
	if err := forEachBackfillSubtaskMeta(ctx, "", taskHandle, task.ID, proto.BackfillStepReadIndex, func(subtask *BackfillSubTaskMeta) {
		if mergeErr != nil {
			return
		}
		if subtask.SPFreshBuildRead == nil {
			return
		}
		mergeErr = readAccumulator.add(subtask.SPFreshBuildRead)
	}); err != nil {
		return nil, err
	}
	if mergeErr != nil {
		return nil, mergeErr
	}

	meta := &BackfillSubTaskMeta{}
	if routedRead := readAccumulator.readRef(); routedRead != nil {
		meta.SPFreshBuildRead = routedRead
	} else if task != nil && len(task.Meta) > 0 {
		var taskMeta BackfillTaskMeta
		if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
			return nil, err
		}
		routedRead, err := spfreshBuildReadRefFromRoutePlan(taskMeta.SPFreshBuildRoutePlan)
		if err != nil {
			return nil, err
		}
		meta.SPFreshBuildRead = routedRead
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return [][]byte{metaBytes}, nil
}

func spfreshBuildReadRefFromRoutePlan(routePlan *backend.SPFreshBuildRoutePlan) (*SPFreshBuildReadRef, error) {
	if routePlan == nil {
		return nil, nil
	}
	if err := routePlan.Validate(); err != nil {
		return nil, err
	}
	return &SPFreshBuildReadRef{
		IndexBuildID:    routePlan.IndexBuildID,
		KeyspaceID:      routePlan.KeyspaceID,
		JobID:           routePlan.JobID,
		PhysicalTableID: routePlan.PhysicalTableID,
		IndexID:         routePlan.IndexID,
		BaseSnapshotTS:  routePlan.BaseSnapshotTS,
	}, nil
}

type spfreshBuildReadAccumulator struct {
	read        *SPFreshBuildReadRef
	shardOwners map[string]SPFreshBuildShardOwner
}

func (a *spfreshBuildReadAccumulator) add(read *SPFreshBuildReadRef) error {
	if a.read == nil {
		clone := *read
		clone.BuildShards = nil
		a.read = &clone
		return a.addShardOwners(read.BuildShards)
	}
	if err := validateSPFreshBuildReadRefMetadata(a.read, read); err != nil {
		return err
	}
	if err := a.addShardOwners(read.BuildShards); err != nil {
		return err
	}
	a.read.PutChunks += read.PutChunks
	a.read.PutBytes += read.PutBytes
	return nil
}

func (a *spfreshBuildReadAccumulator) addShardOwners(shards []SPFreshBuildShardOwner) error {
	if len(shards) == 0 {
		return nil
	}
	if a.shardOwners == nil {
		a.shardOwners = make(map[string]SPFreshBuildShardOwner, len(shards))
	}
	for _, shard := range shards {
		if existing, ok := a.shardOwners[shard.BuildShardID]; ok {
			if existing.Owner != shard.Owner ||
				existing.EndpointOrdinal != shard.EndpointOrdinal {
				return errors.Errorf(
					"SPFresh build shard owner metadata invariant violation: shard %s has conflicting owners",
					shard.BuildShardID)
			}
			continue
		}
		a.shardOwners[shard.BuildShardID] = shard
	}
	return nil
}

func (a *spfreshBuildReadAccumulator) readRef() *SPFreshBuildReadRef {
	if a.read == nil {
		return nil
	}
	read := *a.read
	if len(a.shardOwners) > 0 {
		read.BuildShards = make([]SPFreshBuildShardOwner, 0, len(a.shardOwners))
		for _, shard := range a.shardOwners {
			read.BuildShards = append(read.BuildShards, shard)
		}
		backend.SortSPFreshBuildShardOwners(read.BuildShards)
	}
	return &read
}

func validateSPFreshBuildReadRefMetadata(dst, src *SPFreshBuildReadRef) error {
	if dst.IndexBuildID == src.IndexBuildID &&
		dst.KeyspaceID == src.KeyspaceID &&
		dst.JobID == src.JobID &&
		dst.PhysicalTableID == src.PhysicalTableID &&
		dst.IndexID == src.IndexID &&
		dst.BaseSnapshotTS == src.BaseSnapshotTS {
		return nil
	}
	return errors.Errorf(
		"inconsistent SPFresh routed read-index metadata: %s/%d/%d/%d/%d/%d vs %s/%d/%d/%d/%d/%d",
		dst.IndexBuildID, dst.KeyspaceID, dst.JobID, dst.PhysicalTableID, dst.IndexID, dst.BaseSnapshotTS,
		src.IndexBuildID, src.KeyspaceID, src.JobID, src.PhysicalTableID, src.IndexID, src.BaseSnapshotTS,
	)
}

func generateGlobalSortIngestPlan(
	ctx context.Context,
	store kv.StorageWithPD,
	taskHandle diststorage.TaskHandle,
	task *proto.Task,
	cloudStorageURI string,
	logger *zap.Logger,
) ([][]byte, error) {
	var (
		kvMetaGroups []*external.SortedKVMeta
		eleIDs       []int64
	)
	for _, step := range []proto.Step{proto.BackfillStepMergeSort, proto.BackfillStepReadIndex} {
		hasSubtasks := false
		err := forEachBackfillSubtaskMeta(ctx, cloudStorageURI, taskHandle, task.ID, step, func(subtask *BackfillSubTaskMeta) {
			hasSubtasks = true
			if kvMetaGroups == nil {
				kvMetaGroups = make([]*external.SortedKVMeta, len(subtask.MetaGroups))
				eleIDs = subtask.EleIDs
			}
			for i, cur := range subtask.MetaGroups {
				if kvMetaGroups[i] == nil {
					kvMetaGroups[i] = &external.SortedKVMeta{}
				}
				kvMetaGroups[i].Merge(cur)
			}
		})
		if err != nil {
			return nil, err
		}
		if hasSubtasks {
			break
		}
		// If there is no subtask for merge sort step,
		// it means the merge sort step is skipped.
	}

	instanceIDs, err := scheduler.GetLiveExecIDs(ctx)
	if err != nil {
		return nil, err
	}
	iCnt := int64(len(instanceIDs))
	metaArr := make([]*BackfillSubTaskMeta, 0, 16)
	for i, g := range kvMetaGroups {
		if g == nil {
			logger.Error("meet empty kv group when getting subtask summary",
				zap.Int64("taskID", task.ID))
			return nil, errors.Errorf("subtask kv group %d is empty", i)
		}
		eleID := int64(0)
		// in case the subtask metadata is written by an old version of TiDB.
		if i < len(eleIDs) {
			eleID = eleIDs[i]
		}
		newMeta, err := splitSubtaskMetaForOneKVMetaGroup(ctx, store, g, eleID, cloudStorageURI, iCnt, logger)
		if err != nil {
			return nil, errors.Trace(err)
		}
		metaArr = append(metaArr, newMeta...)
	}
	// write external meta to storage when using global sort
	for i, m := range metaArr {
		if err := writeExternalBackfillSubTaskMeta(ctx, cloudStorageURI, m, external.PlanMetaPath(
			task.ID,
			proto.Step2Str(proto.Backfill, proto.BackfillStepWriteAndIngest),
			i+1,
		)); err != nil {
			return nil, err
		}
	}
	metas := make([][]byte, 0, len(metaArr))
	for _, m := range metaArr {
		metaBytes, err := m.Marshal()
		if err != nil {
			return nil, err
		}
		metas = append(metas, metaBytes)
	}
	return metas, nil
}

func allocNewTS(ctx context.Context, store kv.StorageWithPD) (uint64, error) {
	pdCli := store.GetPDClient()
	p, l, err := pdCli.GetTS(ctx)
	if err != nil {
		return 0, err
	}
	ts := oracle.ComposeTS(p, l)
	return ts, nil
}

func splitSubtaskMetaForOneKVMetaGroup(
	ctx context.Context,
	store kv.StorageWithPD,
	kvMeta *external.SortedKVMeta,
	eleID int64,
	cloudStorageURI string,
	instanceCnt int64,
	logger *zap.Logger,
) (metaArr []*BackfillSubTaskMeta, err error) {
	if len(kvMeta.StartKey) == 0 && len(kvMeta.EndKey) == 0 {
		// Skip global sort for empty table.
		return nil, nil
	}
	importTS, err := allocNewTS(ctx, store)
	if err != nil {
		return nil, err
	}
	failpoint.Inject("mockTSForGlobalSort", func(val failpoint.Value) {
		i := val.(int)
		importTS = uint64(i)
	})
	splitter, err := getRangeSplitter(
		ctx, store, cloudStorageURI, int64(kvMeta.TotalKVSize), instanceCnt, kvMeta.MultipleFilesStats, logger)
	if err != nil {
		return nil, err
	}
	defer func() {
		err := splitter.Close()
		if err != nil {
			logger.Error("failed to close range splitter", zap.Error(err))
		}
	}()

	startKey := kvMeta.StartKey
	var endKey kv.Key
	for {
		endKeyOfGroup, dataFiles, statFiles, interiorRangeJobKeys, interiorRegionSplitKeys, err := splitter.SplitOneRangesGroup()
		if err != nil {
			return nil, err
		}
		if len(endKeyOfGroup) == 0 {
			endKey = kvMeta.EndKey
		} else {
			endKey = kv.Key(endKeyOfGroup).Clone()
		}
		logger.Info("split subtask range",
			zap.String("startKey", hex.EncodeToString(startKey)),
			zap.String("endKey", hex.EncodeToString(endKey)))

		if bytes.Compare(startKey, endKey) >= 0 {
			return nil, errors.Errorf("invalid range, startKey: %s, endKey: %s",
				hex.EncodeToString(startKey), hex.EncodeToString(endKey))
		}
		rangeJobKeys := make([][]byte, 0, len(interiorRangeJobKeys)+2)
		rangeJobKeys = append(rangeJobKeys, startKey)
		rangeJobKeys = append(rangeJobKeys, interiorRangeJobKeys...)
		rangeJobKeys = append(rangeJobKeys, endKey)
		regionSplitKeys := make([][]byte, 0, len(interiorRegionSplitKeys)+2)
		regionSplitKeys = append(regionSplitKeys, startKey)
		regionSplitKeys = append(regionSplitKeys, interiorRegionSplitKeys...)
		regionSplitKeys = append(regionSplitKeys, endKey)
		m := &BackfillSubTaskMeta{
			MetaGroups: []*external.SortedKVMeta{{
				StartKey:    startKey,
				EndKey:      endKey,
				TotalKVSize: kvMeta.TotalKVSize / uint64(instanceCnt),
			}},
			DataFiles:      dataFiles,
			StatFiles:      statFiles,
			RangeJobKeys:   rangeJobKeys,
			RangeSplitKeys: regionSplitKeys,
			TS:             importTS,
		}
		if eleID > 0 {
			m.EleIDs = []int64{eleID}
		}
		metaArr = append(metaArr, m)
		if len(endKeyOfGroup) == 0 {
			break
		}
		startKey = endKey
	}
	return metaArr, nil
}

func generateMergePlan(
	ctx context.Context,
	taskHandle diststorage.TaskHandle,
	task *proto.Task,
	nodeCnt int,
	cloudStorageURI string,
	logger *zap.Logger,
) ([][]byte, error) {
	// check data files overlaps,
	// if data files overlaps too much, we need a merge step.
	var (
		multiStatsGroup [][]external.MultipleFilesStat
		kvMetaGroups    []*external.SortedKVMeta
		eleIDs          []int64
	)
	err := forEachBackfillSubtaskMeta(ctx, cloudStorageURI, taskHandle, task.ID, proto.BackfillStepReadIndex,
		func(subtask *BackfillSubTaskMeta) {
			if kvMetaGroups == nil {
				kvMetaGroups = make([]*external.SortedKVMeta, len(subtask.MetaGroups))
				multiStatsGroup = make([][]external.MultipleFilesStat, len(subtask.MetaGroups))
				eleIDs = subtask.EleIDs
			}
			for i, g := range subtask.MetaGroups {
				if kvMetaGroups[i] == nil {
					kvMetaGroups[i] = &external.SortedKVMeta{}
					multiStatsGroup[i] = make([]external.MultipleFilesStat, 0, 100)
				}
				kvMetaGroups[i].Merge(g)
				multiStatsGroup[i] = append(multiStatsGroup[i], g.MultipleFilesStats...)
			}
		})
	if err != nil {
		return nil, err
	}

	allSkip := true
	for _, multiStats := range multiStatsGroup {
		if !skipMergeSort(multiStats, task.Concurrency) {
			allSkip = false
			break
		}
	}
	if allSkip {
		logger.Info("skip merge sort")
		return nil, nil
	}

	metaArr := make([]*BackfillSubTaskMeta, 0, 16)
	for i, g := range kvMetaGroups {
		dataFiles := make([]string, 0, 1000)
		if g == nil {
			logger.Error("meet empty kv group when getting subtask summary",
				zap.Int64("taskID", task.ID))
			return nil, errors.Errorf("subtask kv group %d is empty", i)
		}
		for _, m := range g.MultipleFilesStats {
			for _, filePair := range m.Filenames {
				dataFiles = append(dataFiles, filePair[0])
			}
		}
		var eleID []int64
		if i < len(eleIDs) {
			eleID = []int64{eleIDs[i]}
		}
		dataFilesGroup, err := external.DivideMergeSortDataFiles(dataFiles, nodeCnt, task.Concurrency)
		if err != nil {
			return nil, errors.Trace(err)
		}
		for _, files := range dataFilesGroup {
			m := &BackfillSubTaskMeta{
				DataFiles: files,
				EleIDs:    eleID,
			}
			metaArr = append(metaArr, m)
		}
	}

	// write external meta to storage when using global sort
	for i, m := range metaArr {
		if err := writeExternalBackfillSubTaskMeta(ctx, cloudStorageURI, m, external.PlanMetaPath(
			task.ID,
			proto.Step2Str(proto.Backfill, proto.BackfillStepMergeSort),
			i+1)); err != nil {
			return nil, err
		}
	}
	metas := make([][]byte, 0, len(metaArr))
	for _, m := range metaArr {
		metaBytes, err := m.Marshal()
		if err != nil {
			return nil, err
		}
		metas = append(metas, metaBytes)
	}
	return metas, nil
}

func getRangeSplitter(
	ctx context.Context,
	store kv.StorageWithPD,
	cloudStorageURI string,
	totalSize int64,
	instanceCnt int64,
	multiFileStat []external.MultipleFilesStat,
	logger *zap.Logger,
) (*external.RangeSplitter, error) {
	backend, err := storage.ParseBackend(cloudStorageURI, nil)
	if err != nil {
		return nil, err
	}
	extStore, err := storage.NewWithDefaultOpt(ctx, backend)
	if err != nil {
		return nil, err
	}

	rangeGroupSize := totalSize / instanceCnt
	rangeGroupKeys := int64(math.MaxInt64)

	var regionSplitSize = int64(config.SplitRegionSize)
	var regionSplitKeys = int64(config.SplitRegionKeys)
	if store != nil {
		pdCli := store.GetPDClient()
		tls, err := ingest.NewDDLTLS()
		if err == nil {
			size, keys, err := local.GetRegionSplitSizeKeys(ctx, pdCli, tls)
			if err == nil {
				regionSplitSize = max(regionSplitSize, size)
				regionSplitKeys = max(regionSplitKeys, keys)
			} else {
				logger.Warn("fail to get region split keys and size", zap.Error(err))
			}
		} else {
			logger.Warn("fail to get region split keys and size", zap.Error(err))
		}
	}
	nodeRc := handle.GetNodeResource()
	rangeSize, rangeKeys := external.CalRangeSize(nodeRc.TotalMem/int64(nodeRc.TotalCPU), regionSplitSize, regionSplitKeys)
	logutil.DDLIngestLogger().Info("split kv range with split size and keys",
		zap.Int64("region-split-size", regionSplitSize),
		zap.Int64("region-split-keys", regionSplitKeys),
		zap.Int64("range-size", rangeSize),
		zap.Int64("range-keys", rangeKeys),
	)
	return external.NewRangeSplitter(ctx, multiFileStat, extStore,
		rangeGroupSize, rangeGroupKeys,
		rangeSize, rangeKeys,
		regionSplitSize, regionSplitKeys)
}

func forEachBackfillSubtaskMeta(
	ctx context.Context,
	cloudStorageURI string,
	taskHandle diststorage.TaskHandle,
	gTaskID int64,
	step proto.Step,
	fn func(subtask *BackfillSubTaskMeta),
) error {
	if taskHandle == nil {
		return errors.New("backfill subtask metadata requires task handle")
	}
	subTaskMetas, err := taskHandle.GetPreviousSubtaskMetas(gTaskID, step)
	if err != nil {
		return errors.Trace(err)
	}
	for _, subTaskMeta := range subTaskMetas {
		subtask, err := decodeBackfillSubTaskMeta(ctx, cloudStorageURI, subTaskMeta)
		if err != nil {
			logutil.DDLLogger().Error("unmarshal error", zap.Error(err))
			return errors.Trace(err)
		}
		fn(subtask)
	}
	return nil
}
