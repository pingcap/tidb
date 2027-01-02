// Copyright 2025 PingCAP, Inc.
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
	"encoding/json"
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/operator"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

type mergeTempIndexExecutor struct {
	taskexecutor.BaseStepExecutor
	task          *proto.TaskBase
	job           *model.Job
	store         kv.Storage
	parentTable   table.PhysicalTable // The parent table for partition table.
	physicalTable table.PhysicalTable // The physical partition to merge temp index.
	batchCnt      int

	mergeCounter    prometheus.Counter
	conflictCounter prometheus.Counter
	idxInfo         *model.IndexInfo

	*execute.SubtaskSummary
	totalRows int64
	buffers   *tempIdxBuffers
}

func newMergeTempIndexExecutor(task *proto.TaskBase, job *model.Job, store kv.Storage, tbl table.PhysicalTable) (*mergeTempIndexExecutor, error) {
	batchCnt := job.ReorgMeta.GetBatchSize()
	return &mergeTempIndexExecutor{
		task:           task,
		job:            job,
		store:          store,
		batchCnt:       batchCnt,
		parentTable:    tbl,
		SubtaskSummary: &execute.SubtaskSummary{},
		buffers:        newTempIdxBuffers(batchCnt),
	}, nil
}

func (*mergeTempIndexExecutor) Init(ctx context.Context) error {
	logutil.Logger(ctx).Info("merge temp index executor init subtask exec env")
	return nil
}

func (e *mergeTempIndexExecutor) initializeByMeta(subtask *proto.Subtask, meta *BackfillSubTaskMeta) error {
	physicalID := tablecodec.DecodeTableID(meta.StartKey)
	idxInfo, err := findIndexInfoByDecodingKey(e.parentTable.Indices(), meta.StartKey)
	if err != nil {
		return errors.Trace(err)
	}
	e.idxInfo = idxInfo
	if e.parentTable.GetPartitionedTable() != nil && !idxInfo.Global {
		e.physicalTable = e.parentTable.GetPartitionedTable().GetPartition(physicalID)
		if e.physicalTable == nil {
			return errors.Errorf("partitioned table %d not found for index %s", physicalID, idxInfo.Name.L)
		}
	} else {
		e.physicalTable = e.parentTable
	}
	logutil.BgLogger().Info("initialize merge temp index executor by meta",
		zap.Int64("jobID", e.job.ID),
		zap.Int64("subtaskID", subtask.ID),
		zap.String("index", e.idxInfo.Name.O),
		zap.Int64("physicalID", e.physicalTable.GetPhysicalID()),
		zap.Int64("taskPhysicalID", meta.PhysicalTableID),
		zap.Bool("isPartition", e.parentTable.GetPartitionedTable() != nil),
		zap.Bool("isGlobal", e.idxInfo.Global),
	)
	// init metrics

	e.mergeCounter = getBackfillTotalByTableID(
		meta.PhysicalTableID,
		metrics.LblMergeTmpIdxRate,
		e.job.SchemaName, e.physicalTable.Meta().Name.String(), e.idxInfo.Name.L)
	e.conflictCounter = getBackfillTotalByTableID(
		meta.PhysicalTableID,
		fmt.Sprintf("%s-conflict", metrics.LblMergeTmpIdxRate),
		e.job.SchemaName, e.physicalTable.Meta().Name.String(), e.idxInfo.Name.L)
	return nil
}

func (e *mergeTempIndexExecutor) RunSubtask(ctx context.Context, subtask *proto.Subtask) error {
	logutil.Logger(ctx).Info("merge temp index executor run subtask")

	var meta BackfillSubTaskMeta
	err := json.Unmarshal(subtask.Meta, &meta)
	if err != nil {
		return errors.Trace(err)
	}
	err = e.initializeByMeta(subtask, &meta)
	if err != nil {
		return errors.Trace(err)
	}

	startKey := e.loadCheckpointStartKey(ctx, subtask.ID, meta.StartKey, meta.EndKey)
	if startKey.Cmp(meta.EndKey) >= 0 {
		logutil.Logger(ctx).Info("merge temp index subtask already completed per checkpoint",
			zap.Int64("jobID", e.job.ID), zap.Int64("subtaskID", subtask.ID))
		return nil
	}

	wctx := workerpool.NewContext(ctx)
	collector := &mergeTempIndexCollector{}

	srcOp := NewTempIndexScanTaskSource(wctx, e.store, e.physicalTable, startKey, meta.EndKey)
	mergeOp := NewMergeTempIndexOperator(wctx, e.store, e.physicalTable, e.idxInfo, e.job.ID,
		int(e.GetResource().CPU.Capacity()), e.batchCnt, e.job.ReorgMeta)
	sinkOp := newTempIndexResultSink(wctx, e.physicalTable, collector)
	if updateFn := e.GetCheckpointUpdateFunc(); updateFn != nil {
		subtaskID := subtask.ID
		sinkOp.setCheckpointCallback(execute.UpdateSubtaskSummaryInterval, func(safeKey kv.Key) bool {
			cpCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := updateFn(cpCtx, subtaskID, mergeTempIndexCheckpoint{StartKey: safeKey}); err != nil {
				logutil.Logger(ctx).Warn("failed to update merge temp index subtask checkpoint",
					zap.Int64("jobID", e.job.ID), zap.Int64("subtaskID", subtaskID), zap.Error(err))
				return false
			}
			return true
		})
	}

	operator.Compose(srcOp, mergeOp)
	operator.Compose(mergeOp, sinkOp)

	pipe := operator.NewAsyncPipeline(srcOp, mergeOp, sinkOp)
	err = pipe.Execute()
	if err != nil {
		return err
	}
	err = pipe.Close()
	if opErr := wctx.OperatorErr(); opErr != nil {
		return opErr
	}
	e.mergeCounter.Add(float64(collector.addCount))
	e.RowCnt.Add(int64(collector.addCount))
	// Publish the committed transaction bytes of this subtask only after the
	// whole pipeline has succeeded. On failure, DXF resets the summary before
	// retrying from the last persisted checkpoint watermark.
	e.Processed.Add(collector.writtenBytes)
	e.totalRows += int64(collector.scanCount)
	logutil.Logger(ctx).Info("merge temp index executor finish subtask", zap.Int("added", collector.addCount), zap.Int("scanned", collector.scanCount))
	return err
}

type mergeTempIndexCheckpoint struct {
	StartKey kv.Key `json:"start_key"`
}

type mergeTaskProgress struct {
	key  kv.Key
	done bool
}

// mergeWatermark tracks the highest contiguous key safely committed across
// potentially out-of-order mergeTempIndexWorker tasks.
type mergeWatermark struct {
	nextTaskID int
	progress   map[int]mergeTaskProgress
	safeKey    kv.Key
}

func (w *mergeWatermark) record(taskID int, key kv.Key, done bool) bool {
	if taskID < w.nextTaskID || len(key) == 0 {
		return false
	}
	if w.progress == nil {
		w.progress = make(map[int]mergeTaskProgress)
	}
	prev := w.progress[taskID]
	if key.Cmp(prev.key) > 0 || (done && !prev.done) {
		if key.Cmp(prev.key) > 0 {
			prev.key = key.Clone()
		}
		prev.done = prev.done || done
		w.progress[taskID] = prev
	}

	var candidate kv.Key
	for {
		p, ok := w.progress[w.nextTaskID]
		if !ok {
			break
		}
		candidate = p.key
		if !p.done {
			break
		}
		delete(w.progress, w.nextTaskID)
		w.nextTaskID++
	}
	if candidate.Cmp(w.safeKey) > 0 {
		w.safeKey = candidate.Clone()
		return true
	}
	return false
}

func (e *mergeTempIndexExecutor) loadCheckpointStartKey(
	ctx context.Context,
	subtaskID int64,
	metaStart, metaEnd kv.Key,
) kv.Key {
	getFn := e.GetCheckpointFunc()
	if getFn == nil {
		return metaStart
	}
	raw, err := getFn(ctx, subtaskID)
	if err != nil {
		logutil.Logger(ctx).Warn("failed to load merge temp index subtask checkpoint",
			zap.Int64("jobID", e.job.ID), zap.Int64("subtaskID", subtaskID), zap.Error(err))
		return metaStart
	}
	if raw == "" {
		return metaStart
	}
	var cp mergeTempIndexCheckpoint
	if err := json.Unmarshal([]byte(raw), &cp); err != nil {
		logutil.Logger(ctx).Warn("failed to decode merge temp index subtask checkpoint",
			zap.Int64("jobID", e.job.ID), zap.Int64("subtaskID", subtaskID), zap.Error(err))
		return metaStart
	}
	if cp.StartKey.Cmp(metaStart) > 0 && cp.StartKey.Cmp(metaEnd) <= 0 {
		return cp.StartKey
	}
	return metaStart
}

type mergeTempIndexCollector struct {
	execute.NoopCollector
	addCount  int
	scanCount int
	// writtenBytes accumulates the committed transaction size of every merged
	// range, as reported by the merge workers through tempIdxResult. It is the
	// merge counterpart of the ingest KV size used by the backfill task.
	writtenBytes int64
}

func (m *mergeTempIndexCollector) Processed(processedUnits, rows int64) {
	m.addCount += int(rows)
	m.scanCount += int(rows)
	m.writtenBytes += processedUnits
}

func (e *mergeTempIndexExecutor) RealtimeSummary() *execute.SubtaskSummary {
	return e.SubtaskSummary
}

func (e *mergeTempIndexExecutor) ResetSummary() {
	e.SubtaskSummary.Reset()
}

func (e *mergeTempIndexExecutor) Cleanup(ctx context.Context) error {
	logutil.Logger(ctx).Info("merge temp index executor clean up subtask env", zap.Int64("rows", e.totalRows))
	return nil
}

// TaskMetaModified changes the concurrency for merging temp index.
func (*mergeTempIndexExecutor) TaskMetaModified(_ context.Context, _ []byte) error {
	// Will be added in the future PR
	return nil
}

// ResourceModified change the concurrency for merging temp index.
func (*mergeTempIndexExecutor) ResourceModified(_ context.Context, _ *proto.StepResource) error {
	// Will be added in the future PR
	return nil
}
