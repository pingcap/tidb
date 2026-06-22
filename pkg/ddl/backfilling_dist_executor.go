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
	"encoding/json"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/disttask/framework/proto"
	"github.com/pingcap/tidb/pkg/disttask/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/disttask/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/external"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/table"
	"go.uber.org/zap"
)

// Version constants for BackfillTaskMeta.
const (
	BackfillTaskMetaVersion0 = iota
	BackfillTaskMetaVersion1
)

// BackfillTaskMeta is the dist task meta for backfilling index.
type BackfillTaskMeta struct {
	Job model.Job `json:"job"`
	// EleIDs stands for the index/column IDs to backfill with distributed framework.
	EleIDs []int64 `json:"ele_ids"`
	// EleTypeKey is the type of the element to backfill with distributed framework.
	// For now, only index type is supported.
	EleTypeKey []byte `json:"ele_type_key"`

	CloudStorageURI string `json:"cloud_storage_uri"`
	EstimateRowSize int    `json:"estimate_row_size"`

	SPFreshBuildRoutePlan *backend.SPFreshBuildRoutePlan `json:"spfresh_build_route_plan,omitempty"`

	Version int `json:"version,omitempty"`
}

// BackfillSubTaskMeta is the sub-task meta for backfilling index.
type BackfillSubTaskMeta struct {
	external.BaseExternalMeta

	PhysicalTableID int64 `json:"physical_table_id"`

	// Used by read index step.
	RowStart []byte `json:"row_start"`
	RowEnd   []byte `json:"row_end"`

	// Used by global sort write & ingest step.
	RangeJobKeys   [][]byte `json:"range_job_keys,omitempty"`
	RangeSplitKeys [][]byte `json:"range_split_keys,omitempty"`
	DataFiles      []string `json:"data-files,omitempty"`
	StatFiles      []string `json:"stat-files,omitempty"`
	// TS is used to make sure subtasks are idempotent.
	// TODO(tangenta): support local sort.
	TS uint64 `json:"ts,omitempty"`
	// Each group of MetaGroups represents a different index kvs meta.
	MetaGroups []*external.SortedKVMeta `json:"meta_groups,omitempty" external:"true"`
	// EleIDs stands for the index/column IDs to backfill with distributed framework.
	// After the subtask is finished, EleIDs should have the same length as
	// MetaGroups, and they are in the same order.
	EleIDs []int64 `json:"ele_ids,omitempty" external:"true"`
	// Only used for adding one single index.
	// Keep this for compatibility with v7.5.
	external.SortedKVMeta `json:",inline" external:"true"`

	SPFreshBuildRead *SPFreshBuildReadRef `json:"spfresh_build_read,omitempty"`
}

// SPFreshBuildReadRef records the durable completion summary for one SPFresh
// build read-index subtask.
type SPFreshBuildReadRef struct {
	IndexBuildID       string                   `json:"index_build_id"`
	ReadSubtaskOrdinal int64                    `json:"read_subtask_ordinal"`
	KeyspaceID         uint32                   `json:"keyspace_id"`
	JobID              int64                    `json:"job_id"`
	PhysicalTableID    int64                    `json:"physical_table_id"`
	IndexID            int64                    `json:"index_id"`
	BaseSnapshotTS     uint64                   `json:"base_snapshot_ts"`
	PutChunks          int64                    `json:"put_chunks"`
	PutBytes           int64                    `json:"put_bytes"`
	BuildShards        []SPFreshBuildShardOwner `json:"build_shards,omitempty"`
}

// Marshal marshals the backfill subtask meta to JSON.
func (m *BackfillSubTaskMeta) Marshal() ([]byte, error) {
	return m.BaseExternalMeta.Marshal(m)
}

func decodeBackfillSubTaskMeta(ctx context.Context, cloudStorageURI string, raw []byte) (*BackfillSubTaskMeta, error) {
	var subtask BackfillSubTaskMeta
	err := json.Unmarshal(raw, &subtask)
	if err != nil {
		return nil, errors.Trace(err)
	}

	if cloudStorageURI != "" && subtask.ExternalPath != "" {
		// read external meta to storage when using global sort
		backend, err := storage.ParseBackend(cloudStorageURI, nil)
		if err != nil {
			return nil, err
		}
		extStore, err := storage.NewWithDefaultOpt(ctx, backend)
		if err != nil {
			return nil, err
		}
		defer extStore.Close()
		if err := subtask.ReadJSONFromExternalStorage(ctx, extStore, &subtask); err != nil {
			return nil, errors.Trace(err)
		}
	}

	// For compatibility with old version TiDB.
	if len(subtask.RowStart) == 0 {
		subtask.RowStart = subtask.SortedKVMeta.StartKey
		subtask.RowEnd = subtask.SortedKVMeta.EndKey
	}
	if len(subtask.MetaGroups) == 0 {
		m := subtask.SortedKVMeta
		subtask.MetaGroups = []*external.SortedKVMeta{&m}
	}
	return &subtask, nil
}

func writeExternalBackfillSubTaskMeta(ctx context.Context, cloudStorageURI string, subtask *BackfillSubTaskMeta, externalPath string) error {
	if cloudStorageURI == "" {
		return nil
	}
	backend, err := storage.ParseBackend(cloudStorageURI, nil)
	if err != nil {
		return err
	}
	extStore, err := storage.NewWithDefaultOpt(ctx, backend)
	if err != nil {
		return err
	}
	defer extStore.Close()
	subtask.ExternalPath = externalPath
	return subtask.WriteJSONToExternalStorage(ctx, extStore, subtask)
}

func resolveBackfillIndexInfos(jobID, tableID int64, eleIDs []int64, indices []*model.IndexInfo) ([]*model.IndexInfo, error) {
	indexInfos := make([]*model.IndexInfo, 0, len(eleIDs))
	for _, eid := range eleIDs {
		indexInfo := model.FindIndexInfoByID(indices, eid)
		if indexInfo == nil {
			logutil.DDLIngestLogger().Warn("index info not found",
				zap.Int64("jobID", jobID),
				zap.Int64("tableID", tableID),
				zap.Int64("indexID", eid))
			return nil, errors.Errorf("index info not found: %d", eid)
		}
		indexInfos = append(indexInfos, indexInfo)
	}
	return indexInfos, nil
}

func (s *backfillDistExecutor) newBackfillSubtaskExecutor(
	stage proto.Step,
) (execute.StepExecutor, error) {
	jobMeta := &s.taskMeta.Job
	ddlObj := s.d

	// TODO getTableByTxn is using DDL ctx which is never cancelled except when shutdown.
	// we should move this operation out of GetStepExecutor, and put into Init.
	_, tblIface, err := ddlObj.getTableByTxn(ddlObj.ddlCtx.getAutoIDRequirement(), jobMeta.SchemaID, jobMeta.TableID)
	if err != nil {
		return nil, err
	}
	tbl := tblIface.(table.PhysicalTable)
	indexInfos, err := resolveBackfillIndexInfos(jobMeta.ID, tbl.Meta().ID, s.taskMeta.EleIDs, tbl.Meta().Indices)
	if err != nil {
		return nil, err
	}
	cloudStorageURI := s.taskMeta.CloudStorageURI
	estRowSize := s.taskMeta.EstimateRowSize
	remoteSort := s.taskMeta.SPFreshBuildRoutePlan != nil

	switch stage {
	case proto.BackfillStepReadIndex:
		jc := ddlObj.jobContext(jobMeta.ID, jobMeta.ReorgMeta)
		ddlObj.setDDLLabelForTopSQL(jobMeta.ID, jobMeta.Query)
		ddlObj.setDDLSourceForDiagnosis(jobMeta.ID, jobMeta.Type)
		return newReadIndexExecutor(ddlObj, jobMeta, indexInfos, tbl, jc, cloudStorageURI, estRowSize, remoteSort, s.taskMeta.SPFreshBuildRoutePlan)
	case proto.BackfillStepMergeSort:
		return newMergeSortExecutor(jobMeta.ID, indexInfos, tbl, cloudStorageURI)
	case proto.BackfillStepWriteAndIngest:
		if len(cloudStorageURI) != 0 {
			return newCloudImportExecutor(jobMeta, ddlObj.store, indexInfos, tbl, cloudStorageURI, s.GetTaskBase().Concurrency)
		}
		if remoteSort {
			return newRemoteIngestExecutor(jobMeta, indexInfos, tbl, func(ctx context.Context) (ingest.BackendCtx, error) {
				return nil, errors.New("SPFresh remote ingest requires read-index build metadata")
			}, withSPFreshBuildCoordinator(ddlObj.store), withSPFreshBuildRoutePlan(s.taskMeta.SPFreshBuildRoutePlan))
		}
		return nil, errors.Errorf("local import does not have write & ingest step")
	default:
		// should not happen, caller has checked the stage
		return nil, errors.Errorf("unknown step %d for job %d", stage, jobMeta.ID)
	}
}

type backfillDistExecutor struct {
	*taskexecutor.BaseTaskExecutor
	d        *ddl
	task     *proto.Task
	taskMeta *BackfillTaskMeta
	jobID    int64
}

func newBackfillDistExecutor(ctx context.Context, task *proto.Task, param taskexecutor.Param, d *ddl) taskexecutor.TaskExecutor {
	s := &backfillDistExecutor{
		BaseTaskExecutor: taskexecutor.NewBaseTaskExecutor(ctx, task, param),
		d:                d,
		task:             task,
	}
	s.BaseTaskExecutor.Extension = s
	return s
}

func (s *backfillDistExecutor) Init(ctx context.Context) error {
	err := s.BaseTaskExecutor.Init(ctx)
	if err != nil {
		return err
	}

	return s.refreshTaskMeta(s.task)
}

func (s *backfillDistExecutor) refreshTaskMeta(task *proto.Task) error {
	taskMeta := &BackfillTaskMeta{}
	if err := json.Unmarshal(task.Meta, taskMeta); err != nil {
		return errors.Trace(err)
	}
	s.task = task
	s.taskMeta = taskMeta
	return nil
}

func (s *backfillDistExecutor) GetStepExecutor(task *proto.Task) (execute.StepExecutor, error) {
	if err := s.refreshTaskMeta(task); err != nil {
		return nil, err
	}
	switch task.Step {
	case proto.BackfillStepReadIndex, proto.BackfillStepMergeSort, proto.BackfillStepWriteAndIngest:
		return s.newBackfillSubtaskExecutor(task.Step)
	default:
		return nil, errors.Errorf("unknown backfill step %d for task %d", task.Step, task.ID)
	}
}

func (s *backfillDistExecutor) IsIdempotent(subtask *proto.Subtask) bool {
	if subtask != nil &&
		subtask.Step == proto.BackfillStepReadIndex &&
		s.taskMeta != nil &&
		s.taskMeta.SPFreshBuildRoutePlan != nil {
		return false
	}
	return true
}

func (*backfillDistExecutor) IsRetryableError(err error) bool {
	return common.IsRetryableError(err) || isRetryableError(err)
}

func (s *backfillDistExecutor) Close() {
	s.BaseTaskExecutor.Close()
}
