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

package importinto

import (
	"context"
	"encoding/json"
	goerrors "errors"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto/conflictrows"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskkey"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/verification"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	_ scheduler.Cleaner      = (*ImportCleaner)(nil)
	_ scheduler.BatchCleaner = (*ImportCleaner)(nil)
)

// Metering sends use little CPU and memory, so four concurrent workers are a
// temporary conservative setting to improve throughput without unbounded pressure.
const cleanMeteringConcurrency = 4

// ImportCleaner implements scheduler.BatchCleaner.
type ImportCleaner struct {
}

func newImportCleaner() scheduler.Cleaner {
	return &ImportCleaner{}
}

// Clean implements Cleaner.
func (c *ImportCleaner) Clean(ctx context.Context, task *proto.Task) error {
	return c.BatchClean(ctx, []*proto.Task{task})
}

type cleanFileGroup struct {
	cloudStorageURI    string
	nonPartitionedDirs []string
	taskIDs            []int64
}

type sendMeterOnCleanFunc func(context.Context, *proto.Task, *zap.Logger) error

// BatchClean implements scheduler.BatchCleaner.
// Global-sort files are partitioned by task ID, but finding them requires a scan
// of the shared object store. Batching lets cleanup scan each store once instead
// of once per task. The scheduler moves the tasks to history only after this
// method succeeds, but the cleanup side effects themselves are not atomic: a
// retry may repeat work that completed before an earlier failure.
//
// TODO: Move global-sort file management into DXF so task cleanup can remain
// independent without giving up batched object-store scans.
func (*ImportCleaner) BatchClean(ctx context.Context, tasks []*proto.Task) error {
	if len(tasks) == 0 {
		return nil
	}

	// we can only clean up files after all write&ingest subtasks are finished,
	// since they might share the same file.
	meterTasks := make([]*proto.Task, 0, len(tasks))
	fileGroups := make(map[string]*cleanFileGroup, len(tasks))
	for _, task := range tasks {
		taskMeta, err := recoveryMeta(ctx, task)
		if err != nil {
			return err
		}
		cloudStorageURI := taskMeta.Plan.CloudStorageURI
		isGlobalSort := taskMeta.Plan.IsGlobalSort()
		redactSensitiveInfo(task, taskMeta)

		if err = cleanTableMode(ctx, task, taskMeta); err != nil {
			return err
		}
		failpoint.InjectCall("mockCleanupError", &err)
		if err != nil {
			return err
		}

		if isGlobalSort {
			// in next-gen, and most cases of classic kernel, all tasks share the
			// same cloud storage uri.
			fileGroup, ok := fileGroups[cloudStorageURI]
			if !ok {
				fileGroup = &cleanFileGroup{
					cloudStorageURI: cloudStorageURI,
				}
				fileGroups[cloudStorageURI] = fileGroup
			}
			fileGroup.nonPartitionedDirs = append(fileGroup.nonPartitionedDirs, strconv.Itoa(int(task.ID)))
			fileGroup.taskIDs = append(fileGroup.taskIDs, task.ID)
			if kerneltype.IsNextGen() && task.State == proto.TaskStateSucceed {
				meterTasks = append(meterTasks, task)
			}
		}
	}

	for _, fileGroup := range fileGroups {
		if err := cleanExternalFiles(ctx, *fileGroup); err != nil {
			return err
		}
	}

	return sendMeterOnCleanInParallel(ctx, meterTasks, sendMeterOnClean)
}

func sendMeterOnCleanInParallel(ctx context.Context, tasks []*proto.Task, sendFn sendMeterOnCleanFunc) error {
	if len(tasks) == 0 {
		return nil
	}

	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	taskCh := make(chan *proto.Task)
	workerCount := min(cleanMeteringConcurrency, len(tasks))
	for range workerCount {
		eg.Go(func() error {
			for task := range taskCh {
				logger := logutil.BgLogger().With(zap.Int64("task-id", task.ID))
				if err := sendFn(egCtx, task, logger); err != nil {
					logger.Warn("failed to send metering data on cleanup", zap.Error(err))
					return err
				}
			}
			return nil
		})
	}

	for _, task := range tasks {
		select {
		case <-egCtx.Done():
			cancelErr := egCtx.Err()
			close(taskCh)
			if err := eg.Wait(); err != nil {
				return err
			}
			return cancelErr
		case taskCh <- task:
		}
	}
	close(taskCh)
	return eg.Wait()
}

// A task with unverifiable ownership must keep its files and replica marker.
// Move it out of the cleanup batch until the routing or metadata is repaired
// and the operator reissues CANCEL IMPORT JOB.
func awaitImportRepair(ctx context.Context, task *proto.Task, cause error) error {
	mgr, err := storage.GetTaskManager()
	if err != nil {
		return err
	}
	if err = mgr.AwaitingResolveTask(ctx, task.ID, task.State, cause); err != nil {
		return err
	}
	return cause
}

func recoveryMeta(ctx context.Context, task *proto.Task) (*taskinfo.TaskMeta, error) {
	m := &taskinfo.TaskMeta{}
	err := json.Unmarshal(task.Meta, m)
	if kerneltype.IsNextGen() && task.Type == proto.ImportInto && task.State != proto.TaskStateSucceed && task.State != proto.TaskStateReverted {
		if err != nil {
			return nil, awaitImportRepair(ctx, task, errors.Annotate(err, "invalid import recovery metadata"))
		}
		if m.JobID <= 0 || task.Key != taskkey.ForJobInKeyspace(task.Keyspace, m.JobID) {
			return nil, awaitImportRepair(ctx, task, errors.New("import recovery job or keyspace mismatch"))
		}
	}
	return m, err
}

// RecoverImport restores the target before DXF publishes reverted. External
// files are still needed until then, so leave them for the terminal cleaner.
func (*ImportCleaner) RecoverImport(ctx context.Context, task *proto.Task) error {
	m, err := recoveryMeta(ctx, task)
	if err != nil {
		return err
	}
	return cleanTableMode(ctx, task, m)
}

// The plan can be stale or damaged. Validate against the independently stored
// job in the target keyspace. A same-schema rename preserves the table ID.
func validateRecoveryTarget(ctx context.Context, task *proto.Task, m *taskinfo.TaskMeta, store kv.Storage, mgr *storage.TaskManager) error {
	var job *importer.JobInfo
	err := mgr.WithNewSession(func(se sessionctx.Context) error {
		var err error
		job, err = importer.GetJob(ctx, se.GetSQLExecutor(), m.JobID, "", true)
		return err
	})
	if goerrors.Is(err, exeerrors.ErrLoadDataJobNotFound) {
		return awaitImportRepair(ctx, task, err)
	}
	if err != nil {
		return err
	}
	plan := &m.Plan
	if plan.TableInfo == nil || plan.TableInfo.ID <= 0 || plan.TableInfo.ID != job.TableID || !strings.EqualFold(plan.DBName, job.TableSchema) {
		return awaitImportRepair(ctx, task, errors.Errorf("import recovery target mismatch for job %d, expected table ID %d", job.ID, job.TableID))
	}
	// The durable job stores the schema name only. In the missing-ID case,
	// distinguish a dropped database from a plan pointing at the wrong ID.
	var mismatch, missedSuspension bool
	ctx = kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	err = kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		reader := meta.NewReader(txn)
		db, err := reader.GetDatabase(plan.DBID)
		if err != nil {
			return err
		}
		if db != nil {
			mismatch = !strings.EqualFold(job.TableSchema, db.Name.O)
			// A damaged URI or store type can make a global-sort plan look
			// local. Consult the durable marker before skipping restoration.
			if !mismatch && !managesImportReplica(m) {
				table, err := reader.GetTable(db.ID, job.TableID)
				if err != nil {
					return err
				}
				missedSuspension = table != nil && table.SuspendedTiFlashReplica != nil && table.SuspendedTiFlashReplica.JobID == job.ID
			}
			return nil
		}
		dbs, err := reader.ListDatabases()
		if err != nil {
			return err
		}
		for _, candidate := range dbs {
			if strings.EqualFold(job.TableSchema, candidate.Name.O) {
				table, err := reader.GetTable(candidate.ID, job.TableID)
				mismatch = table != nil
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if mismatch {
		return awaitImportRepair(ctx, task, errors.Errorf("import recovery schema mismatch for job %d, schema ID %d", job.ID, plan.DBID))
	}
	if missedSuspension {
		return awaitImportRepair(ctx, task, errors.Errorf("incomplete plan for suspended import job %d, table ID %d", job.ID, job.TableID))
	}
	return nil
}

// Retry unavailable targets outside the shared cleanup batch.
func retryImportRecovery(ctx context.Context, mgr *storage.TaskManager, task *proto.Task, cause error) error {
	if task.State == proto.TaskStateFailed {
		if err := mgr.RevertTask(ctx, task.ID, task.State, task.Error); err != nil {
			return err
		}
	} else if !task.StateUpdateTime.IsZero() && time.Since(task.StateUpdateTime) > 2*time.Minute {
		return awaitImportRepair(ctx, task, errors.New("import recovery could not obtain the target runtime"))
	}
	return cause
}

func cleanTableMode(ctx context.Context, task *proto.Task, taskMeta *taskinfo.TaskMeta) error {
	// A scheduler initialization failure can bypass OnDone. Other terminal
	// states already completed the restore before DXF finalized the task.
	if kerneltype.IsNextGen() && (taskMeta.JobID == 0 || (task.State != proto.TaskStateFailed && task.State != proto.TaskStateReverting)) {
		return nil
	}
	taskManager, err := storage.GetTaskManager()
	if err != nil {
		return err
	}
	if kerneltype.IsNextGen() {
		// Older schedulers can leave published work on a failed task. Put it
		// back on the cancellation path before releasing the table or files.
		active, err := taskManager.GetActiveSubtasks(ctx, task.ID)
		if err != nil {
			return err
		}
		busy, unresolved, err := storage.CheckImportWriters(ctx, taskManager, task)
		if err != nil {
			return err
		}
		if unresolved != nil {
			return awaitImportRepair(ctx, task, unresolved)
		}
		if busy || len(active) != 0 {
			if task.State == proto.TaskStateFailed {
				if err := taskManager.RevertTask(ctx, task.ID, proto.TaskStateFailed, task.Error); err != nil {
					return err
				}
			}
			return errors.Errorf("waiting for import task %d to drain subtasks", task.ID)
		}
		if err := taskManager.CancelPausedSubtasks(ctx, task.ID); err != nil {
			return err
		}
		runtime, release, err := dxfutil.AcquireTaskRuntime(taskManager, task.Keyspace, dxfutil.GenHolderID("import-cleanup", task.ID))
		if err != nil {
			return retryImportRecovery(ctx, taskManager, task, err)
		}
		defer release()
		if err := dxfutil.CheckTaskRuntime(runtime, task.Keyspace); err != nil {
			if goerrors.Is(err, dxfutil.ErrTaskSessionUnavailable) {
				return retryImportRecovery(ctx, taskManager, task, err)
			}
			return awaitImportRepair(ctx, task, err)
		}
		target := storage.NewTaskManager(runtime.SysSessionPool())
		if err := validateRecoveryTarget(ctx, task, taskMeta, runtime.Store(), target); err != nil {
			return err
		}
		if err := restoreImportReplica(ctx, runtime, taskMeta); err != nil {
			return err
		}
		return target.WithNewSession(func(se sessionctx.Context) error {
			if task.Error != nil && storage.IsCancelledErr(task.Error) {
				return importer.CancelJob(ctx, se.GetSQLExecutor(), taskMeta.JobID)
			}
			msg := "import scheduler initialization failed"
			if task.Error != nil {
				msg = task.Error.Error()
			}
			return importer.FailJob(ctx, se.GetSQLExecutor(), taskMeta.JobID, msg, &taskMeta.Summary)
		})
	}
	if err = taskManager.WithNewTxn(ctx, func(se sessionctx.Context) error {
		return ddl.AlterTableMode(domain.GetDomain(se).DDLExecutor(), se, model.TableModeNormal, taskMeta.Plan.DBID, taskMeta.Plan.TableInfo.ID)
	}); err != nil {
		// If the table is not found, it means the table has been either
		// dropped or truncated. In such cases, the table mode has already
		// been reset to normal, so we can ignore this error.
		if !goerrors.Is(err, infoschema.ErrTableNotExists) {
			return err
		}

		logutil.BgLogger().Warn(
			"table not found during import cleanup, skip altering table mode",
			zap.Int64("tableID", taskMeta.Plan.TableInfo.ID),
		)
	}
	return nil
}

func cleanExternalFiles(ctx context.Context, fileGroup cleanFileGroup) error {
	logger := logutil.BgLogger().With(zap.Int64s("task-ids", fileGroup.taskIDs))
	callLog := log.BeginTask(logger, "cleanup global sorted data")
	defer callLog.End(zap.InfoLevel, nil)

	store, err := importer.GetSortStore(ctx, fileGroup.cloudStorageURI)
	if err != nil {
		logger.Warn("failed to create store", zap.Error(err))
		return err
	}
	defer store.Close()
	if err := globalsort.CleanUpFiles(ctx, store, fileGroup.nonPartitionedDirs...); err != nil {
		logger.Warn("failed to clean up files of tasks", zap.Error(err))
		return err
	}
	return nil
}

// CleanExpiredFiles removes expired conflict-row files.
func (*ImportCleaner) CleanExpiredFiles(
	ctx context.Context,
	taskInfoGetter storage.TaskCleanupInfoGetter,
	cloudStorageURI string,
) error {
	return conflictrows.CleanConflictRowFiles(ctx, taskInfoGetter, cloudStorageURI)
}

func sendMeterOnClean(ctx context.Context, task *proto.Task, logger *zap.Logger) error {
	taskManager, err := storage.GetTaskManager()
	if err != nil {
		return err
	}
	subtasks, err := taskManager.GetAllSubtasksByStepAndState(ctx, task.ID, proto.ImportStepPostProcess, proto.SubtaskStateSucceed)
	if err != nil {
		return err
	}
	if len(subtasks) != 1 {
		// should not happen, checksum is required in nextgen
		return nil
	}
	stMeta := &PostProcessStepMeta{}
	subtask := subtasks[0]
	if err = json.Unmarshal(subtask.Meta, stMeta); err != nil {
		return errors.Trace(err)
	}
	var rowCount, dataKVSize, indexKVSize uint64
	for group, ckSum := range stMeta.Checksum {
		if group == verification.DataKVGroupID {
			rowCount = ckSum.KVs
			dataKVSize = ckSum.Size
		} else {
			indexKVSize += ckSum.Size
		}
	}
	return handle.SendRowAndSizeMeterData(ctx, task, int64(rowCount), int64(dataKVSize), int64(indexKVSize), logger)
}

func init() {
	scheduler.RegisterCleanerFactory(proto.ImportInto, newImportCleaner)
}
