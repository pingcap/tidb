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

package ddl

import (
	"context"
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"go.uber.org/zap"
)

const (
	// storageClassIntervalRecalcCheckInterval is how often the owner re-reads
	// the recalculation period, so changing it takes effect without waiting
	// for the previous period to end.
	storageClassIntervalRecalcCheckInterval = time.Minute

	storageClassIntervalRecalcFailedMetric = "storage_class_interval_recalc_failed"
)

// storageClassIntervalChanges are the partition storage class changes that
// re-evaluating the interval selectors of a table would make.
type storageClassIntervalChanges struct {
	hasInterval bool
	// toIA are the partitions that move from STANDARD to IA, with the rules that
	// match them. Other changes are not recorded: recalculation only moves
	// partitions to IA and leaves every other partition as it is.
	toIA []storageClassIntervalMove
}

type storageClassIntervalMove struct {
	partition int // index in tblInfo.Partition.Definitions
	def       *model.StorageClassDef
}

func evalStorageClassIntervalChanges(tblInfo *model.TableInfo, now time.Time) (storageClassIntervalChanges, error) {
	var changes storageClassIntervalChanges
	if tblInfo.Partition == nil || tblInfo.EngineAttribute == "" {
		return changes, nil
	}
	attr, err := model.ParseEngineAttributeFromString(tblInfo.EngineAttribute)
	if err != nil {
		return changes, errors.Trace(err)
	}
	if attr.StorageClass == nil {
		return changes, nil
	}
	settings, err := BuildStorageClassSettingsFromJSON(attr.StorageClass)
	if err != nil {
		return changes, errors.Trace(err)
	}
	partitions := tblInfo.Partition.Definitions
	evaluator, err := newStorageClassPartitionEvaluator(tblInfo, partitions, settings, now)
	if err != nil {
		return changes, errors.Trace(err)
	}
	changes.hasInterval = evaluator.hasInterval
	if !evaluator.hasInterval {
		return changes, nil
	}
	for i := range partitions {
		part := &partitions[i]
		def, err := evaluator.matchingDef(part)
		if err != nil {
			return changes, errors.Trace(err)
		}
		newTier := model.StorageClassTierDefault
		if def != nil {
			newTier = def.Tier
		}
		oldTier := normalizedStorageClassTransitionTarget(part.StorageClassTier)
		newTier = normalizedStorageClassTransitionTarget(newTier)
		if oldTier == model.StorageClassTierStandard && newTier == model.StorageClassTierIA {
			changes.toIA = append(changes.toIA, storageClassIntervalMove{partition: i, def: def})
		}
	}
	return changes, nil
}

// applyStorageClassIntervalChanges moves the partitions in changes to IA and
// returns their names.
func applyStorageClassIntervalChanges(tblInfo *model.TableInfo, changes storageClassIntervalChanges) []string {
	names := make([]string, 0, len(changes.toIA))
	for _, move := range changes.toIA {
		part := &tblInfo.Partition.Definitions[move.partition]
		setStorageClassTierForPartition(tblInfo, part, move.def.Tier, move.def.Transitions)
		names = append(names, part.Name.O)
	}
	return names
}

// storageClassIntervalRecalculator periodically re-evaluates interval
// selectors on the DDL owner and submits ActionRecalculateStorageClassInterval jobs for
// tables with partitions newly crossing their less_than time.
type storageClassIntervalRecalculator struct {
	infoCache *infoschema.InfoCache
	executor  *executor
	// pendingJobs are the jobs submitted by this owner that have not finished,
	// by table ID. A table with a pending job is skipped, so a blocked DDL queue
	// holds at most one recalculation job per table. Only the run goroutine uses
	// it, so it needs no lock.
	pendingJobs map[int64]storageClassIntervalPendingJob
}

type storageClassIntervalPendingJob struct {
	jobID int64
	// done is closed by the job scheduler when the job finishes.
	done chan struct{}
}

// forgetPendingJobs drops all pending jobs when this node stops being the
// owner. The new owner runs them, so their done channels are never closed here.
func (r *storageClassIntervalRecalculator) forgetPendingJobs() {
	for tableID, job := range r.pendingJobs {
		r.executor.delJobDoneCh(job.jobID)
		delete(r.pendingJobs, tableID)
	}
}

// forgetFinishedJobs drops the pending jobs that have finished. The done
// channel is only a fast path: a job can finish without closing it, for
// example when the commit that moves it to history returns an error, so a job
// whose channel is open is looked up in the DDL history, as DoDDLJobWrapper
// does when it waits for a job. It stops when ctx ends, so a slow store does
// not hold up an owner that is stepping down.
func (r *storageClassIntervalRecalculator) forgetFinishedJobs(ctx context.Context) {
	for tableID, job := range r.pendingJobs {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-job.done:
		default:
			finished, err := r.isJobInHistory(ctx, job.jobID)
			if err != nil {
				logutil.DDLLogger().Warn("storage class interval recalculation cannot check a pending job",
					zap.Int64("jobID", job.jobID), zap.Error(err))
			}
			if !finished {
				continue
			}
		}
		r.executor.delJobDoneCh(job.jobID)
		delete(r.pendingJobs, tableID)
	}
}

func (r *storageClassIntervalRecalculator) isJobInHistory(ctx context.Context, jobID int64) (bool, error) {
	var job *model.Job
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	err := kv.RunInNewTxn(ctx, r.executor.store, false, func(_ context.Context, txn kv.Transaction) error {
		var err error
		job, err = meta.NewReader(txn).GetHistoryDDLJob(jobID)
		return errors.Trace(err)
	})
	return job != nil, errors.Trace(err)
}

func (r *storageClassIntervalRecalculator) run(ctx context.Context) {
	defer r.forgetPendingJobs()
	var lastRound time.Time
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		// Until the system variable cache is loaded, the period is its default
		// rather than the value saved for the cluster, which can be zero. The
		// rebuild stores the period before it publishes readiness, so readiness
		// is read first and a period read after it is the saved one.
		sysVarCacheLoaded := vardef.SysVarCacheLoaded.Load()
		period := time.Duration(vardef.StorageClassIntervalRecalcPeriod.Load())
		failpoint.InjectCall("mockStorageClassIntervalRecalcPeriod", &period)
		if sysVarCacheLoaded && period > 0 && (lastRound.IsZero() || time.Since(lastRound) >= period) &&
			config.GetGlobalConfig().EnableStorageClass {
			lastRound = time.Now()
			r.runRound(ctx)
			failpoint.InjectCall("afterStorageClassIntervalRecalcRound")
		}
		checkInterval := storageClassIntervalRecalcCheckInterval
		failpoint.InjectCall("mockStorageClassIntervalRecalcCheckInterval", &checkInterval)
		timer.Reset(checkInterval)
	}
}

func (r *storageClassIntervalRecalculator) runRound(ctx context.Context) {
	defer func() {
		if rec := recover(); rec != nil {
			logutil.DDLLogger().Warn("storage class interval recalculation panicked",
				zap.Any("recover", rec), zap.Stack("stack"))
			metrics.DDLCounter.WithLabelValues(storageClassIntervalRecalcFailedMetric).Inc()
		}
	}()
	is := r.infoCache.GetLatest()
	if is == nil {
		logutil.DDLLogger().Warn("storage class interval recalculation skipped, information schema is unavailable")
		metrics.DDLCounter.WithLabelValues(storageClassIntervalRecalcFailedMetric).Inc()
		return
	}
	r.forgetFinishedJobs(ctx)
	now := storageClassIntervalNow()
	var tables, submitted, failed int
	defer func() {
		logutil.DDLLogger().Info("storage class interval recalculation round finished",
			zap.Time("now", now), zap.Int("tables", tables), zap.Int("submitted", submitted), zap.Int("failed", failed))
	}()
	for _, schema := range is.ListTablesWithSpecialAttribute(infoschemacontext.PartitionAttribute) {
		dbInfo, ok := is.SchemaByName(schema.DBName)
		if !ok {
			continue
		}
		for _, tblInfo := range schema.TableInfos {
			if ctx.Err() != nil {
				return
			}
			tables++
			isSubmitted, err := r.recalcTable(ctx, dbInfo, tblInfo, now)
			if isSubmitted {
				submitted++
			}
			if err != nil && ctx.Err() == nil {
				failed++
				logutil.DDLLogger().Warn("storage class interval recalculation failed",
					zap.Int64("tableID", tblInfo.ID), zap.String("table", tblInfo.Name.O), zap.Error(err))
				metrics.DDLCounter.WithLabelValues(storageClassIntervalRecalcFailedMetric).Inc()
			}
		}
	}
}

// recalcTable submits a job if partitions of the table newly cross their
// less_than time, and reports whether it did.
func (r *storageClassIntervalRecalculator) recalcTable(
	ctx context.Context,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	now time.Time,
) (submitted bool, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = errors.Errorf("storage class interval recalculation panicked: %v", rec)
			logutil.DDLLogger().Warn("storage class interval recalculation panicked", zap.Stack("stack"))
		}
	}()
	if _, ok := r.pendingJobs[tblInfo.ID]; ok || tblInfo.Mode != model.TableModeNormal {
		return false, nil
	}
	changes, err := evalStorageClassIntervalChanges(tblInfo, now)
	if err != nil || !changes.hasInterval {
		return false, err
	}
	if len(changes.toIA) == 0 {
		return false, nil
	}
	failpoint.InjectCall("beforeStorageClassIntervalRecalcSubmit", tblInfo.ID)
	if err := r.submit(ctx, dbInfo, tblInfo, len(changes.toIA)); err != nil {
		return false, err
	}
	return true, nil
}

// submit enqueues the job without waiting for it to finish, and records it as
// pending. A failed or skipped job is retried by a later round, which
// re-evaluates the table.
func (r *storageClassIntervalRecalculator) submit(
	ctx context.Context,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	toIA int,
) error {
	// The job carries the EngineAttribute it read, and does nothing unless the
	// table still has it. It has its own type and no Query: an older owner cancels
	// a job type it does not know instead of running it as a user ALTER, and BR
	// incremental restore does not replay it.
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		TableID:    tblInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableName:  tblInfo.Name.L,
		Type:       model.ActionRecalculateStorageClassInterval,
		BinlogInfo: &model.HistoryInfo{},
		TraceInfo:  &tracing.TraceInfo{},
	}
	args := &model.ModifyTableEngineAttributeArgs{EngineAttribute: tblInfo.EngineAttribute}
	// The job is not checked against READ ONLY databases: like
	// ActionUpdateTiFlashReplicaStatus, it updates system-managed placement
	// metadata, not user data.
	jobID, done, err := r.executor.submitJobWithoutWaiting(ctx, NewJobWrapperWithArgs(job, args, false))
	if err != nil {
		return err
	}
	failpoint.InjectCall("afterStorageClassIntervalRecalcSubmit", &done)
	if r.pendingJobs == nil {
		r.pendingJobs = make(map[int64]storageClassIntervalPendingJob)
	}
	r.pendingJobs[tblInfo.ID] = storageClassIntervalPendingJob{jobID: jobID, done: done}
	logutil.DDLLogger().Info("storage class interval recalculation submitted",
		zap.Int64("jobID", jobID), zap.Int64("tableID", tblInfo.ID),
		zap.String("table", fmt.Sprintf("%s.%s", dbInfo.Name.O, tblInfo.Name.O)), zap.Int("toIA", toIA))
	return nil
}

// submitJobWithoutWaiting writes a job to the DDL job table and returns its ID
// and done channel without waiting for it to run. The caller owns the done
// channel and removes it with delJobDoneCh. If ctx ends after the job was
// handed to the submitter, a goroutine waits for the late acknowledgement and
// removes the done channel, so a retiring owner does not leave it behind.
func (e *executor) submitJobWithoutWaiting(ctx context.Context, jobW *JobWrapper) (jobID int64, done chan struct{}, err error) {
	// Buffered, so the submitter never blocks on a caller that left.
	jobW.ResultCh[0] = make(chan jobSubmitResult, 1)
	select {
	case e.limitJobCh <- jobW:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	select {
	case result := <-jobW.ResultCh[0]:
		if result.err != nil {
			e.delJobDoneCh(result.jobID)
			return 0, nil, errors.Trace(result.err)
		}
		done, ok := e.getJobDoneCh(result.jobID)
		if !ok {
			return 0, nil, errors.Errorf("done channel of DDL job %d is not registered", result.jobID)
		}
		return result.jobID, done, nil
	case <-ctx.Done():
		go func() {
			select {
			case result := <-jobW.ResultCh[0]:
				e.delJobDoneCh(result.jobID)
			case <-e.ctx.Done():
			}
		}()
		return 0, nil, ctx.Err()
	}
}
