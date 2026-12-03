// Copyright 2015 PingCAP, Inc.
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
	"bytes"
	"context"
	goerrors "errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/ddl/schemaver"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/topsql"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	kvutil "github.com/tikv/client-go/v2/util"
	atomicutil "go.uber.org/atomic"
	"go.uber.org/zap"
)

var (
	// ddlWorkerID is used for generating the next DDL worker ID.
	ddlWorkerID = atomicutil.NewInt32(0)
	// WaitTimeWhenErrorOccurred is waiting interval when processing DDL jobs encounter errors.
	WaitTimeWhenErrorOccurred = int64(1 * time.Second)

	mockDDLErrOnce = int64(0)
)

// GetWaitTimeWhenErrorOccurred return waiting interval when processing DDL jobs encounter errors.
func GetWaitTimeWhenErrorOccurred() time.Duration {
	return time.Duration(atomic.LoadInt64(&WaitTimeWhenErrorOccurred))
}

// SetWaitTimeWhenErrorOccurred update waiting interval when processing DDL jobs encounter errors.
func SetWaitTimeWhenErrorOccurred(dur time.Duration) {
	atomic.StoreInt64(&WaitTimeWhenErrorOccurred, int64(dur))
}

// jobContext is the context for execution of a DDL job.
type jobContext struct {
	// below fields are shared by all DDL jobs

	*unSyncedJobTracker
	*schemaVersionManager
	// ctx is the context of job scheduler. When worker is running the job, it should
	// use stepCtx instead.
	ctx                           context.Context
	infoCache                     *infoschema.InfoCache
	autoidCli                     *autoid.ClientDiscover
	store                         kv.Storage
	schemaVerSyncer               schemaver.Syncer
	eventPublishStore             notifier.Store
	sysTblMgr                     systable.Manager
	storageClassTransitionManager *storageClassTransitionManager

	// per job fields, they are not changed in the life cycle of this context.

	notifyCh chan struct{}
	logger   *zap.Logger

	// per job step fields, they will be changed on each call of transitOneJobStep.
	// stepCtx is initilaized and destroyed for each job step except reorg job,
	// which returns timeout error periodically.
	stepCtx              context.Context
	stepCtxCancel        context.CancelCauseFunc
	reorgTimeoutOccurred bool
	inInnerRunOneJobStep bool // Only used for multi-schema change DDL job.
	// mustRollbackTxnOnError requires an errored or cancelled step to discard its
	// entire transaction before persisting the updated job. Internal SQL can flush
	// statement buffers, and multi-schema batches can update multiple tables.
	mustRollbackTxnOnError bool
	// multiSchemaDiff accumulates related-table updates while sub-jobs cross
	// the non-revertible boundary in the same transaction.
	multiSchemaDiff *model.SchemaDiff
	// DXF propagates add-index reorganization RU v2 through recordDistTaskRU ->
	// reorgCtx.ru -> reorgFnResult.ru -> stageReorgResultRU -> pendingReorgRU ->
	// accountPendingReorgRU -> Job.RU, reading the workload from the task meta.
	pendingReorgRU float64
	// Keep storage-class history changes pending until a batched multi-schema
	// step is known to commit its TableInfo changes.
	deferStorageClassTransitionStaging bool
	pendingStorageClassTransitions     []pendingStorageClassTransition
	sharedMultiSchemaVersion           int64
	// rollbackResourceGroupAlter restores the PD resource-group state when an
	// ALTER RESOURCE GROUP step does not commit its metadata transaction.
	rollbackResourceGroupAlter func()

	metaMut *meta.Mutator
	// decoded JobArgs, we store it here to avoid decoding it multiple times and
	// pass some runtime info specific to some job type.
	jobArgs model.JobArgs

	// TODO reorg part of code couple this struct so much, remove it later.
	// oldDDLCtx is injected by jobScheduler.getJobRunCtx for worker-run DDL jobs.
	oldDDLCtx     *ddlCtx
	lockStartTime time.Time
}

func (c *jobContext) shouldPollDDLJob() bool {
	// If we are in multi-schema change DDL and this is not the outermost
	// runOneJobStep, we should not start a goroutine to poll the ddl job.
	return !c.inInnerRunOneJobStep
}

func (c *jobContext) initStepCtx() {
	if c.stepCtx == nil {
		stepCtx, cancel := context.WithCancelCause(c.ctx)
		c.stepCtx = stepCtx
		c.stepCtxCancel = cancel
	}
}

func (c *jobContext) cleanStepCtx(cause error) {
	// reorgTimeoutOccurred indicates whether the current reorg process
	// was temporarily exit due to a timeout condition. When set to true,
	// it prevents premature cleanup of step context.
	if cause == context.Canceled && c.reorgTimeoutOccurred {
		c.reorgTimeoutOccurred = false // reset flag
		return
	}
	if c.stepCtxCancel != nil {
		c.stepCtxCancel(cause)
	}
	c.stepCtx = nil // unset stepCtx for the next step initialization
}

// genReorgTimeoutErr generates a reorganization timeout error.
func (c *jobContext) genReorgTimeoutErr() error {
	c.reorgTimeoutOccurred = true
	return dbterror.ErrWaitReorgTimeout
}

func (c *jobContext) getAutoIDRequirement() autoid.Requirement {
	return &asAutoIDRequirement{
		store:     c.store,
		autoidCli: c.autoidCli,
	}
}

func (c *jobContext) notifyDone() {
	if c.notifyCh != nil {
		// broadcast done event as we might merge multiple jobs into one when fast
		// create table is enabled.
		close(c.notifyCh)
	}
}

type workerType byte

const (
	// generalWorker is the worker who handles all DDL statements except “add index”.
	generalWorker workerType = 0
	// addIdxWorker is the worker who handles the operation of adding indexes.
	addIdxWorker workerType = 1
	// backgroundWorker is the worker that can use auto-scaled tidb-workers in next-gen.
	backgroundWorker workerType = 2
)

func currentDDLRUWeights() ruv2.DDLWeights {
	weights := ruv2.DefaultDDLWeights()
	if cfg := config.GetGlobalConfig(); cfg != nil {
		weights = cfg.RUV2.DDLWeights
	}
	return weights
}

// worker is used for handling DDL jobs.
// Now we have two kinds of workers.
type worker struct {
	id              int32
	tp              workerType
	addingDDLJobKey string
	ddlJobCh        chan struct{}
	// workCtx is valid only when this node is DDL owner. *ddlCtx already have
	// context named as "ctx", so we use "workCtx" here to avoid confusion.
	workCtx context.Context
	wg      tidbutil.WaitGroupWrapper

	sessPool        *sess.Pool    // sessPool is used to new sessions to execute SQL in ddl package.
	sess            *sess.Session // sess is used and only used in running DDL job.
	delRangeManager delRangeManager
	seqAllocator    *atomic.Uint64
	// Policy SQL can flush earlier metadata writes into the transaction.
	// A failed step must roll back the transaction rather than only its last statement.
	maskingPolicyTxn bool

	*ddlCtx
}

// ReorgContext contains context info for reorg job.
// TODO there is another reorgCtx, merge them.
type ReorgContext struct {
	// below fields are cache for top sql
	ddlJobCtx          context.Context
	cacheSQL           string
	cacheNormalizedSQL string
	cacheDigest        *parser.Digest
	tp                 string

	resourceGroupName string
	cloudStorageURI   string
	analyzeDone       chan error
	// analyzeStartTime records when the analyze for a job was started.
	analyzeStartTime time.Time
	// analyzeCumulativeTimeout stores the computed cumulative timeout for analyze
	analyzeCumulativeTimeout time.Duration
}

// NewReorgContext returns a new ddl job context.
func NewReorgContext() *ReorgContext {
	return &ReorgContext{
		ddlJobCtx:          context.Background(),
		cacheSQL:           "",
		cacheNormalizedSQL: "",
		cacheDigest:        nil,
		tp:                 "",
	}
}

func newWorker(ctx context.Context, tp workerType, sessPool *sess.Pool, delRangeMgr delRangeManager, dCtx *ddlCtx) *worker {
	worker := &worker{
		id:              ddlWorkerID.Add(1),
		tp:              tp,
		ddlJobCh:        make(chan struct{}, 1),
		workCtx:         ctx,
		ddlCtx:          dCtx,
		sessPool:        sessPool,
		delRangeManager: delRangeMgr,
	}
	worker.addingDDLJobKey = addingDDLJobPrefix + worker.typeStr()
	return worker
}

func (w *worker) typeStr() string {
	var str string
	switch w.tp {
	case generalWorker:
		str = "general"
	case addIdxWorker:
		str = "add index"
	case backgroundWorker:
		str = "background"
	default:
		str = "unknown"
	}
	return str
}

func (w *worker) String() string {
	return fmt.Sprintf("worker %d, tp %s", w.id, w.typeStr())
}

func (w *worker) Close() {
	startTime := time.Now()
	if w.sess != nil {
		w.sessPool.Put(w.sess.Session())
	}
	w.wg.Wait()
	logutil.DDLLogger().Info("DDL worker closed", zap.Stringer("worker", w),
		zap.Duration("take time", time.Since(startTime)))
}

func asyncNotify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func injectFailPointForGetJob(job *model.Job) {
	if job == nil {
		return
	}
	failpoint.Inject("mockModifyJobSchemaId", func(val failpoint.Value) {
		job.SchemaID = int64(val.(int))
	})
	failpoint.Inject("MockModifyJobTableId", func(val failpoint.Value) {
		job.TableID = int64(val.(int))
	})
}

// handleUpdateJobError handles the too large DDL job.
func (w *worker) handleUpdateJobError(jobCtx *jobContext, job *model.Job, rawArgsBeforeUpdate []byte, err error) error {
	if err == nil {
		return nil
	}
	if kv.ErrEntryTooLarge.Equal(err) {
		jobCtx.logger.Warn("update DDL job failed", zap.String("job", job.String()), zap.Error(err))
		w.sess.Rollback()
		if beginErr := w.sess.Begin(w.workCtx); beginErr != nil {
			return errors.Trace(beginErr)
		}
		txn, txnErr := w.sess.Txn()
		if txnErr != nil {
			return errors.Trace(txnErr)
		}
		jobCtx.metaMut = meta.NewMutator(txn)
		// Discard rolled-back schema metadata and reduce the history entry size.
		job.BinlogInfo.Clean()
		job.LastSchemaVersion = 0
		job.Error = toTError(err)
		job.ErrorCount++
		job.SchemaState = model.StateNone
		job.State = model.JobStateCancelled
		cleanupJob := job
		if rawArgsBeforeUpdate != nil {
			// Decode the original arguments for cleanup without growing the history entry.
			cleanupJob = &model.Job{
				ID:       job.ID,
				Type:     job.Type,
				SchemaID: job.SchemaID,
				TableID:  job.TableID,
				Version:  job.Version,
				RawArgs:  rawArgsBeforeUpdate,
			}
		}
		deleteAffinityGroupsOfCancelledJob(jobCtx, cleanupJob)
		err = w.finishDDLJob(jobCtx, job)
	}
	return errors.Trace(err)
}

// updateDDLJob updates the DDL job information.
func (w *worker) updateDDLJob(jobCtx *jobContext, job *model.Job, updateRawArgs bool) error {
	r := tracing.StartRegion(jobCtx.ctx, "ddlWorker.updateDDLJob")
	defer r.End()
	failpoint.Inject("mockErrEntrySizeTooLarge", func(val failpoint.Value) {
		if val.(bool) {
			failpoint.Return(kv.ErrEntryTooLarge)
		}
	})

	if !updateRawArgs {
		jobCtx.logger.Info("meet something wrong before update DDL job, shouldn't update raw args",
			zap.String("job", job.String()))
	}
	return errors.Trace(updateDDLJob2Table(w.workCtx, w.sess, job, updateRawArgs))
}

// registerMDLInfo registers metadata lock info.
func (w *worker) registerMDLInfo(job *model.Job, ver int64) error {
	if !vardef.IsMDLEnabled() {
		return nil
	}
	if ver == 0 {
		return nil
	}
	rows, err := w.sess.Execute(w.workCtx, fmt.Sprintf("select table_ids from mysql.tidb_ddl_job where job_id = %d", job.ID), "register-mdl-info")
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.Errorf("can't find ddl job %d", job.ID)
	}
	ownerID := w.ownerManager.ID()
	ids := rows[0].GetString(0)
	var sql string
	if metadef.IsSystemRelatedDB(strings.ToLower(job.SchemaName)) {
		// DDLs that modify system tables could only happen in upgrade process,
		// we should not reference 'owner_id'. Otherwise, there is a circular blocking problem.
		sql = fmt.Sprintf("replace into mysql.tidb_mdl_info (job_id, version, table_ids) values (%d, %d, '%s')", job.ID, ver, ids)
	} else {
		sql = fmt.Sprintf("replace into mysql.tidb_mdl_info (job_id, version, table_ids, owner_id) values (%d, %d, '%s', '%s')", job.ID, ver, ids, ownerID)
	}
	_, err = w.sess.Execute(w.workCtx, sql, "register-mdl-info")
	return err
}

// JobNeedGC is called to determine whether delete-ranges need to be generated for the provided job.
//
// NOTICE: BR also uses jobNeedGC to determine whether delete-ranges need to be generated for the provided job.
// Therefore, please make sure any modification is compatible with BR.
func JobNeedGC(job *model.Job) bool {
	if !job.IsCancelled() {
		if job.Warning != nil && dbterror.ErrCantDropFieldOrKey.Equal(job.Warning) {
			// For the field/key not exists warnings, there is no need to
			// delete the ranges.
			return false
		}
		switch job.Type {
		case model.ActionDropSchema, model.ActionDropTable,
			model.ActionDropMaterializedView, model.ActionDropMaterializedViewLog,
			model.ActionDropMaterializedViewShadow,
			model.ActionTruncateTable,
			model.ActionDropPrimaryKey,
			model.ActionDropTablePartition, model.ActionTruncateTablePartition,
			model.ActionDropColumn, model.ActionModifyColumn,
			model.ActionAddIndex, model.ActionAddPrimaryKey,
			model.ActionReorganizePartition, model.ActionRemovePartitioning,
			model.ActionAlterTablePartitioning, model.ActionMViewRefreshOutOfPlaceCutover:
			return true
		case model.ActionCreateMaterializedView:
			// CREATE MATERIALIZED VIEW may create a physical table before the initial
			// build fails; only rollback cleanup needs delete-range GC.
			return job.IsRollbackDone() && job.TableID != 0
		case model.ActionDropIndex:
			args, err := model.GetFinishedModifyIndexArgs(job)
			if err != nil {
				return false
			}
			// If it's a columnar index, it needn't to store key ranges to gc_delete_range.
			// We don't support drop columnar index in multi-schema, so we only check the first one.
			if args.IndexArgs[0].IsColumnar {
				return false
			}
			return true
		case model.ActionMultiSchemaChange:
			for i, sub := range job.MultiSchemaInfo.SubJobs {
				proxyJob := sub.ToProxyJob(job, i)
				needGC := JobNeedGC(&proxyJob)
				if needGC {
					return true
				}
			}
			return false
		}
	} else if job.Type == model.ActionMViewRefreshOutOfPlaceCutover {
		// Placement and TiFlash PD rules can survive rollback of the replacement log's metadata.
		// Return true to queue a delete-range record for NewMLogID: processing that
		// record also removes those rules, even if the log contains no data.
		args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
		return err == nil && args.NewMLogID != 0
	}
	return false
}

// finishDDLJob deletes the finished DDL job from the DDL queue and puts it in the history queue.
// If the finished job needs deferred cleanup, it enqueues delete-range tasks first.
func (w *worker) finishDDLJob(jobCtx *jobContext, job *model.Job) (err error) {
	// Failed DDL jobs are not accounted for yet. Clear any RU accumulated by
	// earlier steps before moving a cancelled or rolled-back job to history.
	if job.IsCancelled() || job.IsRollbackDone() {
		job.RU = 0
	}
	if JobNeedGC(job) {
		err = w.delRangeManager.addDelRangeJob(w.workCtx, job)
		if err != nil {
			return errors.Trace(err)
		}
	}

	switch job.Type {
	case model.ActionRecoverTable:
		err = finishRecoverTable(w, job)
	case model.ActionFlashbackCluster:
		err = finishFlashbackCluster(w, job)
	case model.ActionRecoverSchema:
		err = finishRecoverSchema(w, job)
	case model.ActionCreateTables:
		if job.IsCancelled() {
			// it may be too large that it can not be added to the history queue, so
			// delete its arguments
			job.ClearDecodedArgs()
		}
	case model.ActionAlterNoCacheTable:
		if !job.IsCancelled() {
			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
			_, err = w.sess.Execute(ctx, fmt.Sprintf("delete from mysql.table_cache_meta where tid = %d", job.TableID), "alter_table_nocache_cleanup")
			if err != nil {
				return errors.Trace(err)
			}
		}
	}
	if err != nil {
		return errors.Trace(err)
	}
	err = w.deleteDDLJob(job)
	if err != nil {
		return errors.Trace(err)
	}

	metaMut := jobCtx.metaMut
	job.BinlogInfo.FinishedTS = metaMut.StartTS
	jobCtx.logger.Info("finish DDL job", zap.String("job", job.String()))
	updateRawArgs := true
	if job.Type == model.ActionAddPrimaryKey && !job.IsCancelled() {
		// ActionAddPrimaryKey needs to check the warnings information in job.Args.
		// Notice: warnings is used to support non-strict mode.
		updateRawArgs = false
	}
	job.SeqNum = w.seqAllocator.Add(1)
	w.removeJobCtx(job)
	failpoint.InjectCall("afterFinishDDLJob", job)
	err = AddHistoryDDLJob(w.workCtx, w.sess, metaMut, job, updateRawArgs)
	return errors.Trace(err)
}

func (w *worker) deleteDDLJob(job *model.Job) error {
	sql := fmt.Sprintf("delete from mysql.tidb_ddl_job where job_id = %d", job.ID)
	_, err := w.sess.Execute(context.Background(), sql, "delete_job")
	return errors.Trace(err)
}

func finishRecoverTable(w *worker, job *model.Job) error {
	var firstErr error
	if err := deleteRecoverGCBarrier(w.workCtx, w, job.ID); err != nil {
		firstErr = errors.Trace(err)
	}
	args, err := model.GetRecoverArgs(job)
	if err != nil {
		if firstErr != nil {
			return firstErr
		}
		return errors.Trace(err)
	}
	if args.CheckFlag == recoverCheckFlagEnableGC {
		err = enableGC(w)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return firstErr
}

func finishRecoverSchema(w *worker, job *model.Job) error {
	return finishRecoverTable(w, job)
}

func (w *ReorgContext) attachTopProfilingInfo(jobQuery string) {
	if !topsqlstate.TopProfilingEnabled() || jobQuery == "" {
		return
	}

	if jobQuery != w.cacheSQL || w.cacheDigest == nil {
		w.cacheNormalizedSQL, w.cacheDigest = parser.NormalizeDigest(jobQuery)
		w.cacheSQL = jobQuery
		w.ddlJobCtx = topsql.AttachAndRegisterSQLInfo(context.Background(), w.cacheNormalizedSQL, w.cacheDigest, false)
	} else {
		topsql.AttachAndRegisterSQLInfo(w.ddlJobCtx, w.cacheNormalizedSQL, w.cacheDigest, false)
	}
}

// DDLBackfillers contains the DDL need backfill step.
var DDLBackfillers = map[model.ActionType]string{
	model.ActionAddIndex:               "add_index",
	model.ActionModifyColumn:           "modify_column",
	model.ActionDropIndex:              "drop_index",
	model.ActionReorganizePartition:    "reorganize_partition",
	model.ActionCreateMaterializedView: "create_materialized_view",
}

func getDDLRequestSource(jobType model.ActionType) string {
	if tp, ok := DDLBackfillers[jobType]; ok {
		return kv.InternalTxnBackfillDDLPrefix + tp
	}
	return kv.InternalTxnDDL
}

func (w *ReorgContext) setDDLLabelForDiagnosis(jobType model.ActionType) {
	if w.tp != "" {
		return
	}
	w.tp = getDDLRequestSource(jobType)
	w.ddlJobCtx = kv.WithInternalSourceAndTaskType(w.ddlJobCtx, w.ddlJobSourceType(), kvutil.ExplicitTypeDDL)
}

func (w *worker) handleJobDone(jobCtx *jobContext, job *model.Job) error {
	start := time.Now()
	defer func() {
		metrics.DDLHandleJobDoneOpHist.Observe(time.Since(start).Seconds())
	}()
	if err := w.checkBeforeCommit(); err != nil {
		return err
	}
	if job.Type == model.ActionAlterResourceGroup && job.IsCancelled() {
		// Keep the cancelled job durable until PD agrees with the persisted
		// metadata, even if compensation failed or the owner changed.
		failpoint.InjectCall("beforeReconcileCancelledResourceGroupAlter", job)
		if err := reconcileCancelledResourceGroupAlter(jobCtx, job); err != nil {
			w.sess.Rollback()
			// This completion path bypasses the normal job-step retry delay.
			// Release the transaction before waiting, and stop promptly on owner loss.
			select {
			case <-time.After(GetWaitTimeWhenErrorOccurred()):
			case <-w.workCtx.Done():
			}
			return err
		}
	}

	err := w.finishDDLJob(jobCtx, job)
	if err != nil {
		w.sess.Rollback()
		return err
	}

	err = w.sess.Commit(w.workCtx)
	if err != nil {
		return err
	}
	if kerneltype.IsNextGen() && job.IsSynced() && job.RU > 0 {
		metrics.RUV2Total.Add(job.RU)
		metrics.RUV2BySQLTypeDDL.Add(job.RU)
		metrics.RUV2ByEngineTiKV.Add(job.RU)
		w.reportJobRUConsumption(job)
	}
	cleanupDDLReorgHandles(job, w.sess)
	jobCtx.notifyDone()
	return nil
}

func (w *worker) reportJobRUConsumption(job *model.Job) {
	if job.RU <= 0 {
		return
	}
	dctx := w.sess.GetDistSQLCtx()
	if dctx == nil || dctx.RUConsumptionReporter == nil {
		return
	}
	resourceGroupName := dctx.ResourceGroupName
	if job.ReorgMeta != nil && len(job.ReorgMeta.ResourceGroupName) > 0 {
		resourceGroupName = job.ReorgMeta.ResourceGroupName
	}
	if len(resourceGroupName) == 0 {
		return
	}
	// Reorganization jobs persist the submitter's resource group. General DDL
	// jobs do not, so continue to fall back to the internal worker session's group.
	// DDL RU is derived from transaction KV bytes, so attribute it to TiKV.
	dctx.RUConsumptionReporter.ReportRUV2Consumption(resourceGroupName, job.RU, 0, 0)
}

func (w *worker) prepareTxn(job *model.Job) (kv.Transaction, error) {
	err := w.sess.Begin(w.workCtx)
	if err != nil {
		return nil, err
	}
	failpoint.Inject("mockRunJobTime", func(val failpoint.Value) {
		if val.(bool) {
			time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond) // #nosec G404
		}
	})
	txn, err := w.sess.Txn()
	if err != nil {
		w.sess.Rollback()
		return txn, err
	}
	// Only general DDLs are allowed to be executed when TiKV is disk full.
	if w.tp != generalWorker && job.IsRunning() {
		txn.SetDiskFullOpt(kvrpcpb.DiskFullOpt_NotAllowedOnFull)
	}
	w.attachTopProfilingInfo(job.ID, job.Query)
	w.setDDLSourceForDiagnosis(job.ID, job.Type)
	jobContext := w.jobContext(job.ID, job.ReorgMeta)
	if tagger := w.getResourceGroupTaggerForTopSQL(job.ID); tagger != nil {
		txn.SetOption(kv.ResourceGroupTagger, tagger)
	}
	txn.SetOption(kv.ResourceGroupName, jobContext.resourceGroupName)
	// set request source type to DDL type
	txn.SetOption(kv.RequestSourceType, jobContext.ddlJobSourceType())
	return txn, err
}

func (w *worker) accountJobRU(job *model.Job) error {
	if !kerneltype.IsNextGen() {
		return nil
	}
	// The reorganization work itself is accounted separately from this
	// DDL-transaction sample: distributed add-index charges the ingest KV size,
	// while transactional backfill workers charge their committed transaction
	// bytes. Reorganization paths without either hook still only account the DDL
	// transaction below.
	txn, err := w.sess.Txn()
	if err != nil {
		return errors.Trace(err)
	}
	// The DDL job-table update happens after this sample, and the history-table
	// writes happen in the final transaction. These internal writes are excluded.
	job.RU += float64(txn.Size()) * currentDDLRUWeights().TxnKVBytes
	return nil
}

// snapshotJobStepState saves metadata progress that must match the transaction.
// restoreKV leaves sub-job cancellation decisions intact. restoreAll also
// restores completion and sub-job progress so the step can be retried.
func snapshotJobStepState(job *model.Job) (restoreAll func(error), restoreKV func()) {
	state := job.State
	schemaState := job.SchemaState
	binlogInfo := job.BinlogInfo
	if binlogInfo != nil {
		saved := *binlogInfo
		binlogInfo = &saved
	}
	resumeReason := job.ResumeReason
	var subJobs []*model.SubJob
	if job.MultiSchemaInfo != nil {
		subJobs = make([]*model.SubJob, len(job.MultiSchemaInfo.SubJobs))
		for i, sub := range job.MultiSchemaInfo.SubJobs {
			subJobs[i] = sub.Clone()
		}
	}
	restoreKV = func() {
		// ALTER SCHEMA READ ONLY records the attempted change in its schema
		// state so cancellation can run the rollback even after a failed step.
		if job.Type != model.ActionModifySchemaReadOnly {
			job.SchemaState = schemaState
		}
		job.BinlogInfo = binlogInfo
		job.ResumeReason = resumeReason
		job.LastSchemaVersion = 0
	}
	restoreAll = func(runJobErr error) {
		restoreKV()
		if state == model.JobStateRunning && job.IsDone() {
			job.State = state
		}
		if job.MultiSchemaInfo != nil {
			if meta.ErrDDLReorgElementNotExist.Equal(runJobErr) {
				// Keep the recovery reset from getReorgInfo so the next step
				// recreates the missing handle.
				for i, sub := range job.MultiSchemaInfo.SubJobs {
					if subJobs[i].SnapshotVer != 0 && sub.SnapshotVer == 0 {
						subJobs[i].SnapshotVer = 0
					}
				}
			}
			job.MultiSchemaInfo.SubJobs = subJobs
		}
	}
	return restoreAll, restoreKV
}

// transitOneJobStep runs one step of the DDL job and persist the new job
// information.
//
// The first return value is the schema version after running the job. If it's
// non-zero, caller should wait for other nodes to catch up.
func (w *worker) transitOneJobStep(
	jobCtx *jobContext,
	jobW *model.JobW,
) (int64, error) {
	jobCtx.mustRollbackTxnOnError = false
	w.maskingPolicyTxn = false
	failpoint.InjectCall("beforeTransitOneJobStep", jobW)
	r := tracing.StartRegion(jobCtx.ctx, "ddlWorker.transitOneJobStep")
	defer r.End()

	job := jobW.Job
	jobCtx.rollbackResourceGroupAlter = nil
	commitStarted := false
	defer func() {
		if !commitStarted {
			jobCtx.compensateResourceGroupAlter()
		}
	}()
	txn, err := w.prepareTxn(job)
	if err != nil {
		return 0, err
	}
	jobCtx.metaMut = meta.NewMutator(txn)

	// we are using optimistic txn in nearly all DDL related transactions, if
	// time range of another concurrent job updates, such as 'cancel/pause' job
	// or on owner change, overlap with us, we will report 'write conflict', but
	// if they don't overlap, we query and check inside our txn to detect the conflict.
	if err = w.checkJobMetaUnchanged(jobCtx, jobW); err != nil {
		// TODO maybe we can unify where to rollback, they are scatting around.
		w.sess.Rollback()
		return 0, err
	}

	if job.IsDone() || job.IsRollbackDone() || job.IsCancelled() {
		if job.IsDone() {
			if err := w.checkBeforeCommit(); err != nil {
				return 0, err
			}
			switch job.Type {
			case model.ActionMViewRefreshOutOfPlaceCutover:
				w.cleanupMViewOutOfPlaceCutoverAfterCommit(jobCtx, job)
			case model.ActionAlterTableAffinity:
				cleanupAlterTableAffinityGroupsAfterCommit(jobCtx, job)
			}
			cleanupRetiredAffinityGroupsForMixedCluster(jobCtx, job)
			job.State = model.JobStateSynced
		}
		// Inject the failpoint to prevent the progress of index creation.
		failpoint.Inject("create-index-stuck-before-ddlhistory", func(v failpoint.Value) {
			if sigFile, ok := v.(string); ok && job.Type == model.ActionAddIndex {
				for {
					time.Sleep(1 * time.Second)
					if _, err := os.Stat(sigFile); err != nil {
						if os.IsNotExist(err) {
							continue
						}
						failpoint.Return(0, errors.Trace(err))
					}
					break
				}
			}
		})
		return 0, w.handleJobDone(jobCtx, job)
	}
	failpoint.InjectCall("beforeRunOneJobStep", job)

	start := time.Now()
	defer func() {
		metrics.DDLTransitOneStepOpHist.Observe(time.Since(start).Seconds())
	}()
	// If running job meets error, we will save this error in job Error and retry
	// later if the job is not cancelled.
	restoreStorageClassTransitionStep := checkpointStorageClassTransitionStep(w.sess, txn, job)
	jobCtx.pendingReorgRU = 0
	defer func() {
		jobCtx.pendingReorgRU = 0
	}()
	restoreAll, restoreKV := snapshotJobStepState(job)
	wasRollingback := job.IsRollingback()
	schemaVer, updateRawArgs, runJobErr := w.runOneJobStep(jobCtx, job)
	if restoreStorageClassTransitionStep != nil {
		var stagingErr *storageClassTransitionStagingError
		if goerrors.As(runJobErr, &stagingErr) {
			// History SQL can release earlier TableInfo and history writes from
			// the statement buffer, so Reset alone cannot discard this step.
			restoreStorageClassTransitionStep()
			schemaVer = 0
			// Preserve the saved raw arguments, not decoded args mutated by a
			// sub-job whose metadata changes were just rolled back.
			updateRawArgs = false
		}
	}

	failpoint.InjectCall("afterRunOneJobStep", job)

	if err = w.checkBeforeCommit(); err != nil {
		jobCtx.unlockSchemaVersion(jobCtx, job.ID)
		return 0, err
	}

	policyStepFailed := w.maskingPolicyTxn && (runJobErr != nil || job.IsCancelled() || job.IsCancelling() || job.IsRollingback() && !wasRollingback)
	if policyStepFailed {
		jobCtx.mustRollbackTxnOnError = true
	}
	// countForError consumes errors for cancelled jobs, so cancellation must
	// also trigger a full rollback when internal SQL has flushed step writes.
	if runJobErr != nil || job.IsCancelled() || policyStepFailed {
		if jobCtx.mustRollbackTxnOnError {
			// Discard all mutations from this job step, including related-table
			// updates and ones made while the job is already rolling back.
			jobCtx.compensateResourceGroupAlter()
			w.sess.Rollback()
			schemaVer = 0
			if job.IsCancelled() || job.IsRollingback() || job.IsRollbackDone() {
				// Preserve the sub-job states selected for cancellation or rollback.
				restoreKV()
			} else {
				restoreAll(runJobErr)
				updateRawArgs = false
			}
			failpoint.InjectCall("afterRollbackTxnForMustRollbackTxnOnError", job)
			txn, txnErr := w.prepareTxn(job)
			if txnErr != nil {
				jobCtx.unlockSchemaVersion(jobCtx, job.ID)
				return 0, txnErr
			}
			// Rollback ends the transaction checked above. Recheck in the new
			// transaction so it does not overwrite a concurrent job update.
			if txnErr = w.checkJobMetaUnchanged(jobCtx, jobW); txnErr != nil {
				w.sess.Rollback()
				jobCtx.unlockSchemaVersion(jobCtx, job.ID)
				return 0, txnErr
			}
			jobCtx.metaMut = meta.NewMutator(txn)
		} else if !job.IsRollingback() && !job.IsRollbackDone() {
			// If the running job meets an error and the job state is rolling back,
			// the rollback path may have intentionally updated table info and the
			// schema version. Keep those mutations unless the error explicitly
			// requires the whole transaction to be rolled back.
			jobCtx.compensateResourceGroupAlter()
			w.sess.Reset()
			if !job.IsCancelled() {
				restoreAll(runJobErr)
				updateRawArgs = false
			}
			// If error happens after updateSchemaVersion(), then the schemaVer is updated.
			// Result in the retry duration is up to 2 * lease.
			schemaVer = 0
		}
	}

	if job.IsCancelled() {
		defer jobCtx.unlockSchemaVersion(jobCtx, job.ID)
		// Delete PD groups before the cancellation commits. If the commit fails,
		// the job runs again and repeats this idempotent cleanup.
		deleteAffinityGroupsOfCancelledJob(jobCtx, job)
		return 0, w.handleJobDone(jobCtx, job)
	}

	err = w.registerMDLInfo(job, schemaVer)
	if err != nil {
		w.sess.Rollback()
		jobCtx.unlockSchemaVersion(jobCtx, job.ID)
		return 0, err
	}
	if err = w.accountJobRU(job); err != nil {
		w.sess.Rollback()
		jobCtx.unlockSchemaVersion(jobCtx, job.ID)
		return 0, err
	}
	var rawArgsBeforeUpdate []byte
	if job.Type == model.ActionTruncateTable || job.Type == model.ActionTruncateTablePartition {
		rawArgsBeforeUpdate = job.RawArgs
	}
	err = w.updateDDLJob(jobCtx, job, updateRawArgs)
	failpoint.InjectCall("afterUpdateJobToTable", job, &err)
	if err != nil {
		jobCtx.compensateResourceGroupAlter()
	}
	if err = w.handleUpdateJobError(jobCtx, job, rawArgsBeforeUpdate, err); err != nil {
		w.sess.Rollback()
		jobCtx.unlockSchemaVersion(jobCtx, job.ID)
		return 0, err
	}
	// reset the SQL digest to make topsql work right.
	w.sess.GetSessionVars().StmtCtx.ResetSQLDigest(job.Query)
	commitStarted = true
	err = w.sess.Commit(w.workCtx)
	jobCtx.unlockSchemaVersion(jobCtx, job.ID)
	if err != nil {
		// A retryable commit error guarantees that this transaction was not
		// committed, so it is safe to restore the external PD state. For an
		// undetermined commit result, compensating could instead undo metadata
		// that was committed successfully.
		if kv.IsTxnRetryableError(err) {
			jobCtx.compensateResourceGroupAlter()
		} else {
			jobCtx.rollbackResourceGroupAlter = nil
		}
		return 0, err
	}
	jobCtx.rollbackResourceGroupAlter = nil
	jobCtx.addUnSynced(job.ID)

	// If error is non-retryable, we can ignore the sleep unless the job is in a
	// non-rollbackable state and must keep retrying to roll forward.
	retryableErr := runJobErr != nil && isRetryableJobError(runJobErr, job.ErrorCount)
	if retryableErr {
		metrics.RetryableErrorCount.WithLabelValues(runJobErr.Error()).Inc()
	}
	if retryableErr || (runJobErr != nil && job.State == model.JobStateRunning && !job.IsRollbackable()) {
		jobCtx.logger.Info("run DDL job failed, sleeps a while then retries it.",
			zap.Duration("waitTime", GetWaitTimeWhenErrorOccurred()), zap.Error(runJobErr))
		// wait a while to retry again. If we don't wait here, DDL will retry this job immediately,
		// which may act like a deadlock.
		select {
		case <-time.After(GetWaitTimeWhenErrorOccurred()):
		case <-w.workCtx.Done():
		}
	}

	return schemaVer, nil
}

func (w *worker) checkJobMetaUnchanged(jobCtx *jobContext, jobW *model.JobW) error {
	currBytes, err := jobCtx.sysTblMgr.GetJobBytesByIDWithSe(jobCtx.ctx, w.sess, jobW.Job.ID)
	if err != nil {
		return err
	}
	if !bytes.Equal(currBytes, jobW.Bytes) {
		return errors.New("job meta changed by others")
	}
	return nil
}

func (w *worker) checkBeforeCommit() error {
	if !w.ddlCtx.isOwner() {
		// Since this TiDB instance is not a DDL owner anymore,
		// it should not commit any transaction.
		w.sess.Rollback()
		return dbterror.ErrNotOwner
	}

	if err := w.workCtx.Err(); err != nil {
		// The worker context is canceled, it should not commit any transaction.
		return err
	}
	return nil
}

func (w *ReorgContext) getResourceGroupTaggerForTopSQL() *kv.ResourceGroupTagBuilder {
	if !topsqlstate.TopSQLEnabled() || w.cacheDigest == nil {
		return nil
	}

	digest := w.cacheDigest
	return kv.NewResourceGroupTagBuilder(keyspace.GetKeyspaceNameBytesBySettings()).SetSQLDigest(digest)
}

func (w *ReorgContext) ddlJobSourceType() string {
	return w.tp
}

func chooseLeaseTime(t, maxv time.Duration) time.Duration {
	if t == 0 || t > maxv {
		return maxv
	}
	return t
}

// countForPanic records the error count for DDL job.
func (w *worker) countForPanic(jobCtx *jobContext, job *model.Job) {
	// If run DDL job panic, just cancel the DDL jobs.
	if job.State == model.JobStateRollingback {
		job.State = model.JobStateCancelled
	} else {
		job.State = model.JobStateCancelling
	}
	job.ErrorCount++

	logger := jobCtx.logger
	// Load global DDL variables.
	if err1 := w.loadGlobalVars(vardef.TiDBDDLErrorCountLimit); err1 != nil {
		logger.Error("load DDL global variable failed", zap.Error(err1))
	}
	errorCount := vardef.GetDDLErrorCountLimit()

	if job.ErrorCount > errorCount {
		msg := fmt.Sprintf("panic in handling DDL logic and error count beyond the limitation %d, cancelled", errorCount)
		logger.Warn(msg)
		job.Error = toTError(errors.New(msg))
		job.State = model.JobStateCancelled
	}
}

// countForError records the error count for DDL job.
func (w *worker) countForError(jobCtx *jobContext, job *model.Job, err error) error {
	job.Error = toTError(err)
	// Refresh lock contention is an expected wait for an already-started
	// MLog ADD COLUMN, including its multi-schema parent.
	if isMLogAddColumnRefreshLockWait(job, err) {
		return err
	}
	job.ErrorCount++

	logger := jobCtx.logger
	// If job is cancelled, we shouldn't return an error and shouldn't load DDL variables.
	if job.State == model.JobStateCancelled {
		logger.Info("DDL job is cancelled normally", zap.Error(err))
		return nil
	}
	logger.Warn("run DDL job error", zap.Error(err))

	// Load global DDL variables.
	if err1 := w.loadGlobalVars(vardef.TiDBDDLErrorCountLimit); err1 != nil {
		logger.Error("load DDL global variable failed", zap.Error(err1))
	}
	// Check error limit to avoid falling into an infinite loop.
	if job.ErrorCount > vardef.GetDDLErrorCountLimit() && job.State == model.JobStateRunning && job.IsRollbackable() {
		logger.Warn("DDL job error count exceed the limit, cancelling it now", zap.Int64("errorCountLimit", vardef.GetDDLErrorCountLimit()))
		job.State = model.JobStateCancelling
	}
	return err
}

func (*worker) processJobPausingRequest(jobCtx *jobContext, job *model.Job) (isRunnable bool, err error) {
	if job.IsPaused() {
		jobCtx.logger.Debug("paused DDL job ", zap.String("job", job.String()))
		return false, err
	}
	if job.IsPausing() {
		jobCtx.logger.Debug("pausing DDL job ", zap.String("job", job.String()))
		job.State = model.JobStatePaused
		return false, dbterror.ErrPausedDDLJob.GenWithStackByArgs(job.ID)
	}
	return true, nil
}

// runOneJobStep runs a DDL job *step*. It returns the current schema version in
// this transaction, if the given job.Args has changed, and the error. It will be
// called in two cases: Normally, it will be called by transitOneJobStep and
// `sysTblMgr` is not nil. Additionally, for multi-schema change DDL, each
// sub-job will call this function in onMultiSchemaChange with nil `sysTblMgr`.
//
// The *step* is defined as the following reasons:
//
// - TiDB uses "Asynchronous Schema Change in F1", one job may have multiple
// *steps* each for a schema state change such as 'delete only' -> 'write only'.
// Combined with caller transitOneJobStepAndWaitSync waiting for other nodes to
// catch up with the returned schema version, we can make sure the cluster will
// only have two adjacent schema state for a DDL object.
//
// - Some types of DDL jobs has defined its own *step*s other than F1 paper.
// These *step*s may not be schema state change, and their purposes are various.
// For example, onLockTables updates the lock state of one table every *step*.
//
// - To provide linearizability we have added extra job state change *step*. For
// example, if job becomes JobStateDone in runOneJobStep, we cannot return to
// user that the job is finished because other nodes in cluster may not be
// synchronized. So JobStateSynced *step* is added to make sure there is
// updateGlobalVersionAndWaitSynced to wait for all nodes to catch up JobStateDone.
func (w *worker) runOneJobStep(
	jobCtx *jobContext,
	job *model.Job,
) (ver int64, updateRawArgs bool, err error) {
	defer tidbutil.Recover(metrics.LabelDDLWorker, fmt.Sprintf("%s runOneJobStep", w),
		func() {
			w.countForPanic(jobCtx, job)
		}, false)

	r := tracing.StartRegion(jobCtx.ctx, "ddlWorker.runOneJobStep")
	defer r.End()

	// Mock for run ddl job panic.
	failpoint.Inject("mockPanicInRunDDLJob", func(failpoint.Value) {})

	failpoint.InjectCall("onRunOneJobStep")
	if job.Type != model.ActionMultiSchemaChange {
		jobCtx.logger.Info("run one job step", zap.String("job", job.String()))
		failpoint.InjectCall("onRunOneJobStep")
	}
	timeStart := time.Now()
	if job.RealStartTS == 0 {
		job.RealStartTS = jobCtx.metaMut.StartTS
	}
	defer func() {
		metrics.DDLWorkerHistogram.WithLabelValues(metrics.DDLRunOneStep, job.Type.String(), metrics.RetLabel(err)).Observe(time.Since(timeStart).Seconds())
	}()

	if job.IsCancelling() {
		jobCtx.logger.Debug("cancel DDL job", zap.String("job", job.String()))
		ver, err = convertJob2RollbackJob(w, jobCtx, job)
		// if job is converted to rollback job, the job.Args may be changed for the
		// rollback logic, so we let caller persist the new arguments.
		updateRawArgs = job.IsRollingback()
		return
	}

	isRunnable, err := w.processJobPausingRequest(jobCtx, job)
	if !isRunnable {
		return ver, false, err
	}

	// It would be better to do the positive check, but no idea to list all valid states here now.
	if job.IsRollingback() {
		if jobCtx.stepCtx != nil && jobCtx.stepCtx.Err() == nil {
			// If the job switched to rolling back immediately after a reorg step
			// timed out, the step context may still be active and hold reorg
			// resources (workers, tickers, goroutines). Clean the step context
			// explicitly to release those resources and avoid leaks before we
			// continue rollback processing.
			jobCtx.cleanStepCtx(dbterror.ErrCancelledDDLJob)
		}
		// when rolling back, we use worker context to process.
		jobCtx.stepCtx = w.workCtx
	} else {
		job.State = model.JobStateRunning
		if job.CheckSchemaReadOnly {
			if err := checkSchemaReadOnlyBeforeJob(jobCtx, job); err != nil {
				if infoschema.ErrSchemaInReadOnlyMode.Equal(err) {
					job.State = model.JobStateCancelled
				}
				return ver, false, w.countForError(jobCtx, job, err)
			}
			job.CheckSchemaReadOnly = false
		}
		if jobCtx.shouldPollDDLJob() {
			failpoint.InjectCall("beforePollDDLJob")
			stopCheckingJobCancelled := make(chan struct{})
			defer close(stopCheckingJobCancelled)

			jobCtx.initStepCtx()
			defer jobCtx.cleanStepCtx(context.Canceled)
			w.wg.Run(func() {
				ticker := time.NewTicker(2 * time.Second)
				defer ticker.Stop()

				for {
					select {
					case <-stopCheckingJobCancelled:
						return
					case <-ticker.C:
						failpoint.InjectCall("checkJobCancelled", job)
						latestJob, err := jobCtx.sysTblMgr.GetJobByID(w.workCtx, job.ID)
						if goerrors.Is(err, systable.ErrNotFound) {
							logutil.DDLLogger().Info(
								"job not found, might already finished",
								zap.Int64("job_id", job.ID))
							return
						}
						if err != nil {
							logutil.DDLLogger().Error(
								"get job failed, will retry later",
								zap.Int64("job_id", job.ID), zap.Error(err))
							continue
						}
						switch latestJob.State {
						case model.JobStateCancelling, model.JobStateCancelled:
							logutil.DDLLogger().Info("job is cancelled",
								zap.Int64("job_id", job.ID),
								zap.Stringer("state", latestJob.State))
							jobCtx.stepCtxCancel(dbterror.ErrCancelledDDLJob)
							return
						case model.JobStatePausing, model.JobStatePaused:
							logutil.DDLLogger().Info("job is paused",
								zap.Int64("job_id", job.ID),
								zap.Stringer("state", latestJob.State))
							jobCtx.stepCtxCancel(dbterror.ErrPausedDDLJob.FastGenByArgs(job.ID))
							return
						case model.JobStateDone, model.JobStateSynced:
							return
						}
					}
				}
			})
		}
	}
	// When upgrading from a version where the ReorgMeta fields did not exist in the DDL job information,
	// the unmarshalled job will have a nil value for the ReorgMeta field.
	if (w.tp == addIdxWorker || w.tp == backgroundWorker) && job.ReorgMeta == nil {
		job.ReorgMeta = &model.DDLReorgMeta{}
	}

	prevState := job.State

	if traceevent.IsEnabled(tracing.DDLJob) {
		traceevent.TraceEvent(jobCtx.ctx, tracing.DDLJob, "runDDLJob callback", zap.String("ActionType", job.Type.String()))
	}
	// For every type, `schema/table` modification and `job` modification are conducted
	// in the one kv transaction. The `schema/table` modification can be always discarded
	// by kv reset when meets an unhandled error, but the `job` modification can't.
	// So make sure job state and args change is after all other checks or make sure these
	// change has no effect when retrying it.
	switch job.Type {
	case model.ActionCreateSchema:
		ver, err = onCreateSchema(jobCtx, job)
	case model.ActionModifySchemaCharsetAndCollate:
		ver, err = onModifySchemaCharsetAndCollate(jobCtx, job)
	case model.ActionDropSchema:
		ver, err = w.onDropSchema(jobCtx, job)
	case model.ActionRecoverSchema:
		ver, err = w.onRecoverSchema(jobCtx, job)
	case model.ActionModifySchemaDefaultPlacement:
		ver, err = onModifySchemaDefaultPlacement(jobCtx, job)
	case model.ActionCreateTable:
		ver, err = w.onCreateTable(jobCtx, job)
	case model.ActionCreateMaterializedViewShadow:
		ver, err = w.onCreateMaterializedViewShadow(jobCtx, job)
	case model.ActionCreateMaterializedViewLog:
		ver, err = w.onCreateMaterializedViewLog(jobCtx, job)
	case model.ActionCreateMaterializedView:
		ver, err = w.onCreateMaterializedView(jobCtx, job)
	case model.ActionCreateTables:
		ver, err = w.onCreateTables(jobCtx, job)
	case model.ActionRepairTable:
		ver, err = onRepairTable(jobCtx, job)
	case model.ActionCreateView:
		ver, err = onCreateView(jobCtx, job)
	case model.ActionDropTable, model.ActionDropView, model.ActionDropSequence,
		model.ActionDropMaterializedView, model.ActionDropMaterializedViewLog,
		model.ActionDropMaterializedViewShadow:
		ver, err = w.onDropTableOrView(jobCtx, job)
	case model.ActionDropTablePartition:
		ver, err = w.onDropTablePartition(jobCtx, job)
	case model.ActionTruncateTablePartition:
		ver, err = w.onTruncateTablePartition(jobCtx, job)
	case model.ActionExchangeTablePartition:
		ver, err = w.onExchangeTablePartition(jobCtx, job)
	case model.ActionAddColumn:
		ver, err = w.onAddColumn(jobCtx, job)
	case model.ActionDropColumn:
		ver, err = w.onDropColumn(jobCtx, job)
	case model.ActionModifyColumn:
		ver, err = w.onModifyColumn(jobCtx, job)
	case model.ActionSetDefaultValue:
		ver, err = onSetDefaultValue(jobCtx, job)
	case model.ActionAddIndex:
		ver, err = w.onCreateIndex(jobCtx, job, false)
	case model.ActionAddPrimaryKey:
		ver, err = w.onCreateIndex(jobCtx, job, true)
	case model.ActionAddColumnarIndex:
		ver, err = w.onCreateColumnarIndex(jobCtx, job)
	case model.ActionDropIndex, model.ActionDropPrimaryKey:
		ver, err = onDropIndex(w.sess.Session(), jobCtx, job)
	case model.ActionRenameIndex:
		ver, err = onRenameIndex(jobCtx, job)
	case model.ActionAddForeignKey:
		ver, err = w.onCreateForeignKey(jobCtx, job)
	case model.ActionDropForeignKey:
		ver, err = onDropForeignKey(jobCtx, job)
	case model.ActionTruncateTable:
		ver, err = w.onTruncateTable(jobCtx, job)
	case model.ActionRebaseAutoID:
		ver, err = onRebaseAutoIncrementIDType(jobCtx, job)
	case model.ActionRebaseAutoRandomBase:
		ver, err = onRebaseAutoRandomType(jobCtx, job)
	case model.ActionRenameTable:
		ver, err = w.onRenameTable(jobCtx, job)
	case model.ActionShardRowID:
		ver, err = w.onShardRowID(jobCtx, job)
	case model.ActionModifyTableComment:
		ver, err = onModifyTableComment(jobCtx, job)
	case model.ActionAlterMaterializedViewRefresh:
		ver, err = onAlterMaterializedViewRefresh(jobCtx, job, w.sess)
	case model.ActionAlterMaterializedViewAttributes:
		ver, err = onAlterMaterializedViewAttributes(jobCtx, job, w.sess)
	case model.ActionAlterMaterializedViewLogPurge:
		ver, err = onAlterMaterializedViewLogPurge(jobCtx, job, w.sess)
	case model.ActionMViewRefreshOutOfPlaceCutover:
		ver, err = w.onRefreshMaterializedViewCompleteOutOfPlaceCutover(jobCtx, job)
	case model.ActionModifyTableAutoIDCache:
		ver, err = onModifyTableAutoIDCache(jobCtx, job)
	case model.ActionAddTablePartition:
		ver, err = w.onAddTablePartition(jobCtx, job)
	case model.ActionModifyTableCharsetAndCollate:
		ver, err = onModifyTableCharsetAndCollate(jobCtx, job)
	case model.ActionRecoverTable:
		ver, err = w.onRecoverTable(jobCtx, job)
	case model.ActionLockTable:
		ver, err = onLockTables(jobCtx, job)
	case model.ActionUnlockTable:
		ver, err = onUnlockTables(jobCtx, job)
	case model.ActionAlterTableMode:
		ver, err = onAlterTableMode(jobCtx, job)
	case model.ActionSetTiFlashReplica:
		ver, err = w.onSetTableFlashReplica(jobCtx, job)
	case model.ActionUpdateTiFlashReplicaStatus:
		ver, err = onUpdateTiFlashReplicaStatus(jobCtx, job)
	case model.ActionCreateSequence:
		ver, err = onCreateSequence(jobCtx, job)
	case model.ActionAlterIndexVisibility:
		ver, err = onAlterIndexVisibility(w.sess.Session(), jobCtx, job)
	case model.ActionAlterSequence:
		ver, err = onAlterSequence(jobCtx, job)
	case model.ActionRenameTables:
		ver, err = w.onRenameTables(jobCtx, job)
	case model.ActionAlterTableAttributes:
		ver, err = onAlterTableAttributes(jobCtx, job)
	case model.ActionAlterTablePartitionAttributes:
		ver, err = onAlterTablePartitionAttributes(jobCtx, job)
	case model.ActionCreateMaskingPolicy:
		ver, err = w.onCreateMaskingPolicy(jobCtx, job)
	case model.ActionAlterMaskingPolicy:
		ver, err = w.onAlterMaskingPolicy(jobCtx, job)
	case model.ActionDropMaskingPolicy:
		ver, err = w.onDropMaskingPolicy(jobCtx, job)
	case model.ActionCreatePlacementPolicy:
		ver, err = onCreatePlacementPolicy(jobCtx, job)
	case model.ActionDropPlacementPolicy:
		ver, err = onDropPlacementPolicy(jobCtx, job)
	case model.ActionAlterPlacementPolicy:
		ver, err = onAlterPlacementPolicy(jobCtx, job)
	case model.ActionAlterTablePartitionPlacement:
		ver, err = onAlterTablePartitionPlacement(jobCtx, job)
	case model.ActionAlterTablePlacement:
		ver, err = onAlterTablePlacement(jobCtx, job)
	case model.ActionCreateResourceGroup:
		ver, err = onCreateResourceGroup(jobCtx, job)
	case model.ActionAlterResourceGroup:
		ver, err = onAlterResourceGroup(jobCtx, job)
	case model.ActionDropResourceGroup:
		ver, err = onDropResourceGroup(jobCtx, job)
	case model.ActionAlterCacheTable:
		ver, err = onAlterCacheTable(jobCtx, job)
	case model.ActionAlterNoCacheTable:
		ver, err = onAlterNoCacheTable(jobCtx, job)
	case model.ActionFlashbackCluster:
		ver, err = w.onFlashbackCluster(jobCtx, job)
	case model.ActionMultiSchemaChange:
		ver, err = onMultiSchemaChange(w, jobCtx, job)
	case model.ActionReorganizePartition, model.ActionRemovePartitioning,
		model.ActionAlterTablePartitioning:
		ver, err = w.onReorganizePartition(jobCtx, job)
	case model.ActionAlterTTLInfo:
		ver, err = onTTLInfoChange(jobCtx, job)
	case model.ActionAlterTTLRemove:
		ver, err = onTTLInfoRemove(jobCtx, job)
	case model.ActionAddCheckConstraint:
		ver, err = w.onAddCheckConstraint(jobCtx, job)
	case model.ActionDropCheckConstraint:
		ver, err = onDropCheckConstraint(jobCtx, job)
	case model.ActionAlterCheckConstraint:
		ver, err = w.onAlterCheckConstraint(jobCtx, job)
	case model.ActionModifyEngineAttribute:
		ver, err = w.onModifyTableEngineAttribute(jobCtx, job)
	case model.ActionRefreshMeta:
		ver, err = onRefreshMeta(jobCtx, job)
	case model.ActionAlterTableAffinity:
		ver, err = onAlterTableAffinity(jobCtx, job)
	case model.ActionAlterTableAffinityPolicy:
		ver, err = onAlterTableAffinityPolicy(jobCtx, job)
	case model.ActionAlterTableSetRegionSplitPolicy:
		ver, err = w.onAlterTableSetRegionSplitPolicy(jobCtx, job)
	case model.ActionModifySchemaReadOnly:
		ver, err = w.onModifySchemaReadOnly(jobCtx, job)
	default:
		// Invalid job, cancel it.
		job.State = model.JobStateCancelled
		err = dbterror.ErrInvalidDDLJob.GenWithStack("invalid ddl job type: %v", job.Type)
	}
	job.LastSchemaVersion = ver

	// there are too many job types, instead let every job type output its own
	// updateRawArgs, we try to use these rules as a generalization:
	//
	// if job has no error, some arguments may be changed, there's no harm to update
	// it.
	updateRawArgs = err == nil
	// if job changed from running to rolling back, arguments may be changed
	if prevState == model.JobStateRunning && job.IsRollingback() {
		updateRawArgs = true
	}

	// Save errors in job if any, so that others can know errors happened.
	if err != nil {
		err = w.countForError(jobCtx, job, err)
	}
	return ver, updateRawArgs, err
}

// loadGlobalVars loads global variables from system table
// and store in vardef if possible.
func (w *worker) loadGlobalVars(varName ...string) error {
	// Get sessionctx from context resource pool.
	var ctx sessionctx.Context
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)
	return util.LoadGlobalVars(ctx, varName...)
}

func toTError(err error) *terror.Error {
	originErr := errors.Cause(err)
	tErr, ok := originErr.(*terror.Error)
	if ok {
		return tErr
	}

	// TODO: Add the error code.
	return dbterror.ClassDDL.Synthesize(terror.CodeUnknown, err.Error())
}

// updateGlobalVersionAndWaitSynced update global schema version to notify all TiDBs
// to reload info schema, and waits for all servers' schema or MDL synced.
func updateGlobalVersionAndWaitSynced(
	ctx context.Context,
	jobCtx *jobContext,
	latestSchemaVersion int64,
	job *model.Job,
) error {
	if !job.IsRunning() && !job.IsRollingback() && !job.IsDone() && !job.IsRollbackDone() {
		return nil
	}

	var err error

	if latestSchemaVersion == 0 {
		// If the DDL step is still in progress (e.g., during reorg timeout),
		// skip logging to avoid generating redundant entries.
		if jobCtx.stepCtx != nil {
			return nil
		}
		logutil.DDLLogger().Info("schema version doesn't change", zap.Int64("jobID", job.ID))
		return nil
	}

	err = jobCtx.schemaVerSyncer.OwnerUpdateGlobalVersion(ctx, latestSchemaVersion)
	if err != nil {
		logutil.DDLLogger().Info("update latest schema version failed", zap.Int64("ver", latestSchemaVersion), zap.Error(err))
		if vardef.IsMDLEnabled() {
			return err
		}
		if terror.ErrorEqual(err, context.DeadlineExceeded) {
			// If err is context.DeadlineExceeded, it means waitTime(2 * lease) is elapsed. So all the schemas are synced by ticker.
			// There is no need to use etcd to sync. The function returns directly.
			return nil
		}
	}

	return waitVersionSynced(ctx, jobCtx, job, latestSchemaVersion)
}

func buildPlacementAffects(oldIDs []int64, newIDs []int64) []*model.AffectedOption {
	if len(oldIDs) == 0 {
		return nil
	}

	affects := make([]*model.AffectedOption, len(oldIDs))
	for i := range oldIDs {
		affects[i] = &model.AffectedOption{
			OldTableID: oldIDs[i],
			TableID:    newIDs[i],
		}
	}
	return affects
}
