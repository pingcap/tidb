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

package ddl

import (
	"context"
	"encoding/hex"
	"encoding/json"
	goerrors "errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/ddl/schemaver"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/etcd"
	"github.com/pingcap/tidb/pkg/util/generic"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

var (
	dispatchLoopWaitingDuration = 1 * time.Second
	schedulerLoopRetryInterval  = time.Second
)

func init() {
	// In test the wait duration can be reduced to make test case run faster
	if intest.InTest {
		dispatchLoopWaitingDuration = 50 * time.Millisecond
	}
}

type jobType int

func (t jobType) String() string {
	switch t {
	case jobTypeGeneral:
		return "general"
	case jobTypeReorg:
		return "reorg"
	}
	return "unknown job type: " + strconv.Itoa(int(t))
}

const (
	jobTypeGeneral jobType = iota
	jobTypeReorg
)

type ownerListener struct {
	ddl          *ddl
	jobSubmitter *JobSubmitter
	ddlExecutor  *executor

	scheduler *jobScheduler
}

var _ owner.Listener = (*ownerListener)(nil)

func (l *ownerListener) OnBecomeOwner() {
	ctx, cancelFunc := context.WithCancelCause(l.ddl.ddlCtx.ctx)
	sysTblMgr := systable.NewManager(l.ddl.sessPool)
	l.scheduler = &jobScheduler{
		schCtx:                        ctx,
		cancel:                        cancelFunc,
		runningJobs:                   newRunningJobs(),
		sysTblMgr:                     sysTblMgr,
		schemaLoader:                  l.ddl.schemaLoader,
		minJobIDRefresher:             l.ddl.minJobIDRefresher,
		unSyncedTracker:               newUnSyncedJobTracker(),
		schemaVerMgr:                  newSchemaVersionManager(l.ddl.store),
		schemaVerSyncer:               l.ddl.schemaVerSyncer,
		eventPublishStore:             l.ddl.eventPublishStore,
		storageClassTransitionManager: l.ddl.storageClassTransitionManager,
		storageClassTransitionReadyCh: make(chan struct{}),
		affinityReconciler:            l.ddl.affinityReconciler,
		storageClassIntervalRecalculator: &storageClassIntervalRecalculator{
			infoCache: l.ddl.infoCache,
			executor:  l.ddlExecutor,
		},

		ddlCtx:         l.ddl.ddlCtx,
		ddlJobNotifyCh: l.jobSubmitter.ddlJobNotifyCh,
		sessPool:       l.ddl.sessPool,
		delRangeMgr:    l.ddl.delRangeMgr,

		ddlJobDoneChMap: l.ddlExecutor.ddlJobDoneChMap,
	}
	l.ddl.reorgCtx.setOwnerTS(time.Now().Unix())
	l.scheduler.start()
}

func (l *ownerListener) OnRetireOwner() {
	if l.scheduler == nil {
		return
	}
	l.scheduler.close()
}

// jobScheduler is used to schedule the DDL jobs, it's only run on the DDL owner.
type jobScheduler struct {
	// schCtx is valid only when this node is DDL owner. *ddlCtx already have context
	// named as "ctx", so we use "schCtx" here to avoid confusion.
	schCtx            context.Context
	cancel            context.CancelCauseFunc
	wg                tidbutil.WaitGroupWrapper
	runningJobs       *runningJobs
	sysTblMgr         systable.Manager
	schemaLoader      SchemaLoader
	minJobIDRefresher *systable.MinJobIDRefresher
	unSyncedTracker   *unSyncedJobTracker
	schemaVerMgr      *schemaVersionManager
	schemaVerSyncer   schemaver.Syncer
	eventPublishStore notifier.Store

	storageClassTransitionManager *storageClassTransitionManager
	storageClassTransitionReady   atomic.Bool
	storageClassTransitionReadyCh chan struct{}
	affinityReconciler            *affinityReconciler
	// storageClassIntervalRecalculator runs separately from the transition
	// poller so a slow round does not delay transition progress.
	storageClassIntervalRecalculator *storageClassIntervalRecalculator

	// those fields are created or initialized on start
	reorgWorkerPool      *workerPool
	generalDDLWorkerPool *workerPool
	// bgJobWorkerPool is only used in the next-gen kernel. NOTE: Need to check it is not nil before use.
	bgJobWorkerPool *workerPool
	seqAllocator    atomic.Uint64

	// those fields are shared with 'ddl' instance
	// TODO ddlCtx is too large for here, we should remove dependency on it.
	*ddlCtx
	ddlJobNotifyCh chan struct{}
	sessPool       *sess.Pool
	delRangeMgr    delRangeManager

	// shared with ddl executor and job submitter.
	ddlJobDoneChMap *generic.SyncMap[int64, chan struct{}]
}

func (s *jobScheduler) start() {
	workerFactory := func(tp workerType) func() (pools.Resource, error) {
		return func() (pools.Resource, error) {
			wk := newWorker(s.schCtx, tp, s.sessPool, s.delRangeMgr, s.ddlCtx)
			sessForJob, err := s.sessPool.Get()
			if err != nil {
				return nil, err
			}
			wk.seqAllocator = &s.seqAllocator
			wk.sess = sess.NewSession(sessForJob)
			metrics.DDLCounter.WithLabelValues(fmt.Sprintf("%s_%s", metrics.CreateDDL, wk.String())).Inc()
			return wk, nil
		}
	}
	// reorg worker count at least 1 at most 10.
	reorgCnt := min(max(runtime.GOMAXPROCS(0)/4, 1), reorgWorkerCnt)
	s.reorgWorkerPool = newDDLWorkerPool(pools.NewResourcePool(workerFactory(addIdxWorker), reorgCnt, vardef.MaxDDLReorgTaskConcurrency, 0), jobTypeReorg)
	s.generalDDLWorkerPool = newDDLWorkerPool(pools.NewResourcePool(workerFactory(generalWorker), generalWorkerCnt, generalWorkerCnt, 0), jobTypeGeneral)
	if kerneltype.IsNextGen() {
		s.bgJobWorkerPool = newDDLWorkerPool(pools.NewResourcePool(workerFactory(backgroundWorker), 20, 20, 0), jobTypeReorg)
	}
	s.wg.RunWithLog(s.scheduleLoop)
	s.wg.RunWithLog(func() {
		s.schemaVerSyncer.SyncJobSchemaVerLoop(s.schCtx)
	})
	if kerneltype.IsNextGen() && s.storageClassTransitionManager != nil {
		s.wg.RunWithLog(func() {
			select {
			case <-s.storageClassTransitionReadyCh:
				s.storageClassTransitionManager.run(s.schCtx, s.sessPool)
			case <-s.schCtx.Done():
			}
		})
	}
	s.wg.RunWithLog(func() {
		s.affinityReconciler.run(s.schCtx, s.sessPool)
	})
	// Unlike the transition poller, recalculation only submits DDL jobs, so it
	// runs in both kernels; the jobs stage TiKV transitions only in next-gen.
	if s.storageClassIntervalRecalculator != nil {
		s.wg.RunWithLog(func() {
			select {
			case <-s.storageClassTransitionReadyCh:
				s.storageClassIntervalRecalculator.run(s.schCtx)
			case <-s.schCtx.Done():
			}
		})
	}
}

func (s *jobScheduler) close() {
	s.cancel(dbterror.ErrNotOwner)
	s.wg.Wait()
	if s.reorgWorkerPool != nil {
		s.reorgWorkerPool.close()
	}
	if s.generalDDLWorkerPool != nil {
		s.generalDDLWorkerPool.close()
	}
	if s.bgJobWorkerPool != nil {
		s.bgJobWorkerPool.close()
	}
	failpoint.InjectCall("afterSchedulerClose")
}

func (s *jobScheduler) processJobDuringUpgrade(sess *sess.Session, job *model.Job) (isRunnable bool, err error) {
	if s.serverStateSyncer.IsUpgradingState() {
		if job.IsPaused() {
			return false, nil
		}
		// We need to turn the 'pausing' job to be 'paused' in ddl worker,
		// and stop the reorganization workers
		if job.IsPausing() || util.HasSysDB(job) {
			return true, nil
		}
		var errs []error
		// During binary upgrade, pause all running DDL jobs
		errs, err = PauseJobsBySystem(sess.Session(), []int64{job.ID})
		if len(errs) > 0 && errs[0] != nil {
			err = errs[0]
		}

		if err != nil {
			isCannotPauseDDLJobErr := dbterror.ErrCannotPauseDDLJob.Equal(err)
			logutil.DDLUpgradingLogger().Warn("pause the job failed", zap.Stringer("job", job),
				zap.Bool("isRunnable", isCannotPauseDDLJobErr), zap.Error(err))
			if isCannotPauseDDLJobErr {
				return true, nil
			}
		} else {
			logutil.DDLUpgradingLogger().Warn("pause the job successfully", zap.Stringer("job", job))
		}

		return false, nil
	}

	if job.IsPausedBySystem() {
		if job.HasPauseReason(model.JobPauseReasonKVDiskFull) {
			return false, nil
		}
		var errs []error
		errs, err = ResumeJobsBySystem(sess.Session(), []int64{job.ID})
		if len(errs) > 0 && errs[0] != nil {
			logutil.DDLUpgradingLogger().Warn("normal cluster state, resume the job failed", zap.Stringer("job", job), zap.Error(errs[0]))
			return false, errs[0]
		}
		if err != nil {
			logutil.DDLUpgradingLogger().Warn("normal cluster state, resume the job failed", zap.Stringer("job", job), zap.Error(err))
			return false, err
		}
		logutil.DDLUpgradingLogger().Warn("normal cluster state, resume the job successfully", zap.Stringer("job", job))
		return false, errors.Errorf("system paused job:%d need to be resumed", job.ID)
	}

	if job.IsPaused() {
		return false, nil
	}

	return true, nil
}

func (s *jobScheduler) scheduleLoop() {
	const retryInterval = 3 * time.Second
	for {
		err := s.schedule()
		if err == context.Canceled {
			logutil.DDLLogger().Info("scheduleLoop quit due to context canceled")
			return
		}
		logutil.DDLLogger().Warn("scheduleLoop failed, retrying",
			zap.Error(err))

		select {
		case <-s.schCtx.Done():
			logutil.DDLLogger().Info("scheduleLoop quit due to context done")
			return
		case <-time.After(retryInterval):
		}
	}
}

func (s *jobScheduler) schedule() error {
	sessCtx, err := s.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer s.sessPool.Put(sessCtx)
	se := sess.NewSession(sessCtx)
	var notifyDDLJobByEtcdCh clientv3.WatchChan
	if s.etcdCli != nil {
		notifyDDLJobByEtcdCh = s.etcdCli.Watch(s.schCtx, util.AddingDDLJobNotifyKey)
	}
	needUpdateState, err := s.checkAndUpdateClusterState(true)
	if err != nil {
		return errors.Trace(err)
	}
	ticker := time.NewTicker(dispatchLoopWaitingDuration)
	defer ticker.Stop()
	s.mustReloadSchemas()
	if s.schCtx.Err() != nil {
		return s.schCtx.Err()
	}

	trace := traceevent.NewTrace()
	ctx := tracing.WithFlightRecorder(s.schCtx, trace)

	for {
		if err := s.schCtx.Err(); err != nil {
			return err
		}
		failpoint.Inject("ownerResignAfterDispatchLoopCheck", func() {
			if ingest.ResignOwnerForTest.Load() {
				err2 := s.ownerManager.ResignOwner(context.Background())
				if err2 != nil {
					logutil.DDLLogger().Info("resign meet error", zap.Error(err2))
				}
				ingest.ResignOwnerForTest.Store(false)
			}
		})
		select {
		case <-s.ddlJobNotifyCh:
		case <-ticker.C:
		case _, ok := <-notifyDDLJobByEtcdCh:
			if !ok {
				logutil.DDLLogger().Warn("start worker watch channel closed", zap.String("watch key", util.AddingDDLJobNotifyKey))
				notifyDDLJobByEtcdCh = s.etcdCli.Watch(s.schCtx, util.AddingDDLJobNotifyKey)
				time.Sleep(time.Second)
				continue
			}
		case <-s.schCtx.Done():
			return s.schCtx.Err()
		}
		needUpdateState, err = s.checkAndUpdateClusterState(needUpdateState)
		if err != nil {
			// the watch event may be consumed already, so read the state again next time.
			needUpdateState = true
			continue
		}
		failpoint.InjectCall("beforeLoadAndDeliverJobs")
		if err := s.loadAndDeliverJobs(ctx, se); err != nil {
			logutil.SampleLogger().Warn("load and deliver jobs failed", zap.Error(err))
		}
		trace.DiscardOrFlush(ctx)
	}
}

// checkAndUpdateClusterState reads the cluster state if there is a watch event or
// needUpdate is true. It returns true if the state was read without an active
// watch, the caller should call it again with needUpdate set to true, as a change
// made after the read and before the new watch is active emits no event.
// TODO make it run in a separate routine.
func (s *jobScheduler) checkAndUpdateClusterState(needUpdate bool) (bool, error) {
	// must get the channel before reading the state, it's nil until the new watch
	// is active.
	watchCh := s.serverStateSyncer.WatchChan()
	select {
	case resp, ok := <-watchCh:
		if !ok || resp.Err() != nil {
			// TODO serverStateSyncer should only be started when we are the owner, and use
			// the context of scheduler, will refactor it later.
			s.serverStateSyncer.Rewatch(s.ddlCtx.ctx)
			watchCh = nil
		}
	default:
		if !needUpdate {
			return false, nil
		}
	}

	oldState := s.serverStateSyncer.IsUpgradingState()
	stateInfo, err := s.serverStateSyncer.GetGlobalState(s.schCtx)
	if err != nil {
		logutil.DDLLogger().Warn("get global state failed", zap.Error(err))
		return false, errors.Trace(err)
	}
	logutil.DDLLogger().Info("get global state and global state change",
		zap.Bool("oldState", oldState), zap.Bool("currState", s.serverStateSyncer.IsUpgradingState()))

	ownerOp := owner.OpNone
	if stateInfo.State == serverstate.StateUpgrading {
		ownerOp = owner.OpSyncUpgradingState
	}
	err = s.ownerManager.SetOwnerOpValue(s.schCtx, ownerOp)
	if err != nil {
		logutil.DDLLogger().Warn("the owner sets global state to owner operator value failed", zap.Error(err))
		return false, errors.Trace(err)
	}
	logutil.DDLLogger().Info("the owner sets owner operator value", zap.Stringer("ownerOp", ownerOp))
	return watchCh == nil, nil
}

func (s *jobScheduler) loadAndDeliverJobs(ctx context.Context, se *sess.Session) error {
	r := tracing.StartRegion(ctx, "jobScheduler.loadAndDeliverJobs")
	defer r.End()
	if err := s.reorgWorkerPool.resize(int(vardef.DDLReorgTaskConcurrencyLimit.Load())); err != nil {
		return err
	}
	if s.workerPoolExhausted() {
		return nil
	}
	defer s.runningJobs.resetAllPending()

	const getJobSQL = `select reorg, job_meta from mysql.tidb_ddl_job where job_id >= %d %s order by job_id`
	var whereClause string
	if ids := s.runningJobs.allIDs(); len(ids) > 0 {
		whereClause = fmt.Sprintf("and job_id not in (%s)", ids)
	}
	sql := fmt.Sprintf(getJobSQL, s.minJobIDRefresher.GetCurrMinJobID(), whereClause)
	rows, err := se.Execute(ctx, sql, "load_ddl_jobs")
	if err != nil {
		return errors.Trace(err)
	}
	for _, row := range rows {
		reorgJob := row.GetInt64(0) == 1
		jobBinary := row.GetBytes(1)

		job := model.Job{}
		err = job.Decode(jobBinary)
		if err != nil {
			return errors.Trace(err)
		}
		intest.Assert(job.Version > 0, "job version should be greater than 0")

		targetPool := s.generalDDLWorkerPool
		if reorgJob {
			targetPool = s.reorgWorkerPool
			if kerneltype.IsNextGen() && (job.Type == model.ActionAddPrimaryKey || job.Type == model.ActionAddIndex) {
				targetPool = s.bgJobWorkerPool
			}
		}
		involving := job.GetInvolvingSchemaInfo()
		if targetPool.available() == 0 {
			s.runningJobs.addPending(involving)
			continue
		}

		isRunnable, err := s.processJobDuringUpgrade(se, &job)
		if err != nil {
			return errors.Trace(err)
		}
		if !isRunnable {
			s.runningJobs.addPending(involving)
			continue
		}

		if !s.runningJobs.checkRunnable(job.ID, involving) {
			s.runningJobs.addPending(involving)
			continue
		}

		wk, err := targetPool.get()
		if err != nil {
			return errors.Trace(err)
		}
		intest.Assert(wk != nil, "worker should not be nil")
		if wk == nil {
			// should not happen, we have checked available() before, and we are
			// the only routine consumes worker.
			logutil.DDLLogger().Info("no worker available now", zap.Stringer("type", targetPool.tp()))
			s.runningJobs.addPending(involving)
			continue
		}

		s.deliveryJob(ctx, wk, targetPool, model.NewJobW(&job, jobBinary))
		if s.workerPoolExhausted() {
			break
		}
	}
	return nil
}

// mustReloadSchemas is used to reload schema when we become the DDL owner, in case
// the schema version is outdated before we become the owner.
// It will keep reloading schema until either success or context done.
// Domain also have a similar method 'mustReload', but its methods don't accept context.
func (s *jobScheduler) mustReloadSchemas() {
	for {
		err := s.schemaLoader.Reload()
		if err == nil {
			if s.schCtx.Err() != nil {
				return
			}
			// Missing physical IDs become destructive SUPERSEDED decisions in
			// the transition poller, so publish readiness only after this owner
			// has loaded the current schema snapshot.
			s.markStorageClassTransitionReady()
			return
		}
		logutil.DDLLogger().Warn("reload schema failed, will retry later", zap.Error(err))
		select {
		case <-s.schCtx.Done():
			return
		case <-time.After(schedulerLoopRetryInterval):
		}
	}
}

func (s *jobScheduler) markStorageClassTransitionReady() {
	if s.storageClassTransitionReadyCh != nil && s.storageClassTransitionReady.CompareAndSwap(false, true) {
		close(s.storageClassTransitionReadyCh)
	}
}

// deliveryJob deliver the job to the worker to run it asynchronously.
// the worker will run the job until it's finished, paused or another owner takes
// over and finished it.
func (s *jobScheduler) deliveryJob(ctx context.Context, wk *worker, pool *workerPool, jobW *model.JobW) {
	r := tracing.StartRegion(ctx, "jobScheduler.deliveryJob")
	defer r.End()

	if jobW.TraceInfo != nil && len(jobW.TraceInfo.TraceID) > 0 {
		if traceevent.IsEnabled(tracing.DDLJob) {
			traceevent.TraceEvent(ctx, tracing.DDLJob, "deliveryJob",
				zap.Int64("jobID", jobW.ID),
				zap.String("traceID", hex.EncodeToString(jobW.TraceInfo.TraceID)))
		}
	}

	failpoint.InjectCall("beforeDeliveryJob", jobW.Job)
	injectFailPointForGetJob(jobW.Job)
	jobID, involvedSchemaInfos := jobW.ID, jobW.GetInvolvingSchemaInfo()
	s.runningJobs.addRunning(jobID, involvedSchemaInfos)
	metrics.DDLRunningJobCount.WithLabelValues(pool.tp().String()).Inc()

	s.wg.Run(func() {
		start := time.Now()
		defer func() {
			metrics.DDLRunJobOpHist.Observe(time.Since(start).Seconds())
		}()
		defer func() {
			r := recover()
			if r != nil {
				logutil.DDLLogger().Error("panic in deliveryJob", zap.Any("recover", r), zap.Stack("stack"))
			}
			failpoint.InjectCall("afterDeliveryJob", jobW)
			// Job-scoped advisory locks must outlive individual steps and schema
			// synchronization, but must not leak into the next job on this worker.
			wk.sess.ReleaseAllAdvisoryLocks()
			// Because there is a gap between `allIDs()` and `checkRunnable()`,
			// we append unfinished job to pending atomically to prevent `getJob()`
			// choosing another runnable job that involves the same schema object.
			moveRunningJobsToPending := r != nil || (jobW != nil && !jobW.IsFinished())
			s.runningJobs.finishOrPendJob(jobID, involvedSchemaInfos, moveRunningJobsToPending)
			asyncNotify(s.ddlJobNotifyCh)
			metrics.DDLRunningJobCount.WithLabelValues(pool.tp().String()).Dec()
			pool.put(wk)
			failpoint.InjectCall("afterDDLWorkerReturned", pool == s.reorgWorkerPool)
		}()

		trace := traceevent.NewTrace()
		jobCtx := s.getJobRunCtx(trace, jobW.ID, jobW.TraceInfo)
		defer trace.DiscardOrFlush(jobCtx.ctx)

		for {
			err := s.transitOneJobStepAndWaitSync(wk, jobCtx, jobW)
			if err != nil {
				logutil.DDLLogger().Info("transit one job step and wait sync failed", zap.Error(err), zap.Stringer("job", jobW))
			} else if jobW.InFinalState() {
				return
			}
			// we have to refresh the job, to handle cases like job cancel or pause
			// or the job is finished by another owner.
			// TODO for JobStateRollbackDone we have to query 1 additional time when the
			// job is already moved to history.
			failpoint.InjectCall("beforeRefreshJob", jobW.Job)
			for {
				jobW, err = s.sysTblMgr.GetJobByID(s.schCtx, jobID)
				failpoint.InjectCall("mockGetJobByIDFail", &err)
				if err == nil {
					break
				}

				if goerrors.Is(err, systable.ErrNotFound) {
					logutil.DDLLogger().Info("job not found, might already finished",
						zap.Int64("job_id", jobID))
					return
				}
				logutil.DDLLogger().Error("get job failed", zap.Int64("job_id", jobID), zap.Error(err))
				select {
				case <-s.schCtx.Done():
					return
				case <-time.After(500 * time.Millisecond):
					continue
				}
			}
			if !slices.Equal(jobW.GetInvolvingSchemaInfo(), involvedSchemaInfos) {
				// The job changed the objects it involves, for example a masking
				// policy job whose table was renamed. Give it back to the
				// scheduler to check its dependencies on the new objects.
				logutil.DDLLogger().Info("job involves other schema objects now, reschedule it",
					zap.Int64("job_id", jobID))
				return
			}
		}
	})
}

func (s *jobScheduler) getJobRunCtx(trace *traceevent.Trace, jobID int64, traceInfo *tracing.TraceInfo) *jobContext {
	ch, _ := s.ddlJobDoneChMap.Load(jobID)
	newCtx := tracing.WithFlightRecorder(s.schCtx, trace)
	if len(traceInfo.TraceID) > 0 {
		newCtx = traceevent.ContextWithTraceID(newCtx, traceInfo.TraceID)
	}
	return &jobContext{
		ctx:                           newCtx,
		unSyncedJobTracker:            s.unSyncedTracker,
		schemaVersionManager:          s.schemaVerMgr,
		infoCache:                     s.infoCache,
		autoidCli:                     s.autoidCli,
		store:                         s.store,
		schemaVerSyncer:               s.schemaVerSyncer,
		eventPublishStore:             s.eventPublishStore,
		sysTblMgr:                     s.sysTblMgr,
		storageClassTransitionManager: s.storageClassTransitionManager,

		notifyCh: ch,
		logger: tidblogutil.LoggerWithTraceInfo(
			logutil.DDLLogger().With(zap.Int64("jobID", jobID)),
			traceInfo,
		),

		oldDDLCtx: s.ddlCtx,
	}
}

// transitOneJobStepAndWaitSync runs one step of the DDL job, persist it and
// waits for other TiDB node to synchronize.
func (s *jobScheduler) transitOneJobStepAndWaitSync(wk *worker, jobCtx *jobContext, jobW *model.JobW) error {
	failpoint.InjectCall("beforeTransitOneJobStepAndWaitSync")
	// Recover the previous step before advancing, including on owner change.
	job := jobW.Job
	if jobCtx.isUnSynced(job.ID) || (job.Started() && !jobCtx.maybeAlreadyRunOnce(job.ID)) {
		failpoint.InjectCall("beforeRecoverSchemaVersion", job)
		if vardef.IsMDLEnabled() {
			version, err := s.sysTblMgr.GetMDLVer(s.schCtx, job.ID)
			if err == nil && version > 0 {
				jobCtx.logger.Info("recovering unsynced schema version",
					zap.Int64("version", version), zap.Stringer("job", job))
				if err = s.recoverMDLVersion(jobCtx, job, version); err != nil {
					return err
				}
			} else if err != nil && !goerrors.Is(err, systable.ErrNotFound) {
				jobCtx.logger.Warn("check MDL info failed", zap.Error(err))
				return err
			}
		} else if job.LastSchemaVersion > 0 {
			err := waitVersionSyncedWithoutMDL(s.schCtx, jobCtx, job)
			if err != nil {
				time.Sleep(time.Second)
				return err
			}
		}
		jobCtx.removeUnSynced(job.ID)
		jobCtx.setAlreadyRunOnce(job.ID)
	}

	// Wait for any in-flight affinity reconciliation round on this owner before
	// executing DDLs that can claim or reuse leftover PD affinity groups without
	// first bumping schema version (FLASHBACK CLUSTER StateDeleteOnly validation
	// and ALTER TABLE ... AFFINITY).
	if (job.Type == model.ActionFlashbackCluster && job.SchemaState == model.StateDeleteOnly) ||
		job.Type == model.ActionAlterTableAffinity {
		if err := s.affinityReconciler.waitIdle(s.schCtx); err != nil {
			return err
		}
	}

	// A commit error can hide a successful commit, and a stale job snapshot
	// can mean another owner committed this step. Recover either on retry.
	jobCtx.addUnSynced(job.ID)
	schemaVer, err := wk.transitOneJobStep(jobCtx, jobW)
	job = jobW.Job
	if err != nil {
		jobCtx.logger.Info("transit one job step failed", zap.Error(err), zap.Stringer("job", job))
		return err
	}
	failpoint.Inject("mockDownBeforeUpdateGlobalVersion", func(val failpoint.Value) {
		if val.(bool) {
			if mockDDLErrOnce == 0 {
				mockDDLErrOnce = schemaVer
				failpoint.Return(errors.New("mock down before update global version"))
			}
		}
	})

	failpoint.InjectCall("beforeWaitSchemaSynced", job, schemaVer)
	if err = s.syncAndCleanSchemaVersion(jobCtx, job, schemaVer); err != nil {
		return err
	}
	jobCtx.removeUnSynced(job.ID)

	failpoint.InjectCall("afterWaitSchemaSynced", job)
	return nil
}

// A previous owner can finish the job and remove its acknowledgements after
// GetMDLVer. Once the row is gone or newer, no node needs to acknowledge this
// version again. An unchanged row may still be waiting for a long-running DML.
func (s *jobScheduler) recoverMDLVersion(jobCtx *jobContext, job *model.Job, version int64) error {
	waitCtx, cancelWait := context.WithCancel(s.schCtx)
	var clearedByOther atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-waitCtx.Done():
				return
			case <-ticker.C:
				curVer, err := s.sysTblMgr.GetMDLVer(waitCtx, job.ID)
				if goerrors.Is(err, systable.ErrNotFound) || (err == nil && curVer > version) {
					clearedByOther.Store(true)
					cancelWait()
					return
				}
			}
		}
	})

	err := updateGlobalVersionAndWaitSynced(waitCtx, jobCtx, version, job)
	cancelWait()
	wg.Wait()
	if err != nil {
		if clearedByOther.Load() && s.schCtx.Err() == nil {
			return nil
		}
		return err
	}
	return s.cleanMDLInfo(job, version)
}

func (s *jobScheduler) syncAndCleanSchemaVersion(jobCtx *jobContext, job *model.Job, ver int64) error {
	if err := updateGlobalVersionAndWaitSynced(s.schCtx, jobCtx, ver, job); err != nil {
		return err
	}
	return s.cleanMDLInfo(job, ver)
}

func (s *jobScheduler) cleanMDLInfo(job *model.Job, ver int64) error {
	if !vardef.IsMDLEnabled() {
		return nil
	}
	start := time.Now()
	defer func() {
		metrics.DDLCleanMDLInfoHist.Observe(time.Since(start).Seconds())
	}()
	if ver > 0 {
		// A successor can acknowledge a previous owner's row, but a delayed
		// owner must never remove a later step's barrier.
		sql := fmt.Sprintf("delete from mysql.tidb_mdl_info where job_id = %d and version <= %d", job.ID, ver)
		sctx, err := s.sessPool.Get()
		if err != nil {
			return err
		}
		_, err = sess.NewSession(sctx).Execute(s.schCtx, sql, "delete-mdl-info")
		s.sessPool.Put(sctx)
		return errors.Trace(err)
	}
	// Keep acknowledgements until handleJobDone moves the job to history.
	if ver == 0 && s.etcdCli != nil && shouldCleanJobEtcdKeys(job.State) {
		path := fmt.Sprintf("%s/%d/", util.DDLAllSchemaVersionsByJob, job.ID)
		return util.DeleteKeysWithPrefixFromEtcd(path, s.etcdCli, etcd.KeyOpDefaultRetryCnt, etcd.KeyOpDefaultTimeout)
	}
	return nil
}

func shouldCleanJobEtcdKeys(state model.JobState) bool {
	return state == model.JobStateSynced || state == model.JobStateRollbackDone || state == model.JobStateCancelled
}

func (s *jobScheduler) workerPoolExhausted() bool {
	if s.bgJobWorkerPool == nil {
		return s.generalDDLWorkerPool.available() == 0 && s.reorgWorkerPool.available() == 0
	}
	return s.generalDDLWorkerPool.available() == 0 &&
		s.reorgWorkerPool.available() == 0 &&
		s.bgJobWorkerPool.available() == 0
}

func updateDDLJob2Table(
	ctx context.Context,
	se *sess.Session,
	job *model.Job,
	updateRawArgs bool,
) error {
	b, err := job.Encode(updateRawArgs)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf("update mysql.tidb_ddl_job set job_meta = %s where job_id = %d", util.WrapKey2String(b), job.ID)
	_, err = se.Execute(ctx, sql, "update_job")
	return errors.Trace(err)
}

// getDDLReorgHandle gets DDL reorg handle.
func getDDLReorgHandle(se *sess.Session, job *model.Job) (element *meta.Element,
	startKey, endKey kv.Key, physicalTableID int64, err error) {
	sql := fmt.Sprintf("select ele_id, ele_type, start_key, end_key, physical_id, reorg_meta from mysql.tidb_ddl_reorg where job_id = %d", job.ID)
	ctx := kv.WithInternalSourceType(context.Background(), getDDLRequestSource(job.Type))
	rows, err := se.Execute(ctx, sql, "get_handle")
	if err != nil {
		return nil, nil, nil, 0, err
	}
	if len(rows) == 0 {
		return nil, nil, nil, 0, meta.ErrDDLReorgElementNotExist
	}
	id := rows[0].GetInt64(0)
	tp := rows[0].GetBytes(1)
	element = &meta.Element{
		ID:      id,
		TypeKey: tp,
	}
	startKey = rows[0].GetBytes(2)
	endKey = rows[0].GetBytes(3)
	physicalTableID = rows[0].GetInt64(4)
	return
}

func getImportedKeyFromCheckpoint(se *sess.Session, job *model.Job) (imported kv.Key, physicalTableID int64, err error) {
	sql := fmt.Sprintf("select reorg_meta from mysql.tidb_ddl_reorg where job_id = %d", job.ID)
	ctx := kv.WithInternalSourceType(context.Background(), getDDLRequestSource(job.Type))
	rows, err := se.Execute(ctx, sql, "get_handle")
	if err != nil {
		return nil, 0, err
	}
	if len(rows) == 0 {
		return nil, 0, meta.ErrDDLReorgElementNotExist
	}
	if !rows[0].IsNull(0) {
		rawReorgMeta := rows[0].GetBytes(0)
		var reorgMeta ingest.JobReorgMeta
		err = json.Unmarshal(rawReorgMeta, &reorgMeta)
		if err != nil {
			return nil, 0, errors.Trace(err)
		}
		if cp := reorgMeta.Checkpoint; cp != nil {
			logutil.DDLIngestLogger().Info("resume physical table ID from checkpoint",
				zap.Int64("jobID", job.ID),
				zap.String("global sync key", hex.EncodeToString(cp.GlobalSyncKey)),
				zap.Int64("checkpoint physical ID", cp.PhysicalID))
			return cp.GlobalSyncKey, cp.PhysicalID, nil
		}
	}
	return
}

// updateDDLReorgHandle update startKey, endKey physicalTableID and element of the handle.
// Caller should wrap this in a separate transaction, to avoid conflicts.
func updateDDLReorgHandle(se *sess.Session, jobID int64, startKey kv.Key, endKey kv.Key, physicalTableID int64, element *meta.Element) error {
	sql := fmt.Sprintf("update mysql.tidb_ddl_reorg set ele_id = %d, ele_type = %s, start_key = %s, end_key = %s, physical_id = %d where job_id = %d",
		element.ID, util.WrapKey2String(element.TypeKey), util.WrapKey2String(startKey), util.WrapKey2String(endKey), physicalTableID, jobID)
	_, err := se.Execute(context.Background(), sql, "update_handle")
	return err
}

// initDDLReorgHandle initializes the handle for ddl reorg.
func initDDLReorgHandle(s *sess.Session, jobID int64, startKey kv.Key, endKey kv.Key, physicalTableID int64, element *meta.Element) error {
	rawReorgMeta, err := json.Marshal(ingest.JobReorgMeta{
		Checkpoint: &ingest.ReorgCheckpoint{
			PhysicalID: physicalTableID,
			Version:    ingest.JobCheckpointVersionCurrent,
		}})
	if err != nil {
		return errors.Trace(err)
	}
	del := fmt.Sprintf("delete from mysql.tidb_ddl_reorg where job_id = %d", jobID)
	ins := fmt.Sprintf("insert into mysql.tidb_ddl_reorg(job_id, ele_id, ele_type, start_key, end_key, physical_id, reorg_meta) values (%d, %d, %s, %s, %s, %d, %s)",
		jobID, element.ID, util.WrapKey2String(element.TypeKey), util.WrapKey2String(startKey), util.WrapKey2String(endKey), physicalTableID, util.WrapKey2String(rawReorgMeta))
	return s.RunInTxn(func(se *sess.Session) error {
		_, err := se.Execute(context.Background(), del, "init_handle")
		if err != nil {
			logutil.DDLLogger().Info("initDDLReorgHandle failed to delete", zap.Int64("jobID", jobID), zap.Error(err))
		}
		_, err = se.Execute(context.Background(), ins, "init_handle")
		return err
	})
}

// deleteDDLReorgHandle deletes the handle for ddl reorg.
func removeDDLReorgHandle(se *sess.Session, job *model.Job, elements []*meta.Element) error {
	if len(elements) == 0 {
		return nil
	}
	sql := fmt.Sprintf("delete from mysql.tidb_ddl_reorg where job_id = %d", job.ID)
	return se.RunInTxn(func(se *sess.Session) error {
		_, err := se.Execute(context.Background(), sql, "remove_handle")
		return err
	})
}

// removeReorgElement removes the element from ddl reorg, it is the same with removeDDLReorgHandle, only used in failpoint
func removeReorgElement(se *sess.Session, job *model.Job) error {
	sql := fmt.Sprintf("delete from mysql.tidb_ddl_reorg where job_id = %d", job.ID)
	return se.RunInTxn(func(se *sess.Session) error {
		_, err := se.Execute(context.Background(), sql, "remove_handle")
		return err
	})
}

// cleanDDLReorgHandles removes handles that are no longer needed.
func cleanDDLReorgHandles(se *sess.Session, job *model.Job) error {
	sql := "delete from mysql.tidb_ddl_reorg where job_id = " + strconv.FormatInt(job.ID, 10)
	return se.RunInTxn(func(se *sess.Session) error {
		_, err := se.Execute(context.Background(), sql, "clean_handle")
		return err
	})
}

func getJobsBySQL(
	ctx context.Context,
	se *sess.Session,
	condition string,
) ([]*model.Job, error) {
	rows, err := se.Execute(ctx, fmt.Sprintf("select job_meta from mysql.tidb_ddl_job where %s", condition), "get_job")
	if err != nil {
		return nil, errors.Trace(err)
	}
	jobs := make([]*model.Job, 0, 16)
	for _, row := range rows {
		jobBinary := row.GetBytes(0)
		job := model.Job{}
		err := job.Decode(jobBinary)
		if err != nil {
			return nil, errors.Trace(err)
		}
		jobs = append(jobs, &job)
	}
	return jobs, nil
}
