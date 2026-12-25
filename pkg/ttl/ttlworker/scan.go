// Copyright 2022 PingCAP, Inc.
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

package ttlworker

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session/syssession"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/ttl/cache"
	"github.com/pingcap/tidb/pkg/ttl/metrics"
	"github.com/pingcap/tidb/pkg/ttl/session"
	"github.com/pingcap/tidb/pkg/ttl/sqlbuilder"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	scanTaskExecuteSQLMaxRetry      = 5
	scanTaskExecuteSQLRetryInterval = 2 * time.Second
	taskStartCheckErrorRateCnt      = 10000
	taskMaxErrorRate                = 0.4
)

type ttlStatistics struct {
	TotalRows   atomic.Uint64
	SuccessRows atomic.Uint64
	ErrorRows   atomic.Uint64
}

func (s *ttlStatistics) IncTotalRows(cnt int) {
	metrics.ScannedExpiredRows.Add(float64(cnt))
	s.TotalRows.Add(uint64(cnt))
}

func (s *ttlStatistics) IncSuccessRows(cnt int) {
	metrics.DeleteSuccessExpiredRows.Add(float64(cnt))
	s.SuccessRows.Add(uint64(cnt))
}

func (s *ttlStatistics) IncErrorRows(cnt int) {
	metrics.DeleteErrorExpiredRows.Add(float64(cnt))
	s.ErrorRows.Add(uint64(cnt))
}

func (s *ttlStatistics) Reset() {
	s.SuccessRows.Store(0)
	s.ErrorRows.Store(0)
	s.TotalRows.Store(0)
}

func (s *ttlStatistics) String() string {
	return fmt.Sprintf("Total Rows: %d, Success Rows: %d, Error Rows: %d", s.TotalRows.Load(), s.SuccessRows.Load(), s.ErrorRows.Load())
}

type ttlScanTask struct {
	ctx context.Context

	*cache.TTLTask

	tbl        *cache.PhysicalTable
	statistics *ttlStatistics
}

// TaskTerminateReason indicates the reason why the task is terminated.
type TaskTerminateReason string

const (
	// ReasonTaskFinished indicates the task is finished.
	ReasonTaskFinished TaskTerminateReason = "finished"
	// ReasonError indicates whether the task is terminated because of error.
	ReasonError TaskTerminateReason = "error"
	// ReasonWorkerStop indicates whether the task is terminated because the scan worker stops.
	// We should reschedule this task in another worker or TiDB again.
	ReasonWorkerStop TaskTerminateReason = "workerStop"
)

type ttlScanTaskExecResult struct {
	time time.Time
	task *ttlScanTask
	err  error
	// reason indicates why the task is terminated.
	reason TaskTerminateReason
}

func (t *ttlScanTask) result(err error) *ttlScanTaskExecResult {
	reason := ReasonTaskFinished
	if err != nil {
		reason = ReasonError
	}
	return &ttlScanTaskExecResult{time: time.Now(), task: t, err: err, reason: reason}
}

func (t *ttlScanTask) getDatumRows(rows []chunk.Row, columnTypes []*types.FieldType) [][]types.Datum {
	datums := make([][]types.Datum, len(rows))
	for i, row := range rows {
		datums[i] = row.GetDatumRow(columnTypes)
	}
	return datums
}

func unflattenIndexScanRange(scanRange []types.Datum, timeColumn *model.ColumnInfo, loc *time.Location) ([]types.Datum, error) {
	if len(scanRange) != 1 || scanRange[0].Kind() != types.KindUint64 {
		return scanRange, nil
	}

	datum, err := tablecodec.Unflatten(scanRange[0], &timeColumn.FieldType, loc)
	if err != nil {
		return nil, err
	}
	return []types.Datum{datum}, nil
}

func (t *ttlScanTask) taskLogger(l *zap.Logger) *zap.Logger {
	return l.With(
		zap.String("jobID", t.JobID),
		zap.Int64("scanID", t.ScanID),
		zap.Int64("tableID", t.TableID),
		zap.String("table", t.tbl.FullName()),
	)
}

func (t *ttlScanTask) doScan(ctx context.Context, delCh chan<- *ttlDeleteTask, sessPool syssession.Pool) *ttlScanTaskExecResult {
	err := withSession(sessPool, func(se session.Session) error {
		return t.doScanWithSession(ctx, delCh, se)
	})
	return t.result(err)
}

func (t *ttlScanTask) doScanWithSession(ctx context.Context, delCh chan<- *ttlDeleteTask, rawSess session.Session) error {
	taskCtx := t.ctx
	tracer := metrics.PhaseTracerFromCtx(ctx)
	defer tracer.EnterPhase(tracer.Phase())

	tracer.EnterPhase(metrics.PhaseOther)
	// Keep the SQL execution context canceled when either the worker or the TTL task stops.
	scanCtx, cancelScanCtx := context.WithCancel(ctx)
	defer cancelScanCtx()
	doScanFinished, setDoScanFinished := context.WithCancel(context.Background())
	wg := util.WaitGroupWrapper{}
	wg.Run(func() {
		select {
		case <-taskCtx.Done():
		case <-ctx.Done():
		case <-doScanFinished.Done():
			return
		}
		cancelScanCtx()
		logger := t.taskLogger(logutil.BgLogger())
		logger.Info("kill the running statement in scan task because the task or worker cancelled")
		rawSess.KillStmt()
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			// Have a small probability that the kill signal will be lost when the session is idle.
			// So wait for a while and send the kill signal again if the scan is still running.
			select {
			case <-doScanFinished.Done():
				return
			case <-ticker.C:
				logger.Warn("scan task is still running after the kill signal sent, kill it again")
				rawSess.KillStmt()
			}
		}
	})

	defer func() {
		setDoScanFinished()
		wg.Wait()
	}()

	// TTL data SQL is executed in UTC so that every TIMESTAMP literal denotes
	// one unambiguous instant, including during a DST fold. Expiration itself is
	// still defined by the global time zone. Keep that location on expireTime so
	// DATE/DATETIME predicates retain their wall-clock semantics, and pass the
	// same value to both scan and delete workers.
	globalTimeZone, err := rawSess.GlobalTimeZone(scanCtx)
	if err != nil {
		return errors.Wrap(err, "get global time zone for TTL expiration condition")
	}
	expireTime := t.ExpireTime.In(globalTimeZone)

	now := rawSess.Now()
	currentExpire, err := t.tbl.EvalExpireTime(taskCtx, rawSess, now)
	if err != nil {
		return err
	}
	safeExpire := currentExpire.Add(time.Minute)

	// Check the expired time to avoid to delete some unexpected rows.
	// It can happen that the table metas used by job and task is different. For example:
	// 	1. Job computes TTL expire time with expired interval 2 days
	//  2. User updates the expired interval to 1 day after job submitted
	//  3. A task deserialized and begins to execute. The expired time it uses is computed by job
	//     but table meta is the latest one that got from the information schema.
	// If we do not make this check, the scan task will continue to run without any error
	// because `ExecuteSQLWithCheck` only do checks when the table meta used by task is different with the latest one.
	// In this case, some rows will be deleted unexpectedly.
	if t.ExpireTime.After(safeExpire) {
		return errors.Errorf(
			"current expire time is after safe expire time. (%d > %d, expire expr: %s %s, now: %d, nowTZ: %s)",
			t.ExpireTime.Unix(), safeExpire.Unix(),
			t.tbl.TTLInfo.IntervalExprStr, ast.TimeUnitType(t.tbl.TTLInfo.IntervalTimeUnit).String(),
			now.Unix(), now.Location().String(),
		)
	}
	// Tighten the cutoff when retention was extended while the task waited (or under small clock skew)
	// so unexpired rows within the 1-minute tolerance window are never scanned or deleted.
	if expireTime.After(currentExpire) {
		expireTime = currentExpire.In(globalTimeZone)
	}

	sess, restoreSession, err := NewScanSession(scanCtx, rawSess, t.tbl, expireTime)
	if err != nil {
		return err
	}
	defer terror.Call(restoreSession)
	sqlCtx := session.WithJobContext(scanCtx, t.JobID)

	var index *model.IndexInfo
	if t.ScanIndexID != nil {
		index = model.FindIndexInfoByID(t.tbl.Indices, *t.ScanIndexID)
		if index == nil {
			return errors.Errorf("TTL index with id %d not found", *t.ScanIndexID)
		}
	}
	var generator *sqlbuilder.ScanQueryGenerator
	if index == nil {
		generator, err = sqlbuilder.NewScanQueryGenerator(t.tbl, expireTime, t.ScanRangeStart, t.ScanRangeEnd)
	} else {
		rangeStart, rangeEnd := t.ScanRangeStart, t.ScanRangeEnd
		if len(rangeStart) > 0 || len(rangeEnd) > 0 {
			// Persisting a scan range with codec.EncodeKey flattens temporal datums,
			// so codec.Decode restores them as packed uint64 values. Convert them
			// back to the TTL column type before writing them as SQL literals.
			//
			// TTL sessions use UTC, and index scan boundaries are encoded in the
			// task-creation session's UTC location. Unflatten them in UTC as well so
			// TIMESTAMP boundaries retain their exact instant across DST changes.
			if rangeStart, err = unflattenIndexScanRange(rangeStart, t.tbl.TimeColumn, time.UTC); err != nil {
				return errors.Wrap(err, "decode TTL index scan range start")
			}
			if rangeEnd, err = unflattenIndexScanRange(rangeEnd, t.tbl.TimeColumn, time.UTC); err != nil {
				return errors.Wrap(err, "decode TTL index scan range end")
			}
		}
		generator, err = sqlbuilder.NewIndexScanQueryGenerator(t.tbl, expireTime, rangeStart, rangeEnd, index)
	}
	if err != nil {
		return err
	}

	retrySQL := ""
	retryTimes := 0
	var lastResult [][]types.Datum
	for {
		if err = taskCtx.Err(); err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}

		if total := t.statistics.TotalRows.Load(); total > uint64(taskStartCheckErrorRateCnt) {
			if t.statistics.ErrorRows.Load() > uint64(float64(total)*taskMaxErrorRate) {
				return errors.Errorf("error exceeds the limit")
			}
		}

		sql := retrySQL
		if sql == "" {
			limit := int(vardef.TTLScanBatchSize.Load())
			if sql, err = generator.NextSQL(lastResult, limit); err != nil {
				return err
			}
		}

		if sql == "" {
			return nil
		}

		sqlStart := time.Now()
		rows, retryable, sqlErr := sess.ExecuteSQLWithCheck(sqlCtx, sql)
		selectInterval := time.Since(sqlStart)
		if sqlErr != nil {
			metrics.SelectErrorDuration.Observe(selectInterval.Seconds())
			needRetry := retryable && retryTimes < scanTaskExecuteSQLMaxRetry && scanCtx.Err() == nil
			logutil.BgLogger().Warn("execute query for ttl scan task failed",
				zap.String("SQL", sql),
				zap.Int("retryTimes", retryTimes),
				zap.Bool("needRetry", needRetry),
				zap.Error(sqlErr),
			)

			if !needRetry {
				return sqlErr
			}
			retrySQL = sql
			retryTimes++

			tracer.EnterPhase(metrics.PhaseWaitRetry)
			select {
			case <-scanCtx.Done():
				return scanCtx.Err()
			case <-time.After(scanTaskExecuteSQLRetryInterval):
			}
			tracer.EnterPhase(metrics.PhaseOther)
			continue
		}

		metrics.SelectSuccessDuration.Observe(selectInterval.Seconds())
		retrySQL = ""
		retryTimes = 0
		lastResult = t.getDatumRows(rows, generator.ScanColumnTypes())
		if len(rows) == 0 {
			continue
		}

		keyRows := make([][]types.Datum, len(lastResult))
		for i, row := range lastResult {
			keyRows[i] = generator.TableKey(row)
		}
		delTask := &ttlDeleteTask{
			jobID:      t.JobID,
			scanID:     t.ScanID,
			tbl:        t.tbl,
			expire:     expireTime,
			rows:       keyRows,
			statistics: t.statistics,
		}

		tracer.EnterPhase(metrics.PhaseDispatch)
		select {
		case <-scanCtx.Done():
			return scanCtx.Err()
		case delCh <- delTask:
			t.statistics.IncTotalRows(len(lastResult))
		}
		tracer.EnterPhase(metrics.PhaseOther)
	}
}

type scanTaskExecEndMsg struct {
	result *ttlScanTaskExecResult
}

type ttlScanWorker struct {
	baseWorker
	curTask       *ttlScanTask
	curTaskResult *ttlScanTaskExecResult
	delCh         chan<- *ttlDeleteTask
	notifyStateCh chan<- any
	sessionPool   syssession.Pool
}

func newScanWorker(delCh chan<- *ttlDeleteTask, notifyStateCh chan<- any, sessPool syssession.Pool) *ttlScanWorker {
	w := &ttlScanWorker{
		delCh:         delCh,
		notifyStateCh: notifyStateCh,
		sessionPool:   sessPool,
	}
	w.init(w.loop)
	return w
}

func (w *ttlScanWorker) CouldSchedule() bool {
	w.Lock()
	defer w.Unlock()
	// see `Schedule`. If a `worker.CouldSchedule()` is true, `worker.Schedule` must success
	return w.status == workerStatusRunning && w.curTask == nil && w.curTaskResult == nil
}

func (w *ttlScanWorker) Schedule(task *ttlScanTask) error {
	w.Lock()
	if w.status != workerStatusRunning {
		w.Unlock()
		return errors.New("worker is not running")
	}

	if w.curTaskResult != nil {
		w.Unlock()
		return errors.New("the result of previous task has not been polled")
	}

	if w.curTask != nil {
		w.Unlock()
		return errors.New("a task is running")
	}

	w.curTask = task
	w.curTaskResult = nil
	w.Unlock()
	w.baseWorker.ch <- task
	return nil
}

func (w *ttlScanWorker) CurrentTask() *ttlScanTask {
	w.Lock()
	defer w.Unlock()
	return w.curTask
}

func (w *ttlScanWorker) PollTaskResult() *ttlScanTaskExecResult {
	w.Lock()
	defer w.Unlock()
	if r := w.curTaskResult; r != nil {
		w.curTask = nil
		w.curTaskResult = nil
		return r
	}
	return nil
}

func (w *ttlScanWorker) loop() error {
	ctx := w.baseWorker.ctx
	tracer := metrics.NewScanWorkerPhaseTracer()
	defer func() {
		tracer.EndPhase()
		logutil.BgLogger().Info("ttlScanWorker loop exited.")
	}()

	ticker := time.Tick(time.Second * 5)
	for w.Status() == workerStatusRunning {
		tracer.EnterPhase(metrics.PhaseIdle)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker:
			// ticker is used to update metrics on time
		case msg, ok := <-w.baseWorker.ch:
			tracer.EnterPhase(metrics.PhaseOther)
			if !ok {
				return nil
			}
			switch task := msg.(type) {
			case *ttlScanTask:
				w.handleScanTask(tracer, task)
			default:
				logutil.BgLogger().Warn("unrecognized message for ttlScanWorker", zap.Any("msg", msg))
			}
		}
	}
	return nil
}

func (w *ttlScanWorker) handleScanTask(tracer *metrics.PhaseTracer, task *ttlScanTask) {
	ctx := metrics.CtxWithPhaseTracer(w.ctx, tracer)
	result := task.doScan(ctx, w.delCh, w.sessionPool)
	if result == nil {
		result = task.result(nil)
	}

	if result.reason == ReasonError && w.baseWorker.ctx.Err() != nil {
		result.reason = ReasonWorkerStop
	}

	w.baseWorker.Lock()
	w.curTaskResult = result
	w.baseWorker.Unlock()

	if w.notifyStateCh != nil {
		select {
		case w.notifyStateCh <- &scanTaskExecEndMsg{result: result}:
		default:
		}
	}
}

type scanWorker interface {
	worker

	CouldSchedule() bool
	Schedule(*ttlScanTask) error
	PollTaskResult() *ttlScanTaskExecResult
	CurrentTask() *ttlScanTask
}
