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

package importinto

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/importsdk"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	// DefaultSubmitConcurrency is the default number of concurrent job submissions.
	DefaultSubmitConcurrency = 10
	// DefaultPollInterval is the default interval for polling job status.
	DefaultPollInterval = 5 * time.Second
	// DefaultLogInterval is the default interval for logging progress.
	DefaultLogInterval = 1 * time.Minute
	// submitGraceTimeout bounds how long an already-started detached submit can
	// continue after the batch context is canceled. This gives the client enough
	// time to get the job ID and record the checkpoint so later cleanup can find
	// the job reliably.
	submitGraceTimeout = time.Minute
)

const (
	cancelJobMaxRetry = 5

	cancelJobRetryBaseBackoff = 100 * time.Millisecond
	cancelJobRetryMaxBackoff  = time.Second
)

// JobOrchestrator orchestrates the submission and monitoring of import jobs.
type JobOrchestrator interface {
	SubmitAndWait(ctx context.Context, tables []*importsdk.TableMeta) error
	Cancel(ctx context.Context) error
}

// DefaultJobOrchestrator is the default implementation of JobOrchestrator.
type DefaultJobOrchestrator struct {
	submitter         JobSubmitter
	cpMgr             CheckpointManager
	monitor           JobMonitor
	submitConcurrency int
	logger            log.Logger
	sdk               importsdk.SDK
	config            *config.Config

	activeJobs           []*ImportJob
	checkpointsValidated bool
}

const cancelledByUserMessage = "cancelled by user"

// OrchestratorConfig configures the job orchestrator.
type OrchestratorConfig struct {
	Config            *config.Config
	Submitter         JobSubmitter
	CheckpointMgr     CheckpointManager
	SDK               importsdk.SDK
	Monitor           JobMonitor
	SubmitConcurrency int
	PollInterval      time.Duration
	LogInterval       time.Duration
	Logger            log.Logger
	ProgressUpdater   ProgressUpdater
}

// NewJobOrchestrator creates a new job orchestrator.
func NewJobOrchestrator(cfg OrchestratorConfig) JobOrchestrator {
	if cfg.Config == nil {
		if submitter, ok := cfg.Submitter.(*DefaultJobSubmitter); ok {
			cfg.Config = submitter.config
		} else {
			cfg.Config = config.NewConfig()
		}
	}
	submitConcurrency := cfg.SubmitConcurrency
	if submitConcurrency <= 0 {
		submitConcurrency = DefaultSubmitConcurrency
	}
	pollInterval := cfg.PollInterval
	if pollInterval == 0 {
		pollInterval = DefaultPollInterval
	}
	logInterval := cfg.LogInterval
	if logInterval == 0 {
		logInterval = DefaultLogInterval
	}

	monitor := cfg.Monitor
	if monitor == nil {
		monitor = NewJobMonitor(cfg.SDK, cfg.CheckpointMgr, pollInterval, logInterval, cfg.Logger, cfg.ProgressUpdater)
	}

	return &DefaultJobOrchestrator{
		submitter:         cfg.Submitter,
		cpMgr:             cfg.CheckpointMgr,
		monitor:           monitor,
		submitConcurrency: submitConcurrency,
		logger:            cfg.Logger,
		sdk:               cfg.SDK,
		config:            cfg.Config,
	}
}

// SubmitAndWait submits all jobs and waits for their completion.
func (o *DefaultJobOrchestrator) SubmitAndWait(ctx context.Context, tables []*importsdk.TableMeta) error {
	o.checkpointsValidated = false
	o.activeJobs = nil
	// Validate the entire batch before starting work. In particular, an unrelated
	// checkpoint must not enter submission-error cleanup and cancel its old group.
	prepared, err := o.prepareTables(ctx, tables)
	if err != nil {
		return err
	}
	o.checkpointsValidated = len(prepared) > 0

	// Phase 1: Submit all jobs
	jobs, err := o.submitAllJobs(ctx, prepared)
	if err != nil {
		o.activeJobs = jobs
		if !common.IsContextCanceledError(err) {
			o.logger.Warn("job submission failed, cancelling submitted jobs", zap.Error(err), zap.Int("submitted", len(jobs)))
			cancelCtx, cancel := context.WithTimeout(context.Background(), cancelTimeout)
			defer cancel()
			if cancelErr := o.Cancel(cancelCtx); cancelErr != nil {
				o.logger.Warn("failed to cancel jobs after submission error", zap.Error(cancelErr))
			}
		}
		return errors.Annotate(err, "submit jobs")
	}

	if len(jobs) == 0 {
		o.logger.Info("no jobs to execute")
		return nil
	}

	o.activeJobs = jobs

	o.logger.Info("all jobs submitted", zap.Int("count", len(jobs)))

	failpoint.Inject("FailAfterSubmission", func() {
		o.logger.Info("failpoint FailAfterSubmission triggered")
		failpoint.Return(errors.New("failpoint error after submission"))
	})

	// Phase 2: Wait for all jobs to complete (delegated to monitor)
	err = o.monitor.WaitForJobs(ctx, jobs)
	if err != nil && !common.IsContextCanceledError(err) {
		o.logger.Warn("job monitoring failed, cancelling remaining jobs", zap.Error(err))
		cancelCtx, cancel := context.WithTimeout(context.Background(), cancelTimeout)
		defer cancel()
		if cancelErr := o.Cancel(cancelCtx); cancelErr != nil {
			o.logger.Warn("failed to cancel jobs after monitor error", zap.Error(cancelErr))
		}
	}
	return err
}

// Cancel cancels jobs only after their checkpoint identities have been validated.
func (o *DefaultJobOrchestrator) Cancel(ctx context.Context) error {
	// Importer.Run also calls Cancel on context cancellation before or during
	// preflight. The submitter's restored group must remain untouched until the
	// entire batch has passed identity validation.
	if !o.checkpointsValidated {
		return nil
	}
	groupKey := o.getGroupKey()
	if groupKey == "" {
		o.logger.Warn("no group key found, skip cancelling jobs")
		return nil
	}

	o.logger.Info("cancelling import jobs", zap.String("groupKey", groupKey))
	statusByID, cancelledJobs, err := o.cancelJobsInGroup(ctx, groupKey)

	updateErr := o.updateCheckpointsAfterCancel(ctx, groupKey, statusByID, cancelledJobs)
	if updateErr != nil {
		if err != nil {
			o.logger.Warn("failed to update checkpoints after cancelling jobs", zap.String("groupKey", groupKey), zap.NamedError("cancelErr", err), zap.NamedError("updateErr", updateErr))
		} else {
			o.logger.Warn("failed to update checkpoints after cancelling jobs", zap.String("groupKey", groupKey), zap.Error(updateErr))
		}
	}
	if err == nil {
		err = updateErr
	}
	return err
}

func (o *DefaultJobOrchestrator) getGroupKey() string {
	if len(o.activeJobs) > 0 {
		return o.activeJobs[0].GroupKey
	}
	if o.submitter != nil {
		return o.submitter.GetGroupKey()
	}
	return ""
}

func (o *DefaultJobOrchestrator) cancelJobsInGroup(ctx context.Context, groupKey string) (map[int64]*importsdk.JobStatus, map[int64]struct{}, error) {
	var firstErr error
	statusByID := make(map[int64]*importsdk.JobStatus)
	cancelledJobs := make(map[int64]struct{})

	statuses, err := o.sdk.GetJobsByGroup(ctx, groupKey)
	if err != nil {
		o.logger.Warn("failed to get group jobs status", zap.Error(err), zap.String("groupKey", groupKey))
		return statusByID, cancelledJobs, err
	}

	for _, st := range statuses {
		statusByID[st.JobID] = st
		if st.IsCompleted() {
			continue
		}
		if err := o.cancelJobWithRetry(ctx, st.JobID); err != nil {
			o.logger.Warn("failed to cancel job", zap.Int64("jobID", st.JobID), zap.Error(err))
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		cancelledJobs[st.JobID] = struct{}{}
	}
	return statusByID, cancelledJobs, firstErr
}

func (o *DefaultJobOrchestrator) cancelJobWithRetry(ctx context.Context, jobID int64) error {
	var (
		err     error
		backoff = cancelJobRetryBaseBackoff
	)

	for attempt := range cancelJobMaxRetry {
		if ctx.Err() != nil {
			return errors.Trace(ctx.Err())
		}

		err = o.sdk.CancelJob(ctx, jobID)
		if err == nil {
			return nil
		}
		if !shouldRetryCancelJobErr(err) || attempt == cancelJobMaxRetry-1 {
			return err
		}

		o.logger.Warn("cancel job failed, retrying", zap.Int64("jobID", jobID), zap.Int("attempt", attempt+1), zap.Error(err))

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Trace(ctx.Err())
		case <-timer.C:
		}
		backoff = min(backoff*2, cancelJobRetryMaxBackoff)
	}
	return err
}

func shouldRetryCancelJobErr(err error) bool {
	// In next-gen kernel, job creation and DXF task submission may happen in
	// separate transactions (cross keyspace). If `CANCEL IMPORT JOB` is issued in
	// between, TiDB may return "task not found" which is transient.
	if strings.Contains(strings.ToLower(err.Error()), "task not found") {
		return true
	}
	return common.IsRetryableError(err)
}

func (o *DefaultJobOrchestrator) updateCheckpointsAfterCancel(
	ctx context.Context,
	groupKey string,
	statusByID map[int64]*importsdk.JobStatus,
	cancelledJobs map[int64]struct{},
) error {
	var firstErr error
	// Update checkpoints based on final job status.
	// Use activeJobs as the source for table names.
	for _, job := range o.activeJobs {
		if job == nil || job.TableMeta == nil || job.JobID <= 0 {
			continue
		}
		tableName := common.UniqueTable(job.TableMeta.Database, job.TableMeta.Table)
		st := statusByID[job.JobID]

		var cpStatus CheckpointStatus
		var cpMessage string
		switch {
		case st != nil && st.IsFinished():
			cpStatus = CheckpointStatusFinished
		case st != nil && st.IsFailed():
			cpStatus = CheckpointStatusFailed
			cpMessage = st.ResultMessage
		case st != nil && st.IsCancelled():
			cpStatus = CheckpointStatusFailed
			cpMessage = cancelledByUserMessage
		default:
			// Job was cancelled but status not yet updated, or job not found
			if _, ok := cancelledJobs[job.JobID]; !ok {
				continue
			}
			cpStatus = CheckpointStatusFailed
			cpMessage = cancelledByUserMessage
		}

		if err := o.cpMgr.Update(ctx, &TableCheckpoint{
			TableName:      tableName,
			JobID:          job.JobID,
			Status:         cpStatus,
			Message:        cpMessage,
			GroupKey:       groupKey,
			ImportIdentity: job.ImportIdentity,
		}); err != nil {
			o.logger.Warn("failed to update checkpoint", zap.String("table", tableName), zap.Int64("jobID", job.JobID), zap.Error(err))
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (o *DefaultJobOrchestrator) submitAllJobs(ctx context.Context, tables []preparedTable) ([]*ImportJob, error) {
	var (
		mu   sync.Mutex
		jobs []*ImportJob
	)
	appendJob := func(job *ImportJob) {
		mu.Lock()
		jobs = append(jobs, job)
		mu.Unlock()
	}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(o.submitConcurrency)

	// Note: In Go 1.22+, the loop variable 'table' is scoped to each iteration,
	// so it is safe to capture directly in the goroutine below.
	for _, prepared := range tables {
		table, cp := prepared.table, prepared.checkpoint
		if len(table.DataFiles) == 0 || table.TotalSize == 0 {
			o.logger.Info("skipping table with no data", zap.String("database", table.Database), zap.String("table", table.Table))
			continue
		}
		eg.Go(func() error {
			logger := o.logger.With(zap.String("database", table.Database), zap.String("table", table.Table))

			if cp != nil && cp.Status == CheckpointStatusFinished {
				logger.Info("table already completed in previous run")
				return nil
			}

			if cp != nil && cp.JobID > 0 && cp.Status == CheckpointStatusRunning {
				// Resume existing running job
				logger.Info("resuming previously running job", zap.Int64("jobID", cp.JobID))
				appendJob(&ImportJob{
					JobID:          cp.JobID,
					TableMeta:      table,
					GroupKey:       o.submitter.GetGroupKey(),
					ImportIdentity: prepared.identity,
				})
				return nil
			}

			// Need to submit new job
			// This handles: no checkpoint, failed checkpoint, or cancelled checkpoint
			if cp != nil {
				logger.Info("previous job failed or cancelled, submitting new job",
					zap.String("previousStatus", cp.Status.String()),
					zap.Int64("previousJobID", cp.JobID),
				)
			} else {
				logger.Info("submitting new import job")
			}

			if err := egCtx.Err(); err != nil {
				return errors.Trace(err)
			}

			submitCtx, cancel := newStartedSubmitContext(ctx)
			defer cancel()

			job, err := o.submitter.SubmitTable(submitCtx, table)
			if err != nil {
				return errors.Annotatef(err, "submit table %s.%s", table.Database, table.Table)
			}

			job.ImportIdentity = prepared.identity
			appendJob(job)
			recordCtx, cancelRecord := newSubmissionRecordContext(ctx)
			defer cancelRecord()
			if err := o.recordSubmission(recordCtx, job); err != nil {
				return errors.Annotatef(err, "record submission for %s.%s", table.Database, table.Table)
			}
			return nil
		})
	}

	err := eg.Wait()
	return jobs, err
}

func (o *DefaultJobOrchestrator) recordSubmission(ctx context.Context, job *ImportJob) error {
	return o.cpMgr.Update(ctx, &TableCheckpoint{
		TableName:      common.UniqueTable(job.TableMeta.Database, job.TableMeta.Table),
		JobID:          job.JobID,
		Status:         CheckpointStatusRunning,
		GroupKey:       job.GroupKey,
		ImportIdentity: job.ImportIdentity,
	})
}

func getSubmitGraceTimeout() time.Duration {
	graceTimeout := submitGraceTimeout
	failpoint.Inject("setSubmitGraceTimeout", func(val failpoint.Value) {
		parsedTimeout, err := time.ParseDuration(val.(string))
		if err == nil {
			graceTimeout = parsedTimeout
		}
	})
	return graceTimeout
}

// newStartedSubmitContext is used for submits that have already started.
// We cannot keep using the parent errgroup context here, because a sibling
// submit failure or parent cancellation would abort this request immediately
// and we could return before receiving the detached job ID. Instead, keep the
// started submit alive for a bounded grace period that begins when the parent
// context is canceled.
func newStartedSubmitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	graceCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		timer := time.NewTimer(getSubmitGraceTimeout())
		defer timer.Stop()

		select {
		case <-graceCtx.Done():
		case <-timer.C:
			cancel()
		}
	})
	return graceCtx, func() {
		stop()
		cancel()
	}
}

func newSubmissionRecordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), getSubmitGraceTimeout())
}
