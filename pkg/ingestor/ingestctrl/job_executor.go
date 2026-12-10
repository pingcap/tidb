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

package ingestctrl

import (
	"context"
	goerrors "errors"
	"io"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/util/injectfailpoint"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

const defaultKVBatchCount = 512

// regionJobBackend performs storage-specific operations without scheduling jobs
// or changing their stages. Write results remain on the job across worker retries.
type regionJobBackend interface {
	preRunJob(context.Context, *regionJob) error
	write(context.Context, *regionJob) (*tikvWriteResult, error)
	ingest(context.Context, *regionJob) error
}

// regionJobExecutor advances a job through write and ingest stages. It borrows
// its backend and keeps all per-job progress on the job itself.
type regionJobExecutor struct {
	backend regionJobBackend
}

func validateIngestCommitTS(dataCommitTS uint64) error {
	intest.AssertFunc(func() bool {
		timeOfTS := oracle.GetTimeFromTS(dataCommitTS)
		now := time.Now()
		if timeOfTS.Sub(now) > time.Hour {
			return false
		}
		if now.Sub(timeOfTS) > 24*time.Hour {
			return false
		}
		return true
	}, "TS used in import should in [now-1d, now+1h], but got %d", dataCommitTS)
	if dataCommitTS == 0 {
		return errors.New("data commitTS is 0")
	}
	return nil
}

// runJob handles a regionJob and tries to convert it to ingested stage.
// If non-retryable error occurs, it will return the error.
// If retryable error occurs, it will return nil and caller should check the stage
// of the regionJob to determine what to do with it.
func (w *regionJobExecutor) runJob(ctx context.Context, job *regionJob) error {
	failpoint.Inject("mockRunJobSucceed", func(_ failpoint.Value) {
		job.restartWriting()
		failpoint.Return(nil)
	})

	if err := w.backend.preRunJob(ctx, job); err != nil {
		return err
	}

	for {
		// A retried job may already be in wrote stage.
		if job.stage == regionScanned {
			if err := w.runWriteStage(ctx, job); err != nil {
				return err
			}
			if job.stage != wrote && job.stage != ingested {
				return nil
			}
		}

		// if the job is empty, it might go to ingested stage directly.
		if job.stage == wrote {
			if err := w.runIngestStage(ctx, job); err != nil {
				return err
			}
		}
		// if the stage is not ingested, it means some error happened, the job should
		// be sent back to caller to retry later, else we handle remaining data.
		if job.stage != ingested {
			return nil
		}

		if job.writeResult == nil || job.writeResult.remainingStartKey == nil {
			return nil
		}
		// partially write and ingest, update the job key range and continue
		job.keyRange.Start = job.writeResult.remainingStartKey
		job.restartWriting()
	}
}

// runWriteStage advances the job to wrote (or ingested for an empty job), or
// leaves it in a retry stage with lastRetryableErr set.
func (w *regionJobExecutor) runWriteStage(ctx context.Context, job *regionJob) error {
	// TiKV is responsible for cleaning up any pairs written before an error.

	// If PD has not received a region heartbeat, such as after leader failover,
	// the region may have no leader. Check store ID because PD can return an
	// empty Peer instead of nil; GetStoreId handles both, and valid IDs are > 0.
	if job.region.Leader.GetStoreId() == 0 {
		job.lastRetryableErr = errdef.ErrNoLeader.GenWithStackByArgs(job.region.Region.GetId())
		job.requestRescan()
		return nil
	}
	res, err := w.writeWithTimeout(ctx, job)
	err = injectfailpoint.DXFRandomErrorWithOnePercentWrapper(err)
	if err != nil {
		if !w.isRetryableImportTiKVError(err) {
			return err
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()
		// currently only one case will restart write
		if strings.Contains(err.Error(), "RequestTooNew") {
			// TiKV hasn't synced the newest region info with PD, it's ok to
			// rewrite without rescan.
			job.restartWriting()
		} else {
			job.requestRescan()
		}
		job.lastRetryableErr = err
		tidblogutil.Logger(ctx).Warn("meet retryable error when writing to TiKV",
			log.ShortError(err), zap.Stringer("job stage", job.stage))
		return nil
	}
	if res.emptyJob {
		job.completeIngest()
	} else {
		job.recordWriteResult(res)
	}
	return nil
}

// runIngestStage advances the job to ingested, or leaves it in a retry stage
// with lastRetryableErr set. A retry may leave the job in wrote stage.
func (w *regionJobExecutor) runIngestStage(ctx context.Context, job *regionJob) error {
	err := w.backend.ingest(ctx, job)
	err = injectfailpoint.DXFRandomErrorWithOnePercentWrapper(err)
	if err != nil {
		if !w.isRetryableImportTiKVError(err) {
			return err
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()

		newRegion, nextStage := getNextStageOnIngestError(err)
		switch nextStage {
		case regionScanned:
			job.restartWriting()
		case needRescan:
			job.requestRescan()
		case wrote:
			// Retry ingestion with the existing write result and region.
		}
		if newRegion != nil {
			job.region = newRegion
		}
		job.lastRetryableErr = err

		tidblogutil.Logger(ctx).Warn("meet retryable error when ingesting, will handle the job later",
			log.ShortError(err), zap.Stringer("job stage", job.stage),
			job.region.ToZapFields(),
			logutil.Key("start", job.keyRange.Start),
			logutil.Key("end", job.keyRange.End))
		return nil
	}
	job.completeIngest()
	return nil
}

func (w *regionJobExecutor) writeWithTimeout(
	ctx context.Context,
	job *regionJob,
) (ret *tikvWriteResult, err error) {
	// set a timeout for the write operation, if it takes too long, we will
	// return with common.ErrWriteTooSlow and let caller retry the whole job
	// instead of being stuck forever.
	timeout := 15 * time.Minute
	failpoint.Inject("shortWaitNTimeout", func(val failpoint.Value) {
		ms := val.(int)
		timeout = time.Duration(ms) * time.Millisecond
	})
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, common.ErrWriteTooSlow)
	defer cancel()

	ret, err = w.backend.write(ctx, job)
	if err == nil {
		return ret, nil
	}
	if errors.Cause(err) == context.DeadlineExceeded {
		if cause := context.Cause(ctx); goerrors.Is(cause, common.ErrWriteTooSlow) {
			tidblogutil.Logger(ctx).Info("experiencing a wait timeout while writing to TiKV")
			err = errors.Trace(cause)
		}
	}
	return ret, err
}

func (*regionJobExecutor) isRetryableImportTiKVError(err error) bool {
	err = errors.Cause(err)
	// io.EOF is not retryable in normal case
	// but on TiKV restart, if we're writing to TiKV(through GRPC)
	// it might return io.EOF(it's GRPC Unavailable in most case),
	// we need to retry on this error.
	// see SendMsg in https://pkg.go.dev/google.golang.org/grpc#ClientStream
	if err == io.EOF {
		return true
	}
	return common.IsRetryableError(err)
}
