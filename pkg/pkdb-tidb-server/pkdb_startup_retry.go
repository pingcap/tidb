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

package tidbserver

import (
	"context"
	stderrs "errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/mppcoordmanager"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/copr"
	drivererr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/util/logutil"
	tikverr "github.com/tikv/client-go/v2/error"
	pderr "github.com/tikv/pd/client/errs"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	startupRetryInitialBackoff = 200 * time.Millisecond
	startupRetryMaxBackoff     = 2 * time.Second
	startupRetryMaxElapsed     = 90 * time.Second
)

type startupRetryConfig struct {
	initialBackoff time.Duration
	maxBackoff     time.Duration
	maxElapsed     time.Duration
	now            func() time.Time
	sleep          func(ctx context.Context, d time.Duration) error
}

func defaultStartupRetryConfig() startupRetryConfig {
	return startupRetryConfig{
		initialBackoff: startupRetryInitialBackoff,
		maxBackoff:     startupRetryMaxBackoff,
		maxElapsed:     startupRetryMaxElapsed,
		now:            time.Now,
		sleep:          sleepWithContext,
	}
}

type startupDeps struct {
	newStore          func(fullPath string) (kv.Storage, error)
	runMPPProber      func()
	stopMPPProber     func()
	runMPPCoord       func()
	stopMPPCoord      func()
	startOwnerManager func(ctx context.Context, storage kv.Storage) error
	closeOwnerManager func()
	bootstrapSession  func(storage kv.Storage) (*domain.Domain, error)
}

func defaultStartupDeps() startupDeps {
	return startupDeps{
		newStore:          kvstore.New,
		runMPPProber:      copr.GlobalMPPFailedStoreProber.Run,
		stopMPPProber:     copr.GlobalMPPFailedStoreProber.Stop,
		runMPPCoord:       mppcoordmanager.InstanceMPPCoordinatorManager.Run,
		stopMPPCoord:      mppcoordmanager.InstanceMPPCoordinatorManager.Stop,
		startOwnerManager: ddl.StartOwnerManager,
		closeOwnerManager: ddl.CloseOwnerManager,
		bootstrapSession:  session.BootstrapSession,
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func walkErrorChain(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}
	const (
		maxDepth  = 128
		maxVisits = 256
	)
	type frame struct {
		err   error
		depth int
	}
	stack := []frame{{err: err, depth: 0}}
	visits := 0
	for len(stack) > 0 && visits < maxVisits {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur.err == nil || cur.depth > maxDepth {
			continue
		}
		visits++
		if match(cur.err) {
			return true
		}
		pushed := false
		if next := stderrs.Unwrap(cur.err); next != nil {
			stack = append(stack, frame{err: next, depth: cur.depth + 1})
			pushed = true
		}
		if multi, ok := cur.err.(interface{ Unwrap() []error }); ok {
			for _, sub := range multi.Unwrap() {
				if sub != nil {
					stack = append(stack, frame{err: sub, depth: cur.depth + 1})
					pushed = true
				}
			}
		}
		// Only fall back to Cause() when Unwrap() yielded no child error;
		// pingcap/errors implements both Unwrap() and Cause() returning the
		// same inner error, so pushing both would branch exponentially.
		if !pushed {
			if causer, ok := cur.err.(interface{ Cause() error }); ok {
				if cause := causer.Cause(); cause != nil {
					stack = append(stack, frame{err: cause, depth: cur.depth + 1})
				}
			}
		}
	}
	return false
}

func isCanceledStartupError(err error) bool {
	if err == context.Canceled {
		return true
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.Canceled {
		return true
	}
	return false
}

func isTransientStartupLeafError(err error) bool {
	if err == context.DeadlineExceeded {
		return true
	}
	if kv.IsTxnRetryableError(err) {
		return true
	}
	for _, target := range []*terror.Error{
		drivererr.ErrRegionUnavailable,
		drivererr.ErrTiKVServerTimeout,
		drivererr.ErrTiKVServerBusy,
		drivererr.ErrPDServerTimeout,
		drivererr.ErrTiKVStaleCommand,
		drivererr.ErrTokenLimit,
		drivererr.ErrTiKVMaxTimestampNotSynced,
		drivererr.ErrResolveLockTimeout,
		drivererr.ErrLockWaitTimeout,
		drivererr.ErrResourceGroupConfigUnavailable,
		drivererr.ErrResourceGroupThrottled,
	} {
		if terror.ErrorEqual(err, target) {
			return true
		}
	}
	for _, target := range []*errors.Error{
		pderr.ErrClientGetProtoClient,
		pderr.ErrClientGetMetaStorageClient,
		pderr.ErrClientCreateTSOStream,
		pderr.ErrClientTSOStreamClosed,
		pderr.ErrClientGetTSOTimeout,
		pderr.ErrClientGetTSO,
		pderr.ErrClientGetMinTSO,
		pderr.ErrClientGetLeader,
		pderr.ErrClientGetMember,
		pderr.ErrClientGetClusterInfo,
		pderr.ErrClientUpdateMember,
		pderr.ErrClientNoAvailableMember,
		pderr.ErrClientNoTargetMember,
		pderr.ErrClientGetServingEndpoint,
		pderr.ErrClientResourceGroupConfigUnavailable,
		pderr.ErrClientResourceGroupThrottled,
	} {
		if target.Equal(err) {
			return true
		}
	}
	switch err {
	case tikverr.ErrRegionUnavailable,
		tikverr.ErrTiKVServerTimeout,
		tikverr.ErrTiKVServerBusy,
		tikverr.ErrTiKVStaleCommand,
		tikverr.ErrTiKVMaxTimestampNotSynced,
		tikverr.ErrResolveLockTimeout,
		tikverr.ErrLockWaitTimeout,
		io.EOF,
		io.ErrUnexpectedEOF,
		syscall.ECONNREFUSED,
		syscall.ECONNRESET,
		syscall.EPIPE:
		return true
	}
	var pdTimeout *tikverr.ErrPDServerTimeout
	if stderrs.As(err, &pdTimeout) {
		return true
	}
	var tokenLimit *tikverr.ErrTokenLimit
	if stderrs.As(err, &tokenLimit) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
			return true
		}
	}
	var netErr net.Error
	if stderrs.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return false
}

// isRetryableStartupError returns true only for transient storage, PD/TiKV,
// Raft region availability, or network errors that can recover after a brief
// restart or leader election window. Context cancellation and configuration
// errors fail fast.
func isRetryableStartupError(err error) bool {
	if err == nil {
		return false
	}
	if walkErrorChain(err, isCanceledStartupError) {
		return false
	}
	return walkErrorChain(err, isTransientStartupLeafError)
}

func retryStartupStep[T any](
	ctx context.Context,
	step string,
	cfg startupRetryConfig,
	fn func() (T, error),
) (T, error) {
	var zero T
	retryCtx := ctx
	if retryCtx == nil {
		retryCtx = context.Background()
	}
	nowFn := cfg.now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := cfg.sleep
	if sleepFn == nil {
		sleepFn = sleepWithContext
	}
	backoff := cfg.initialBackoff
	if backoff <= 0 {
		backoff = startupRetryInitialBackoff
	}
	maxBackoff := cfg.maxBackoff
	if maxBackoff < backoff {
		maxBackoff = backoff
	}
	startTime := nowFn()

	for attempt := 1; ; attempt++ {
		if err := retryCtx.Err(); err != nil {
			return zero, err
		}
		res, err := fn()
		if err == nil {
			if attempt > 1 {
				logutil.BgLogger().Info("tidb startup step succeeded after retry",
					zap.String("step", step),
					zap.Int("attempts", attempt),
					zap.Duration("elapsed", nowFn().Sub(startTime)))
			}
			return res, nil
		}
		if ctxErr := retryCtx.Err(); ctxErr != nil {
			return zero, ctxErr
		}
		if !isRetryableStartupError(err) {
			return zero, err
		}
		elapsed := nowFn().Sub(startTime)
		if elapsed >= cfg.maxElapsed {
			logutil.BgLogger().Error("tidb startup step exhausted retry budget",
				zap.String("step", step),
				zap.Int("attempts", attempt),
				zap.Duration("elapsed", elapsed),
				zap.Error(err))
			return zero, err
		}
		wait := backoff
		if remaining := cfg.maxElapsed - elapsed; wait > remaining {
			wait = remaining
		}
		logutil.BgLogger().Warn("tidb startup step failed with transient error, retrying",
			zap.String("step", step),
			zap.Int("attempt", attempt),
			zap.Duration("backoff", wait),
			zap.Duration("elapsed", elapsed),
			zap.Error(err))
		if sleepErr := sleepFn(retryCtx, wait); sleepErr != nil {
			return zero, sleepErr
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func buildStoreFullPath(keyspaceName string) string {
	cfg := config.GetGlobalConfig()
	if keyspaceName == "" {
		return fmt.Sprintf("%s://%s", cfg.Store, cfg.Path)
	}
	return fmt.Sprintf("%s://%s?keyspaceName=%s", cfg.Store, cfg.Path, keyspaceName)
}

func createStoreDDLOwnerMgrAndDomainWithContext(ctx context.Context, keyspaceName string) (kv.Storage, *domain.Domain, error) {
	return createStoreDDLOwnerMgrAndDomainWithDeps(
		ctx,
		buildStoreFullPath(keyspaceName),
		defaultStartupRetryConfig(),
		defaultStartupDeps(),
	)
}

func createStoreDDLOwnerMgrAndDomainWithDeps(
	ctx context.Context,
	fullPath string,
	retryCfg startupRetryConfig,
	deps startupDeps,
) (retStorage kv.Storage, retDom *domain.Domain, retErr error) {
	var (
		storage         kv.Storage
		mppStarted      bool
		ownerMgrStarted bool
	)
	defer func() {
		if retErr == nil {
			return
		}
		if ownerMgrStarted && deps.closeOwnerManager != nil {
			deps.closeOwnerManager()
		}
		if mppStarted {
			if deps.stopMPPProber != nil {
				deps.stopMPPProber()
			}
			if deps.stopMPPCoord != nil {
				deps.stopMPPCoord()
			}
		}
		if storage != nil {
			terror.Log(errors.Trace(storage.Close()))
		}
	}()

	storage, err := retryStartupStep(ctx, "open kv storage", retryCfg, func() (kv.Storage, error) {
		return deps.newStore(fullPath)
	})
	if err != nil {
		return nil, nil, err
	}

	if deps.runMPPProber != nil {
		deps.runMPPProber()
	}
	if deps.runMPPCoord != nil {
		deps.runMPPCoord()
	}
	mppStarted = true

	// Keep context.Background() for the owner manager's own lifecycle so
	// shutdown ordering stays controlled by cleanup(), while retrying transient
	// startup failures under ctx.
	_, err = retryStartupStep(ctx, "start ddl owner manager", retryCfg, func() (struct{}, error) {
		return struct{}{}, deps.startOwnerManager(context.Background(), storage)
	})
	if err != nil {
		return nil, nil, err
	}
	ownerMgrStarted = true

	// Bootstrap a session to load information schema.
	dom, err := retryStartupStep(ctx, "bootstrap session", retryCfg, func() (*domain.Domain, error) {
		return deps.bootstrapSession(storage)
	})
	if err != nil {
		return nil, nil, err
	}

	return storage, dom, nil
}
