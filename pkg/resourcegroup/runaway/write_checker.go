// Copyright 2026 PingCAP, Inc.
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

package runaway

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/util"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

// WriteChecker belongs to one autocommit attempt. Only its execution goroutine
// can enter commit. Observation and background cancellation can run concurrently.
type WriteChecker struct {
	*Checker
	RUDetails  *util.RUDetails
	cfg        *rmclient.RUConfig
	watchGroup string
	execution  context.Context
	stop       context.CancelFunc
	mu         sync.Mutex
	cancel     func()
	protected  bool
	finished   atomic.Bool
	cause      string
}

// SetPriorWriteRU snapshots the failed attempt for admission before publishing
// the checker. Statement summaries and TopRU already recorded that attempt.
func (r *Checker) SetPriorWriteRU(ru *util.RUDetails) {
	if r.ruThreshold > 0 {
		r.priorWriteRU = ru.Clone()
	}
}

// NewWriteChecker binds a matched statement to its own cancellation callback.
// BeforeExecutor must have completed before publishing the checker to KV workers.
func (r *Checker) NewWriteChecker(ctx context.Context, ru *util.RUDetails, cancel func(), watchGroup string) *WriteChecker {
	execution, stop := context.WithCancel(context.WithValue(ctx, util.RUDetailsCtxKey, ru))
	w := &WriteChecker{Checker: r, RUDetails: ru, cancel: cancel, watchGroup: watchGroup, execution: execution, stop: stop}
	if r.settings != nil && r.ruThreshold > 0 && r.manager.ResourceGroupCtl.GetRUVersion() == rmclient.RUVersionV1 {
		w.cfg = r.manager.ResourceGroupCtl.GetConfig()
	}
	return w
}

// ExecutionContext carries cancellation and resource usage for foreground execution.
func (w *WriteChecker) ExecutionContext() context.Context {
	return w.execution
}

// CommitContext carries attempt cancellation and usage while preserving the caller's commit values.
func (w *WriteChecker) CommitContext(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.WithValue(ctx, util.RUDetailsCtxKey, w.RUDetails))
	stop := context.AfterFunc(w.execution, cancel)
	if w.execution.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}

// InstallResourceOptions binds a transaction or snapshot before execution.
func (w *WriteChecker) InstallResourceOptions(target kv.OptionSetter) {
	target.SetOption(kv.WriteResourceContext, kv.WriteResourceOptions{
		Provider:    w.snapshot,
		ScanContext: w.execution,
	})
}

func (w *WriteChecker) snapshot() (string, uint64) {
	w.observe(0)
	group, priority := w.watchGroup, noPriorityOverride
	if w.watchAction == rmpb.RunawayAction_CoolDown {
		priority = cooldownPriority
	}
	if w.isMarkedByIdentifyInRunawaySettings() {
		switch w.settings.Action {
		case rmpb.RunawayAction_CoolDown:
			priority = cooldownPriority
		case rmpb.RunawayAction_SwitchGroup:
			if target := w.ruleSwitchGroup(); target != "" {
				group = target
			}
		}
	}
	return group, priority
}

// NeedsCommitEstimate enables mutation accounting only for RU rules.
func (w *WriteChecker) NeedsCommitEstimate() bool {
	return w.cfg != nil && !w.isMarkedByIdentifyInRunawaySettings()
}

func (w *WriteChecker) observe(remaining float64) {
	if w.finished.Load() || w.settings == nil || w.isMarkedByIdentifyInRunawaySettings() {
		return
	}
	now := time.Now()
	cause := w.exceedsThresholds(now, w.RUDetails, w.ProcessedKeys())
	if cause == "" && remaining > 0 && w.ruThreshold > 0 {
		actual := w.totalRU(w.RUDetails)
		if actual+remaining >= float64(w.ruThreshold) {
			cause = fmt.Sprintf("Projected RU = %.2f actual + %.2f estimated commit WRU (limit %d)", actual, remaining, w.ruThreshold)
		}
	}
	if cause != "" {
		w.mu.Lock()
		// Publish the action with the cause before releasing the admission lock.
		if w.finished.Load() || !w.markedByIdentifyInRunawaySettings.CompareAndSwap(false, true) {
			w.mu.Unlock()
			return
		}
		w.cause = cause
		w.mu.Unlock()
		w.recordIdentification(&now, cause)
	}
}

func (w *WriteChecker) killErrorLocked() error {
	if w.isMarkedByIdentifyInRunawaySettings() && w.settings.Action == rmpb.RunawayAction_Kill {
		cause := w.cause
		if cause == "" {
			cause = "threshold exceeded on an earlier attempt"
		}
		return exeerrors.ErrResourceGroupQueryRunawayInterrupted.FastGenByArgs(cause)
	}
	return nil
}

// BeforeCommit is the last cancellable checkpoint for this attempt.
func (w *WriteChecker) BeforeCommit(cost transaction.CommitCost) error {
	w.observe(cost.EstimatedWRU(w.cfg))
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.protected {
		return nil
	}
	if err := w.killErrorLocked(); err != nil {
		return err
	}
	w.protected = true
	return nil
}

// CheckRuleKillAction delivers cancellation to this execution, under the same
// lock as commit admission. The caller must never issue a connection-wide kill.
func (w *WriteChecker) CheckRuleKillAction() (string, bool) {
	w.observe(0)
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.protected && !w.finished.Load() && w.cancel != nil && w.killErrorLocked() != nil {
		w.cancel()
		w.cancel = nil
		if w.stop != nil {
			w.stop()
		}
	}
	return "", false
}

// Finish records any last foreground consumption without changing the result.
func (w *WriteChecker) Finish() {
	w.observe(0)
	w.mu.Lock()
	w.finished.Store(true)
	w.cancel = nil
	if w.stop != nil {
		w.stop()
	}
	w.mu.Unlock()
}

// BeforeCopRequest applies the same published action as other foreground KV batches.
func (w *WriteChecker) BeforeCopRequest(req *tikvrpc.Request) error {
	group, priority := w.snapshot()
	if group != "" {
		req.ResourceControlContext.ResourceGroupName = group
	}
	if priority != noPriorityOverride {
		req.ResourceControlContext.OverridePriority = priority
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.protected || w.finished.Load() {
		return nil
	}
	w.setCopDeadline(req, time.Now())
	return w.killErrorLocked()
}

// ProcessedKeys returns the scan count to carry into a statement retry.
func (w *WriteChecker) ProcessedKeys() int64 {
	return atomic.LoadInt64(&w.totalProcessedKeys)
}

// ResetTotalProcessedKeys is a no-op for writes. Each Cop iterator calls it
// when it finishes, but all readers share the statement's processed-key limit.
func (*WriteChecker) ResetTotalProcessedKeys() {}

// CheckThresholds consumes only Cop's processed-key delta. RUDetails is cumulative.
func (w *WriteChecker) CheckThresholds(_ *util.RUDetails, keys int64, err error) error {
	atomic.AddInt64(&w.totalProcessedKeys, keys)
	w.observe(0)
	if err != nil && !isCopDeadlineError(err) {
		return err
	}
	if killErr := w.ExecutionError(); killErr != nil {
		return killErr
	}
	return err
}

// ExecutionError returns a runaway kill only while the attempt is cancellable.
func (w *WriteChecker) ExecutionError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.protected || w.finished.Load() {
		return nil
	}
	return w.killErrorLocked()
}

// WatchSwitchGroup preserves the matched group's identity when retrying an autocommit statement.
func (w *WriteChecker) WatchSwitchGroup() string {
	return w.watchGroup
}
