// Copyright 2025 PingCAP, Inc.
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
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

func TestActiveGroupCounterOrdering(t *testing.T) {
	t.Run("NormalOrder", func(t *testing.T) {
		m := &Manager{}
		group := "rg_normal"
		// Simulate insertion callback: +1
		counter, _ := m.loadOrStoreActiveCounter(group)
		counter.Add(1)
		// Simulate eviction callback: -1
		counter, _ = m.loadOrStoreActiveCounter(group)
		counter.Add(-1)
		assert.Equal(t, int64(0), m.getActiveWatchCount(group))
	})

	t.Run("ReversedOrder", func(t *testing.T) {
		m := &Manager{}
		group := "rg_reversed"
		// Simulate eviction callback arriving before insertion callback: -1 first
		counter, _ := m.loadOrStoreActiveCounter(group)
		counter.Add(-1)
		// Then insertion callback: +1
		counter, _ = m.loadOrStoreActiveCounter(group)
		counter.Add(1)
		assert.Equal(t, int64(0), m.getActiveWatchCount(group))
	})

	t.Run("NonExistentGroup", func(t *testing.T) {
		m := &Manager{}
		assert.Equal(t, int64(0), m.getActiveWatchCount("no_such_group"))
	})

	t.Run("ConcurrentInsertionAndEviction", func(t *testing.T) {
		m := &Manager{}
		group := "rg_concurrent"
		const n = 1000
		var wg sync.WaitGroup
		wg.Add(2 * n)
		for range n {
			go func() {
				defer wg.Done()
				c, _ := m.loadOrStoreActiveCounter(group)
				c.Add(1)
			}()
			go func() {
				defer wg.Done()
				c, _ := m.loadOrStoreActiveCounter(group)
				c.Add(-1)
			}()
		}
		wg.Wait()
		assert.Equal(t, int64(0), m.getActiveWatchCount(group))
	})
}

func TestConcurrentResetAndCheckThresholds(t *testing.T) {
	checker := &Checker{}

	// Simulate concurrent calls to ResetTotalProcessedKeys and CheckThresholds
	var wg sync.WaitGroup
	numGoroutines := 5
	processKeys := int64(10)

	// Goroutines for CheckThresholds
	for range numGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = checker.CheckThresholds(&util.RUDetails{}, processKeys, nil)
			}
		}()
	}

	// Goroutines for ResetTotalProcessedKeys
	for range numGoroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				checker.ResetTotalProcessedKeys()
				time.Sleep(time.Millisecond) // simulate some delay
			}
		}()
	}

	// Wait for all goroutines to finish
	wg.Wait()

	// Final check to ensure no race conditions occurred
	finalValue := atomic.LoadInt64(&checker.totalProcessedKeys)
	assert.GreaterOrEqual(t, finalValue, int64(0), "unexpected negative totalProcessedKeys value")
}

func TestNewChecker(t *testing.T) {
	t.Run("NilSettings", func(t *testing.T) {
		c := NewChecker(nil, "rg", nil, "SELECT 1", "sql_d", "plan_d", time.Now())
		assert.True(t, c.deadline.IsZero())
		assert.Equal(t, int64(0), c.ruThreshold)
		assert.Equal(t, int64(0), c.processedKeysThreshold)
		assert.Nil(t, c.settings)
	})

	t.Run("WithAllThresholds", func(t *testing.T) {
		start := time.Now()
		settings := &rmpb.RunawaySettings{
			Rule: &rmpb.RunawayRule{
				ExecElapsedTimeMs: 5000,
				RequestUnit:       1000,
				ProcessedKeys:     500,
			},
		}
		c := NewChecker(nil, "rg", settings, "SELECT 1", "sql_d", "plan_d", start)
		assert.Equal(t, start.Add(5000*time.Millisecond), c.deadline)
		assert.Equal(t, int64(1000), c.ruThreshold)
		assert.Equal(t, int64(500), c.processedKeysThreshold)
	})

	t.Run("ZeroElapsedTimeSkipsDeadline", func(t *testing.T) {
		settings := &rmpb.RunawaySettings{
			Rule: &rmpb.RunawayRule{
				ExecElapsedTimeMs: 0,
				ProcessedKeys:     500,
			},
		}
		c := NewChecker(nil, "rg", settings, "SELECT 1", "sql_d", "plan_d", time.Now())
		assert.True(t, c.deadline.IsZero())
		assert.Equal(t, int64(500), c.processedKeysThreshold)
	})
}

func TestExceedsThresholds(t *testing.T) {
	t.Run("NoThresholds", func(t *testing.T) {
		c := &Checker{}
		assert.Empty(t, c.exceedsThresholds(time.Now(), nil, 0))
	})

	t.Run("DeadlineExceeded", func(t *testing.T) {
		c := &Checker{deadline: time.Now().Add(-time.Second)}
		cause := c.exceedsThresholds(time.Now(), nil, 0)
		assert.Contains(t, cause, "ElapsedTime")
	})

	t.Run("DeadlineNotExceeded", func(t *testing.T) {
		c := &Checker{deadline: time.Now().Add(time.Hour)}
		assert.Empty(t, c.exceedsThresholds(time.Now(), nil, 0))
	})

	t.Run("ProcessedKeysNotExceeded", func(t *testing.T) {
		c := &Checker{processedKeysThreshold: 100}
		assert.Empty(t, c.exceedsThresholds(time.Now(), nil, 50))
	})

	t.Run("ProcessedKeysAtThreshold", func(t *testing.T) {
		c := &Checker{processedKeysThreshold: 100}
		cause := c.exceedsThresholds(time.Now(), nil, 100)
		assert.Contains(t, cause, "ProcessedKeys")
	})

	t.Run("DeadlineTakesPriority", func(t *testing.T) {
		c := &Checker{
			deadline:               time.Now().Add(-time.Second),
			processedKeysThreshold: 100,
		}
		cause := c.exceedsThresholds(time.Now(), nil, 200)
		assert.Contains(t, cause, "ElapsedTime")
		assert.NotContains(t, cause, "ProcessedKeys")
	})
}

func TestCheckerCheckAction(t *testing.T) {
	t.Run("Unmarked", func(t *testing.T) {
		c := &Checker{}
		assert.Equal(t, rmpb.RunawayAction_NoneAction, c.CheckAction())
	})

	t.Run("MarkedByWatchRule", func(t *testing.T) {
		c := &Checker{
			markedByQueryWatchRule: true,
			watchAction:            rmpb.RunawayAction_CoolDown,
		}
		assert.Equal(t, rmpb.RunawayAction_CoolDown, c.CheckAction())
	})

	t.Run("MarkedBySettings", func(t *testing.T) {
		c := &Checker{
			settings: &rmpb.RunawaySettings{Action: rmpb.RunawayAction_Kill},
		}
		c.markedByIdentifyInRunawaySettings.Store(true)
		assert.Equal(t, rmpb.RunawayAction_Kill, c.CheckAction())
	})

	t.Run("BothMarked_WatchTakesPriority", func(t *testing.T) {
		c := &Checker{
			markedByQueryWatchRule: true,
			watchAction:            rmpb.RunawayAction_CoolDown,
			settings:               &rmpb.RunawaySettings{Action: rmpb.RunawayAction_Kill},
		}
		c.markedByIdentifyInRunawaySettings.Store(true)
		assert.Equal(t, rmpb.RunawayAction_CoolDown, c.CheckAction())
	})
}

func TestGetSettingConvictIdentifier(t *testing.T) {
	t.Run("NilSettings", func(t *testing.T) {
		c := &Checker{}
		assert.Empty(t, c.getSettingConvictIdentifier())
	})

	t.Run("NilWatch", func(t *testing.T) {
		c := &Checker{settings: &rmpb.RunawaySettings{}}
		assert.Empty(t, c.getSettingConvictIdentifier())
	})

	t.Run("PlanType", func(t *testing.T) {
		c := &Checker{
			planDigest: "plan123", sqlDigest: "sql123", originalSQL: "SELECT 1",
			settings: &rmpb.RunawaySettings{Watch: &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Plan}},
		}
		assert.Equal(t, "plan123", c.getSettingConvictIdentifier())
	})

	t.Run("SimilarType", func(t *testing.T) {
		c := &Checker{
			planDigest: "plan123", sqlDigest: "sql123", originalSQL: "SELECT 1",
			settings: &rmpb.RunawaySettings{Watch: &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Similar}},
		}
		assert.Equal(t, "sql123", c.getSettingConvictIdentifier())
	})

	t.Run("ExactType", func(t *testing.T) {
		c := &Checker{
			planDigest: "plan123", sqlDigest: "sql123", originalSQL: "SELECT 1",
			settings: &rmpb.RunawaySettings{Watch: &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Exact}},
		}
		assert.Equal(t, "SELECT 1", c.getSettingConvictIdentifier())
	})
}

func TestNilCheckerSafety(t *testing.T) {
	var c *Checker
	assert.Equal(t, rmpb.RunawayAction_NoneAction, c.CheckAction())
	assert.False(t, c.isMarkedByIdentifyInRunawaySettings())
	assert.Empty(t, c.getSettingConvictIdentifier())

	switchGroup, err := c.BeforeExecutor()
	assert.Empty(t, switchGroup)
	assert.NoError(t, err)

	assert.NoError(t, c.BeforeCopRequest(nil))

	exceedCause, shouldKill := c.CheckRuleKillAction()
	assert.Empty(t, exceedCause)
	assert.False(t, shouldKill)

	assert.NoError(t, c.CheckThresholds(nil, 0, nil))
	c.ResetTotalProcessedKeys() // should not panic
}

type countingGroupProvider struct {
	rmclient.ResourceGroupProvider
	lookups atomic.Int32
}

func (p *countingGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	if strings.HasPrefix(string(key), string(pd.GroupSettingsPathPrefixBytes(0))) {
		p.lookups.Add(1)
	}
	return p.ResourceGroupProvider.Get(ctx, key, opts...)
}

func newCountingGroupController(t *testing.T) (*rmclient.ResourceGroupsController, *countingGroupProvider) {
	t.Helper()
	provider := &countingGroupProvider{ResourceGroupProvider: infosync.NewMockResourceManagerClient(0)}
	controller, err := rmclient.NewResourceGroupController(t.Context(), 1, provider, nil, 0)
	require.NoError(t, err)
	controller.Start(t.Context())
	t.Cleanup(func() { require.NoError(t, controller.Stop()) })
	return controller, provider
}

func TestCheckThresholds(t *testing.T) {
	newCheckerWithAction := func(action rmpb.RunawayAction) (*Checker, *Manager) {
		m := &Manager{runawayQueriesChan: make(chan *Record, 10)}
		c := &Checker{
			manager:                m,
			resourceGroupName:      "rg_threshold",
			processedKeysThreshold: 100,
			settings: &rmpb.RunawaySettings{
				Action: action,
				Rule:   &rmpb.RunawayRule{ProcessedKeys: 100},
			},
		}
		return c, m
	}

	t.Run("BelowThreshold", func(t *testing.T) {
		c, _ := newCheckerWithAction(rmpb.RunawayAction_Kill)
		err := c.CheckThresholds(&util.RUDetails{}, 50, nil)
		assert.NoError(t, err)
		assert.False(t, c.markedByIdentifyInRunawaySettings.Load())
	})

	t.Run("KillOnExceed", func(t *testing.T) {
		c, m := newCheckerWithAction(rmpb.RunawayAction_Kill)
		err := c.CheckThresholds(&util.RUDetails{}, 200, nil)
		assert.Error(t, err)
		assert.True(t, c.markedByIdentifyInRunawaySettings.Load())
		assert.Equal(t, 1, len(m.runawayQueriesChan))
	})

	t.Run("WriteProcessedKeysAcrossReaders", func(t *testing.T) {
		c, _ := newCheckerWithAction(rmpb.RunawayAction_Kill)
		w := c.NewWriteChecker(t.Context(), util.NewRUDetails(), nil, "")
		defer w.Finish()

		require.NoError(t, w.CheckThresholds(nil, 60, nil))
		w.ResetTotalProcessedKeys() // The first Cop iterator finishes before the second starts.
		err := w.CheckThresholds(nil, 60, nil)
		require.True(t, exeerrors.ErrResourceGroupQueryRunawayInterrupted.Equal(err))
		require.ErrorContains(t, err, "ProcessedKeys = 120(100)")
	})

	t.Run("CoolDownOnExceed", func(t *testing.T) {
		c, m := newCheckerWithAction(rmpb.RunawayAction_CoolDown)
		err := c.CheckThresholds(&util.RUDetails{}, 200, nil)
		assert.NoError(t, err)
		assert.True(t, c.markedByIdentifyInRunawaySettings.Load())
		assert.Equal(t, 1, len(m.runawayQueriesChan))
	})

	for _, tc := range []struct{ target, want string }{
		{"missing", "source"},
		{"default", "default"},
	} {
		t.Run("CopSwitchGroup/"+tc.target, func(t *testing.T) {
			c, m := newCheckerWithAction(rmpb.RunawayAction_SwitchGroup)
			c.settings.SwitchGroupName = tc.target
			var provider *countingGroupProvider
			m.ResourceGroupCtl, provider = newCountingGroupController(t)
			checkRequest := func(want string) {
				req := &tikvrpc.Request{}
				req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "source"}
				assert.NoError(t, c.BeforeCopRequest(req))
				assert.Equal(t, want, req.ResourceControlContext.ResourceGroupName)
			}

			checkRequest("source")
			require.NoError(t, c.CheckThresholds(nil, 200, nil))
			require.Zero(t, provider.lookups.Load())
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() { checkRequest(tc.want) })
			}
			wg.Wait()
			require.EqualValues(t, 1, provider.lookups.Load())
		})
	}

	t.Run("MissingSwitchTargetPreservesCooldownWatch", func(t *testing.T) {
		c, m := newCheckerWithAction(rmpb.RunawayAction_SwitchGroup)
		c.settings.SwitchGroupName = "missing"
		var provider *countingGroupProvider
		m.ResourceGroupCtl, provider = newCountingGroupController(t)
		c.markRunawayByQueryWatchRule(rmpb.RunawayAction_CoolDown, "", "")
		w := c.NewWriteChecker(t.Context(), util.NewRUDetails(), nil, "")

		requests := tikvrpc.ResourceControlContextProvider(w.snapshot)
		require.Equal(t, "source", requests.Context("source").ResourceGroupName)
		require.Zero(t, provider.lookups.Load())
		require.NoError(t, w.CheckThresholds(nil, 200, nil))
		require.Zero(t, provider.lookups.Load())
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				rc := requests.Context("source")
				assert.Equal(t, "source", rc.ResourceGroupName)
				assert.EqualValues(t, ast.LowPriorityValue, rc.OverridePriority)
			})
		}
		wg.Wait()
		require.EqualValues(t, 1, provider.lookups.Load())
		require.Equal(t, "missing", c.settings.SwitchGroupName)
		require.Len(t, m.runawayQueriesChan, 2) // The watch match and the threshold crossing.

		w.Finish()
		retry := c.NewWriteChecker(t.Context(), w.RUDetails, nil, "")
		defer retry.Finish()
		retry.snapshot()
		require.EqualValues(t, 1, provider.lookups.Load())
	})
}

func TestCheckRuleKillAction(t *testing.T) {
	newCheckerWithDeadline := func(action rmpb.RunawayAction) *Checker {
		m := &Manager{runawayQueriesChan: make(chan *Record, 10)}
		return &Checker{
			manager:           m,
			resourceGroupName: "rg_rule_kill",
			deadline:          time.Now().Add(-time.Second),
			settings: &rmpb.RunawaySettings{
				Action: action,
				Rule:   &rmpb.RunawayRule{ExecElapsedTimeMs: 1},
			},
		}
	}

	t.Run("NoSettings", func(t *testing.T) {
		c := &Checker{}
		cause, kill := c.CheckRuleKillAction()
		assert.Empty(t, cause)
		assert.False(t, kill)
	})

	t.Run("KillActionExceeded", func(t *testing.T) {
		c := newCheckerWithDeadline(rmpb.RunawayAction_Kill)
		cause, kill := c.CheckRuleKillAction()
		assert.Contains(t, cause, "ElapsedTime")
		assert.True(t, kill)
		assert.True(t, c.markedByIdentifyInRunawaySettings.Load())
	})

	t.Run("CoolDownActionExceeded", func(t *testing.T) {
		c := newCheckerWithDeadline(rmpb.RunawayAction_CoolDown)
		cause, kill := c.CheckRuleKillAction()
		assert.Contains(t, cause, "ElapsedTime")
		assert.False(t, kill)
	})

	t.Run("NotExceeded", func(t *testing.T) {
		m := &Manager{runawayQueriesChan: make(chan *Record, 10)}
		c := &Checker{
			manager:           m,
			resourceGroupName: "rg_rule_kill",
			deadline:          time.Now().Add(time.Hour),
			settings: &rmpb.RunawaySettings{
				Action: rmpb.RunawayAction_Kill,
				Rule:   &rmpb.RunawayRule{ExecElapsedTimeMs: 99999999},
			},
		}
		cause, kill := c.CheckRuleKillAction()
		assert.Empty(t, cause)
		assert.False(t, kill)
	})

	t.Run("AlreadyMarked", func(t *testing.T) {
		c := newCheckerWithDeadline(rmpb.RunawayAction_Kill)
		c.markedByIdentifyInRunawaySettings.Store(true)
		cause, kill := c.CheckRuleKillAction()
		assert.Empty(t, cause)
		assert.False(t, kill)
	})
}

func TestMarkRunawayBySettingsCAS(t *testing.T) {
	m := &Manager{runawayQueriesChan: make(chan *Record, 10)}
	c := &Checker{
		manager:           m,
		resourceGroupName: "rg_cas",
		settings: &rmpb.RunawaySettings{
			Action: rmpb.RunawayAction_Kill,
			Rule:   &rmpb.RunawayRule{},
		},
	}
	const n = 50
	var wg sync.WaitGroup
	wg.Add(n)
	now := time.Now()
	for range n {
		go func() {
			defer wg.Done()
			c.markRunawayByIdentifyInRunawaySettings(&now, "test cause")
		}()
	}
	wg.Wait()
	assert.True(t, c.markedByIdentifyInRunawaySettings.Load())
	// CAS ensures only one goroutine successfully marks and enqueues a record.
	assert.Equal(t, 1, len(m.runawayQueriesChan))
}

func TestWriteRunawayCommitAdmission(t *testing.T) {
	makeChecker := func(action rmpb.RunawayAction) *WriteChecker {
		m := &Manager{runawayQueriesChan: make(chan *Record, 2)}
		c := NewChecker(m, "source", &rmpb.RunawaySettings{Action: action, Rule: &rmpb.RunawayRule{RequestUnit: 100}}, "insert into t values (1)", "digest", "", time.Now())
		if action == rmpb.RunawayAction_SwitchGroup {
			m.ResourceGroupCtl, _ = newCountingGroupController(t)
			c.settings.SwitchGroupName = "default"
		}
		return &WriteChecker{Checker: c, RUDetails: util.NewRUDetailsWith(10, 60, 0), cfg: &rmclient.RUConfig{WriteBytesCost: 1}}
	}
	for _, size := range []float64{29, 30, 31} {
		w := makeChecker(rmpb.RunawayAction_Kill)
		err := w.BeforeCommit(transaction.CommitCost{WeightedWriteRequests: 1, WeightedWriteBytes: size})
		if size < 30 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "estimated commit WRU")
		}
		require.Equal(t, 60.0, w.RUDetails.WRU())
	}
	t.Run("prior write RU survives transaction replay", func(t *testing.T) {
		w := makeChecker(rmpb.RunawayAction_Kill)
		w.manager.ResourceGroupCtl, _ = newCountingGroupController(t)
		w.SetPriorWriteRU(util.NewRUDetailsWith(20, 9, time.Second))
		require.NoError(t, w.CheckThresholds(nil, 0, nil)) // 29 prior + 70 current
		w.Finish()

		replay := w.NewWriteChecker(t.Context(), w.RUDetails, nil, "")
		defer replay.Finish()
		replay.RUDetails.Update(&rmpb.Consumption{RRU: 1}, 0)
		err := replay.CheckThresholds(nil, 0, nil)
		require.ErrorContains(t, err, util.NewRUDetailsWith(31, 69, time.Second).String())
		require.Equal(t, util.NewRUDetailsWith(11, 60, 0).String(), replay.RUDetails.String())
	})
	t.Run("cop deadline during write execution", func(t *testing.T) {
		w := makeChecker(rmpb.RunawayAction_Kill)
		w.deadline = time.Now().Add(5 * time.Second)
		req := &tikvrpc.Request{}
		require.NoError(t, w.BeforeCopRequest(req))
		require.Positive(t, req.MaxExecutionDurationMs)
		require.LessOrEqual(t, req.MaxExecutionDurationMs, uint64(5000))
		req.MaxExecutionDurationMs = 100
		require.NoError(t, w.BeforeCopRequest(req))
		require.EqualValues(t, 100, req.MaxExecutionDurationMs)

		deadlineErr := errors.New("Coprocessor task terminated due to exceeding the deadline")
		require.ErrorIs(t, w.CheckThresholds(nil, 0, deadlineErr), deadlineErr)
		w.deadline = time.Now().Add(-time.Second)
		require.True(t, exeerrors.ErrResourceGroupQueryRunawayInterrupted.Equal(w.CheckThresholds(nil, 0, deadlineErr)))
		otherErr := errors.New("storage error")
		require.ErrorIs(t, w.CheckThresholds(nil, 0, otherErr), otherErr)

		w = makeChecker(rmpb.RunawayAction_Kill)
		require.NoError(t, w.BeforeCommit(transaction.CommitCost{}))
		w.deadline = time.Now().Add(5 * time.Second)
		req = &tikvrpc.Request{}
		require.NoError(t, w.BeforeCopRequest(req))
		require.Zero(t, req.MaxExecutionDurationMs)
	})
	t.Run("dry run watch with a kill rule", func(t *testing.T) {
		w := makeChecker(rmpb.RunawayAction_Kill)
		w.markRunawayByQueryWatchRule(rmpb.RunawayAction_DryRun, "", "")
		require.True(t, w.NeedsCommitEstimate())
		require.ErrorContains(t, w.BeforeCommit(transaction.CommitCost{WeightedWriteRequests: 1, WeightedWriteBytes: 30}), "estimated commit WRU")
	})
	t.Run("cancellation stays armed during commit preparation", func(t *testing.T) {
		for _, protected := range []bool{false, true} {
			w := makeChecker(rmpb.RunawayAction_Kill)
			w.execution, w.stop = context.WithCancel(context.Background())
			w.cancel = func() {}
			ctx, stop := w.CommitContext(context.Background())
			if protected {
				require.NoError(t, w.BeforeCommit(transaction.CommitCost{}))
			}
			w.RUDetails.Update(&rmpb.Consumption{WRU: 31}, 0)
			w.CheckRuleKillAction()
			if protected {
				require.NoError(t, ctx.Err())
			} else {
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
					t.Fatal("precommit context did not cancel")
				}
			}
			stop()
			w.Finish()
		}
	})
	t.Run("normalized write sample with an exact rule", func(t *testing.T) {
		w := makeChecker(rmpb.RunawayAction_DryRun)
		w.settings.Watch = &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Exact}
		w.sampleSQL = "insert into t values ( ? )"
		w.markRunawayByQueryWatchRule(rmpb.RunawayAction_DryRun, "", "")
		require.Equal(t, w.sampleSQL, (<-w.manager.runawayQueriesChan).SampleText)
		require.Equal(t, "insert into t values (1)", w.getSettingConvictIdentifier())
	})
	for _, action := range []rmpb.RunawayAction{rmpb.RunawayAction_SwitchGroup, rmpb.RunawayAction_CoolDown, rmpb.RunawayAction_DryRun} {
		w := makeChecker(action)
		provider := tikvrpc.ResourceControlContextProvider(w.snapshot)
		old := provider.Context("source")
		require.NoError(t, w.BeforeCommit(transaction.CommitCost{}))
		w.RUDetails.Update(&rmpb.Consumption{WRU: 30}, 0)
		current := provider.Context("source")
		require.Equal(t, "source", old.ResourceGroupName)
		require.Zero(t, old.OverridePriority)
		switch action {
		case rmpb.RunawayAction_SwitchGroup:
			require.Equal(t, "default", current.ResourceGroupName)
		case rmpb.RunawayAction_CoolDown:
			require.EqualValues(t, ast.LowPriorityValue, current.OverridePriority)
		}
		w.Finish()
		require.Len(t, w.manager.runawayQueriesChan, 1)
	}
	// Deliver the queued background check on either side of the commit boundary.
	for _, commitFirst := range []bool{false, true} {
		w := makeChecker(rmpb.RunawayAction_Kill)
		var signals atomic.Int32
		w.cancel = func() { signals.Add(1) }
		if commitFirst {
			require.NoError(t, w.BeforeCommit(transaction.CommitCost{}))
		}
		w.RUDetails.Update(&rmpb.Consumption{WRU: 30}, 0)
		_, dispatch := w.CheckRuleKillAction()
		require.False(t, dispatch)
		if commitFirst {
			require.Zero(t, signals.Load())
			require.NoError(t, w.BeforeCommit(transaction.CommitCost{}))
		} else {
			require.EqualValues(t, 1, signals.Load())
			require.Error(t, w.BeforeCommit(transaction.CommitCost{}))
		}
	}
	for range 30 {
		w := makeChecker(rmpb.RunawayAction_Kill)
		var signals atomic.Int32
		w.cancel = func() { signals.Add(1) }
		done := make(chan struct{})
		go func() {
			defer close(done)
			w.RUDetails.Update(&rmpb.Consumption{WRU: 30}, 0)
			w.CheckRuleKillAction()
		}()
		err := w.BeforeCommit(transaction.CommitCost{})
		<-done
		if err == nil {
			require.Zero(t, signals.Load())
		} else {
			require.EqualValues(t, 1, signals.Load())
		}
	}
	t.Run("oversized exact watch", func(t *testing.T) {
		w := makeChecker(rmpb.RunawayAction_DryRun)
		w.settings.Watch = &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Exact}
		prefix := strings.Repeat("a", maxRunawayTextBytes-1)
		w.originalSQL = prefix + "界"
		w.sampleSQL = w.originalSQL
		w.RUDetails.Update(&rmpb.Consumption{WRU: 31}, 0)
		w.Finish()
		record := <-w.manager.runawayQueriesChan
		require.Equal(t, prefix, record.SampleText)
		require.Equal(t, prefix+"界", w.originalSQL)
		_, err := w.manager.AddRunawayWatch(&QuarantineRecord{WatchText: w.originalSQL})
		require.ErrorContains(t, err, "65535-byte limit")
	})
}
