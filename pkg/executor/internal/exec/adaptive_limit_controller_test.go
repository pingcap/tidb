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

package exec

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func reserveOuterForTest(t testing.TB, controller *AdaptiveLimitController, maxRows int) (int, bool) {
	t.Helper()
	reserved, ok, err := controller.ReserveOuter(context.Background(), maxRows)
	require.NoError(t, err)
	return reserved, ok
}

func reserveLookupForTest(t testing.TB, controller *AdaptiveLimitController, maxRows int) (int, bool) {
	t.Helper()
	reserved, ok, err := controller.ReserveLookup(context.Background(), maxRows)
	require.NoError(t, err)
	return reserved, ok
}

func newAdaptiveLimitControllerForTest(
	demandRows, initialOuterWindow, maxOuterWindow, initialLookupWindow, maxLookupWindow uint64,
) *AdaptiveLimitController {
	return NewAdaptiveLimitController(AdaptiveLimitConfig{
		DemandRows:             demandRows,
		InitialOuterWindow:     initialOuterWindow,
		MaxOuterWindow:         maxOuterWindow,
		InitialLookupWindow:    initialLookupWindow,
		MaxLookupWindow:        maxLookupWindow,
		InitialLookupBatchSize: initialLookupWindow,
		MaxLookupBatchSize:     maxLookupWindow,
	})
}

func TestAdaptiveLimitControllerOuterOnly(t *testing.T) {
	t.Run("zero output with in-flight work", func(t *testing.T) {
		controller := NewAdaptiveLimitOuterJoinController(AdaptiveLimitConfig{
			DemandRows: 32000, InitialOuterWindow: 32000, MaxOuterWindow: 125000,
		})
		admit := func(rows int) {
			t.Helper()
			reserved, ok := reserveOuterForTest(t, controller, 25000)
			require.True(t, ok)
			require.Equal(t, rows, reserved)
			controller.CommitOuter(reserved, reserved)
		}

		admit(25000)
		admit(7000)
		controller.ObserveJoinProgress(25000, 0)
		admit(25000)
		controller.ObserveJoinProgress(7000, 0)
		require.Equal(t, uint64(64000), controller.Snapshot().OuterWindow)

		admit(25000)
		// With 50,000 rows outstanding, wait for a full batch of room.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, _, err := controller.ReserveOuter(ctx, 25000)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Positive(t, controller.Snapshot().OuterAdmissionBlocked)

		controller.ObserveJoinProgress(25000, 0)
		admit(25000)
		controller.Reset()
		admit(25000)
		admit(7000)
	})

	controller := NewAdaptiveLimitOuterJoinController(AdaptiveLimitConfig{
		DemandRows: 3, InitialOuterWindow: 3, MaxOuterWindow: 12,
		InitialLookupWindow: 4, MaxLookupWindow: 8,
	})
	require.False(t, controller.HasLookupStage())
	reserved, ok := reserveLookupForTest(t, controller, 1)
	require.False(t, ok)
	require.Zero(t, reserved)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := controller.ReserveLookup(ctx, 1)
	require.ErrorIs(t, err, context.Canceled)

	reserved, ok = reserveOuterForTest(t, controller, 12)
	require.True(t, ok)
	require.Equal(t, 3, reserved)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(reserved, 0)
	require.Equal(t, uint64(3), controller.Snapshot().OuterWindow)

	reserved, ok = reserveOuterForTest(t, controller, 12)
	require.True(t, ok)
	require.Equal(t, 3, reserved)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(reserved, 3)
	require.True(t, controller.Snapshot().Stopped)

	controller.Reset()
	snapshot := controller.Snapshot()
	require.False(t, snapshot.Stopped)
	require.False(t, snapshot.HasLookupStage)
	require.Zero(t, snapshot.LookupWindow)
	require.Zero(t, snapshot.LookupBatchSize)
	require.Zero(t, snapshot.OuterFetched)
	require.Equal(t, uint64(3), snapshot.OuterWindow)
}

func TestAdaptiveLimitControllerNestedJoin(t *testing.T) {
	parent := NewAdaptiveLimitOuterJoinController(AdaptiveLimitConfig{
		DemandRows: 10, InitialOuterWindow: 10, MaxOuterWindow: 1000,
	})
	nested := NewAdaptiveLimitNestedJoinController(AdaptiveLimitConfig{
		DemandRows: 10, InitialOuterWindow: 10, MaxOuterWindow: 1000,
	}, parent)
	require.False(t, nested.HasLookupStage())
	require.Equal(t, uint64(10), nested.Snapshot().OuterWindow)

	admit := func(controller *AdaptiveLimitController, rows int) {
		t.Helper()
		reserved, ok := reserveOuterForTest(t, controller, 1000)
		require.True(t, ok)
		require.Equal(t, rows, reserved)
		controller.CommitOuter(reserved, reserved)
	}

	// The nested join outputs more rows than the LIMIT without stopping itself,
	// and sizes its window from its own yield and the parent's window.
	admit(nested, 10)
	nested.ObserveJoinProgress(10, 5)
	snapshot := nested.Snapshot()
	require.False(t, snapshot.Stopped)
	require.Equal(t, uint64(20), snapshot.OuterWindow)
	admit(nested, 20)
	nested.ObserveJoinProgress(20, 10)
	require.False(t, nested.Snapshot().Stopped)
	require.Equal(t, uint64(15), nested.Snapshot().OutputRows)

	// A low yield in the parent grows its window, and the nested window follows.
	admit(parent, 10)
	parent.ObserveJoinProgress(10, 1)
	parentWindow := parent.Snapshot().OuterWindow
	require.Equal(t, uint64(20), parentWindow)
	require.Equal(t, uint64(40), nested.Snapshot().OuterWindow)

	// A blocked nested reserver is released when the parent reaches the LIMIT.
	admit(nested, 40)
	done := make(chan bool, 1)
	go func() {
		_, ok, err := nested.ReserveOuter(context.Background(), 1000)
		done <- ok || err != nil
	}()
	admit(parent, 20)
	parent.ObserveJoinProgress(20, 9)
	require.True(t, parent.Snapshot().Stopped)
	require.False(t, <-done)
	require.True(t, nested.Snapshot().Stopped)

	// Reset restores both controllers.
	parent.Reset()
	require.False(t, nested.Snapshot().Stopped)
	require.Equal(t, uint64(10), nested.Snapshot().OuterWindow)
	require.Zero(t, nested.Snapshot().OutputRows)
	admit(nested, 10)

	// Stop on the parent also stops the nested controller.
	parent.Stop()
	require.True(t, nested.Snapshot().Stopped)

	t.Run("release", func(t *testing.T) {
		config := AdaptiveLimitConfig{DemandRows: 10, InitialOuterWindow: 10, MaxOuterWindow: 1000}
		nestedConfig := config
		nestedConfig.NestedReleaseWindow = 40
		top := NewAdaptiveLimitOuterJoinController(config)
		middle := NewAdaptiveLimitNestedJoinController(nestedConfig, top)
		bottom := NewAdaptiveLimitNestedJoinController(nestedConfig, middle)
		admit := func(controller *AdaptiveLimitController, rows int) {
			t.Helper()
			reserved, ok := reserveOuterForTest(t, controller, rows)
			require.True(t, ok)
			require.Equal(t, rows, reserved)
			controller.CommitOuter(reserved, reserved)
		}
		admit(bottom, 10)
		bottom.ObserveJoinProgress(10, 10)
		admit(middle, 10)
		middle.ObserveJoinProgress(10, 10)

		// The top join finds no match. Its first empty window is retried, then
		// its window doubles. Below the release point the nested joins follow.
		admit(top, 10)
		top.ObserveJoinProgress(10, 0)
		admit(top, 10)
		top.ObserveJoinProgress(10, 0)
		require.Equal(t, uint64(20), top.Snapshot().OuterWindow)
		require.Equal(t, uint64(20), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(20), bottom.Snapshot().OuterWindow)

		// At the release point every join below opens to its maximum.
		admit(top, 20)
		top.ObserveJoinProgress(20, 0)
		require.Equal(t, uint64(40), top.Snapshot().OuterWindow)
		require.Equal(t, uint64(1000), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(1000), bottom.Snapshot().OuterWindow)

		// Matches near LIMIT completion shrink the top window below the release
		// point, and the nested joins follow it again.
		admit(top, 40)
		top.ObserveJoinProgress(40, 9)
		topWindow := top.Snapshot().OuterWindow
		require.Less(t, topWindow, uint64(40))
		require.Equal(t, topWindow, middle.Snapshot().OuterWindow)
		require.Equal(t, topWindow, bottom.Snapshot().OuterWindow)

		// A reset restores the initial windows.
		top.Reset()
		require.Equal(t, uint64(10), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(10), bottom.Snapshot().OuterWindow)
	})

	t.Run("released from the start", func(t *testing.T) {
		config := AdaptiveLimitConfig{DemandRows: 100, InitialOuterWindow: 100, MaxOuterWindow: 1000}
		nestedConfig := config
		nestedConfig.NestedReleaseWindow = 100
		top := NewAdaptiveLimitOuterJoinController(config)
		nested := NewAdaptiveLimitNestedJoinController(nestedConfig, top)
		require.Equal(t, uint64(1000), nested.Snapshot().OuterWindow)
		top.Reset()
		require.Equal(t, uint64(1000), nested.Snapshot().OuterWindow)
	})

	t.Run("three joins", func(t *testing.T) {
		config := AdaptiveLimitConfig{DemandRows: 10, InitialOuterWindow: 10, MaxOuterWindow: 1000}
		top := NewAdaptiveLimitOuterJoinController(config)
		middle := NewAdaptiveLimitNestedJoinController(config, top)
		bottom := NewAdaptiveLimitNestedJoinController(config, middle)
		admit := func(controller *AdaptiveLimitController, rows int) {
			t.Helper()
			reserved, ok := reserveOuterForTest(t, controller, 1000)
			require.True(t, ok)
			require.Equal(t, rows, reserved)
			controller.CommitOuter(reserved, reserved)
		}
		// Both nested joins keep half of their input. A window grows at most
		// once per round of newly consumed input, so each join consumes more
		// input after its first growth.
		admit(bottom, 10)
		bottom.ObserveJoinProgress(10, 5)
		admit(bottom, 20)
		bottom.ObserveJoinProgress(20, 10)
		require.Equal(t, uint64(20), bottom.Snapshot().OuterWindow)
		admit(middle, 10)
		middle.ObserveJoinProgress(10, 5)
		require.Equal(t, uint64(20), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(40), bottom.Snapshot().OuterWindow)
		admit(bottom, 40)
		bottom.ObserveJoinProgress(40, 20)
		admit(middle, 20)
		middle.ObserveJoinProgress(20, 10)
		require.Equal(t, uint64(20), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(40), bottom.Snapshot().OuterWindow)

		// Growth at the top reaches the bottom join with no further progress
		// in the middle join.
		admit(top, 10)
		top.ObserveJoinProgress(10, 1)
		require.Equal(t, uint64(20), top.Snapshot().OuterWindow)
		require.Equal(t, uint64(40), middle.Snapshot().OuterWindow)
		require.Equal(t, uint64(80), bottom.Snapshot().OuterWindow)

		// A report that arrives after a newer one is ignored.
		bottom.observeParentWindow(1, 1)
		require.Equal(t, uint64(80), bottom.Snapshot().OuterWindow)

		top.Stop()
		require.True(t, middle.Snapshot().Stopped)
		require.True(t, bottom.Snapshot().Stopped)
		top.Reset()
		require.False(t, bottom.Snapshot().Stopped)
		require.Equal(t, uint64(10), bottom.Snapshot().OuterWindow)
	})

	// A parent that is already stopped starts its nested controller stopped.
	stopped := NewAdaptiveLimitOuterJoinController(AdaptiveLimitConfig{DemandRows: 0, InitialOuterWindow: 1, MaxOuterWindow: 1})
	require.True(t, NewAdaptiveLimitNestedJoinController(AdaptiveLimitConfig{InitialOuterWindow: 1, MaxOuterWindow: 1}, stopped).Snapshot().Stopped)
}

func TestAdaptiveLimitControllerUsesCurrentExecutionYield(t *testing.T) {
	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)

	reserved, ok := reserveOuterForTest(t, controller, 25000)
	require.True(t, ok)
	require.Equal(t, 32, reserved)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(32, 32)

	reserved, ok = reserveOuterForTest(t, controller, 25000)
	require.True(t, ok)
	require.Equal(t, 64, reserved)

	snapshot := controller.Snapshot()
	require.Equal(t, uint64(32), snapshot.OuterFetched)
	require.Equal(t, uint64(32), snapshot.OuterConsumed)
	require.Equal(t, uint64(32), snapshot.OutputRows)

	tailController := newAdaptiveLimitControllerForTest(1000, 1024, 100000, 1024, 100000)
	reserved, ok = reserveOuterForTest(t, tailController, 25000)
	require.True(t, ok)
	require.Equal(t, 1000, reserved)
	tailController.CommitOuter(reserved, reserved)
	tailController.ObserveJoinProgress(999, 999)
	require.Equal(t, uint64(1), tailController.Snapshot().OuterWindow)

	midController := newAdaptiveLimitControllerForTest(1000, 500, 100000, 500, 100000)
	reserved, ok = reserveOuterForTest(t, midController, 25000)
	require.True(t, ok)
	require.Equal(t, 500, reserved)
	midController.CommitOuter(reserved, reserved)
	midController.ObserveJoinProgress(500, 500)
	require.Equal(t, uint64(563), midController.Snapshot().OuterWindow)

	phaseController := newAdaptiveLimitControllerForTest(1000, 1000, 100000, 1000, 100000)
	reserved, ok = reserveOuterForTest(t, phaseController, 1000)
	require.True(t, ok)
	phaseController.CommitOuter(reserved, reserved)
	phaseController.ObserveJoinProgress(900, 900)
	phaseController.ObserveJoinProgress(100, 10)
	require.Equal(t, uint64(99), phaseController.Snapshot().OuterWindow)
}

func TestAdaptiveLimitControllerAllowsOneGrowthPerProgressEpoch(t *testing.T) {
	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)

	reserved, ok := reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(1, 1)
	require.Equal(t, uint64(64), controller.Snapshot().OuterWindow)

	// More callbacks from the same fetched batch must not compound the growth.
	controller.ObserveJoinProgress(1, 1)
	controller.ObserveJoinProgress(1, 1)
	require.Equal(t, uint64(64), controller.Snapshot().OuterWindow)

	reserved, ok = reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(29, 29)
	require.Equal(t, uint64(64), controller.Snapshot().OuterWindow)
	controller.ObserveJoinProgress(1, 1)
	require.Equal(t, uint64(128), controller.Snapshot().OuterWindow)

	lookupController := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)
	reserved, ok = reserveLookupForTest(t, lookupController, 32)
	require.True(t, ok)
	lookupController.CompleteLookup(reserved, reserved, 1)
	require.Equal(t, uint64(64), lookupController.Snapshot().LookupWindow)

	reserved, ok = reserveOuterForTest(t, lookupController, 32)
	require.True(t, ok)
	lookupController.CommitOuter(reserved, reserved)
	lookupController.ObserveJoinProgress(1, 1)
	require.Equal(t, uint64(64), lookupController.Snapshot().LookupWindow)

	reserved, ok = reserveLookupForTest(t, lookupController, 64)
	require.True(t, ok)
	lookupController.CompleteLookup(reserved, reserved, 1)
	require.Equal(t, uint64(128), lookupController.Snapshot().LookupWindow)
}

func TestAdaptiveLimitControllerPairsOutputWithCompletedOuterRows(t *testing.T) {
	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)
	reserved, ok := reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	controller.CommitOuter(reserved, reserved)

	// One outer row can fill several result chunks before it is fully consumed.
	for range 4 {
		controller.ObserveJoinProgress(0, 8)
	}
	snapshot := controller.Snapshot()
	require.Equal(t, uint64(32), snapshot.OutputRows)
	require.Equal(t, uint64(32), snapshot.OuterWindow)
	recentInput, recentOutput := controller.recentOuterYield.totals()
	require.Zero(t, recentInput)
	require.Zero(t, recentOutput)

	controller.ObserveJoinProgress(1, 0)
	snapshot = controller.Snapshot()
	require.Equal(t, uint64(1), snapshot.OuterConsumed)
	require.Equal(t, uint64(39), snapshot.OuterWindow)
	recentInput, recentOutput = controller.recentOuterYield.totals()
	require.Equal(t, uint64(1), recentInput)
	require.Equal(t, uint64(32), recentOutput)
}

func TestAdaptiveLimitControllerGrowsWhenConsumedInputHasNoOutput(t *testing.T) {
	t.Run("double read recovers after productive input", func(t *testing.T) {
		controller := newAdaptiveLimitControllerForTest(128, 16, 128, 16, 64)
		readBatch := func(want int) {
			t.Helper()
			rows, ok := reserveOuterForTest(t, controller, want)
			require.True(t, ok)
			require.Equal(t, want, rows)
			for remaining := rows; remaining > 0; {
				handles, ok := reserveLookupForTest(t, controller, remaining)
				require.True(t, ok)
				require.Positive(t, handles)
				controller.CompleteLookup(handles, handles, handles)
				remaining -= handles
			}
			controller.CommitOuter(rows, rows)
		}
		readBatch(16)
		controller.ObserveJoinProgress(16, 1)
		require.Equal(t, uint64(32), controller.Snapshot().OuterWindow)

		readBatch(16)
		readBatch(16)
		controller.ObserveJoinProgress(16, 0)
		readBatch(16)
		controller.ObserveJoinProgress(16, 0)
		require.Equal(t, uint64(64), controller.Snapshot().OuterWindow)
		require.Equal(t, 16, controller.SuggestedBatchSize(64))

		readBatch(16)
		readBatch(16)
		for range 4 {
			controller.ObserveJoinProgress(16, 0)
			readBatch(16)
		}
		require.Equal(t, uint64(128), controller.Snapshot().OuterWindow)
		require.Equal(t, 32, controller.SuggestedBatchSize(64))

		// A matching outer row can fill a result chunk before it is consumed.
		controller.ObserveJoinProgress(0, 8)
		require.Equal(t, 16, controller.SuggestedBatchSize(64))
		require.Equal(t, uint64(128), controller.Snapshot().OuterWindow)
		input, output := controller.recentOuterYield.totals()
		require.Zero(t, input)
		require.Zero(t, output)

		controller.ObserveJoinProgress(16, 112)
		require.Less(t, controller.Snapshot().OuterWindow, uint64(128))
		require.Equal(t, 16, controller.SuggestedBatchSize(64))
		input, output = controller.recentOuterYield.totals()
		require.Equal(t, uint64(16), input)
		require.Equal(t, uint64(120), output)
		controller.Reset()
		require.Equal(t, uint64(16), controller.Snapshot().OuterWindow)
		require.Equal(t, 16, controller.SuggestedBatchSize(64))
	})

	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)

	for _, expected := range []int{32, 64, 128} {
		reserved, ok := reserveOuterForTest(t, controller, 25000)
		require.True(t, ok)
		require.Equal(t, expected, reserved)
		controller.CommitOuter(reserved, reserved)
		controller.ObserveJoinProgress(reserved, 0)
	}

	// A sparse phase must recover even after an earlier high-yield phase shrank
	// the window to one row.
	controller = newAdaptiveLimitControllerForTest(1000, 1000, 100000, 1000, 100000)
	reserved, ok := reserveOuterForTest(t, controller, 1000)
	require.True(t, ok)
	controller.CommitOuter(reserved, reserved)
	controller.ObserveJoinProgress(999, 999)
	require.Equal(t, uint64(1), controller.Snapshot().OuterWindow)
	controller.ObserveJoinProgress(1, 0)
	require.Equal(t, uint64(2), controller.Snapshot().OuterWindow)
	recentInput, recentOutput := controller.recentOuterYield.totals()
	require.Zero(t, recentInput)
	require.Zero(t, recentOutput)
	for _, expected := range []uint64{4, 8} {
		reserved, ok = reserveOuterForTest(t, controller, 1000)
		require.True(t, ok)
		controller.CommitOuter(reserved, reserved)
		controller.ObserveJoinProgress(reserved, 0)
		require.Equal(t, expected, controller.Snapshot().OuterWindow)
	}
}

func TestAdaptiveLimitControllerStopInterruptsReservation(t *testing.T) {
	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)
	reserved, ok := reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	controller.CommitOuter(reserved, reserved)
	lookupReserved, ok := reserveLookupForTest(t, controller, 32)
	require.True(t, ok)

	type reservationResult struct {
		admitted bool
		err      error
	}
	result := make(chan reservationResult, 1)
	go func() {
		_, admitted, err := controller.ReserveOuter(context.Background(), 32)
		result <- reservationResult{admitted: admitted, err: err}
	}()

	require.Eventually(t, func() bool {
		controller.mu.Lock()
		defer controller.mu.Unlock()
		return controller.outerAdmissionBlocked.waiters == 1
	}, time.Second, time.Millisecond)
	require.Empty(t, result)

	controller.Stop()
	snapshot := controller.Snapshot()
	require.True(t, snapshot.Stopped)
	require.Zero(t, snapshot.OuterWindow)
	require.Zero(t, snapshot.LookupWindow)
	require.Zero(t, snapshot.LookupReserved)
	require.Equal(t, uint64(reserved), snapshot.OuterOutstandingAtStop)
	require.Equal(t, uint64(lookupReserved), snapshot.LookupOutstandingAtStop)
	select {
	case result := <-result:
		require.NoError(t, result.err)
		require.False(t, result.admitted)
	case <-time.After(time.Second):
		require.Fail(t, "stop did not wake the blocked reservation")
	}
	require.Greater(t, controller.Snapshot().OuterAdmissionBlocked, time.Duration(0))

	controller.Reset()
	reserved, ok = reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	require.Equal(t, 32, reserved)
	snapshot = controller.Snapshot()
	require.False(t, snapshot.Stopped)
	require.Zero(t, snapshot.OuterFetched)
	require.Zero(t, snapshot.OuterOutstandingAtStop)
	require.Zero(t, snapshot.LookupOutstandingAtStop)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, ok, err := controller.ReserveOuter(canceledCtx, 1)
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
	controller.Stop()
	controller.Stop()

	availableController := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)
	_, ok, err = availableController.ReserveOuter(canceledCtx, 1)
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, availableController.Snapshot().OuterReserved)
	_, ok, err = availableController.ReserveLookup(canceledCtx, 1)
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, availableController.Snapshot().LookupReserved)

	blockedOuterController := newAdaptiveLimitControllerForTest(1000, 1, 1, 1, 1)
	reserved, ok = reserveOuterForTest(t, blockedOuterController, 1)
	require.True(t, ok)
	blockedOuterController.CommitOuter(reserved, reserved)
	blockedOuterCtx, cancelBlockedOuter := context.WithCancel(context.Background())
	blockedOuterResult := make(chan reservationResult, 1)
	go func() {
		_, admitted, err := blockedOuterController.ReserveOuter(blockedOuterCtx, 1)
		blockedOuterResult <- reservationResult{admitted: admitted, err: err}
	}()
	require.Eventually(t, func() bool {
		blockedOuterController.mu.Lock()
		defer blockedOuterController.mu.Unlock()
		return blockedOuterController.outerAdmissionBlocked.waiters == 1
	}, time.Second, time.Millisecond)
	require.Empty(t, blockedOuterResult)
	cancelBlockedOuter()
	select {
	case result := <-blockedOuterResult:
		require.False(t, result.admitted)
		require.ErrorIs(t, result.err, context.Canceled)
	case <-time.After(time.Second):
		require.Fail(t, "cancel did not wake the blocked outer reservation")
	}
	require.Zero(t, blockedOuterController.Snapshot().OuterReserved)
	require.Greater(t, blockedOuterController.Snapshot().OuterAdmissionBlocked, time.Duration(0))

	blockedLookupController := newAdaptiveLimitControllerForTest(1000, 1, 1, 1, 1)
	reserved, ok = reserveLookupForTest(t, blockedLookupController, 1)
	require.True(t, ok)
	blockedLookupCtx, cancelBlockedLookup := context.WithCancel(context.Background())
	blockedLookupResult := make(chan reservationResult, 1)
	go func() {
		_, admitted, err := blockedLookupController.ReserveLookup(blockedLookupCtx, 1)
		blockedLookupResult <- reservationResult{admitted: admitted, err: err}
	}()
	require.Eventually(t, func() bool {
		blockedLookupController.mu.Lock()
		defer blockedLookupController.mu.Unlock()
		return blockedLookupController.lookupAdmissionBlocked.waiters == 1
	}, time.Second, time.Millisecond)
	require.Empty(t, blockedLookupResult)
	cancelBlockedLookup()
	select {
	case result := <-blockedLookupResult:
		require.False(t, result.admitted)
		require.ErrorIs(t, result.err, context.Canceled)
	case <-time.After(time.Second):
		require.Fail(t, "cancel did not wake the blocked lookup reservation")
	}
	require.Equal(t, uint64(reserved), blockedLookupController.Snapshot().LookupReserved)
	require.Greater(t, blockedLookupController.Snapshot().LookupAdmissionBlocked, time.Duration(0))

	pendingController := newAdaptiveLimitControllerForTest(1000, 64, 100000, 32, 100000)
	fetched, ok := reserveOuterForTest(t, pendingController, 32)
	require.True(t, ok)
	pendingController.CommitOuter(fetched, fetched)
	pending, ok := reserveOuterForTest(t, pendingController, 32)
	require.True(t, ok)
	pendingController.Stop()
	require.Equal(t, uint64(fetched+pending), pendingController.Snapshot().OuterOutstandingAtStop)
}

func TestAdaptiveLimitControllerBoundsLookupAdmission(t *testing.T) {
	splitController := NewAdaptiveLimitController(AdaptiveLimitConfig{
		DemandRows: 1, InitialOuterWindow: 1, MaxOuterWindow: 100000,
		InitialLookupWindow: 1, MaxLookupWindow: 100000,
		InitialLookupBatchSize: 1024, MaxLookupBatchSize: 20000,
	})
	snapshot := splitController.Snapshot()
	require.Equal(t, uint64(1), snapshot.LookupWindow)
	require.Equal(t, uint64(1024), snapshot.LookupBatchSize)
	require.Equal(t, uint64(1024), snapshot.LookupPhysicalWindow)
	reserved, ok := reserveLookupForTest(t, splitController, 20000)
	require.True(t, ok)
	require.Equal(t, 1024, reserved)
	splitController.CompleteLookup(reserved, reserved, 0)
	snapshot = splitController.Snapshot()
	require.Equal(t, uint64(2), snapshot.LookupWindow)
	require.Equal(t, uint64(2048), snapshot.LookupBatchSize)
	require.Equal(t, uint64(2048), snapshot.LookupPhysicalWindow)
	splitController.Stop()
	snapshot = splitController.Snapshot()
	require.Zero(t, snapshot.LookupBatchSize)
	require.Zero(t, snapshot.LookupPhysicalWindow)
	splitController.Reset()
	snapshot = splitController.Snapshot()
	require.Equal(t, uint64(1), snapshot.LookupWindow)
	require.Equal(t, uint64(1024), snapshot.LookupBatchSize)
	require.Equal(t, uint64(1024), snapshot.LookupPhysicalWindow)
	cappedController := NewAdaptiveLimitController(AdaptiveLimitConfig{
		DemandRows: 1, InitialOuterWindow: 1, MaxOuterWindow: 500,
		InitialLookupWindow: 1, MaxLookupWindow: 500,
		InitialLookupBatchSize: 1024, MaxLookupBatchSize: 20000,
	})
	snapshot = cappedController.Snapshot()
	require.Equal(t, uint64(500), snapshot.LookupBatchSize)
	require.Equal(t, uint64(500), snapshot.LookupPhysicalWindow)
	hardCappedController := NewAdaptiveLimitController(AdaptiveLimitConfig{
		DemandRows: 1, InitialOuterWindow: 1, MaxOuterWindow: 100000,
		InitialLookupWindow: 1, MaxLookupWindow: 100000,
		InitialLookupBatchSize: 1024, MaxLookupBatchSize: 32,
	})
	snapshot = hardCappedController.Snapshot()
	require.Equal(t, uint64(32), snapshot.LookupBatchSize)
	require.Equal(t, uint64(32), snapshot.LookupPhysicalWindow)

	controller := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)

	reserved, ok = reserveLookupForTest(t, controller, 1000)
	require.True(t, ok)
	require.Equal(t, 32, reserved)

	controller.CompleteLookup(reserved, reserved, 1)
	reserved, ok = reserveOuterForTest(t, controller, 32)
	require.True(t, ok)
	controller.CommitOuter(reserved, 32)
	controller.ObserveJoinProgress(32, 32)
	snapshot = controller.Snapshot()
	require.Equal(t, uint64(64), snapshot.OuterWindow)
	require.Equal(t, uint64(64), snapshot.LookupWindow)
	require.Equal(t, uint64(32), snapshot.LookupHandles)
	require.Equal(t, uint64(1), snapshot.LookupRows)
	batchSize := controller.SuggestedBatchSize(1000)
	require.Equal(t, 32, batchSize)
	require.Equal(t, uint64(64), snapshot.LookupPhysicalWindow)

	reserved, ok = reserveLookupForTest(t, controller, 1000)
	require.True(t, ok)
	require.Equal(t, 32, reserved)
	secondReserved, ok := reserveLookupForTest(t, controller, 1000)
	require.True(t, ok)
	require.Equal(t, 32, secondReserved)
	controller.AbortLookup(reserved + secondReserved)
	snapshot = controller.Snapshot()
	require.Zero(t, snapshot.LookupReserved)
	require.Equal(t, uint64(32), snapshot.LookupHandles)
	require.Equal(t, uint64(1), snapshot.LookupRows)

	phaseController := newAdaptiveLimitControllerForTest(1000, 64, 100000, 32, 100000)
	reserved, ok = reserveLookupForTest(t, phaseController, 1000)
	require.True(t, ok)
	phaseController.CompleteLookup(reserved, reserved, reserved)
	require.Equal(t, uint64(32), phaseController.Snapshot().LookupWindow)
	for _, expected := range []uint64{64, 128} {
		reserved, ok = reserveLookupForTest(t, phaseController, 1000)
		require.True(t, ok)
		phaseController.CompleteLookup(reserved, reserved, 0)
		snapshot = phaseController.Snapshot()
		require.Equal(t, expected, snapshot.LookupWindow)
		require.Equal(t, expected, snapshot.LookupBatchSize)
		require.Equal(t, expected, snapshot.LookupPhysicalWindow)
	}
	recentInput, recentOutput := phaseController.recentLookupYield.totals()
	require.Zero(t, recentInput)
	require.Zero(t, recentOutput)

	localYieldController := newAdaptiveLimitControllerForTest(1000, 64, 100000, 32, 100000)
	reserved, ok = reserveLookupForTest(t, localYieldController, 32)
	require.True(t, ok)
	localYieldController.CompleteLookup(reserved, reserved, reserved)
	reserved, ok = reserveLookupForTest(t, localYieldController, 32)
	require.True(t, ok)
	localYieldController.CompleteLookup(reserved, reserved, 4)
	snapshot = localYieldController.Snapshot()
	require.Equal(t, uint64(50), snapshot.LookupWindow)
	require.Equal(t, uint64(32), snapshot.LookupBatchSize)
	require.Equal(t, uint64(64), snapshot.LookupPhysicalWindow)
	require.Less(t, snapshot.LookupPhysicalWindow-snapshot.LookupWindow, snapshot.LookupBatchSize)

	var recent adaptiveYieldWindow
	recent.add(900, 900)
	for range 3 {
		recent.add(100, 10)
	}
	inputs, outputs := recent.totals()
	require.Equal(t, uint64(1200), inputs)
	require.Equal(t, uint64(930), outputs)
	recent.add(100, 10)
	inputs, outputs = recent.totals()
	require.Equal(t, uint64(400), inputs)
	require.Equal(t, uint64(40), outputs)

	partialController := newAdaptiveLimitControllerForTest(1000, 32, 100000, 32, 100000)
	reserved, ok = reserveLookupForTest(t, partialController, 1000)
	require.True(t, ok)
	partialController.AbortLookup(reserved - 10)
	partialController.CompleteLookup(10, 10, 5)
	snapshot = partialController.Snapshot()
	require.Zero(t, snapshot.LookupReserved)
	require.Equal(t, uint64(10), snapshot.LookupHandles)
	require.Equal(t, uint64(5), snapshot.LookupRows)
}

func TestAdaptiveLimitControllerDirectLookupUsesLookupYield(t *testing.T) {
	controller := NewAdaptiveLimitLookupController(AdaptiveLimitConfig{
		DemandRows:             1000,
		InitialLookupWindow:    32,
		MaxLookupWindow:        100000,
		InitialLookupBatchSize: 32,
		MaxLookupBatchSize:     100000,
	})
	require.Zero(t, controller.Snapshot().OuterWindow)
	reserved, ok := reserveOuterForTest(t, controller, 32)
	require.False(t, ok)
	require.Zero(t, reserved)

	reserved, ok = reserveLookupForTest(t, controller, 32)
	require.True(t, ok)
	require.Equal(t, 32, reserved)
	controller.CompleteLookup(reserved, reserved, 1)
	snapshot := controller.Snapshot()
	require.Equal(t, uint64(1), snapshot.OutputRows)
	require.Equal(t, uint64(32), snapshot.LookupHandles)
	require.Equal(t, uint64(1), snapshot.LookupRows)
	require.Greater(t, snapshot.LookupWindow, uint64(32))

	stopController := NewAdaptiveLimitLookupController(AdaptiveLimitConfig{
		DemandRows:             2,
		InitialLookupWindow:    2,
		MaxLookupWindow:        32,
		InitialLookupBatchSize: 2,
		MaxLookupBatchSize:     32,
	})
	reserved, ok = reserveLookupForTest(t, stopController, 2)
	require.True(t, ok)
	stopController.CompleteLookup(reserved, reserved, 2)
	snapshot = stopController.Snapshot()
	require.Equal(t, uint64(2), snapshot.OutputRows)
	require.True(t, snapshot.Stopped)
	require.Zero(t, snapshot.LookupWindow)
	require.Zero(t, snapshot.LookupBatchSize)
}

func TestAdaptiveLimitControllerDirectLookupGrowsOnNoOutput(t *testing.T) {
	for _, tc := range []struct {
		name              string
		demand, firstRows int
	}{
		{"limit_one_empty", 1, 0},
		{"limit_two_empty", 2, 0},
		{"limit_two_partial", 2, 1},
		{"limit_two_full", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := NewAdaptiveLimitLookupController(AdaptiveLimitConfig{
				DemandRows:              uint64(tc.demand),
				InitialLookupWindow:     uint64(tc.demand),
				MaxLookupWindow:         5000,
				InitialLookupBatchSize:  uint64(tc.demand),
				MaxLookupBatchSize:      1000,
				NoOutputLookupBatchSize: 32,
				NoOutputLookupWindow:    160,
			})
			defer controller.Stop()
			reserved, ok := reserveLookupForTest(t, controller, 1000)
			require.True(t, ok)
			require.Equal(t, tc.demand, reserved)
			if tc.firstRows == tc.demand {
				controller.CompleteLookup(reserved, reserved, tc.firstRows)
				require.True(t, controller.Snapshot().Stopped)
				require.Zero(t, controller.Snapshot().LookupReserved)
				return
			}
			pending := []int{reserved}
			if tc.firstRows > 0 {
				controller.CompleteLookup(reserved, reserved, tc.firstRows)
				// Productive feedback can grow the window before the next miss.
				controller.mu.Lock()
				window := int(controller.lookupPhysicalWindowLocked())
				controller.mu.Unlock()
				pending = pending[:0]
				for remaining := window; remaining > 0; remaining -= reserved {
					reserved, ok = reserveLookupForTest(t, controller, 1000)
					require.True(t, ok)
					require.Equal(t, min(tc.demand, remaining), reserved)
					pending = append(pending, reserved)
				}
			}
			if tc.firstRows > 0 {
				// Refilling an intermediate slot is valid. Drain the window before
				// testing the next reservation so this case does not race a refill.
				for i, reserved := range pending {
					controller.CompleteLookup(reserved, reserved, 0)
					if i+1 < len(pending) {
						require.Equal(t, uint64(tc.demand), controller.Snapshot().LookupBatchSize)
					}
				}
				reserved, ok = reserveLookupForTest(t, controller, 1000)
				require.True(t, ok)
				require.Equal(t, 32, reserved)
			} else {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				admitted := make(chan int, 1)
				go func() {
					n, _, _ := controller.ReserveLookup(ctx, 1000)
					admitted <- n
				}()
				require.Eventually(t, func() bool {
					controller.mu.Lock()
					defer controller.mu.Unlock()
					return controller.lookupAdmissionBlocked.waiters == 1
				}, time.Second, time.Millisecond)
				controller.CompleteLookup(reserved, reserved, 0)
				select {
				case n := <-admitted:
					require.Equal(t, 32, n)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			for range 4 {
				reserved, ok := reserveLookupForTest(t, controller, 1000)
				require.True(t, ok)
				require.Equal(t, 32, reserved)
			}
			require.Equal(t, uint64(160), controller.Snapshot().LookupReserved)
			controller.CompleteLookup(32, 32, tc.demand-tc.firstRows)
			require.True(t, controller.Snapshot().Stopped)
			require.Zero(t, controller.Snapshot().LookupReserved)
			controller.Reset()
			reserved, ok = reserveLookupForTest(t, controller, 1000)
			require.True(t, ok)
			require.Equal(t, tc.demand, reserved)
		})
	}

	t.Run("small_limit_sustained_miss_with_in_flight_tasks", func(t *testing.T) {
		controller := NewAdaptiveLimitLookupController(AdaptiveLimitConfig{
			DemandRows:              2,
			InitialLookupWindow:     2,
			MaxLookupWindow:         5000,
			InitialLookupBatchSize:  2,
			MaxLookupBatchSize:      1000,
			NoOutputLookupBatchSize: 32,
			NoOutputLookupWindow:    160,
		})
		defer controller.Stop()

		reserved, ok := reserveLookupForTest(t, controller, 1000)
		require.True(t, ok)
		require.Equal(t, 2, reserved)
		controller.CompleteLookup(reserved, reserved, 0)
		for range 5 {
			reserved, ok := reserveLookupForTest(t, controller, 1000)
			require.True(t, ok)
			require.Equal(t, 32, reserved)
		}

		// Simulate refilling the window as each empty task completes.
		for range 4 {
			controller.CompleteLookup(32, 32, 0)
			snapshot := controller.Snapshot()
			require.Equal(t, uint64(32), snapshot.LookupBatchSize)
			require.Equal(t, uint64(160), snapshot.LookupWindow)
			reserved, ok := reserveLookupForTest(t, controller, 1000)
			require.True(t, ok)
			require.Equal(t, 32, reserved)
		}

		controller.CompleteLookup(32, 32, 0)
		snapshot := controller.Snapshot()
		require.Equal(t, uint64(128), snapshot.LookupReserved)
		require.Equal(t, uint64(320), snapshot.LookupWindow)
		require.Equal(t, uint64(64), snapshot.LookupBatchSize)
		reserved, ok = reserveLookupForTest(t, controller, 1000)
		require.True(t, ok)
		require.Equal(t, 64, reserved)
		require.Equal(t, uint64(192), controller.Snapshot().LookupReserved)
	})

	controller := NewAdaptiveLimitLookupController(AdaptiveLimitConfig{
		DemandRows:             1000,
		InitialLookupWindow:    32,
		MaxLookupWindow:        100000,
		InitialLookupBatchSize: 32,
		MaxLookupBatchSize:     100000,
	})
	for _, expected := range []uint64{64, 128, 256} {
		reserved, ok := reserveLookupForTest(t, controller, 1000)
		require.True(t, ok)
		controller.CompleteLookup(reserved, reserved, 0)
		require.Equal(t, expected, controller.Snapshot().LookupWindow)
	}
}

func TestAdaptiveLimitControllerMergesConcurrentLookupBlocks(t *testing.T) {
	controller := newAdaptiveLimitControllerForTest(1000, 1, 1, 1, 1)
	reserved, ok := reserveLookupForTest(t, controller, 1)
	require.True(t, ok)
	blockedStart := time.Now()

	type reservationResult struct {
		admitted bool
		err      error
	}
	started := make(chan struct{}, 2)
	results := make(chan reservationResult, 2)
	for range 2 {
		go func() {
			started <- struct{}{}
			_, admitted, err := controller.ReserveLookup(context.Background(), 1)
			results <- reservationResult{admitted: admitted, err: err}
		}()
	}
	for range 2 {
		<-started
	}
	require.Eventually(t, func() bool {
		controller.mu.Lock()
		defer controller.mu.Unlock()
		return controller.lookupAdmissionBlocked.waiters == 2
	}, time.Second, time.Millisecond)

	controller.AbortLookup(reserved)
	firstResult := <-results
	require.True(t, firstResult.admitted)
	require.NoError(t, firstResult.err)
	controller.AbortLookup(1)
	secondResult := <-results
	require.True(t, secondResult.admitted)
	require.NoError(t, secondResult.err)
	controller.AbortLookup(1)

	snapshot := controller.Snapshot()
	blockedElapsed := time.Since(blockedStart)
	require.Greater(t, snapshot.LookupAdmissionBlocked, time.Duration(0))
	require.LessOrEqual(t, snapshot.LookupAdmissionBlocked, blockedElapsed+50*time.Millisecond)
	require.Zero(t, snapshot.LookupReserved)

	controller.Reset()
	require.Zero(t, controller.Snapshot().LookupAdmissionBlocked)
	reserved, ok = reserveLookupForTest(t, controller, 1)
	require.True(t, ok)
	for range 2 {
		go func() {
			started <- struct{}{}
			_, admitted, err := controller.ReserveLookup(context.Background(), 1)
			results <- reservationResult{admitted: admitted, err: err}
		}()
	}
	for range 2 {
		<-started
	}
	require.Eventually(t, func() bool {
		controller.mu.Lock()
		defer controller.mu.Unlock()
		return controller.lookupAdmissionBlocked.waiters == 2
	}, time.Second, time.Millisecond)
	controller.Stop()
	controller.mu.Lock()
	require.Zero(t, controller.lookupAdmissionBlocked.waiters)
	controller.mu.Unlock()
	for range 2 {
		result := <-results
		require.False(t, result.admitted)
		require.NoError(t, result.err)
	}
	require.Equal(t, uint64(reserved), controller.Snapshot().LookupOutstandingAtStop)
}

func BenchmarkAdaptiveLimitControllerObserveJoinProgress(b *testing.B) {
	controller := newAdaptiveLimitControllerForTest(^uint64(0), 1024, 100000, 1024, 100000)
	// Keep fetched input available throughout the benchmark so every iteration
	// exercises yield sampling and window recomputation.
	controller.outerFetched = ^uint64(0)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		controller.ObserveJoinProgress(1, 1)
	}
}

func BenchmarkAdaptiveLimitControllerReservationRoundTrip(b *testing.B) {
	controller := newAdaptiveLimitControllerForTest(^uint64(0), 1, 1, 1, 1)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		reserved, ok, err := controller.ReserveOuter(ctx, 1)
		if err != nil || !ok {
			b.Fatalf("failed to reserve outer rows: ok=%v err=%v", ok, err)
		}
		controller.CommitOuter(reserved, reserved)
		controller.ObserveJoinProgress(reserved, reserved)
	}
}
