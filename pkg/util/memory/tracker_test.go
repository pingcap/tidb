// Copyright 2018 PingCAP, Inc.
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

package memory

import (
	"errors"
	"math/rand"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

func TestSetLabel(t *testing.T) {
	tracker := NewTracker(1, -1)
	require.Equal(t, 1, tracker.label)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	require.Equal(t, int64(-1), tracker.GetBytesLimit())
	require.Nil(t, tracker.getParent())
	require.Equal(t, 0, len(tracker.mu.children))
	tracker.SetLabel(2)
	require.Equal(t, 2, tracker.label)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	require.Equal(t, int64(-1), tracker.GetBytesLimit())
	require.Nil(t, tracker.getParent())
	require.Equal(t, 0, len(tracker.mu.children))
}

func TestSetLabel2(t *testing.T) {
	tracker := NewTracker(1, -1)
	tracker2 := NewTracker(2, -1)
	tracker2.AttachTo(tracker)
	tracker2.Consume(10)
	require.Equal(t, tracker.BytesConsumed(), int64(10))
	tracker2.SetLabel(10)
	require.Equal(t, tracker.BytesConsumed(), int64(10))
	tracker2.Detach()
	require.Equal(t, tracker.BytesConsumed(), int64(0))
}

func TestConsume(t *testing.T) {
	tracker := NewTracker(1, -1)
	require.Equal(t, int64(0), tracker.BytesConsumed())

	tracker.Consume(100)
	require.Equal(t, int64(100), tracker.BytesConsumed())

	waitGroup := sync.WaitGroup{}
	waitGroup.Add(10)
	for range 10 {
		go func() {
			defer waitGroup.Done()
			tracker.Consume(10)
		}()
	}
	waitGroup.Add(10)
	for range 10 {
		go func() {
			defer waitGroup.Done()
			tracker.Consume(-10)
		}()
	}

	waitGroup.Wait()
	require.Equal(t, int64(100), tracker.BytesConsumed())
}

func TestReplaceBytesUsedForCleanup(t *testing.T) {
	previousTop := MemUsageTop1Tracker.Swap(nil)
	previousMinSize := ServerMemoryLimitSessMinSize.Swap(1)
	defer func() {
		MemUsageTop1Tracker.Store(previousTop)
		ServerMemoryLimitSessMinSize.Store(previousMinSize)
	}()

	ancestor := NewTracker(1, -1)
	root := NewTracker(LabelForSession, 100)
	root.IsRootTrackerOfSess = true
	root.Killer = &sqlkiller.SQLKiller{}
	root.AttachTo(ancestor)
	leaf := NewTracker(LabelForMemDB, -1)
	leaf.AttachTo(root)
	hardAction, softAction := &mockAction{}, &mockAction{}
	root.SetActionOnExceed(hardAction)
	root.FallbackOldAndSetNewActionForSoftLimit(softAction)
	root.Killer.SendKillSignal(sqlkiller.QueryInterrupted)

	require.NotPanics(t, func() { leaf.ReplaceBytesUsedForCleanup(200) })
	for _, tracker := range []*Tracker{leaf, root, ancestor} {
		require.Equal(t, int64(200), tracker.BytesConsumed())
		require.Equal(t, int64(200), tracker.MaxConsumed())
	}
	require.Equal(t, sqlkiller.QueryInterrupted, root.Killer.GetKillSignal())
	require.False(t, hardAction.called)
	require.False(t, softAction.called)
	if !UsingGlobalMemArbitration() {
		require.Same(t, root, MemUsageTop1Tracker.Load())
	}

	// Repeated and decreasing snapshots must not lose accounting or clear the kill.
	require.NotPanics(t, func() {
		leaf.ReplaceBytesUsedForCleanup(80)
		leaf.ReplaceBytesUsedForCleanup(80)
	})
	for _, tracker := range []*Tracker{leaf, root, ancestor} {
		require.Equal(t, int64(80), tracker.BytesConsumed())
		require.Equal(t, int64(200), tracker.MaxConsumed())
	}
	require.PanicsWithError(t, root.Killer.HandleSignal().Error(), func() { leaf.Consume(1) })
	require.Equal(t, sqlkiller.QueryInterrupted, root.Killer.GetKillSignal())

	// Cleanup must not disable checks for subsequent ordinary accounting calls.
	root.Killer.Reset()
	leaf.ReplaceBytesUsed(201)
	require.True(t, hardAction.called)
	require.True(t, softAction.called)
	root.Killer.SendKillSignal(sqlkiller.QueryInterrupted)
	require.NotPanics(t, func() { leaf.ReplaceBytesUsedForCleanup(40) })
	leaf.Detach()
	require.Equal(t, int64(40), leaf.BytesConsumed())
	require.Zero(t, root.BytesConsumed())
	require.Zero(t, ancestor.BytesConsumed())
	require.Equal(t, int64(201), root.MaxConsumed())
	require.Equal(t, sqlkiller.QueryInterrupted, root.Killer.GetKillSignal())
}

func TestReplaceBytesUsedForCleanupWithMemArbitrator(t *testing.T) {
	previousLimit := ServerMemoryLimit.Load()
	previousLimitText := ServerMemoryLimitOriginText.Load()
	defer func() {
		ServerMemoryLimit.Store(previousLimit)
		ServerMemoryLimitOriginText.Store(previousLimitText)
	}()
	SetupGlobalMemArbitratorForTest(t.TempDir())
	defer CleanupGlobalMemArbitratorForTest()
	ServerMemoryLimitOriginText.Store("10g")
	ServerMemoryLimit.Store(10 << 30)
	AjustGlobalMemArbitratorLimit()
	require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModeStandardName))

	root := NewTracker(LabelForSession, -1)
	root.IsRootTrackerOfSess = true
	root.Killer = &sqlkiller.SQLKiller{}
	root.SessionID.Store(12278)
	leaf := NewTracker(LabelForMemDB, -1)
	leaf.AttachTo(root)
	g := GlobalMemArbitrator()
	require.True(t, root.InitMemArbitrator(g, root.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
	defer func() {
		leaf.ReplaceBytesUsedForCleanup(0)
		leaf.Detach()
		root.DetachMemArbitrator(true)
		RemovePoolFromGlobalMemArbitrator(root.SessionID.Load())
	}()
	m := root.MemArbitrator
	smallCapacity := m.smallBudget().approxCapacity()
	root.Killer.SendKillSignal(sqlkiller.QueryInterrupted)
	require.NotPanics(t, func() { leaf.ReplaceBytesUsedForCleanup(1) })
	require.Equal(t, smallCapacity, m.smallBudget().approxCapacity())

	// Accounting can cross a budget boundary during cleanup without attempting
	// reservation or small-to-big conversion, both of which can interrupt cleanup.
	used := m.budget.smallLimit + 1
	lastUsedTime := g.approxUnixTimeSec()
	require.NotPanics(t, func() { leaf.ReplaceBytesUsedForCleanup(used) })
	require.False(t, m.useBigBudget())
	require.Equal(t, memArbitratorStateSmallBudget, m.state.Load())
	require.Equal(t, used, m.smallBudgetUsed())
	require.Equal(t, used, leaf.BytesConsumed())
	require.Equal(t, used, root.BytesConsumed())
	require.Equal(t, smallCapacity, m.smallBudget().approxCapacity())
	require.GreaterOrEqual(t, m.smallBudget().getLastUsedTimeSec(), lastUsedTime)
	require.Equal(t, sqlkiller.QueryInterrupted, root.Killer.GetKillSignal())

	root.Killer.Reset()
	leaf.Consume(1)
	require.True(t, m.useBigBudget())
	require.Zero(t, m.smallBudgetUsed())
	require.Equal(t, used+1, m.bigBudgetUsed())

	bigCapacity := m.bigBudgetCap()
	used = bigCapacity + 1
	leaf.ReplaceBytesUsedForCleanup(used)
	require.Equal(t, used, m.bigBudgetUsed())
	require.Equal(t, used, root.BytesConsumed())
	require.Equal(t, bigCapacity, m.bigBudgetCap())
	leaf.Consume(1)
	require.Greater(t, m.bigBudgetCap(), bigCapacity)
	require.Equal(t, used+1, m.bigBudgetUsed())

	leaf.ReplaceBytesUsedForCleanup(0)
	require.Zero(t, m.bigBudgetUsed())
	require.Zero(t, root.BytesConsumed())
	require.True(t, root.DetachMemArbitrator(true))
	leaf.ReplaceBytesUsedForCleanup(1)
	require.Equal(t, memArbitratorStateDown, m.state.Load())
	require.Zero(t, m.bigBudgetUsed())
	require.Equal(t, int64(1), root.BytesConsumed())
}

func TestRelease(t *testing.T) {
	debug.SetGCPercent(-1)
	defer debug.SetGCPercent(100)
	parentTracker := NewGlobalTracker(LabelForGlobalAnalyzeMemory, -1)
	tracker := NewTracker(1, -1)
	tracker.AttachToGlobalTracker(parentTracker)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	EnableGCAwareMemoryTrack.Store(false)
	tracker.Consume(100)
	require.Equal(t, int64(100), tracker.BytesConsumed())
	require.Equal(t, int64(100), parentTracker.BytesConsumed())
	tracker.Release(100)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	require.Equal(t, int64(0), parentTracker.BytesConsumed())
	require.Equal(t, int64(0), tracker.BytesReleased())
	require.Equal(t, int64(0), parentTracker.BytesReleased())

	EnableGCAwareMemoryTrack.Store(true)
	tracker.Consume(100)
	require.Equal(t, int64(100), tracker.BytesConsumed())
	require.Equal(t, int64(100), parentTracker.BytesConsumed())
	tracker.Release(100)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	require.Equal(t, int64(0), parentTracker.BytesConsumed())
	require.Equal(t, int64(0), tracker.BytesReleased())
	require.Equal(t, int64(100), parentTracker.BytesReleased())
	// finalizer func is called async, need to wait for it to be called
	for {
		runtime.GC()
		if parentTracker.BytesReleased() == 0 {
			break
		}
		time.Sleep(time.Millisecond * 5)
	}
	waitGroup := sync.WaitGroup{}
	waitGroup.Add(10)
	for range 10 {
		go func() {
			defer waitGroup.Done()
			tracker.Consume(10)
		}()
	}
	waitGroup.Wait()
	waitGroup.Add(10)
	for range 10 {
		go func() {
			defer waitGroup.Done()
			tracker.Release(10)
		}()
	}
	waitGroup.Wait()
	// finalizer func is called async, need to wait for it to be called
	for {
		runtime.GC()
		if parentTracker.BytesReleased() == 0 {
			break
		}
		time.Sleep(time.Millisecond * 5)
	}
	require.Equal(t, int64(0), tracker.BytesConsumed())
	require.Equal(t, int64(0), parentTracker.BytesConsumed())
	require.Equal(t, int64(0), tracker.BytesReleased())
}

func TestBufferedConsumeAndRelease(t *testing.T) {
	debug.SetGCPercent(-1)
	defer debug.SetGCPercent(100)
	parentTracker := NewGlobalTracker(LabelForGlobalAnalyzeMemory, -1)
	tracker := NewTracker(1, -1)
	tracker.AttachToGlobalTracker(parentTracker)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	EnableGCAwareMemoryTrack.Store(true)
	bufferedMemSize := int64(0)
	tracker.BufferedConsume(&bufferedMemSize, int64(TrackMemWhenExceeds)/2)
	require.Equal(t, int64(0), tracker.BytesConsumed())
	tracker.BufferedConsume(&bufferedMemSize, int64(TrackMemWhenExceeds)/2)
	require.Equal(t, int64(TrackMemWhenExceeds), tracker.BytesConsumed())
	bufferedReleaseSize := int64(0)
	tracker.BufferedRelease(&bufferedReleaseSize, int64(TrackMemWhenExceeds)/2)
	require.Equal(t, int64(TrackMemWhenExceeds), parentTracker.BytesConsumed())
	require.Equal(t, int64(0), parentTracker.BytesReleased())
	tracker.BufferedRelease(&bufferedReleaseSize, int64(TrackMemWhenExceeds)/2)
	require.Equal(t, int64(0), parentTracker.BytesConsumed())
	require.Equal(t, int64(TrackMemWhenExceeds), parentTracker.BytesReleased())
	// finalizer func is called async, need to wait for it to be called
	for {
		runtime.GC()
		if parentTracker.BytesReleased() == 0 {
			break
		}
		time.Sleep(time.Millisecond * 5)
	}
}

func TestOOMAction(t *testing.T) {
	tracker := NewTracker(1, 100)
	// make sure no panic here.
	tracker.Consume(10000)

	tracker = NewTracker(1, 100)
	action := &mockAction{}
	tracker.SetActionOnExceed(action)

	require.False(t, action.called)
	tracker.Consume(10000)
	require.True(t, action.called)

	// test fallback
	action1 := &mockAction{}
	action2 := &mockAction{}
	tracker.SetActionOnExceed(action1)
	tracker.FallbackOldAndSetNewAction(action2)
	require.False(t, action1.called)
	require.False(t, action2.called)
	tracker.Consume(10000)
	require.True(t, action2.called)
	require.False(t, action1.called)
	tracker.Consume(10000)
	require.True(t, action1.called)
	require.True(t, action2.called)

	// test softLimit
	tracker = NewTracker(1, 100)
	action1 = &mockAction{}
	action2 = &mockAction{}
	action3 := &mockAction{}
	tracker.SetActionOnExceed(action1)
	tracker.FallbackOldAndSetNewActionForSoftLimit(action2)
	tracker.FallbackOldAndSetNewActionForSoftLimit(action3)
	require.False(t, action3.called)
	require.False(t, action2.called)
	require.False(t, action1.called)
	tracker.Consume(80)
	require.True(t, action3.called)
	require.False(t, action2.called)
	require.False(t, action1.called)
	tracker.Consume(20)
	require.True(t, action3.called)
	require.True(t, action2.called) // SoftLimit fallback
	require.True(t, action1.called) // HardLimit

	// test fallback
	action1 = &mockAction{}
	action2 = &mockAction{}
	action3 = &mockAction{}
	action4 := &mockAction{}
	action5 := &mockAction{}
	tracker.SetActionOnExceed(action1)
	tracker.FallbackOldAndSetNewAction(action2)
	tracker.FallbackOldAndSetNewAction(action3)
	tracker.FallbackOldAndSetNewAction(action4)
	tracker.FallbackOldAndSetNewAction(action5)
	require.Equal(t, action5, tracker.actionMuForHardLimit.actionOnExceed)
	require.Equal(t, action4, tracker.actionMuForHardLimit.actionOnExceed.GetFallback())
	action4.SetFinished()
	require.Equal(t, action3, tracker.actionMuForHardLimit.actionOnExceed.GetFallback())
	action3.SetFinished()
	action2.SetFinished()
	require.Equal(t, action1, tracker.actionMuForHardLimit.actionOnExceed.GetFallback())
}

type mockAction struct {
	BaseOOMAction
	called   bool
	priority int64
}

func (a *mockAction) Action(t *Tracker) {
	if a.called && a.fallbackAction != nil {
		a.fallbackAction.Action(t)
		return
	}
	a.called = true
}

func (a *mockAction) GetPriority() int64 {
	return a.priority
}

func TestAttachTo(t *testing.T) {
	oldParent := NewTracker(1, -1)
	newParent := NewTracker(2, -1)
	child := NewTracker(3, -1)
	child.Consume(100)
	child.AttachTo(oldParent)
	require.Equal(t, int64(100), child.BytesConsumed())
	require.Equal(t, int64(100), oldParent.BytesConsumed())
	require.Equal(t, oldParent, child.getParent())
	require.Equal(t, 1, len(oldParent.mu.children))
	require.Equal(t, child, oldParent.mu.children[child.label][0])

	child.AttachTo(newParent)
	require.Equal(t, int64(100), child.BytesConsumed())
	require.Equal(t, int64(0), oldParent.BytesConsumed())
	require.Equal(t, int64(100), newParent.BytesConsumed())
	require.Equal(t, newParent, child.getParent())
	require.Equal(t, 1, len(newParent.mu.children))
	require.Equal(t, child, newParent.mu.children[child.label][0])
	require.Equal(t, 0, len(oldParent.mu.children))
}

func TestDetach(t *testing.T) {
	parent := NewTracker(1, -1)
	child := NewTracker(2, -1)
	child.Consume(100)
	child.AttachTo(parent)
	require.Equal(t, int64(100), child.BytesConsumed())
	require.Equal(t, int64(100), parent.BytesConsumed())
	require.Equal(t, 1, len(parent.mu.children))
	require.Equal(t, child, parent.mu.children[child.label][0])

	child.Detach()
	require.Equal(t, int64(100), child.BytesConsumed())
	require.Equal(t, int64(0), parent.BytesConsumed())
	require.Equal(t, 0, len(parent.mu.children))
	require.Nil(t, child.getParent())
}

func TestReplaceChild(t *testing.T) {
	oldChild := NewTracker(1, -1)
	oldChild.Consume(100)
	newChild := NewTracker(2, -1)
	newChild.Consume(500)
	parent := NewTracker(3, -1)

	oldChild.AttachTo(parent)
	require.Equal(t, int64(100), parent.BytesConsumed())

	parent.ReplaceChild(oldChild, newChild)
	require.Equal(t, int64(500), parent.BytesConsumed())
	require.Equal(t, 1, len(parent.mu.children))
	require.Equal(t, newChild, parent.mu.children[newChild.label][0])
	require.Equal(t, parent, newChild.getParent())
	require.Nil(t, oldChild.getParent())

	parent.ReplaceChild(oldChild, nil)
	require.Equal(t, int64(500), parent.BytesConsumed())
	require.Equal(t, 1, len(parent.mu.children))
	require.Equal(t, newChild, parent.mu.children[newChild.label][0])
	require.Equal(t, parent, newChild.getParent())
	require.Nil(t, oldChild.getParent())

	parent.ReplaceChild(newChild, nil)
	require.Equal(t, int64(0), parent.BytesConsumed())
	require.Equal(t, 0, len(parent.mu.children))
	require.Nil(t, newChild.getParent())
	require.Nil(t, oldChild.getParent())

	node1 := NewTracker(1, -1)
	node2 := NewTracker(2, -1)
	node3 := NewTracker(3, -1)
	node2.AttachTo(node1)
	node3.AttachTo(node2)
	node3.Consume(100)
	require.Equal(t, int64(100), node1.BytesConsumed())
	node2.ReplaceChild(node3, nil)
	require.Equal(t, int64(0), node2.BytesConsumed())
	require.Equal(t, int64(0), node1.BytesConsumed())
}

func TestToString(t *testing.T) {
	parent := NewTracker(1, -1)
	child1 := NewTracker(2, 1000)
	child2 := NewTracker(3, -1)
	child3 := NewTracker(4, -1)
	child4 := NewTracker(5, -1)

	child1.AttachTo(parent)
	child2.AttachTo(parent)
	child3.AttachTo(parent)
	child4.AttachTo(parent)

	child1.Consume(100)
	child2.Consume(2 * 1024)
	child3.Consume(3 * 1024 * 1024)
	child4.Consume(4 * 1024 * 1024 * 1024)

	require.Equal(t, parent.String(), `
"1"{
  "consumed": 4.00 GB
  "2"{
    "quota": 1000 Bytes
    "consumed": 100 Bytes
  }
  "3"{
    "consumed": 2 KB
  }
  "4"{
    "consumed": 3 MB
  }
  "5"{
    "consumed": 4 GB
  }
}
`)
}

func TestMaxConsumed(t *testing.T) {
	r := NewTracker(1, -1)
	c1 := NewTracker(2, -1)
	c2 := NewTracker(3, -1)
	cc1 := NewTracker(4, -1)

	c1.AttachTo(r)
	c2.AttachTo(r)
	cc1.AttachTo(c1)

	ts := []*Tracker{r, c1, c2, cc1}
	var consumed, maxConsumed int64
	for range 10 {
		tracker := ts[rand.Intn(len(ts))]
		b := rand.Int63n(1000) - 500
		if consumed+b < 0 {
			b = -consumed
		}
		consumed += b
		tracker.Consume(b)
		maxConsumed = max(maxConsumed, consumed)

		require.Equal(t, consumed, r.BytesConsumed())
		require.Equal(t, maxConsumed, r.MaxConsumed())
	}
}

func TestGlobalTracker(t *testing.T) {
	r := NewGlobalTracker(1, -1)
	c1 := NewTracker(2, -1)
	c2 := NewTracker(3, -1)
	c1.Consume(100)
	c2.Consume(200)

	c1.AttachToGlobalTracker(r)
	c2.AttachToGlobalTracker(r)
	require.Equal(t, int64(300), r.BytesConsumed())
	require.Equal(t, r, c1.getParent())
	require.Equal(t, r, c2.getParent())
	require.Equal(t, 0, len(r.mu.children))

	c1.DetachFromGlobalTracker()
	c2.DetachFromGlobalTracker()
	require.Equal(t, int64(0), r.BytesConsumed())
	require.Nil(t, c1.getParent())
	require.Nil(t, c2.getParent())
	require.Equal(t, 0, len(r.mu.children))

	defer func() {
		v := recover()
		require.Equal(t, "Attach to a non-GlobalTracker", v)
	}()
	commonTracker := NewTracker(4, -1)
	c1.AttachToGlobalTracker(commonTracker)

	c1.AttachTo(commonTracker)
	require.Equal(t, int64(100), commonTracker.BytesConsumed())
	require.Equal(t, 1, len(commonTracker.mu.children))
	require.Equal(t, commonTracker, c1.getParent())

	c1.AttachToGlobalTracker(r)
	require.Equal(t, int64(0), commonTracker.BytesConsumed())
	require.Equal(t, 0, len(commonTracker.mu.children))
	require.Equal(t, int64(100), r.BytesConsumed())
	require.Equal(t, r, c1.getParent())
	require.Equal(t, 0, len(r.mu.children))

	defer func() {
		v := recover()
		require.Equal(t, "Detach from a non-GlobalTracker", v)
	}()
	c2.AttachTo(commonTracker)
	c2.DetachFromGlobalTracker()
}

func parseByteUnit(str string) (int64, error) {
	u := strings.TrimSpace(str)
	switch u {
	case "GB":
		return byteSizeGB, nil
	case "MB":
		return byteSizeMB, nil
	case "KB":
		return byteSizeKB, nil
	case "Bytes":
		return byteSize, nil
	}
	return 0, errors.New("invalid byte unit: " + str)
}

func parseByte(str string) (int64, error) {
	vBuf := make([]byte, 0, len(str))
	uBuf := make([]byte, 0, 2)
	b := int64(0)
	for _, v := range str {
		if (v >= '0' && v <= '9') || v == '.' {
			vBuf = append(vBuf, byte(v))
		} else if v != ' ' {
			uBuf = append(uBuf, byte(v))
		}
	}
	unit, err := parseByteUnit(string(uBuf))
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseFloat(string(vBuf), 64)
	if err != nil {
		return 0, err
	}
	b = int64(v * float64(unit))
	return b, nil
}

func TestFormatBytesWithPrune(t *testing.T) {
	cases := []struct {
		b string
		s string
	}{
		{"0 Bytes", "0 Bytes"},
		{"1 Bytes", "1 Bytes"},
		{"9 Bytes", "9 Bytes"},
		{"10 Bytes", "10 Bytes"},
		{"999 Bytes", "999 Bytes"},
		{"1 KB", "1024 Bytes"},
		{"1.123 KB", "1.12 KB"},
		{"1.023 KB", "1.02 KB"},
		{"1.003 KB", "1.00 KB"},
		{"10.456 KB", "10.5 KB"},
		{"10.956 KB", "11.0 KB"},
		{"999.056 KB", "999.1 KB"},
		{"999.988 KB", "1000.0 KB"},
		{"1.123 MB", "1.12 MB"},
		{"1.023 MB", "1.02 MB"},
		{"1.003 MB", "1.00 MB"},
		{"10.456 MB", "10.5 MB"},
		{"10.956 MB", "11.0 MB"},
		{"999.056 MB", "999.1 MB"},
		{"999.988 MB", "1000.0 MB"},
		{"1.123 GB", "1.12 GB"},
		{"1.023 GB", "1.02 GB"},
		{"1.003 GB", "1.00 GB"},
		{"10.456 GB", "10.5 GB"},
		{"10.956 GB", "11.0 GB"},
		{"9.412345 MB", "9.41 MB"},
		{"10.412345 MB", "10.4 MB"},
		{"5.999 GB", "6.00 GB"},
		{"100.46 KB", "100.5 KB"},
		{"18.399999618530273 MB", "18.4 MB"},
		{"9.15999984741211 MB", "9.16 MB"},
	}
	for _, ca := range cases {
		b, err := parseByte(ca.b)
		require.NoError(t, err)
		result := FormatBytes(b)
		require.Equalf(t, ca.s, result, "input: %v\n", ca.b)
	}
}

func TestErrorCode(t *testing.T) {
	require.Equal(t, errno.ErrMemExceedThreshold, int(terror.ToSQLError(errMemExceedThreshold).Code))
}

func TestOOMActionPriority(t *testing.T) {
	tracker := NewTracker(1, 100)
	// make sure no panic here.
	tracker.Consume(10000)

	tracker = NewTracker(1, 1)
	tracker.actionMuForHardLimit.actionOnExceed = nil
	n := 100
	actions := make([]*mockAction, n)
	for i := range n {
		actions[i] = &mockAction{priority: int64(i)}
	}

	randomShuffle := make([]int, n)
	for i := range n {
		randomShuffle[i] = i
		pos := rand.Int() % (i + 1)
		randomShuffle[i], randomShuffle[pos] = randomShuffle[pos], randomShuffle[i]
	}

	for i := range n {
		tracker.FallbackOldAndSetNewAction(actions[randomShuffle[i]])
	}
	for i := n - 1; i >= 0; i-- {
		tracker.Consume(100)
		for j := n - 1; j >= 0; j-- {
			if j >= i {
				require.True(t, actions[j].called)
			} else {
				require.False(t, actions[j].called)
			}
		}
	}
}

func TestGlobalMemArbitrator(t *testing.T) {
	SetupGlobalMemArbitratorForTest(t.TempDir())
	defer CleanupGlobalMemArbitratorForTest()
	defer func() {
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.small.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.intoBig.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 0)
	}()

	newRootTracker := func(uid uint64) (t *Tracker) {
		t = NewTracker(1, -1)
		{
			t.IsRootTrackerOfSess = true
			t.Killer = &sqlkiller.SQLKiller{}
			t.Killer.ConnID.Store(uid)
			t.SessionID.Store(uid)
		}
		return
	}
	newRootTrackerWithStmt := func(uid uint64) (t *Tracker) {
		t0 := newRootTracker(uid)
		t = NewTracker(1, -1)
		t.SessionID.Store(uid)
		t.Killer = t0.Killer
		t.AttachTo(t0)
		return
	}

	{
		r := newMemStateRecorder(t.TempDir())
		os.RemoveAll(r.baseDir)
		{
			m, err := r.Load()
			require.Error(t, err)
			require.True(t, m == nil)
		}
		src := RuntimeMemStateV1{Version: 1, LastRisk: LastRisk{HeapAlloc: 2, QuotaAlloc: 3}, Magnif: 4, PoolMediumCap: 5}
		r.Store(&src)
		{
			m, err := r.Load()
			require.NoError(t, err)
			require.Equal(t, *m, src)
		}
		{
			backupPath := r.filePath + ".backup"
			require.NoError(t, os.Rename(r.filePath, backupPath))
			m, err := r.Load()
			require.NoError(t, err)
			require.Nil(t, m)
			require.NoError(t, os.Rename(backupPath, r.filePath))
		}
		{
			f, err := os.OpenFile(r.filePath, os.O_WRONLY, 0666)
			require.NoError(t, err)
			_, err = f.Write([]byte("??????"))
			require.NoError(t, err)
			f.Close()
		}
		{
			m, err := r.Load()
			require.Error(t, err)
			require.True(t, m == nil)
		}
		{
			failureRecorder := newMemStateRecorder(t.TempDir())
			require.NoError(t, os.Mkdir(failureRecorder.filePath, 0750))
			require.Error(t, failureRecorder.Store(&src))
			entries, err := os.ReadDir(failureRecorder.baseDir)
			require.NoError(t, err)
			for _, entry := range entries {
				require.False(t, strings.HasPrefix(entry.Name(), ".mem-state.") && strings.HasSuffix(entry.Name(), ".tmp"))
			}
		}
	}
	{ // test implicitly start global mem arbitrator
		ServerMemoryLimitOriginText.Store("10g")
		ServerMemoryLimit.Store(10 << 30)
		AjustGlobalMemArbitratorLimit()
		SetGlobalMemArbitratorSoftLimit("0.88")

		require.True(t, GlobalMemArbitrator() == nil)
		require.True(t, GlobalMemArbitrator().SoftLimit() == 0)

		require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModeStandardName))
		m := GlobalMemArbitrator()
		require.True(t, m.execMetrics.Action.UpdateRuntimeMemStats == 1)

		require.True(t, m != nil)
		require.True(t, m.SoftLimit() == uint64(0.88*float64(ServerMemoryLimit.Load())))
		require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModeDisableName))
		m.actions.UpdateRuntimeMemStats = func() {
			m.setRuntimeMemStats(memStats{})
		}
		m.refreshRuntimeMemStats()
		require.True(t, m.execMetrics.Action.UpdateRuntimeMemStats == 2)
		require.True(t, m.limit()-m.softLimit() == m.avoidance.size.Load())

		require.True(t, GlobalMemArbitrator().SoftLimit() == 0)
	}
	{
		require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModeStandardName))

		uid := uint64(719)
		t0 := newRootTracker(uid) // session root
		t1 := NewTracker(1, -1)   // stmt
		t2 := NewTracker(1, -1)   // leaf
		t2.AttachTo(t1)
		t1.AttachTo(t0)
		t1.SessionID.Store(uid)

		require.True(t, t1.MemArbitrator == nil)
		m := GlobalMemArbitrator()
		// init mem arbitrator for the session tracker
		require.True(t,
			t1.InitMemArbitrator(m, t0.Killer, buildDigestIDForTest("test sql 1"), ArbitrationPriorityHigh, false, 1+byteSizeKB, true))
		require.True(t, t1.MemArbitrator != nil)
		require.True(t, t1.MemArbitrator.MemArbitrator == m)
		require.True(t, t1.MemArbitrator.budget.useBig.Load())

		expectCap := int64(1+byteSizeKB) * 1115 / 1000
		require.True(t, m.FindRootPool(t1.MemArbitrator.uid).pool.Capacity() == expectCap)
		require.True(t, m.FindRootPool(t1.MemArbitrator.uid).pool.Allocated() == expectCap)
		require.True(t, t1.MemArbitrator.bigBudgetCap() == expectCap)
		require.True(t, t1.MemArbitrator.bigBudgetUsed() == 0)
		require.True(t, t1.MemArbitrator.bigBudgetGrowThreshold() == expectCap*90/100)
		require.True(t, m.Allocated() == expectCap)
		oriExecMetrics := m.ExecMetrics()
		require.True(t, oriExecMetrics.Task.Succ == 1)
		require.True(t, t1.bytesConsumed == 0)

		t2.Consume(byteSizeKB)
		require.True(t, m.FindRootPool(t1.MemArbitrator.uid).pool.Capacity() == expectCap)
		require.True(t, m.FindRootPool(t1.MemArbitrator.uid).pool.Allocated() == expectCap)
		require.True(t, t1.MemArbitrator.bigBudgetCap() == expectCap)
		require.True(t, t1.MemArbitrator.bigBudgetUsed() == byteSizeKB)
		require.True(t, t1.MemArbitrator.bigBudgetGrowThreshold() == expectCap*90/100)
		require.Equal(t, m.ExecMetrics(), oriExecMetrics)
		require.True(t, t1.bytesConsumed == byteSizeKB)

		t2.Consume(byteSizeMB)
		require.True(t, t1.MemArbitrator.bigBudgetUsed() == byteSizeKB+byteSizeMB)
		require.True(t, t2.maxConsumed.Load() == byteSizeKB+byteSizeMB)
		expectCap = ((byteSizeKB + byteSizeMB) * 2783) >> 10
		require.True(t, t1.MemArbitrator.bigBudgetCap() == expectCap)
		expectMetrics := oriExecMetrics
		expectMetrics.Task.Succ++
		require.True(t, m.execMetrics == expectMetrics)
		require.True(t, m.FindRootPool(t1.MemArbitrator.uid).pool.Capacity() == expectCap)

		t2.Release(byteSizeKB)
		t2.Release(byteSizeMB)

		require.True(t, t1.bytesConsumed == 0)
		require.True(t, t1.MemArbitrator.useBigBudget())
		require.True(t, t1.MemArbitrator.bigBudgetUsed() == 0)
		require.True(t, t1.MemArbitrator.bigBudgetCap() == t1.MemArbitrator.budget.mu.bigB.Pool.capacity())
		require.True(t, t1.MaxConsumed() == byteSizeKB+byteSizeMB)
		require.True(t, m.Allocated() == expectCap)
		require.True(t, m.TaskNum() == 0)
		require.True(t, m.WaitingAllocSize() == 0)
		{
			execMetrics := m.ExecMetrics()
			require.True(t, execMetrics.Task.pairSuccessFail == pairSuccessFail{2, 0})
			require.True(t, execMetrics.Task.SuccByPriority == NumByPriority{})
		}
		require.True(t, t0.Killer.GetKillSignal() == 0)

		newLimit := int64(5e14)
		m.SetLimit(uint64(newLimit))
		m.SetWorkMode(ArbitratorModeStandard)
		rest := (t1.MemArbitrator.bigBudgetCap() - t1.MemArbitrator.bigBudgetUsed())
		t2.Consume(rest + 1)
		require.Panics(t, func() {
			t2.Consume(newLimit)
		})
		require.True(t, t0.Killer.GetKillSignal() == sqlkiller.KilledByMemArbitrator)
		{
			execMetrics := m.ExecMetrics()
			require.True(t, execMetrics.Task.pairSuccessFail == pairSuccessFail{3, 1})
			require.True(t, execMetrics.Task.SuccByPriority == NumByPriority{})
		}

		require.True(t, t1.MemArbitration() > 0)
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 1)
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 1)
		t1.Detach() // stmt detach
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 0)
		digestID := buildDigestIDForTest("test sql 1")
		_, profileFound := m.GetDigestProfileCache(digestID, m.approxUnixTimeSec())
		require.False(t, profileFound) // canceled statements must not populate the profile cache
		t2.Detach()

		InitTracker(t1, 1, -1, &actionWithPriority{}) // reuse the stmt tracker
		t1.AttachTo(t0)
		require.True(t,
			t1.InitMemArbitrator(m, t0.Killer, digestID, ArbitrationPriorityHigh, false, 0, false))
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.small.Load() == 1)
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 0)

		t1.Consume(m.poolAllocStats.PoolAllocUnit)
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 1)
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 0)

		t1.Detach() // stmt detach
		profile, profileFound := m.GetDigestProfileCache(digestID, m.approxUnixTimeSec())
		require.True(t, profileFound)
		require.Equal(t, t1.MaxConsumed(), profile)
		require.True(t, RemovePoolFromGlobalMemArbitrator(t1.MemArbitrator.uid))
		require.False(t, m.RemoveRootPoolByID(t1.MemArbitrator.uid))
		require.False(t, RemovePoolFromGlobalMemArbitrator(0))
		require.True(t, m.digestProfileCache.num.Load() == 1)

		tx := newRootTrackerWithStmt(720)
		require.True(t,
			tx.InitMemArbitrator(m, tx.Killer, buildDigestIDForTest("test sql x"), ArbitrationPriorityHigh, false, 0, false))
		require.False(t, tx.MemArbitrator.useBigBudget())
		require.True(t, tx.MemArbitrator.reserveSize == 0)
		require.True(t, tx.MemArbitrator.preMaxMem == 0)
		require.True(t, m.awaitFreePoolUsed() == memPoolQuotaUsage{})
		require.True(t, m.awaitFreePoolCap() == 0)
		tx.Consume(13)
		require.True(t, tx.MemArbitrator.smallBudgetUsed() == 13)
		require.True(t, m.awaitFreePoolUsed() == memPoolQuotaUsage{13, 13})
		require.True(t, m.awaitFreePoolCap() != 0)
		tx.Consume(17)
		require.True(t, tx.MemArbitrator.smallBudgetUsed() == 30)
		require.True(t, m.awaitFreePoolUsed() == memPoolQuotaUsage{30, 30})
		require.True(t, m.awaitFreePoolCap() != 0)
		tx.Detach()
		require.Equal(t, int64(1), m.digestProfileCache.num.Load()) // small statements are not cached
		require.True(t, tx.MemArbitrator.smallBudgetUsed() == 0)
		require.True(t, m.awaitFreePoolUsed() == memPoolQuotaUsage{})
		require.True(t, m.awaitFreePoolCap() != 0)
		m.shrinkAwaitFreePool(0, defAwaitFreePoolShrinkDurMilli+nowUnixMilli())
		require.True(t, m.awaitFreePoolCap() == 0)
		require.False(t, RemovePoolFromGlobalMemArbitrator(tx.MemArbitrator.uid)) // only small budget pool will be used

		tx = newRootTrackerWithStmt(721)
		require.True(t,
			tx.InitMemArbitrator(m, tx.Killer, buildDigestIDForTest("test sql x"), ArbitrationPriorityHigh, false, 0, false))
		require.False(t, tx.MemArbitrator.useBigBudget())
		require.True(t, tx.MemArbitrator.reserveSize == 0)
		require.Zero(t, tx.MemArbitrator.preMaxMem)
		tx.Consume(7)
		require.True(t, tx.MemArbitrator.smallBudgetUsed() == 7)
		tx.Consume(newLimit/1000 + 1)
		require.True(t, tx.BytesConsumed() == newLimit/1000+1+7)
		require.True(t, tx.MemArbitrator.useBigBudget())
		m.shrinkAwaitFreePool(0, defAwaitFreePoolShrinkDurMilli+nowUnixMilli())
		require.True(t, m.awaitFreePoolCap() == 0)
		tx.Detach()

		tx = newRootTrackerWithStmt(722)
		require.True(t,
			tx.InitMemArbitrator(m, tx.Killer, buildDigestIDForTest("test sql 1"), ArbitrationPriorityHigh, false, 0, false))
		require.True(t, tx.MemArbitrator.useBigBudget())
		require.True(t, tx.MemArbitrator.reserveSize == 0)
		require.Equal(t, profile, tx.MemArbitrator.preMaxMem)
		tx.Detach()
		require.True(t, RemovePoolFromGlobalMemArbitrator(tx.MemArbitrator.uid))
		require.True(t, m.digestProfileCache.num.Load() == 2)
	}

	{
		require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModePriorityName))

		trackers := [3]*Tracker{}
		m := GlobalMemArbitrator()
		m.stop()
		m.resetExecMetricsForTest()
		m.restartForTest()
		latestTaskNum := func() int64 {
			m.tasks.Lock()
			defer m.tasks.Unlock()
			return m.TaskNum()
		}

		newLimit := int64(5e14)
		m.SetLimit(uint64(newLimit))
		require.True(t, m != nil)
		oriMetrics := m.ExecMetrics()
		m.stop()
		wg := sync.WaitGroup{}
		for i := range trackers {
			uid := uint64(i + 1)
			trackers[i] = newRootTrackerWithStmt(uid)
			wg.Go(func() {
				require.True(t,
					trackers[i].InitMemArbitrator(m, trackers[i].Killer, buildDigestIDForTest("?"), ArbitrationPriority(int(ArbitrationPriorityLow)+i), false, newLimit, false))
				trackers[i].Detach()
			})
		}
		for latestTaskNum() != int64(len(trackers)) {
			runtime.Gosched()
		}
		execMetrics := m.ExecMetrics()
		require.Equal(t, NumByPattern{1, 1, 1, 0}, m.TaskNumByPattern())
		require.True(t, m.TaskNum() == 3)
		require.Equal(t, m.WaitingAllocSize(), newLimit*1115/1000*3)

		m.restartForTest()
		wg.Wait()

		// exec by priority order high -> medium -> low
		for i := range trackers {
			require.NoError(t, trackers[i].Killer.HandleSignal())
		}

		execMetrics = m.ExecMetrics()
		for p := range maxArbitrationPriority {
			require.True(t, execMetrics.Task.SuccByPriority[p]-oriMetrics.Task.SuccByPriority[p] == 1)
		}

		for i := range trackers {
			uid := uint64(i + 1)
			trackers[i] = newRootTrackerWithStmt(uid)
			require.True(t,
				trackers[i].InitMemArbitrator(m, trackers[i].Killer, buildDigestIDForTest("?"), ArbitrationPriority(int(ArbitrationPriorityLow)+i), false, 1, false))
		}
		execMetrics = m.ExecMetrics()
		for p := range maxArbitrationPriority {
			require.True(t, execMetrics.Task.SuccByPriority[p]-oriMetrics.Task.SuccByPriority[p] == 2)
		}

		require.Equal(t, m.privilegedEntry.pool.uid, trackers[0].MemArbitrator.uid)

		m.stop()
		wg = sync.WaitGroup{}
		consumeEvent := make([]int, 0)
		mu := sync.Mutex{}
		for i := range trackers {
			wg.Go(func() {
				defer func() {
					recover()
					if i != 0 {
						trackers[i].Detach()
					} else {
						for trackers[0].MemArbitrator.killer.GetKillSignal() == 0 {
							runtime.Gosched()
						}
						// priority low: canceled
						require.ErrorContains(t, trackers[0].Killer.HandleSignal(), "[executor:8180]Query execution was stopped by the global memory arbitrator [reason=CANCEL(out-of-quota & priority-mode)] [conn=")
						trackers[0].Detach()
					}
				}()
				trackers[i].Consume(newLimit)
			})
		}
		for latestTaskNum() != 3 {
			runtime.Gosched()
		}
		mockWinupCB = func(e *rootPoolEntry) {
			mu.Lock()
			defer mu.Unlock()
			consumeEvent = append(consumeEvent, int(e.pool.uid))
		}
		m.restartForTest()
		wg.Wait()
		m.stop()
		mockWinupCB = nil
		m.restartForTest()

		{
			require.Equal(t, []int{1, 3, 2}, consumeEvent)
			// exec by priority order high -> medium
			require.NoError(t, trackers[1].Killer.HandleSignal())
			require.NoError(t, trackers[2].Killer.HandleSignal())
		}

		for i := range trackers {
			trackers[i].Detach()
			RemovePoolFromGlobalMemArbitrator(trackers[i].SessionID.Load())
		}

		m.stop()
		require.True(t, m.execMetrics.Cancel.PriorityMode == NumByPriority{1, 0, 0})
	}

	{ // interrupt execution
		require.False(t, SetGlobalMemArbitratorWorkMode(ArbitratorModePriorityName))
		m := GlobalMemArbitrator()
		m.stop()
		m.resetExecMetricsForTest()
		m.restartForTest()

		t1 := newRootTrackerWithStmt(13)
		t2 := newRootTrackerWithStmt(17)
		require.True(t,
			t2.InitMemArbitrator(GlobalMemArbitrator(), t2.Killer, buildDigestIDForTest("?"), ArbitrationPriorityMedium, false, m.limit()/2, false))
		require.True(t,
			t1.InitMemArbitrator(GlobalMemArbitrator(), t1.Killer, buildDigestIDForTest("?"), ArbitrationPriorityMedium, false, 1, false))
		wg := sync.WaitGroup{}
		wg.Go(func() {
			defer func() {
				recover()
				require.ErrorContains(t, t1.Killer.HandleSignal(), "[executor:1317]Query execution was interrupted")
				t1.Detach()
			}()
			t1.Killer.SendKillSignal(sqlkiller.QueryInterrupted)
			t1.Consume(m.limit())
		})
		wg.Wait()
		t1.Detach()
		t2.Detach()
		RemovePoolFromGlobalMemArbitrator(t1.SessionID.Load())
		RemovePoolFromGlobalMemArbitrator(t2.SessionID.Load())
	}

	{ // oom risk
		require.False(t, SetGlobalMemArbitratorWorkMode(ArbitratorModePriorityName))
		m := GlobalMemArbitrator()
		m.stop()
		m.resetExecMetricsForTest()
		m.SetSoftLimit(0, 0, SoftLimitModeAuto)

		t1 := newRootTrackerWithStmt(19)
		t2 := newRootTrackerWithStmt(23)

		m.restartForTest()
		require.True(t,
			t1.InitMemArbitrator(m, t1.Killer, buildDigestIDForTest("?"), ArbitrationPriorityMedium, false, 0, false))
		require.True(t,
			t2.InitMemArbitrator(m, t2.Killer, buildDigestIDForTest("?"), ArbitrationPriorityLow, false, 0, false))
		t1.Consume(m.limit() / 4)
		t2.Consume(m.limit() / 4)
		m.stop()
		m.resetExecMetricsForTest()

		require.Equal(t,
			t1.MemArbitrator.bigBudgetCap()+t2.MemArbitrator.bigBudgetCap(),
			m.allocated())
		var mockRuntimeMemStats memStats
		m.actions.UpdateRuntimeMemStats = func() {
			m.setRuntimeMemStats(mockRuntimeMemStats)
		}
		mockRuntimeMemStats = memStats{
			HeapAlloc:  m.limit(),
			HeapInuse:  m.limit(),
			TotalFree:  0,
			MemOffHeap: 0,
		}
		expectedMagnif := min(calcRatio(mockRuntimeMemStats.HeapAlloc, m.allocated())+100, defMaxMagnif)
		m.setRuntimeMemStats(mockRuntimeMemStats)
		m.runOneRound()

		{
			execMetrics := m.ExecMetrics()
			require.True(t, execMetrics.Risk.Mem == 1)
			require.True(t, execMetrics.Risk.OOM == 0)
			require.True(t, execMetrics.Action.GC == 1)
			require.True(t, execMetrics.Action.UpdateRuntimeMemStats == 1)
			require.True(t, execMetrics.Action.RecordMemState.Succ == 1)
		}

		mockNow = func() time.Time {
			return m.heapController.memRisk.startTime.t.Add(time.Second)
		}
		mockRuntimeMemStats = memStats{
			HeapAlloc:  m.limit(),
			HeapInuse:  m.limit(),
			TotalFree:  1,
			MemOffHeap: 0,
		}
		m.runOneRound()
		require.Equal(t, NumByPriority{1, 0, 0}, m.ExecMetrics().Risk.OOMKill)
		require.True(t, t2.Killer.GetKillSignal() == sqlkiller.KilledByMemArbitrator)
		wg := sync.WaitGroup{}
		var err error
		wg.Go(func() {
			defer func() {
				err = recover().(error)
			}()
			t2.Consume(m.limit())
		})
		wg.Wait()
		require.ErrorContains(t, err, "[executor:8180]Query execution was stopped by the global memory arbitrator [reason=KILL(out-of-memory)] [conn=")
		t1.Detach()
		t2.Detach()
		RemovePoolFromGlobalMemArbitrator(t1.SessionID.Load())
		RemovePoolFromGlobalMemArbitrator(t2.SessionID.Load())
		m.runOneRound()

		memState, _ := m.heapController.memStateRecorder.Load()
		require.Equal(t, expectedMagnif, memState.Magnif)
	}
	{
		CleanupGlobalMemArbitratorForTest()
		SetupGlobalMemArbitratorForTest(t.TempDir())

		require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModePriorityName))
		m := GlobalMemArbitrator()
		m.SetLimit(1e9)
		m.restartForTest()

		t1 := newRootTrackerWithStmt(29)
		require.True(t,
			t1.InitMemArbitrator(m, t1.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, true))
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 1)

		t1.MemArbitrator.preMaxMem = 1 // mock set prev max mem to trigger reserve big budget
		require.True(t, t1.MemArbitrator.state.Load() == memArbitratorStateSmallBudget)
		t1.Consume(1e5)
		require.True(t, t1.bytesConsumed == 1e5)
		require.True(t, t1.MemArbitrator.smallBudgetUsed() == 1e5)
		require.True(t, m.awaitFreePoolUsed().quota == 1e5)
		require.True(t, t1.MemArbitrator.state.Load() == memArbitratorStateSmallBudget)
		require.True(t, globalArbitrator.metrics.pools.small.Load() == 1)
		wg := sync.WaitGroup{}
		mockDebugInject = func() {
			require.True(t, t1.MemArbitrator.state.Load() == memArbitratorStateIntoBigBudget)
			require.True(t, globalArbitrator.metrics.pools.intoBig.Load() == 1)
			require.True(t, globalArbitrator.metrics.pools.small.Load() == 0)
			wg.Go(func() {
				t1.Detach()
				require.True(t, t1.MemArbitrator != nil)
				require.False(t, t1.DetachMemArbitrator(true))
			})
			// Detach removes the tracker from its parent before waiting for the
			// ongoing small-to-big budget transition to finish.
			for t1.getParent() != nil {
				runtime.Gosched()
			}
			require.Equal(t, memArbitratorStateIntoBigBudget, t1.MemArbitrator.state.Load())
			mockDebugInject = nil
		}
		t1.Consume(1e8)
		wg.Wait()
		require.Equal(t, memArbitratorStateDown, t1.MemArbitrator.state.Load())
		require.True(t, globalArbitrator.metrics.pools.internal.Load() == 0)

		// all allocated pool resources released
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.intoBig.Load() == 0)
		require.True(t, m.awaitFreePoolUsed().quota == 0)
		require.True(t, t1.MemArbitrator.useBigBudget())
		require.True(t, t1.MemArbitrator.smallBudgetUsed() == 0)
		require.True(t, t1.MemArbitrator.bigBudget().Pool.allocated() == 0)
		usedAfterDetach := t1.MemArbitrator.bigBudgetUsed()
		growThreshold, capacity := t1.MemArbitrator.bigBudgetGrowThreshold(), t1.MemArbitrator.bigBudgetCap()
		require.True(t, growThreshold == 0)
		require.True(t, capacity == 0)

		t1.Consume(1e8)

		// can not use big budget after detach
		require.Equal(t, usedAfterDetach, t1.MemArbitrator.bigBudgetUsed())
		require.True(t, t1.MemArbitrator.bigBudgetGrowThreshold() == 0)
		require.True(t, t1.MemArbitrator.bigBudgetCap() == 0)
		require.True(t, t1.MemArbitrator.bigBudget().Pool.allocated() == 0)
		RemovePoolFromGlobalMemArbitrator(t1.SessionID.Load())

		m.SetLimit(4e9)
		t2 := newRootTrackerWithStmt(31)
		require.True(t,
			t2.InitMemArbitrator(m, t2.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
		require.True(t, globalArbitrator.metrics.pools.small.Load() == 1)
		require.True(t, t2.MemArbitrator.smallBudget().getLastUsedTimeSec() == 0)
		ok, _ := m.allocateFromArbitrator(m.available())
		require.True(t, ok)
		m.avoidance.size.Store(m.limit())
		pullAwaitFreeMetrics := m.execMetrics.AwaitFree.pairSuccessFail
		t2.Consume(m.poolAllocStats.SmallPoolLimit)
		require.True(t, pairSuccessFail{pullAwaitFreeMetrics.Succ, pullAwaitFreeMetrics.Fail + 1} == m.execMetrics.AwaitFree.pairSuccessFail)
		require.True(t, t2.MemArbitrator.smallBudget().getLastUsedTimeSec() != 0)
		require.True(t, globalArbitrator.metrics.pools.small.Load() == 0)
		require.True(t, globalArbitrator.metrics.pools.big.Load() == 1)
		t2.Detach()
		require.Equal(t, int64(0), m.digestProfileCache.num.Load())
		RemovePoolFromGlobalMemArbitrator(t2.SessionID.Load())

		t3 := newRootTrackerWithStmt(37)
		t0 := t3.getParent()
		require.True(t,
			t3.InitMemArbitrator(m, t3.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
		t3.Detach()
		require.True(t, t3.MemArbitrator.state.Load() == memArbitratorStateDown)
		reusedMem := m.poolAllocStats.SmallPoolLimit + 1
		require.NotPanics(t, func() {
			t3.Consume(reusedMem) // mock reuse the tracker
		})
		require.Equal(t, reusedMem, t3.BytesConsumed())
		require.Equal(t, memArbitratorStateDown, t3.MemArbitrator.state.Load())
		require.Equal(t, int64(0), t3.MemArbitrator.smallBudgetUsed())
		require.Equal(t, int64(0), m.awaitFreePoolUsed().quota)
		require.Nil(t, m.FindRootPool(t3.SessionID.Load()))
		InitTracker(t3, 1, -1, &actionWithPriority{})
		t3.AttachTo(t0)
		require.True(t,
			t3.InitMemArbitrator(m, t3.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
		require.Equal(t, int64(0), m.awaitFreePoolUsed().quota)
		t3.Detach()

		// Simulate a Consume that passes the state check before detach, but
		// updates the small budget after the mem-arbitrator is down.
		t.Cleanup(func() {
			mockConsumeAfterStateCheckInject = nil
		})
		for i, delta := range []int64{1, -1} {
			tracker := newRootTrackerWithStmt(uint64(41 + i))
			require.True(t,
				tracker.InitMemArbitrator(m, tracker.Killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
			consumeAfterStateCheck := make(chan struct{})
			resumeConsume := make(chan struct{})
			consumeDone := make(chan struct{})
			mockConsumeAfterStateCheckInject = func(arbitrator *memArbitrator) {
				if arbitrator != tracker.MemArbitrator {
					return
				}
				close(consumeAfterStateCheck)
				<-resumeConsume
			}
			go func() {
				tracker.Consume(delta)
				close(consumeDone)
			}()
			<-consumeAfterStateCheck
			tracker.Detach()
			close(resumeConsume)
			<-consumeDone
			mockConsumeAfterStateCheckInject = nil

			require.Equal(t, memArbitratorStateDown, tracker.MemArbitrator.state.Load())
			require.Equal(t, int64(0), tracker.MemArbitrator.smallBudgetUsed())
			require.Equal(t, memPoolQuotaUsage{}, m.awaitFreePoolUsed())
			require.Nil(t, m.FindRootPool(tracker.SessionID.Load()))
		}
	}
}

func TestMemArbitratorReuseAcrossReset(t *testing.T) {
	SetupGlobalMemArbitratorForTest(t.TempDir())
	defer CleanupGlobalMemArbitratorForTest()
	prevLimit := ServerMemoryLimit.Load()
	ServerMemoryLimit.Store(10 << 30)
	defer ServerMemoryLimit.Store(prevLimit)
	AjustGlobalMemArbitratorLimit()
	require.True(t, SetGlobalMemArbitratorWorkMode(ArbitratorModeStandardName))
	m := GlobalMemArbitrator()
	require.NotNil(t, m)

	tracker := NewTracker(1, -1)
	tracker.SessionID.Store(101)
	killer := &sqlkiller.SQLKiller{}

	require.True(t, tracker.InitMemArbitrator(m, killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
	first := tracker.MemArbitrator
	require.NotNil(t, first)
	require.True(t, tracker.DetachMemArbitrator(false))

	// Simulates StatementContext.Reset: takes detached small-budget arbitrator,
	// wipes MemArbitrator, then stashes it as reusable without activating MemArbitrator.
	stashed := tracker.TakeReusableMemArbitrator()
	require.Nil(t, tracker.MemArbitrator)
	tracker.SetReusableMemArbitrator(stashed)
	require.Nil(t, tracker.MemArbitrator)

	// Survives an intervening Reset cycle that skips InitMemArbitrator (e.g. BEGIN/COMMIT).
	stashed = tracker.TakeReusableMemArbitrator()
	tracker.SetReusableMemArbitrator(stashed)
	require.Nil(t, tracker.MemArbitrator)

	// Next InitMemArbitrator reuses the exact same *memArbitrator instance.
	require.True(t, tracker.InitMemArbitrator(m, killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
	require.Same(t, first, tracker.MemArbitrator)
	require.True(t, tracker.DetachMemArbitrator(false))

	// Big-budget arbitrators must be discarded rather than reused.
	require.True(t, tracker.InitMemArbitrator(m, killer, InvalidDigestID, ArbitrationPriorityMedium, false, 4<<10, false))
	big := tracker.MemArbitrator
	require.NotNil(t, big)
	require.True(t, big.useBigBudget())
	require.True(t, tracker.DetachMemArbitrator(false))

	discarded := tracker.TakeReusableMemArbitrator()
	require.Equal(t, ReusableMemArbitrator{}, discarded)
	tracker.SetReusableMemArbitrator(discarded)
	require.True(t, tracker.InitMemArbitrator(m, killer, InvalidDigestID, ArbitrationPriorityMedium, false, 0, false))
	require.NotSame(t, big, tracker.MemArbitrator)
	require.True(t, tracker.DetachMemArbitrator(false))
}
