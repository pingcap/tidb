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

package vardef

import (
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func TestIsMDLEnabledInNextGen(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only run in next-gen")
	}
	bak := mdlState.Load()&1 == 1
	t.Cleanup(func() {
		InitEnableMDL(bak)
	})

	// IsMDLEnabled must return true regardless of the value of mdlState.
	SetEnableMDL(false)
	require.True(t, IsMDLEnabled())
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())
	SetEnableMDL(true)
	require.True(t, IsMDLEnabled())
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())
}

func TestMDLStateAndSafeWindow(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled in next-gen")
	}
	restoreCfg := config.RestoreFunc()
	defer restoreCfg()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.AsyncCommit.SafeWindow = 60 * time.Millisecond
		conf.TiKVClient.AsyncCommit.AllowedClockDrift = 20 * time.Millisecond
	})

	origEnabled := IsMDLEnabled()
	t.Cleanup(func() {
		InitEnableMDL(origEnabled)
	})

	// InitEnableMDL sets state without arming a transition safe window.
	InitEnableMDL(false)
	enabled, epoch0 := GetMDLState()
	require.False(t, enabled)
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())

	InitEnableMDL(true)
	enabled, epoch1 := GetMDLState()
	require.True(t, enabled)
	require.Greater(t, epoch1, epoch0)
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())

	// ON -> OFF clears deadline and increments epoch.
	SetEnableMDL(false)
	enabled, epoch2 := GetMDLState()
	require.False(t, enabled)
	require.Greater(t, epoch2, epoch1)
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())

	// OFF -> ON arms monotonic safe-window deadline and increments epoch.
	SetEnableMDL(true)
	enabled, epoch3 := GetMDLState()
	require.True(t, enabled)
	require.Greater(t, epoch3, epoch2)
	remaining := MDLWaitSafeWindowRemaining()
	require.Greater(t, remaining, time.Duration(0))
	require.LessOrEqual(t, remaining, 80*time.Millisecond)

	// Idempotent ON -> ON must not increment epoch or re-arm deadline.
	time.Sleep(30 * time.Millisecond)
	beforeIdempotent := MDLWaitSafeWindowRemaining()
	SetEnableMDL(true)
	enabled, epoch4 := GetMDLState()
	require.True(t, enabled)
	require.Equal(t, epoch3, epoch4)
	require.LessOrEqual(t, MDLWaitSafeWindowRemaining(), beforeIdempotent)

	// Wait for the deadline to expire back to 0.
	require.Eventually(t, func() bool {
		return MDLWaitSafeWindowRemaining() == 0
	}, time.Second, 5*time.Millisecond)

	// Idempotent ON -> ON after expiry keeps deadline at 0.
	SetEnableMDL(true)
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())

	// OFF clears an active deadline immediately.
	SetEnableMDL(false)
	SetEnableMDL(true)
	require.Greater(t, MDLWaitSafeWindowRemaining(), time.Duration(0))
	SetEnableMDL(false)
	require.Equal(t, time.Duration(0), MDLWaitSafeWindowRemaining())
}

func runConcurrentTest(b *testing.B, limiter interface {
	Allow() bool
}, goroutines int) {
	var wg sync.WaitGroup
	startCh := make(chan struct{})

	cnt := b.N / goroutines
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			<-startCh
			for i := 0; i < cnt; i++ {
				limiter.Allow()
			}
		}()
	}

	b.ResetTimer()
	close(startCh)
	wg.Wait()
	b.StopTimer()
}

const limit = 10000

func BenchmarkRateLimiterSimple(b *testing.B) {
	b.ReportAllocs()
	rl := rate.NewLimiter(rate.Limit(limit), limit)
	runConcurrentTest(b, rl, 1)
}

func BenchmarkRateLimiterCurrency100(b *testing.B) {
	b.ReportAllocs()
	rl := rate.NewLimiter(rate.Limit(limit), limit)
	runConcurrentTest(b, rl, 100)
}

func BenchmarkRateLimiterCurrency1000(b *testing.B) {
	b.ReportAllocs()
	rl := rate.NewLimiter(rate.Limit(limit), limit)
	runConcurrentTest(b, rl, 1000)
}
