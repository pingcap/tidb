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

package driver

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStorePoolBlocksWhenFull(t *testing.T) {
	p := newStorePool(0)
	defer p.Close()

	require.NoError(t, p.Run(nil))

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	require.NoError(t, p.Run(func() {
		close(firstStarted)
		<-releaseFirst
	}))
	<-firstStarted

	secondRunReturned := make(chan error, 1)
	secondTaskStarted := make(chan struct{})
	go func() {
		secondRunReturned <- p.Run(func() {
			close(secondTaskStarted)
		})
	}()

	select {
	case err := <-secondRunReturned:
		require.Failf(t, "expected Run to block", "unexpectedly returned: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	require.NoError(t, <-secondRunReturned)

	select {
	case <-secondTaskStarted:
	case <-time.After(time.Second):
		require.Fail(t, "expected second task to start")
	}
}

func TestStorePoolCloseUnblocksRun(t *testing.T) {
	p := newStorePool(1)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	require.NoError(t, p.Run(func() {
		close(firstStarted)
		<-releaseFirst
	}))
	<-firstStarted

	runReturned := make(chan error, 1)
	go func() {
		runReturned <- p.Run(func() {})
	}()

	select {
	case err := <-runReturned:
		require.Failf(t, "expected Run to block", "unexpectedly returned: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	closeDone := make(chan struct{})
	go func() {
		p.Close()
		close(closeDone)
	}()

	select {
	case err := <-runReturned:
		require.ErrorIs(t, err, errStorePoolClosed)
	case <-time.After(time.Second):
		require.Fail(t, "expected Close to unblock Run")
	}

	require.ErrorIs(t, p.Run(func() {}), errStorePoolClosed)

	select {
	case <-closeDone:
		require.Fail(t, "expected Close to wait for in-flight task")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)

	select {
	case <-closeDone:
	case <-time.After(time.Second):
		require.Fail(t, "expected Close to finish after in-flight task exits")
	}
}

func TestStorePoolRecoverPanic(t *testing.T) {
	p := newStorePool(1)
	defer p.Close()

	require.NoError(t, p.Run(func() {
		panic("mock store pool panic")
	}))

	done := make(chan struct{})
	require.NoError(t, p.Run(func() {
		close(done)
	}))

	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "expected subsequent task to acquire slot after panic")
	}
}

func TestStorePoolCloseRace(t *testing.T) {
	for range 50 {
		p := newStorePool(4)
		var callers sync.WaitGroup
		for range 16 {
			callers.Add(1)
			go func() {
				defer callers.Done()
				err := p.Run(func() {
					time.Sleep(time.Millisecond)
				})
				if err != nil {
					require.ErrorIs(t, err, errStorePoolClosed)
				}
			}()
		}
		for range 2 {
			callers.Add(1)
			go func() {
				defer callers.Done()
				p.Close()
			}()
		}
		callers.Wait()
		p.Close()
	}
}
