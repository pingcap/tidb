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
	"errors"
	"sync"

	"github.com/pingcap/tidb/pkg/util"
)

var errStorePoolClosed = errors.New("store pool is closed")

type storePool struct {
	sem     chan struct{}
	closeCh chan struct{}
	wg      util.WaitGroupWrapper

	mu     sync.RWMutex
	closed bool
}

func newStorePool(concurrency int) *storePool {
	if concurrency < 1 {
		concurrency = 1
	}
	return &storePool{
		sem:     make(chan struct{}, concurrency),
		closeCh: make(chan struct{}),
	}
}

func (p *storePool) Run(fn func()) error {
	if fn == nil {
		return nil
	}

	select {
	case p.sem <- struct{}{}:
	case <-p.closeCh:
		return errStorePoolClosed
	}

	// Hold RLock while checking closed and adding to wg so Close cannot call
	// wg.Wait concurrently with wg.Add.
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		<-p.sem
		return errStorePoolClosed
	}
	p.wg.RunWithLog(func() {
		defer func() { <-p.sem }()
		fn()
	})
	p.mu.RUnlock()
	return nil
}

func (p *storePool) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.closeCh)
	}
	p.mu.Unlock()
	p.wg.Wait()
}
