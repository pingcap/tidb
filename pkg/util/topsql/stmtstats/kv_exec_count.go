// Copyright 2021 PingCAP, Inc.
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

package stmtstats

import (
	"sync"

	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
)

// CreateKvExecCounter creates an associated KvExecCounter from StatementStats.
// The created KvExecCounter can only be used during a single statement execution
// and cannot be reused.
func (s *StatementStats) CreateKvExecCounter(sqlDigest, planDigest []byte) *KvExecCounter {
	return &KvExecCounter{
		stats:  s,
		digest: newSQLPlanDigest(sqlDigest, planDigest),
	}
}

// CreateKvExecCounterFromDigest creates a KvExecCounter using pre-converted digest strings
// to avoid per-statement []byte-to-string allocations.
func (s *StatementStats) CreateKvExecCounterFromDigest(sqlDigest, planDigest BinaryDigest) *KvExecCounter {
	return &KvExecCounter{
		stats: s,
		digest: SQLPlanDigest{
			SQLDigest:  sqlDigest,
			PlanDigest: planDigest,
		},
	}
}

// KvExecCounter is used to count the number of SQL executions of the kv layer.
// It internally calls addKvExecCount of StatementStats at the right time, to
// ensure the semantic of "SQL execution count of TiKV".
type KvExecCounter struct {
	stats       *StatementStats
	firstTarget string
	marked      map[string]struct{} // Lazily allocated only when >1 distinct target is touched.
	digest      SQLPlanDigest
	mu          sync.Mutex
}

// Name implements interceptor.RPCInterceptor.
func (c *KvExecCounter) Name() string {
	return "kv-exec-counter"
}

// Wrap implements interceptor.RPCInterceptor.
func (c *KvExecCounter) Wrap(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
	return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if topsqlstate.TopSQLEnabled() {
			c.mark(target)
		}
		return next(target, req)
	}
}

// BeforeRPC implements client-go's interceptor.RPCBeforeHook zero-closure fast path.
func (c *KvExecCounter) BeforeRPC(target string, _ *tikvrpc.Request) {
	if topsqlstate.TopSQLEnabled() {
		c.mark(target)
	}
}

// RPCInterceptor returns an interceptor.RPCInterceptor for client-go.
// The returned interceptor is generally expected to be bind to transaction or
// snapshot. In this way, the logic preset by KvExecCounter will be executed before
// each RPC request is initiated, in order to count the number of SQL executions of
// the TiKV dimension.
func (c *KvExecCounter) RPCInterceptor() interceptor.RPCInterceptor {
	return c
}

// mark this target during the current execution of statement.
// If this target is marked for the first time, then increase the number of execution.
// mark is thread-safe.
func (c *KvExecCounter) mark(target string) {
	if target == "" {
		return
	}
	firstMark := false
	c.mu.Lock()
	if c.firstTarget == "" {
		c.firstTarget = target
		firstMark = true
	} else if c.firstTarget != target {
		if c.marked == nil {
			c.marked = map[string]struct{}{
				c.firstTarget: {},
				target:        {},
			}
			firstMark = true
		} else if _, ok := c.marked[target]; !ok {
			c.marked[target] = struct{}{}
			firstMark = true
		}
	}
	c.mu.Unlock()
	if firstMark {
		c.stats.addKvExecCountDigest(c.digest, target, 1)
	}
}
