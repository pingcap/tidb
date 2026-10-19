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

package memory

import "sync/atomic"

var memTotalLimit atomic.Uint64

// SetMemTotalLimit caps the memory capacity reported by MemTotal. A zero limit
// clears the cap. TiDBX uses this to share the NUMA-aware process capacity
// detected by its embedded TiKV with the Go components in the fused process.
func SetMemTotalLimit(limit uint64) {
	memTotalLimit.Store(limit)
}

func applyMemTotalLimit(total uint64) uint64 {
	limit := memTotalLimit.Load()
	if limit > 0 && limit < total {
		return limit
	}
	return total
}
