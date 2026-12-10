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

package config

import "os"

var (
	// ArchLockHandover coordinates same-store pessimistic locks before sending the TiKV request.
	ArchLockHandover = envFlag("TIDB_ARCH_LOCK_HANDOVER", false)
	// ArchParallelCommit enables 1PC and async commit for sessions without a persisted commit-mode setting.
	ArchParallelCommit = envFlag("TIDB_ARCH_PARALLEL_COMMIT", false)
	// ArchIOBatch enables inline command reads and larger socket buffers.
	ArchIOBatch = envFlag("TIDB_ARCH_IO_BATCH", true)
	// ArchPointPrefetch batches independent handle reads in a statement snapshot.
	ArchPointPrefetch = envFlag("TIDB_ARCH_POINT_PREFETCH", true)
	// ArchExecEngine enables Layer 1: Compiled OLTP Direct Execution Engine (bypassing Volcano/Builder/AST).
	ArchExecEngine = envFlag("TIDB_ARCH_EXEC", true)
	// ArchNetProtocol enables Layer 2: Pre-framed wire header caching, encoder reuse, and 32KB packet coalescing.
	ArchNetProtocol = envFlag("TIDB_ARCH_NET", true)
	// ArchMemArenaGC enables Layer 3: Session-reusable Datum/Decimal arenas and direct unindexed row encoding.
	ArchMemArenaGC = envFlag("TIDB_ARCH_MEM", true)
	// ArchConcLockFree enables Layer 4: Already-locked pessimistic key skip, fast in-txn MDL, and session-batched summary/TopSQL locks.
	ArchConcLockFree = envFlag("TIDB_ARCH_CONC", true)
	// ArchObsZeroLoss enables Layer 5: Zero-loss precomputed SQL/Plan digests, single-pass TopSQL labels, and bound Prometheus handles.
	ArchObsZeroLoss = envFlag("TIDB_ARCH_OBS", true)
	// ArchBatchPoint enables compiled execution of BatchPointGet OLTP queries (e.g., SELECT ... WHERE pk IN (...) [FOR UPDATE]).
	ArchBatchPoint = envFlag("TIDB_ARCH_BATCH_POINT", true)
)

func envFlag(name string, defaultValue bool) bool {
	switch os.Getenv(name) {
	case "1", "true", "on", "ON":
		return true
	case "0", "false", "off", "OFF":
		return false
	default:
		return defaultValue
	}
}
