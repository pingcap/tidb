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
	ArchLockHandover = envFlagDefaultTrue("TIDB_ARCH_LOCK_HANDOVER")
	// ArchParallelCommit enables 1PC and async commit for sessions without a persisted commit-mode setting.
	ArchParallelCommit = envFlagDefaultTrue("TIDB_ARCH_PARALLEL_COMMIT")
	// ArchIOBatch enables inline command reads and larger socket buffers.
	ArchIOBatch = envFlagDefaultTrue("TIDB_ARCH_IO_BATCH")
	// ArchPointPrefetch batches independent handle reads in a statement snapshot.
	ArchPointPrefetch = envFlagDefaultTrue("TIDB_ARCH_POINT_PREFETCH")
	// ArchExecEngine enables Layer 1: Compiled OLTP Direct Execution Engine (bypassing Volcano/Builder/AST).
	ArchExecEngine = envFlagDefaultTrue("TIDB_ARCH_EXEC")
	// ArchNetProtocol enables Layer 2: Pre-framed wire header caching, encoder reuse, and 32KB packet coalescing.
	ArchNetProtocol = envFlagDefaultTrue("TIDB_ARCH_NET")
	// ArchMemArenaGC enables Layer 3: Session-reusable Datum/Decimal arenas and direct unindexed row encoding.
	ArchMemArenaGC = envFlagDefaultTrue("TIDB_ARCH_MEM")
	// ArchConcLockFree enables Layer 4: Already-locked pessimistic key skip, fast in-txn MDL, and session-batched summary/TopSQL locks.
	ArchConcLockFree = envFlagDefaultTrue("TIDB_ARCH_CONC")
	// ArchObsZeroLoss enables Layer 5: Zero-loss precomputed SQL/Plan digests, single-pass TopSQL labels, and bound Prometheus handles.
	ArchObsZeroLoss = envFlagDefaultTrue("TIDB_ARCH_OBS")
	// ArchBatchPoint enables compiled execution of BatchPointGet OLTP queries (e.g., SELECT ... WHERE pk IN (...) [FOR UPDATE]).
	ArchBatchPoint = os.Getenv("TIDB_ARCH_BATCH_POINT") == "1"
)

func envFlagDefaultTrue(name string) bool {
	v, ok := os.LookupEnv(name)
	if !ok {
		return true
	}
	return v != "0" && v != "false" && v != "off" && v != "OFF"
}
