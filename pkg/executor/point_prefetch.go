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

package executor

import (
	"context"
	"slices"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/join"
	"github.com/pingcap/tidb/pkg/executor/sortexec"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/tablecodec"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
)

func (e *PointGetExecutor) clearPrefetch() {
	e.prefetched = false
	e.prefetchedNotFound = false
	e.prefetchedVal = nil
	e.prefetchedKey = nil
}

func collectPointGets(root exec.Executor, leaves []*PointGetExecutor) []*PointGetExecutor {
	switch e := root.(type) {
	case *PointGetExecutor:
		hasHandle := e.idxInfo == nil && e.handle != nil
		hasCommonKey := e.idxInfo != nil && isCommonHandleRead(e.tblInfo, e.idxInfo) && len(e.idxVals) > 0
		if e.lock || e.snapshot == nil || !(hasHandle || hasCommonKey) {
			return leaves
		}
		if _, cached := e.snapshot.(cacheTableSnapshot); cached {
			return leaves
		}
		if e.tblInfo.Lock != nil && e.Ctx().GetSessionVars().EnablePointGetCache {
			return leaves
		}
		if pi := e.tblInfo.GetPartitionInfo(); pi != nil && slices.Contains(pi.IDsInDDLToIgnore(), GetPhysID(e.tblInfo, e.partitionDefIdx)) {
			return leaves
		}
		if len(leaves) > 0 {
			first := leaves[0]
			if first.txn != e.txn || first.txnScope != e.txnScope || first.readReplicaScope != e.readReplicaScope || first.isStaleness != e.isStaleness {
				return leaves
			}
		}
		return append(leaves, e)
	case *ProjectionExec, *join.MergeJoinExec, *join.HashJoinV1Exec, *join.HashJoinV2Exec, *SelectionExec, *MaxOneRowExec, *sortexec.SortExec, *sortexec.TopNExec, *LimitExec:
		for _, child := range root.AllChildren() {
			leaves = collectPointGets(child, leaves)
		}
	}
	return leaves
}

func prefetchIndependentPointGets(ctx context.Context, root exec.Executor) {
	var inline [2]*PointGetExecutor
	leaves := collectPointGets(root, inline[:0])
	if len(leaves) < 2 {
		return
	}
	remote := leaves[:0]
	keys := make([]kv.Key, 0, len(leaves))
	var keyCtx exprctx.BuildContext
	var warnings *contextutil.StaticWarnHandler
	for _, pg := range leaves {
		if pg.idxInfo != nil {
			// The encoder casts datums in place. Leave the plan values and any
			// conversion diagnostics to Next if the key cannot be prefetched.
			if keyCtx == nil {
				warnings = contextutil.NewStaticWarnHandler(0)
				keyCtx = exprctx.CtxWithWarnHandler(pg.Ctx().GetExprCtx(), warnings)
			}
			handle, err := physicalop.EncodeCommonHandle(keyCtx, pg.tblInfo, pg.idxInfo, slices.Clone(pg.idxVals))
			if err != nil || warnings.WarningCount() != 0 {
				warnings.Reset()
				continue
			}
			pg.handle = handle
		}
		key := tablecodec.EncodeRowKeyWithHandle(GetPhysID(pg.tblInfo, pg.partitionDefIdx), pg.handle)
		val, ok, err := pg.getLocal(ctx, key)
		if err != nil {
			continue
		}
		if ok {
			pg.prefetched = true
			pg.prefetchedKey = key
			pg.prefetchedVal = val
			continue
		}
		remote = append(remote, pg)
		keys = append(keys, key)
	}
	if len(remote) < 2 {
		return
	}
	primary := remote[0]
	if limit := primary.Ctx().GetSessionVars().GetMaxExecutionTime(); limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(limit)*time.Millisecond)
		defer cancel()
	}
	entries, err := primary.snapshot.BatchGet(ctx, keys)
	// A speculative read cannot surface an error before Volcano requests the row.
	if err != nil {
		return
	}
	for i, pg := range remote {
		entry, ok := entries[string(keys[i])]
		pg.prefetched = true
		pg.prefetchedKey = keys[i]
		pg.prefetchedVal = entry.Value
		pg.prefetchedNotFound = !ok
	}
}
