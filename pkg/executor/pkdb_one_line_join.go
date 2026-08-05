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

package executor

import (
	"context"
	"sync"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

var _ exec.Executor = &OneLineJoinExecutor{}

// OneLineJoinExecutor is a PingKaiDB fast path for a root inner join over two
// point-get children with no remaining physical join predicates.
type OneLineJoinExecutor struct {
	exec.BaseExecutor

	leftUsed  []int
	rightUsed []int
	leftChk   *chunk.Chunk
	rightChk  *chunk.Chunk
	done      bool
}

// Open implements the Executor Open interface.
func (e *OneLineJoinExecutor) Open(ctx context.Context) error {
	e.done = false
	left, right := e.Children(0), e.Children(1)
	if err := exec.Open(ctx, left); err != nil {
		return err
	}
	if err := exec.Open(ctx, right); err != nil {
		_ = exec.Close(left)
		return err
	}
	e.leftChk = exec.TryNewCacheChunk(left)
	e.rightChk = exec.TryNewCacheChunk(right)
	return nil
}

// Next implements the Executor Next interface.
func (e *OneLineJoinExecutor) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if e.done {
		return nil
	}

	if err := e.fetchBothChildren(ctx); err != nil {
		e.done = true
		return err
	}
	e.done = true

	if e.leftChk.NumRows() == 0 || e.rightChk.NumRows() == 0 {
		return nil
	}
	leftWidth := req.AppendRowByColIdxs(e.leftChk.GetRow(0), e.leftUsed)
	req.AppendPartialRowByColIdxs(leftWidth, e.rightChk.GetRow(0), e.rightUsed)
	return nil
}

func (e *OneLineJoinExecutor) fetchBothChildren(ctx context.Context) error {
	// TODO: Define and enforce a contract for concurrent PointGet reads on one
	// transaction. Running both children concurrently preserves HashJoin's child
	// fetch behavior and overlaps the two storage RPCs. A transaction with prior
	// writes makes both PointGets read the same mem-buffer concurrently; this
	// region does not write it, but kv.Transaction is not generally thread-safe.
	// If concurrent read-only access cannot be guaranteed, fix it at the
	// transaction/PointGet boundary instead of serializing only this fast path.
	left, right := e.Children(0), e.Children(1)
	var rightErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		rightErr = exec.Next(ctx, right, e.rightChk)
	}()
	leftErr := exec.Next(ctx, left, e.leftChk)
	wg.Wait()
	if leftErr != nil {
		return leftErr
	}
	return rightErr
}
