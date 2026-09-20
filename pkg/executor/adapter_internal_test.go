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
	"testing"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

type canceledAfterTimeoutExecutor struct {
	exec.BaseExecutor
	killer *sqlkiller.SQLKiller
}

func (e *canceledAfterTimeoutExecutor) Next(context.Context, *chunk.Chunk) error {
	e.killer.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	return context.Canceled
}

func TestRecordSetReturnsTimeoutKillReasonAfterExecutorCancellation(t *testing.T) {
	sctx := mock.NewContext()
	killer := &sctx.GetSessionVars().SQLKiller
	executor := &canceledAfterTimeoutExecutor{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0),
		killer:       killer,
	}
	recordSet := &recordSet{
		executor: executor,
		stmt:     &ExecStmt{Ctx: sctx},
	}

	err := recordSet.Next(context.Background(), executor.NewChunk())

	require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err))
}
