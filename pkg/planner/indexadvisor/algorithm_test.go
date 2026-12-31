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

package indexadvisor

import (
	"context"
	"errors"
	"testing"

	s "github.com/pingcap/tidb/pkg/util/set"
	"github.com/stretchr/testify/require"
)

type interruptingOptimizer struct {
	Optimizer
	cost func(context.Context)
}

func (op interruptingOptimizer) QueryPlanCost(ctx context.Context, _ string, _ ...Index) (float64, error) {
	op.cost(ctx)
	return 0, nil
}

func TestIndexSearchChecksBetweenPlanCosts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelCtx bool
	}{
		{name: "advisor deadline", cancelCtx: true},
		{name: "kill signal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			interruptErr := errors.New(tc.name)
			var killed error
			costCalls := 0
			aa := autoAdmin{
				ctx:         ctx,
				checkKilled: func() error { return killed },
				optimizer: interruptingOptimizer{cost: func(costCtx context.Context) {
					require.Equal(t, ctx, costCtx)
					costCalls++
					if tc.cancelCtx {
						cancel(interruptErr)
					} else {
						killed = interruptErr
					}
				}},
			}
			queries := s.ListToSet(Query{Text: "select 1"}, Query{Text: "select 2"})
			_, err := aa.evaluateIndexSetCost(queries, s.NewSet[Index]())
			require.ErrorIs(t, err, interruptErr)
			require.Equal(t, 1, costCalls)
		})
	}
}
