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

package execdetails

import (
	"context"
	"testing"
	"time"

	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
)

func TestExecDetailsCtxFastPaths(t *testing.T) {
	type customKey struct{}
	parent := context.WithValue(context.Background(), customKey{}, "parent-val")
	ctx := ContextWithInitializedExecDetails(parent)

	// Preserves parent values and initializes all three exec detail objects.
	require.Equal(t, "parent-val", ctx.Value(customKey{}))
	require.NotNil(t, ctx.Value(util.ExecDetailsKey).(*util.ExecDetails))
	require.NotNil(t, ctx.Value(util.RUDetailsCtxKey).(*util.RUDetails))
	stmtDetails := ctx.Value(StmtExecDetailKey).(*StmtExecDetails)
	require.NotNil(t, stmtDetails)
	stmtDetails.WriteSQLRespDuration = 5 * time.Millisecond

	// ContextWithMissingExecDetailsInitialized is a no-op on already-initialized *execDetailsCtx.
	require.Same(t, ctx, ContextWithMissingExecDetailsInitialized(ctx))

	// RUV2MetricsFromContext / SyncRUV2MetricsFromContext / GetExecDetailsFromContext fast paths.
	metrics := RUV2MetricsFromContext(ctx)
	require.NotNil(t, metrics)
	ruDetails := ctx.Value(util.RUDetailsCtxKey).(*util.RUDetails)
	ruDetails.AddRUV2(&kvrpcpb.RUV2{CoprocessorResponseBytes: 123})
	require.Same(t, metrics, SyncRUV2MetricsFromContext(ctx))
	require.Equal(t, int64(123), metrics.TiKVCoprocessorResponseBytes())

	dur, _, gotRU := GetExecDetailsFromContext(ctx)
	require.Equal(t, 5*time.Millisecond, dur)
	require.Same(t, ruDetails, gotRU)

	// HasNoTracingSpan reflects whether parent ctx carried an opentracing span.
	c, ok := ctx.(*execDetailsCtx)
	require.True(t, ok)
	require.True(t, c.HasNoTracingSpan())

	spanCtx := opentracing.ContextWithSpan(parent, opentracing.NoopTracer{}.StartSpan("op"))
	ctxWithSpan := ContextWithInitializedExecDetails(spanCtx)
	require.False(t, ctxWithSpan.(*execDetailsCtx).HasNoTracingSpan())
}
