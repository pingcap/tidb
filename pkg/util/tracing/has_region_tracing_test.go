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

package tracing_test

import (
	"context"
	"testing"

	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/require"
)

type fastNoSpanCtx struct {
	context.Context
	noSpan bool
}

func (c fastNoSpanCtx) HasNoTracingSpan() bool { return c.noSpan }

func TestHasRegionTracing(t *testing.T) {
	orig := tracing.GetEnabledCategories()
	t.Cleanup(func() { tracing.SetCategories(orig) })
	tracing.SetCategories(0)

	bg := context.Background()
	require.False(t, tracing.HasRegionTracing(bg))
	require.False(t, tracing.HasRegionTracing(fastNoSpanCtx{Context: bg, noSpan: true}))

	// Active opentracing span enables region tracing.
	sp := opentracing.NoopTracer{}.StartSpan("test")
	spanCtx := opentracing.ContextWithSpan(bg, sp)
	require.True(t, tracing.HasRegionTracing(spanCtx))

	// Enabling General trace category enables region tracing even on fastNoSpanCtx.
	tracing.SetCategories(tracing.General)
	require.True(t, tracing.HasRegionTracing(fastNoSpanCtx{Context: bg, noSpan: true}))
}
