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

package session

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/trace"
)

func TestResetStmtTraceIDSkipsWhenTracingDisabled(t *testing.T) {
	origCats := tracing.GetEnabledCategories()
	t.Cleanup(func() {
		tracing.SetCategories(origCats)
	})
	tracing.SetCategories(0)
	require.False(t, traceevent.IsFlightRecorderEnabled())

	se := &session{sessionVars: variable.NewSessionVars(nil)}
	se.sessionVars.PrevTraceID = []byte("stale-trace-id")
	baseCtx := context.Background()

	ctx, prev := resetStmtTraceID(baseCtx, se)
	require.Equal(t, baseCtx, ctx)
	require.Equal(t, baseCtx, se.currentCtx)
	require.Nil(t, prev)
	require.Nil(t, se.sessionVars.PrevTraceID)
	require.Empty(t, trace.TraceIDFromContext(ctx))

	// Enabling a trace category generates and chains trace IDs.
	tracing.SetCategories(tracing.StmtLifecycle)
	ctx1, prev1 := resetStmtTraceID(baseCtx, se)
	id1 := trace.TraceIDFromContext(ctx1)
	require.NotEmpty(t, id1)
	require.Nil(t, prev1)
	require.Equal(t, id1, se.sessionVars.PrevTraceID)

	ctx2, prev2 := resetStmtTraceID(baseCtx, se)
	id2 := trace.TraceIDFromContext(ctx2)
	require.NotEmpty(t, id2)
	require.NotEqual(t, id1, id2)
	require.Equal(t, id1, prev2)
	require.Equal(t, id2, se.sessionVars.PrevTraceID)

	// With categories disabled again, an active HTTP flight recorder still enables trace IDs.
	tracing.SetCategories(0)
	ch := make(chan []traceevent.Event, 1)
	fr, err := traceevent.StartHTTPFlightRecorder(ch, &traceevent.FlightRecorderConfig{EnabledCategories: []string{"general"}, DumpTrigger: traceevent.DumpTriggerConfig{Type: "sampling", Sampling: 1}})
	require.NoError(t, err)
	t.Cleanup(fr.Close)
	require.True(t, traceevent.IsFlightRecorderEnabled())

	ctx3, prev3 := resetStmtTraceID(baseCtx, se)
	require.NotEmpty(t, trace.TraceIDFromContext(ctx3))
	require.Equal(t, id2, prev3)
}
