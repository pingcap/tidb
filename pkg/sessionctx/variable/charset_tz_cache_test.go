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

package variable

import (
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

func TestSessionVarsCachedCharsetAndCollation(t *testing.T) {
	vars := NewSessionVars(nil)
	cs, coll := vars.GetCharsetInfo()
	require.Equal(t, vars.systems[vardef.CharacterSetConnection], cs)
	require.Equal(t, vars.systems[vardef.CollationConnection], coll)

	require.NoError(t, vars.SetSystemVar(vardef.CharacterSetConnection, "latin1"))
	cs, coll = vars.GetCharsetInfo()
	require.Equal(t, "latin1", cs)
	require.Equal(t, "latin1_bin", coll)
	require.Equal(t, vars.systems[vardef.CharacterSetConnection], cs)
	require.Equal(t, vars.systems[vardef.CollationConnection], coll)

	require.NoError(t, vars.SetSystemVar(vardef.CollationConnection, "utf8mb4_general_ci"))
	cs, coll = vars.GetCharsetInfo()
	require.Equal(t, "utf8mb4", cs)
	require.Equal(t, "utf8mb4_general_ci", coll)
	require.Equal(t, vars.systems[vardef.CharacterSetConnection], cs)
	require.Equal(t, vars.systems[vardef.CollationConnection], coll)
}

func TestSessionVarsTimeZoneOffsetDST(t *testing.T) {
	vars := NewSessionVars(nil)
	vars.TimeZone = nil
	require.Equal(t, 0, vars.TimeZoneOffset())

	vars.TimeZone = time.UTC
	require.Equal(t, 0, vars.TimeZoneOffset())

	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	vars.TimeZone = loc

	// Just before 2026-03-08 02:00 EST -> EDT spring-forward transition (07:00 UTC).
	vars.StartTime = time.Date(2026, 3, 8, 6, 59, 59, 0, time.UTC)
	require.Equal(t, -5*3600, vars.TimeZoneOffset())

	// Exactly at 07:00:00 UTC -> EDT (-4h).
	vars.StartTime = time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC)
	require.Equal(t, -4*3600, vars.TimeZoneOffset())

	// Switching TimeZone at the same timestamp invalidates the cache immediately.
	vars.TimeZone = time.FixedZone("UTC+8", 8*3600)
	require.Equal(t, 8*3600, vars.TimeZoneOffset())
}
