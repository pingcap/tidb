//go:build !fusion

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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBulkDMLRemainsAvailableWithoutFusion(t *testing.T) {
	vars := NewSessionVars(nil)
	require.NoError(t, vars.SetSystemVar(TiDBDMLType, "standard"))
	old, err := vars.SetSystemVarWithOldValAsRet(TiDBDMLType, "BuLk")
	require.NoError(t, err)
	require.Equal(t, "standard", old)
	require.True(t, vars.BulkDMLEnabled)
	require.NoError(t, vars.SetSystemVar(TiDBDMLType, old))
	require.False(t, vars.BulkDMLEnabled)
	value, err := vars.GetSessionOrGlobalSystemVar(context.Background(), TiDBDMLType)
	require.NoError(t, err)
	require.Equal(t, "standard", value)
}
