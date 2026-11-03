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
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

func TestEnsureAuthPluginAllowed(t *testing.T) {
	defer config.RestoreFunc()()

	require.NoError(t, ensureAuthPluginAllowed(mysql.AuthNativePassword))
	require.NoError(t, ensureAuthPluginAllowed(mysql.AuthCachingSha2Password))

	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.DisableInsecureAlgorithms = true
	})

	require.Error(t, ensureAuthPluginAllowed(mysql.AuthNativePassword))
	require.NoError(t, ensureAuthPluginAllowed(mysql.AuthCachingSha2Password))
}
