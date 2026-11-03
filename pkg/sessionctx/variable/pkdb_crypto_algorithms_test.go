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

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

func TestBlockEncryptionModeWhenECBDisabled(t *testing.T) {
	defer config.RestoreFunc()()

	require.Equal(t, DefBlockEncryptionMode,
		GlobalSystemVariableInitialValue(BlockEncryptionMode, DefBlockEncryptionMode))
	_, err := validateBlockEncryptionMode(nil, "", "aes-256-ecb", ScopeGlobal)
	require.NoError(t, err)

	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.DisableInsecureAlgorithms = true
	})

	require.Equal(t, "aes-128-cbc",
		GlobalSystemVariableInitialValue(BlockEncryptionMode, DefBlockEncryptionMode))
	_, err = validateBlockEncryptionMode(nil, "", "aes-256-ecb", ScopeGlobal)
	require.Error(t, err)
	_, err = validateBlockEncryptionMode(nil, "", "aes-256-cbc", ScopeGlobal)
	require.NoError(t, err)
}

func TestDefaultAuthPluginWhenSHA1Disabled(t *testing.T) {
	defer config.RestoreFunc()()

	_, err := validateDefaultAuthPlugin(nil, "", mysql.AuthNativePassword, ScopeGlobal)
	require.NoError(t, err)

	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.DisableInsecureAlgorithms = true
	})

	_, err = validateDefaultAuthPlugin(nil, "", mysql.AuthNativePassword, ScopeGlobal)
	require.Error(t, err)
	_, err = validateDefaultAuthPlugin(nil, "", mysql.AuthCachingSha2Password, ScopeGlobal)
	require.NoError(t, err)
}
