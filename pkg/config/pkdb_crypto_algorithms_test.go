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

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDisableInsecureAlgorithmsValidation(t *testing.T) {
	conf := NewConfig()
	require.False(t, conf.Security.DisableInsecureAlgorithms)
	require.NoError(t, conf.Security.ValidCryptoAlgorithms())

	conf.Security.DisableInsecureAlgorithms = true
	conf.Security.RSAKeySize = 1024
	require.Error(t, conf.Security.ValidCryptoAlgorithms())
	conf.Security.RSAKeySize = MinRSAKeySize
	require.NoError(t, conf.Security.ValidCryptoAlgorithms())
}

func TestDisableInsecureAlgorithmsLoadFromFile(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configFile,
		[]byte("[security]\ndisable-insecure-algorithms = true\n"), 0o600))

	conf := NewConfig()
	require.False(t, conf.Security.DisableInsecureAlgorithms)
	require.NoError(t, conf.Load(configFile))
	require.True(t, conf.Security.DisableInsecureAlgorithms)
}
