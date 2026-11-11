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
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
)

func TestSMCryptoConfig(t *testing.T) {
	cfg := NewConfig()
	require.False(t, cfg.Security.SMCrypto.Enabled)
	require.Empty(t, cfg.Security.SMCrypto.Backend)
	require.True(t, cfg.Security.SMCrypto.Keyring.AutoCreate)
	require.Equal(t, DefaultSMCryptoHMACSM3KeyIndex, cfg.Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex)
	require.NoError(t, cfg.Valid())
	cfg.Security.SMCrypto.Enabled = true
	require.ErrorContains(t, cfg.Valid(), "security.sm-crypto.backend must be set")
	metadata, err := toml.Decode(`
[security.sm-crypto]
enabled = true
backend = "fisec-crypto-card"
[security.sm-crypto.fisec-crypto-card]
sdf-library-path = "/missing/libsgd.so"
cpc-library-path = "/missing/libfmpcie7api.so"
hmac-sm3-key-index = 6001
[security.sm-crypto.keyring]
auto-create = false
`, cfg)
	require.NoError(t, err)
	require.Empty(t, metadata.Undecoded())
	require.True(t, cfg.Security.SMCrypto.Enabled)
	require.Equal(t, SMCryptoBackendFisecCryptoCard, cfg.Security.SMCrypto.Backend)
	require.Equal(t, "/missing/libsgd.so", cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath)
	require.Equal(t, "/missing/libfmpcie7api.so", cfg.Security.SMCrypto.FisecCryptoCard.CPCLibraryPath)
	require.Equal(t, uint32(6001), cfg.Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex)
	require.False(t, cfg.Security.SMCrypto.Keyring.AutoCreate)
	// Validation must not check library existence or load any library.
	require.NoError(t, cfg.Valid())
	cfg.Security.SMCrypto.Backend = "software"
	require.ErrorContains(t, cfg.Valid(), "unsupported security.sm-crypto.backend")
	cfg.Security.SMCrypto.Backend = SMCryptoBackendFisecCryptoCard
	cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = "a\x00b"
	require.ErrorContains(t, cfg.Valid(), "NUL")
}
