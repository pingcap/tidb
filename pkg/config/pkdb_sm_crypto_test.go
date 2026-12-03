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
	require.False(t, cfg.Security.SMCrypto.IsEnabled())
	require.Empty(t, cfg.Security.SMCrypto.Backend)
	require.True(t, cfg.Security.SMCrypto.AutoCreate)
	require.Equal(t, DefaultSMCryptoHMACSM3KeyIndex, cfg.Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex)
	require.Equal(t, DefaultSMCryptoAuditLogKeyIndex, cfg.Security.SMCrypto.FisecCryptoCard.AuditLogKeyIndex)
	require.False(t, cfg.Security.SMCrypto.AuditLogEncrypted)
	require.False(t, cfg.Security.SMCrypto.IsAuditLogEncrypted())
	require.NoError(t, cfg.Valid())
	metadata, err := toml.Decode(`
[security.sm-crypto]
backend = "fisec-crypto-card"
auto-create = false
[security.sm-crypto.fisec-crypto-card]
sdf-library-path = "/missing/libsgd.so"
cpc-library-path = "/missing/libfmpcie7api.so"
hmac-sm3-key-index = 6001
audit-log-key-index = 6002
[security.sm-crypto.ukey-auth]
enabled = true
library-path = "/missing/libUSBKEYapi.so"
sm2-ca-cert = "/missing/ukey-ca.crt"
`, cfg)
	require.NoError(t, err)
	require.Empty(t, metadata.Undecoded())
	require.True(t, cfg.Security.SMCrypto.IsEnabled())
	require.Equal(t, SMCryptoBackendFisecCryptoCard, cfg.Security.SMCrypto.Backend)
	require.Equal(t, "/missing/libsgd.so", cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath)
	require.Equal(t, "/missing/libfmpcie7api.so", cfg.Security.SMCrypto.FisecCryptoCard.CPCLibraryPath)
	require.Equal(t, uint32(6001), cfg.Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex)
	require.Equal(t, uint32(6002), cfg.Security.SMCrypto.FisecCryptoCard.AuditLogKeyIndex)
	require.False(t, cfg.Security.SMCrypto.AutoCreate)
	require.True(t, cfg.Security.SMCrypto.UKeyAuth.Enabled)
	require.Equal(t, "/missing/libUSBKEYapi.so", cfg.Security.SMCrypto.UKeyAuth.LibraryPath)
	require.Equal(t, "/missing/ukey-ca.crt", cfg.Security.SMCrypto.UKeyAuth.CACertPath)
	// Audit log encryption is only available with the crypto card, so enabling
	// it with another backend is rejected instead of silently writing plaintext.
	cfg.Security.SMCrypto.AuditLogEncrypted = true
	require.True(t, cfg.Security.SMCrypto.IsAuditLogEncrypted())
	cfg.Security.SMCrypto.Backend = SMCryptoBackendSoftware
	require.False(t, cfg.Security.SMCrypto.IsAuditLogEncrypted())
	require.ErrorContains(t, cfg.Valid(), "security.sm-crypto.audit-log-encrypted requires security.sm-crypto.backend")
	cfg.Security.SMCrypto.AuditLogEncrypted = false
	// Validation must not check library or CA file existence.
	require.NoError(t, cfg.Valid())
	cfg.Security.SMCrypto.Backend = SMCryptoBackendSoftware
	require.NoError(t, cfg.Valid())
	cfg.Security.SMCrypto.UKeyAuth.Enabled = true
	cfg.Security.SMCrypto.Backend = ""
	require.ErrorContains(t, cfg.Valid(), "security.sm-crypto.ukey-auth.enabled requires security.sm-crypto.backend")
	cfg.Security.SMCrypto.Backend = "unknown"
	require.ErrorContains(t, cfg.Valid(), "unsupported security.sm-crypto.backend")
	cfg.Security.SMCrypto.Backend = SMCryptoBackendFisecCryptoCard
	cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = "a\x00b"
	require.ErrorContains(t, cfg.Valid(), "NUL")
	cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = ""
	cfg.Security.SMCrypto.UKeyAuth.CACertPath = ""
	require.ErrorContains(t, cfg.Valid(), "security.sm-crypto.ukey-auth.sm2-ca-cert is required")
	cfg.Security.SMCrypto.UKeyAuth.CACertPath = "a\x00b"
	require.ErrorContains(t, cfg.Valid(), "NUL")
}
