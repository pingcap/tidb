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
	"fmt"
	"strings"
)

const (
	// SMCryptoBackendSoftware is the pure software backend. It stores its
	// managed HMAC-SM3 key in the cluster keyring.
	SMCryptoBackendSoftware = "software"
	// SMCryptoBackendFisecCryptoCard identifies the backend using both vendor
	// SDF and CPC APIs. Other backends can be added when their implementations
	// exist.
	SMCryptoBackendFisecCryptoCard = "fisec-crypto-card"
)

// DefaultSMCryptoHMACSM3KeyIndex is the device key index used by the hardware
// HMAC-SM3 implementation unless configured otherwise.
const DefaultSMCryptoHMACSM3KeyIndex uint32 = 6000

// DefaultSMCryptoAuditLogKeyIndex is the device key index used to encrypt audit
// log files unless configured otherwise.
const DefaultSMCryptoAuditLogKeyIndex uint32 = 6001

// SMCrypto configures the optional commercial cryptography backend.
type SMCrypto struct {
	// Backend selects the SM crypto implementation. An empty value disables
	// all SM crypto features; "software" uses the cluster keyring and
	// "fisec-crypto-card" uses the crypto card.
	Backend string `toml:"backend" json:"backend"`
	// AutoCreate creates the managed key on first use. Disable it when key
	// creation must be an explicit, auditable operation.
	AutoCreate bool `toml:"auto-create" json:"auto-create"`
	// AuditLogEncrypted stores audit log files encrypted with the crypto card
	// key. It takes effect at startup and only the fisec-crypto-card backend
	// supports it.
	AuditLogEncrypted bool                    `toml:"audit-log-encrypted" json:"audit-log-encrypted"`
	FisecCryptoCard   SMCryptoFisecCryptoCard `toml:"fisec-crypto-card" json:"fisec-crypto-card"`
	// UKeyAuth configures server-side UKey authentication, which relies on the
	// SM2 implementation. It can only be enabled when a backend is selected.
	UKeyAuth UKeyAuth `toml:"ukey-auth" json:"ukey-auth"`
}

// IsEnabled reports whether an SM crypto backend is selected.
func (c *SMCrypto) IsEnabled() bool {
	return c.Backend != ""
}

// SMCryptoFisecCryptoCard selects the vendor libraries to load on first use.
// Empty paths use libsgd.so and libfmpcie7api.so in the system loader's search
// path. Their dependencies, including libUSBKEYapi.so, must also be searchable.
type SMCryptoFisecCryptoCard struct {
	SDFLibraryPath string `toml:"sdf-library-path" json:"sdf-library-path"`
	CPCLibraryPath string `toml:"cpc-library-path" json:"cpc-library-path"`
	// HMACSM3KeyIndex is the device key index that stores the HMAC-SM3 key.
	// The key lives on the card and is never exported to the host.
	HMACSM3KeyIndex uint32 `toml:"hmac-sm3-key-index" json:"hmac-sm3-key-index"`
	// AuditLogKeyIndex is the device key index that stores the SM4 key used to
	// encrypt audit log files.
	AuditLogKeyIndex uint32 `toml:"audit-log-key-index" json:"audit-log-key-index"`
}

// Valid validates the configuration without accessing or loading libraries.
func (c *SMCrypto) Valid() error {
	switch c.Backend {
	case "", SMCryptoBackendSoftware, SMCryptoBackendFisecCryptoCard:
	default:
		return fmt.Errorf("unsupported security.sm-crypto.backend %q; supported backends: %q, %q", c.Backend, SMCryptoBackendSoftware, SMCryptoBackendFisecCryptoCard)
	}
	if strings.ContainsRune(c.FisecCryptoCard.SDFLibraryPath, '\x00') || strings.ContainsRune(c.FisecCryptoCard.CPCLibraryPath, '\x00') {
		return fmt.Errorf("security.sm-crypto library paths must not contain NUL bytes")
	}
	if err := c.UKeyAuth.Valid(); err != nil {
		return err
	}
	if c.UKeyAuth.Enabled && !c.IsEnabled() {
		return fmt.Errorf("security.sm-crypto.ukey-auth.enabled requires security.sm-crypto.backend")
	}
	if c.AuditLogEncrypted && c.Backend != SMCryptoBackendFisecCryptoCard {
		return fmt.Errorf("security.sm-crypto.audit-log-encrypted requires security.sm-crypto.backend = %q, got %q", SMCryptoBackendFisecCryptoCard, c.Backend)
	}
	return nil
}

// IsAuditLogEncrypted reports whether audit log files are written encrypted.
func (c *SMCrypto) IsAuditLogEncrypted() bool {
	return c.AuditLogEncrypted && c.Backend == SMCryptoBackendFisecCryptoCard
}
