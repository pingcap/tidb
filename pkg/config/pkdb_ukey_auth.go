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

// UKeyAuth configures server-side authentication with a smart key (UKey)
// attached to the TiDB server. The server unlocks the device with the user PIN
// supplied by a client and verifies an SM2 signature produced inside the
// device; the client does not need to hold or sign with a UKey.
type UKeyAuth struct {
	Enabled bool `toml:"enabled" json:"enabled"`
	// LibraryPath is the vendor UKey library. Empty uses libUSBKEYapi.so from
	// the system loader's search path.
	LibraryPath string `toml:"library-path" json:"library-path"`
	// CACertPath is the SM2 CA certificate (PEM) that signs UKey device
	// certificates. It is dedicated to UKey authentication and independent of
	// security.ssl-ca, which keeps serving TLS.
	CACertPath string `toml:"sm2-ca-cert" json:"sm2-ca-cert"`
}

// Valid validates the configuration without loading the library or opening a
// device.
func (c *UKeyAuth) Valid() error {
	if strings.ContainsRune(c.LibraryPath, '\x00') || strings.ContainsRune(c.CACertPath, '\x00') {
		return fmt.Errorf("security.sm-crypto.ukey-auth paths must not contain NUL bytes")
	}
	if c.Enabled && c.CACertPath == "" {
		return fmt.Errorf("security.sm-crypto.ukey-auth.sm2-ca-cert is required when ukey-auth is enabled")
	}
	return nil
}
