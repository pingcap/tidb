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

package ukeyauth

import (
	"errors"
	"fmt"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
)

const (
	// ExtensionName is the extension name for server-side UKey authentication.
	ExtensionName = "UKeyAuth"
	// PluginName is the authentication plugin stored in mysql.user.plugin.
	// The UKey is attached to the TiDB server, not to the client. The account's
	// authentication string pins the serial number and device certificate
	// fingerprint of one key slot on the bound UKey.
	PluginName = "tidb_server_side_ukey_sm2"
)

// Register registers the server-side UKey authentication extension. The
// extension is inert unless security.sm-crypto.ukey-auth.enabled is true.
func Register() {
	terror.MustNil(extension.RegisterFactory(ExtensionName, extensionOptionsFactory))
}

func extensionOptionsFactory() ([]extension.Option, error) {
	sec := config.GetGlobalConfig().Security
	cfg := sec.SMCrypto.UKeyAuth
	if !cfg.Enabled {
		return nil, nil
	}
	if err := cfg.Valid(); err != nil {
		return nil, err
	}
	return []extension.Option{
		extension.WithCustomAuthPlugins([]*extension.AuthPlugin{newPlugin(cfg, cfg.CACertPath)}),
	}, nil
}

const maxPINLength = 128

// prover unlocks the bound UKey and verifies a signature made by the key slot
// pinned in the binding.
type prover func(cfg config.UKeyAuth, rootCert string, b *binding, pin []byte) error

// authenticator implements server-side UKey authentication. The UKey is
// attached to the TiDB server; the client only supplies its PIN.
type authenticator struct {
	cfg      config.UKeyAuth
	rootCert string
	prove    prover
}

func newPlugin(cfg config.UKeyAuth, rootCert string) *extension.AuthPlugin {
	return newPluginWithProver(cfg, rootCert, proveWithUKey)
}

func newPluginWithProver(cfg config.UKeyAuth, rootCert string, p prover) *extension.AuthPlugin {
	a := &authenticator{cfg: cfg, rootCert: rootCert, prove: p}
	return &extension.AuthPlugin{
		Name:                     PluginName,
		RequiredClientSidePlugin: mysql.AuthMySQLClearPassword,
		AuthenticateUser:         a.authenticateUser,
		GenerateAuthString:       generateAuthString,
		ValidateAuthString:       validateAuthString,
	}
}

// generateAuthString rejects `IDENTIFIED ... BY '<PIN>'`: the PIN must never
// be stored. Bindings are created by `tidb-ukey enroll` and supplied through
// `IDENTIFIED ... AS '<binding>'`, which validateAuthString checks.
func generateAuthString(string) (string, bool) {
	return "", false
}

func validateAuthString(authString string) bool {
	_, err := parseBinding(authString)
	return err == nil
}

func (a *authenticator) authenticateUser(request extension.AuthenticateRequest) error {
	b, err := parseBinding(request.StoredAuthString)
	if err != nil {
		return fmt.Errorf("user %q has no valid UKey binding; bind it with 'tidb-ukey enroll' and IDENTIFIED WITH '%s' AS '<binding>': %w", request.User, PluginName, err)
	}
	// The PIN unlocks the UKey attached to this server. It proves knowledge of
	// the server-side device PIN, not possession of a client-side UKey.
	// The mysql_clear_password client plugin terminates the password with a
	// NUL byte. Strip it before handing the PIN to the vendor SDK.
	pin := request.InputAuthString
	for len(pin) > 0 && pin[len(pin)-1] == 0 {
		pin = pin[:len(pin)-1]
	}
	// Wipe the PIN from the handshake buffer when the plugin returns. Only the
	// buffer's length is consulted afterwards (for the hasPassword hint on the
	// failure path); zeroing contents does not change it.
	defer sdfapi.ZeroBytes(request.InputAuthString)
	if len(pin) == 0 {
		return errors.New("UKey PIN is required")
	}
	if len(pin) > maxPINLength {
		return errors.New("UKey PIN is too long")
	}
	return a.prove(a.cfg, a.rootCert, b, pin)
}
