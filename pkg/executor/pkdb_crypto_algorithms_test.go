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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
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

func useHMACSM3PasswordBackend(t *testing.T) {
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	config.GetGlobalConfig().Security.SMCrypto.AutoCreate = true
	// SetStore also drops any cached key state.
	smcrypto.SetStore(&keytest.Store{})
	t.Cleanup(func() {
		config.GetGlobalConfig().Security.SMCrypto = original
		smcrypto.SetStore(nil)
	})
}

func TestEncodeHMACSM3Password(t *testing.T) {
	useHMACSM3PasswordBackend(t)
	ctx := t.Context()

	// CREATE/ALTER USER ... IDENTIFIED WITH tidb_hmac_sm3_password BY '<pwd>'.
	spec := &ast.UserSpec{
		AuthOpt: &ast.AuthOption{
			AuthPlugin:   mysql.AuthTiDBHMACSM3Password,
			ByAuthString: true,
			AuthString:   "s3cret pa55w0rd!",
		},
	}
	stored, ok := encodePassword(spec, mysql.AuthTiDBHMACSM3Password, nil)
	require.True(t, ok)
	matched, err := smcrypto.CheckAuthPassword(ctx, stored, "s3cret pa55w0rd!")
	require.NoError(t, err)
	require.True(t, matched)

	// CREATE/ALTER USER ... IDENTIFIED WITH tidb_hmac_sm3_password AS '<stored hash>'
	// accepts a well-formed hash and rejects garbage.
	valid := stored
	spec = &ast.UserSpec{
		AuthOpt: &ast.AuthOption{
			AuthPlugin:   mysql.AuthTiDBHMACSM3Password,
			ByHashString: true,
			HashString:   valid,
		},
	}
	got, ok := encodePassword(spec, mysql.AuthTiDBHMACSM3Password, nil)
	require.True(t, ok)
	require.Equal(t, valid, got)

	// ... AS '$H1$not-a-hash' is not a valid stored hash.
	spec.AuthOpt.HashString = "$H1$not-a-hash"
	_, ok = encodePassword(spec, mysql.AuthTiDBHMACSM3Password, nil)
	require.False(t, ok)

	// CREATE/ALTER USER ... IDENTIFIED WITH tidb_hmac_sm3_password (no BY/AS)
	// stores an empty password.
	spec = &ast.UserSpec{
		AuthOpt: &ast.AuthOption{AuthPlugin: mysql.AuthTiDBHMACSM3Password},
	}
	got, ok = encodePassword(spec, mysql.AuthTiDBHMACSM3Password, nil)
	require.True(t, ok)
	require.Equal(t, "", got)
}

func TestEncodeHMACSM3PasswordWithoutBackend(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = ""
	})
	smcrypto.SetStore(nil)
	t.Cleanup(func() {
		smcrypto.SetStore(nil)
	})

	// IDENTIFIED WITH tidb_hmac_sm3_password BY '<pwd>' fails when no SM
	// crypto backend is configured.
	spec := &ast.UserSpec{
		AuthOpt: &ast.AuthOption{
			AuthPlugin:   mysql.AuthTiDBHMACSM3Password,
			ByAuthString: true,
			AuthString:   "s3cret",
		},
	}
	_, ok := encodePassword(spec, mysql.AuthTiDBHMACSM3Password, nil)
	require.False(t, ok)
}
