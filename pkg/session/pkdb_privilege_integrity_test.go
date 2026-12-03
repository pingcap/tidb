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

package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	sessiontypes "github.com/pingcap/tidb/pkg/session/types"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// unavailableKeyring fails every key lookup, like a node without a usable
// key service, and counts the attempts.
type unavailableKeyring struct {
	keytest.Store
	reads int
}

func (s *unavailableKeyring) Key(context.Context, uint32) (*smcrypto.Record, error) {
	s.reads++
	return nil, smcrypto.ErrNoStore
}

func enableSMCryptoSoftware(t *testing.T) {
	original := *config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(&original)
		smcrypto.SetStore(nil)
	})
	config.UpdateGlobal(func(c *config.Config) {
		c.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		c.Security.SMCrypto.AutoCreate = true
	})
}

// bootstrapWithKeyring starts a node with the software backend and installs
// keyring after the domain has set up its own store, which needs PD.
func bootstrapWithKeyring(t *testing.T, store kv.Storage, keyring smcrypto.Store) (*domain.Domain, *session) {
	var se *session
	dom, err := bootstrapSessionImpl(context.Background(), store, func(store kv.Storage, cnt int) ([]*session, error) {
		sessions, err := createSessions(store, cnt)
		if err == nil {
			se = sessions[0]
			smcrypto.SetStore(keyring)
		}
		return sessions, err
	})
	require.NoError(t, err)
	return dom, se
}

// bootstrapCluster installs a new cluster with keyring in place while
// bootstrap runs, then starts the node. The caller closes the domain.
func bootstrapCluster(t *testing.T, keyring smcrypto.Store) (kv.Storage, *domain.Domain, *session) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	// The domain installs its own keyring store, which needs PD, when it is
	// created. Prepare the store as bootstrapSessionImpl does, then create the
	// domain here so that keyring is installed before bootstrap runs.
	require.NoError(t, InitDDLJobTables(store, meta.BaseDDLTableVersion))
	require.NoError(t, InitMDLTable(store))
	require.NoError(t, InitDDLJobTables(store, meta.BackfillTableVersion))
	require.NoError(t, InitDDLJobTables(store, meta.DDLNotifierTableVersion))
	require.NoError(t, InitTiDBSchemaCacheSize(store))
	_, err = domap.Get(store)
	require.NoError(t, err)
	smcrypto.SetStore(keyring)
	dom, se := bootstrapWithKeyring(t, store, keyring)
	return store, dom, se
}

// queryStringsExec returns the first column of every row as strings, read
// through the internal executor.
func queryStringsExec(t *testing.T, executor sqlexec.RestrictedSQLExecutor, sql string, args ...any) []string {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	rows, _, err := executor.ExecRestrictedSQL(ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}, sql, args...)
	require.NoError(t, err)
	result := make([]string, 0, len(rows))
	for _, row := range rows {
		result = append(result, row.GetString(0))
	}
	return result
}

// execInternal runs one statement through the internal executor, which does
// not depend on the privilege cache under test.
func execInternal(t *testing.T, executor sqlexec.RestrictedSQLExecutor, sql string, args ...any) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	_, _, err := executor.ExecRestrictedSQL(ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}, sql, args...)
	require.NoError(t, err)
}

func countSignatures(t *testing.T, executor sqlexec.RestrictedSQLExecutor) int {
	keys := queryStringsExec(t, executor, "SELECT record_key FROM mysql.tidb_privilege_integrity")
	return len(keys)
}

func rootSession(t *testing.T, store kv.Storage) sessiontypes.Session {
	se := CreateSessionAndSetID(t, store)
	require.NoError(t, se.Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	return se
}

func signedRecordNames(signed []privileges.PrivilegeRecordKey) []string {
	names := make([]string, len(signed))
	for i, key := range signed {
		names[i] = key.String()
	}
	return names
}

// A new cluster whose key is available at bootstrap signs the root account
// while writing it, so root is usable as soon as the node starts and nothing
// is left for the explicit initialization.
func TestBootstrapSignsRootPrivilege(t *testing.T) {
	for _, tc := range []struct {
		name   string
		secure bool
		host   string
	}{
		{name: "default", host: "%"},
		{name: "secure", secure: true, host: "localhost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enableSMCryptoSoftware(t)
			config.UpdateGlobal(func(c *config.Config) { c.Security.SecureBootstrap = tc.secure })
			_, dom, se := bootstrapCluster(t, &keytest.Store{})
			t.Cleanup(dom.Close)
			executor := se.GetRestrictedSQLExecutor()
			keys := queryStringsExec(t, executor,
				"SELECT hex(record_key) FROM mysql.tidb_privilege_integrity WHERE record_type='user'")
			require.Len(t, keys, 1)
			require.Equal(t, keys[0], userRecordKeyHex(t, keys, "root"), "only the root account is signed")
			verify := dom.PrivilegeHandle().Get()
			require.True(t, verify.RequestVerification(nil, "root", tc.host, "test", "t", "", mysql.SelectPriv))
			signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), executor)
			require.NoError(t, err)
			require.Empty(t, signed)
		})
	}
}

// With key creation disabled the key is unavailable at bootstrap. The
// installation still completes; root stays unsigned and denied until the
// explicit initialization, which then signs it and says so.
func TestBootstrapWithoutKeyLeavesRootUnsigned(t *testing.T) {
	enableSMCryptoSoftware(t)
	config.UpdateGlobal(func(c *config.Config) { c.Security.SMCrypto.AutoCreate = false })
	_, dom, se := bootstrapCluster(t, &keytest.Store{})
	t.Cleanup(dom.Close)
	executor := se.GetRestrictedSQLExecutor()
	require.Zero(t, countSignatures(t, executor))
	require.False(t, dom.PrivilegeHandle().Get().RequestVerification(
		nil, "root", "%", "test", "t", "", mysql.SelectPriv))
	unsigned, total, err := privileges.CountUnsignedPrivilegeRecords(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Equal(t, 1, unsigned, "startup reports the unsigned root without signing it")

	_, err = smcrypto.InitializeKeyring(context.Background())
	require.NoError(t, err)
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, []string{"mysql.user{host=%, user=root}"}, signedRecordNames(signed))
	require.Equal(t, 1, countSignatures(t, executor))
}

// A key service that is unavailable at bootstrap fails the installation out of
// nothing: bootstrap tries once, startup never signs, and the account stays
// denied until the explicit initialization.
func TestBootstrapSurvivesUnavailableKeyService(t *testing.T) {
	enableSMCryptoSoftware(t)
	keyring := &unavailableKeyring{}
	_, dom, se := bootstrapCluster(t, keyring)
	t.Cleanup(dom.Close)
	executor := se.GetRestrictedSQLExecutor()
	require.Equal(t, 1, keyring.reads, "bootstrap attempts to sign once and startup never does")
	require.Zero(t, countSignatures(t, executor))
	require.False(t, dom.PrivilegeHandle().Get().RequestVerification(
		nil, "root", "%", "test", "t", "", mysql.SelectPriv))

	smcrypto.SetStore(&keytest.Store{})
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, []string{"mysql.user{host=%, user=root}"}, signedRecordNames(signed))
}

// A tampered row whose signature was deleted must not be blessed by a
// restart: startup reports unsigned rows but never signs them. Only the
// explicit initialization signs the row again, and reports doing so.
func TestBootstrapDoesNotReSignTamperedPrivilege(t *testing.T) {
	enableSMCryptoSoftware(t)
	keyring := &keytest.Store{}
	store, dom, se := bootstrapCluster(t, keyring)
	require.Equal(t, 1, countSignatures(t, se.GetRestrictedSQLExecutor()))
	root := rootSession(t, store)
	MustExec(t, root, "create user a@'%'")
	executor := se.GetRestrictedSQLExecutor()
	require.Equal(t, 3, countSignatures(t, executor))
	const signaturesSQL = "SELECT hex(record_key) FROM mysql.tidb_privilege_integrity " +
		"WHERE record_type='user' ORDER BY record_key"
	// Tamper with the row outside the protected writer and delete its signature.
	MustExec(t, root, "update mysql.user set Super_priv='Y' where User='a'")
	aKey := userRecordKeyHex(t, queryStringsExec(t, executor, signaturesSQL), "a")
	execInternal(t, executor, "DELETE FROM mysql.tidb_privilege_integrity "+
		"WHERE record_type='user' AND record_key=unhex(%?)", aKey)
	require.Equal(t, 2, countSignatures(t, executor))

	// Restart. The keyring outlives it.
	dom.Close()
	dom, se = bootstrapWithKeyring(t, store, keyring)
	t.Cleanup(dom.Close)
	executor = se.GetRestrictedSQLExecutor()
	verify := dom.PrivilegeHandle().Get()
	require.False(t, verify.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SuperPriv),
		"a restart must not sign the tampered row")
	require.False(t, verify.RequestVerification(nil, "a", "%", "test", "t", "", mysql.SelectPriv),
		"the account without a baseline stays denied")
	require.True(t, verify.RequestVerification(nil, "root", "%", "test", "t", "", mysql.SelectPriv))
	require.Equal(t, 2, countSignatures(t, executor), "a restart must not create signatures")
	unsigned, total, err := privileges.CountUnsignedPrivilegeRecords(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, 1, unsigned, "startup reports the unsigned row without signing it")

	// Only the explicit initialization signs the row again, and it says so.
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, []string{"mysql.user{host=%, user=a}"}, signedRecordNames(signed))
	require.Equal(t, 3, countSignatures(t, executor))
}

// If bootstrap is made to run again on an existing cluster, by clearing the
// rows it would collide with, it signs only the root row it writes. A forged
// row that is already present stays unsigned and denied.
func TestRerunBootstrapSignsOnlyItsOwnRoot(t *testing.T) {
	enableSMCryptoSoftware(t)
	store, dom, se := bootstrapCluster(t, &keytest.Store{})
	t.Cleanup(dom.Close)
	root := rootSession(t, store)
	MustExec(t, root, "create user a@'%'")
	MustExec(t, root, "update mysql.user set Super_priv='Y' where User='a'")
	MustExec(t, root, "delete from mysql.tidb_privilege_integrity")
	executor := se.GetRestrictedSQLExecutor()
	execInternal(t, executor, "DELETE FROM mysql.user WHERE User='root'")
	execInternal(t, executor, "DELETE FROM mysql.global_variables")
	execInternal(t, executor,
		"DELETE FROM mysql.tidb WHERE VARIABLE_NAME IN ('tidb_server_version', 'tidb_enterprise_edition_server_version')")

	doDMLWorks(se)

	const signaturesSQL = "SELECT hex(record_key) FROM mysql.tidb_privilege_integrity " +
		"WHERE record_type='user'"
	keys := queryStringsExec(t, executor, signaturesSQL)
	require.Len(t, keys, 1, "bootstrap signs one row")
	require.Equal(t, keys[0], userRecordKeyHex(t, keys, "root"))
	signed, err := privileges.InitializePrivilegeIntegrity(context.Background(), executor)
	require.NoError(t, err)
	require.Equal(t, []string{"mysql.global_priv{host=%, user=a}", "mysql.user{host=%, user=a}"}, signedRecordNames(signed),
		"the forged row is left for the explicit initialization")
}

// userRecordKeyHex picks a user's hex-encoded mysql.user record_key out of
// encoded keys. The key is the canonical encoding, whose last field is the
// length-prefixed user name.
func userRecordKeyHex(t *testing.T, encodedKeys []string, user string) string {
	suffix := binary.BigEndian.AppendUint64(nil, uint64(len(user)))
	suffix = append(suffix, user...)
	for _, encoded := range encodedKeys {
		key, err := hex.DecodeString(encoded)
		require.NoError(t, err)
		if bytes.HasSuffix(key, suffix) {
			return encoded
		}
	}
	require.FailNow(t, "no mysql.user signature for", user)
	return ""
}
