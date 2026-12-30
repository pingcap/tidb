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

package privileges_test

import (
	"crypto/tls"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// The scenarios follow MySQL 8.0's unittest/gunit/sha2_password-t.cc and
// mysql-test/suite/auth_sec/include/plugin_auth_caching_sha2_password_tests{,_qa}.inc
// and multiple_passwords.inc.

var fastAuthNonce = []byte("fastauth-nonce-12345")

// fastAuthAs authenticates a fresh session with the fast authentication scramble for password.
func fastAuthAs(t *testing.T, tk *testkit.TestKit, user, host, password string, nonce []byte) error {
	sub := testkit.NewTestKit(t, tk.Session().GetStore())
	return sub.Session().Auth(&auth.UserIdentity{Username: user, Hostname: host}, auth.CachingSha2Scramble(password, nonce), nonce, nil)
}

// fullAuthAs authenticates a fresh session with the plaintext password.
func fullAuthAs(t *testing.T, tk *testkit.TestKit, user, host, password string) error {
	sub := testkit.NewTestKit(t, tk.Session().GetStore())
	return sub.Session().Auth(&auth.UserIdentity{Username: user, Hostname: host}, []byte(password), fastAuthNonce, nil)
}

// canFastAuth mirrors the check the protocol layer does before replying to the client.
func canFastAuth(t *testing.T, tk *testkit.TestKit, user, host, password string) bool {
	return tk.Session().VerifyCachingSha2FastAuth(t.Context(), &auth.UserIdentity{Username: user, Hostname: host},
		fastAuthNonce, auth.CachingSha2Scramble(password, fastAuthNonce))
}

func TestCachingSha2FastAuth(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER sha2fast IDENTIFIED WITH caching_sha2_password BY 'secret'")

	// Nothing is cached before the first full authentication.
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))
	require.Error(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", fastAuthNonce))

	// A wrong password never gets cached.
	require.Error(t, fullAuthAs(t, tk, "sha2fast", "%", "wrong"))
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "wrong"))
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))

	// Full authentication primes the cache.
	require.NoError(t, fullAuthAs(t, tk, "sha2fast", "%", "secret"))
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))
	require.NoError(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", fastAuthNonce))

	// The scramble is bound to the password and the nonce.
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "wrong"))
	require.Error(t, fastAuthAs(t, tk, "sha2fast", "%", "wrong", fastAuthNonce))
	otherNonce := []byte("another-nonce-value!")
	require.NoError(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", otherNonce))
	sub := testkit.NewTestKit(t, store)
	require.Error(t, sub.Session().Auth(&auth.UserIdentity{Username: "sha2fast", Hostname: "%"},
		auth.CachingSha2Scramble("secret", otherNonce), fastAuthNonce, nil))

	// Non password checks are still enforced on the fast path.
	tk.MustExec("ALTER USER sha2fast ACCOUNT LOCK")
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))
	require.ErrorContains(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", fastAuthNonce), "locked")
	tk.MustExec("ALTER USER sha2fast ACCOUNT UNLOCK")
	require.NoError(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", fastAuthNonce))

	// Changing the password invalidates the cached digest.
	tk.MustExec("ALTER USER sha2fast IDENTIFIED BY 'rotated'")
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))
	require.Error(t, fastAuthAs(t, tk, "sha2fast", "%", "secret", fastAuthNonce))
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
	require.NoError(t, fullAuthAs(t, tk, "sha2fast", "%", "rotated"))
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "secret"))

	tk.MustExec("SET PASSWORD FOR sha2fast = 'set'")
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "set"))
	require.NoError(t, fullAuthAs(t, tk, "sha2fast", "%", "set"))
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "set"))

	// A renamed account starts empty, also when it is renamed back.
	tk.MustExec("RENAME USER sha2fast TO sha2renamed")
	require.False(t, canFastAuth(t, tk, "sha2renamed", "%", "set"))
	require.NoError(t, fullAuthAs(t, tk, "sha2renamed", "%", "set"))
	require.True(t, canFastAuth(t, tk, "sha2renamed", "%", "set"))
	tk.MustExec("RENAME USER sha2renamed TO sha2fast")
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "set"))
	require.NoError(t, fullAuthAs(t, tk, "sha2fast", "%", "set"))
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "set"))

	// Password expiry is still checked on the fast path.
	tk.MustExec("ALTER USER sha2fast PASSWORD EXPIRE")
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "set"))
	require.ErrorContains(t, fastAuthAs(t, tk, "sha2fast", "%", "set", fastAuthNonce), "Your password has expired")
	tk.MustExec("ALTER USER sha2fast IDENTIFIED BY 'rotated'")

	tk.MustExec("DROP USER sha2fast")
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
	require.Error(t, fastAuthAs(t, tk, "sha2fast", "%", "rotated", fastAuthNonce))

	// A re-created account needs a full authentication to bind the digest to the new hash.
	tk.MustExec("CREATE USER sha2fast IDENTIFIED WITH caching_sha2_password BY 'rotated'")
	require.False(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
	require.NoError(t, fullAuthAs(t, tk, "sha2fast", "%", "rotated"))
	require.True(t, canFastAuth(t, tk, "sha2fast", "%", "rotated"))
}

func TestCachingSha2FastAuthDualPassword(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER dpfast IDENTIFIED WITH caching_sha2_password BY 'old'")
	require.NoError(t, fullAuthAs(t, tk, "dpfast", "%", "old"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "old"))

	// Unlike MySQL, which clears the whole entry on any password change, the retained
	// password stays cached because its hash is still current as the secondary.
	tk.MustExec("ALTER USER dpfast IDENTIFIED BY 'new' RETAIN CURRENT PASSWORD")
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "old"))
	require.NoError(t, fastAuthAs(t, tk, "dpfast", "%", "old", fastAuthNonce))
	require.False(t, canFastAuth(t, tk, "dpfast", "%", "new"))

	require.NoError(t, fullAuthAs(t, tk, "dpfast", "%", "new"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "new"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "old"))
	require.NoError(t, fastAuthAs(t, tk, "dpfast", "%", "new", fastAuthNonce))
	require.NoError(t, fastAuthAs(t, tk, "dpfast", "%", "old", fastAuthNonce))

	// Changing the primary while a secondary is retained keeps only the secondary cached.
	tk.MustExec("ALTER USER dpfast IDENTIFIED BY 'third'")
	require.False(t, canFastAuth(t, tk, "dpfast", "%", "new"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "old"))
	require.NoError(t, fullAuthAs(t, tk, "dpfast", "%", "third"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "third"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "old"))

	// DISCARD OLD PASSWORD invalidates only the secondary.
	tk.MustExec("ALTER USER dpfast DISCARD OLD PASSWORD")
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "third"))
	require.False(t, canFastAuth(t, tk, "dpfast", "%", "old"))
	require.Error(t, fastAuthAs(t, tk, "dpfast", "%", "old", fastAuthNonce))
	require.NoError(t, fastAuthAs(t, tk, "dpfast", "%", "third", fastAuthNonce))

	// SET PASSWORD ... RETAIN CURRENT PASSWORD behaves like ALTER USER.
	tk.MustExec("SET PASSWORD FOR dpfast = 'fourth' RETAIN CURRENT PASSWORD")
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "third"))
	require.False(t, canFastAuth(t, tk, "dpfast", "%", "fourth"))
	require.NoError(t, fullAuthAs(t, tk, "dpfast", "%", "fourth"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "fourth"))
	require.True(t, canFastAuth(t, tk, "dpfast", "%", "third"))
}

func TestCachingSha2FastAuthCacheKept(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER kept IDENTIFIED WITH caching_sha2_password BY 'secret'")
	tk.MustExec("CREATE USER other IDENTIFIED WITH caching_sha2_password BY 'secret'")
	require.NoError(t, fullAuthAs(t, tk, "kept", "%", "secret"))

	// Changes that do not touch the credentials keep the cached digest.
	tk.MustExec("ALTER USER kept WITH MAX_USER_CONNECTIONS 10")
	tk.MustExec("GRANT SELECT ON *.* TO kept")
	tk.MustExec("ALTER USER kept COMMENT 'still cached'")
	require.True(t, canFastAuth(t, tk, "kept", "%", "secret"))
	// Unlike MySQL, FLUSH PRIVILEGES does not empty the cache.
	tk.MustExec("FLUSH PRIVILEGES")
	require.True(t, canFastAuth(t, tk, "kept", "%", "secret"))

	// Failed statements on this or other accounts do not touch the cache either.
	tk.MustGetErrCode("ALTER USER nosuchuser IDENTIFIED BY 'x', kept IDENTIFIED BY 'x'", 1396)
	tk.MustGetErrCode("RENAME USER nosuchuser TO nosuchuser2", 1396)
	tk.MustGetErrCode("DROP USER nosuchuser", 1396)
	tk.MustExec("ALTER USER other IDENTIFIED BY 'changed'")
	tk.MustExec("DROP USER other")
	require.True(t, canFastAuth(t, tk, "kept", "%", "secret"))
	require.NoError(t, fastAuthAs(t, tk, "kept", "%", "secret", fastAuthNonce))
}

func TestCachingSha2FastAuthOtherPlugins(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))

	tk.MustExec("CREATE USER nativefast IDENTIFIED WITH mysql_native_password BY 'secret'")
	require.False(t, canFastAuth(t, tk, "nativefast", "%", "secret"))
	require.NoError(t, fullAuthAs(t, tk, "root", "%", ""))
	require.False(t, canFastAuth(t, tk, "root", "%", ""))

	require.False(t, canFastAuth(t, tk, "nosuchuser", "%", "secret"))
	tk.MustExec("CREATE USER nopwd IDENTIFIED WITH caching_sha2_password")
	require.False(t, canFastAuth(t, tk, "nopwd", "%", ""))
}

// TestCachingSha2FastAuthPerAccount checks that accounts sharing a user name do not
// share digests, even when they have the same password.
func TestCachingSha2FastAuthPerAccount(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER multihost@'localhost' IDENTIFIED WITH caching_sha2_password BY 'secret'")
	tk.MustExec("CREATE USER multihost@'%' IDENTIFIED WITH caching_sha2_password BY 'secret'")
	handle := domain.GetDomain(tk.Session()).PrivilegeHandle()

	require.NoError(t, fullAuthAs(t, tk, "multihost", "localhost", "secret"))
	require.True(t, canFastAuth(t, tk, "multihost", "localhost", "secret"))
	require.False(t, canFastAuth(t, tk, "multihost", "10.0.0.1", "secret"))
	require.Error(t, fastAuthAs(t, tk, "multihost", "10.0.0.1", "secret", fastAuthNonce))

	require.NoError(t, fullAuthAs(t, tk, "multihost", "10.0.0.1", "secret"))
	require.True(t, canFastAuth(t, tk, "multihost", "10.0.0.1", "secret"))

	// Changing or dropping one account leaves the other one cached.
	tk.MustExec("ALTER USER multihost@'%' IDENTIFIED BY 'rotated'")
	require.False(t, canFastAuth(t, tk, "multihost", "10.0.0.1", "secret"))
	require.True(t, canFastAuth(t, tk, "multihost", "localhost", "secret"))
	tk.MustExec("DROP USER multihost@'%'")
	entries, accounts := handle.CachingSha2FastAuthEntryCount("multihost", "localhost")
	require.Equal(t, 1, entries)
	require.Equal(t, 1, accounts)
	require.NoError(t, fastAuthAs(t, tk, "multihost", "localhost", "secret", fastAuthNonce))
}

// TestCachingSha2FastAuthRequireSSL checks that a cached digest does not let an account
// with REQUIRE SSL in over an unencrypted connection.
func TestCachingSha2FastAuthRequireSSL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER sslonly IDENTIFIED WITH caching_sha2_password BY 'secret' REQUIRE SSL")
	identity := &auth.UserIdentity{Username: "sslonly", Hostname: "%"}
	newSession := func(useTLS bool) sessionapi.Session {
		sub := testkit.NewTestKit(t, store)
		if useTLS {
			sub.Session().GetSessionVars().TLSConnectionState = &tls.ConnectionState{HandshakeComplete: true}
		}
		return sub.Session()
	}
	login := func(authentication []byte, useTLS bool) error {
		return newSession(useTLS).Auth(identity, authentication, fastAuthNonce, nil)
	}
	scramble := auth.CachingSha2Scramble("secret", fastAuthNonce)

	require.NoError(t, login([]byte("secret"), true))
	// Without TLS the protocol layer is told to ask for the full authentication, so that
	// its reply does not reveal whether the password is right.
	require.True(t, newSession(true).VerifyCachingSha2FastAuth(t.Context(), identity, fastAuthNonce, scramble))
	require.False(t, newSession(false).VerifyCachingSha2FastAuth(t.Context(), identity, fastAuthNonce, scramble))
	require.NoError(t, login(scramble, true))
	require.ErrorContains(t, login(scramble, false), "Access denied")
	require.ErrorContains(t, login([]byte("secret"), false), "Access denied")
}

// TestCachingSha2FastAuthFailedLoginTracking checks that an account with failed-login
// tracking always uses the full authentication and that no digest is kept for it.
func TestCachingSha2FastAuthFailedLoginTracking(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	handle := domain.GetDomain(tk.Session()).PrivilegeHandle()
	requireCached := func(want int) {
		t.Helper()
		entries, _ := handle.CachingSha2FastAuthEntryCount("tracked", "%")
		require.Equal(t, want, entries)
	}

	tk.MustExec("CREATE USER tracked IDENTIFIED WITH caching_sha2_password BY 'secret' FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 1")
	require.NoError(t, fullAuthAs(t, tk, "tracked", "%", "secret"))
	requireCached(0)
	require.False(t, canFastAuth(t, tk, "tracked", "%", "secret"))
	// The scramble is checked as a password, so it fails and is counted.
	require.Error(t, fastAuthAs(t, tk, "tracked", "%", "secret", fastAuthNonce))
	require.Error(t, fastAuthAs(t, tk, "tracked", "%", "secret", fastAuthNonce))
	require.ErrorContains(t, fullAuthAs(t, tk, "tracked", "%", "secret"), "Account is blocked")
	tk.MustExec("ALTER USER tracked ACCOUNT UNLOCK")

	// Without tracking the account uses fast authentication after a full one.
	tk.MustExec("ALTER USER tracked FAILED_LOGIN_ATTEMPTS 0")
	require.False(t, canFastAuth(t, tk, "tracked", "%", "secret"))
	require.NoError(t, fullAuthAs(t, tk, "tracked", "%", "secret"))
	requireCached(1)
	require.True(t, canFastAuth(t, tk, "tracked", "%", "secret"))
	require.NoError(t, fastAuthAs(t, tk, "tracked", "%", "secret", fastAuthNonce))

	// Turning tracking on drops the digest.
	tk.MustExec("ALTER USER tracked FAILED_LOGIN_ATTEMPTS 2")
	requireCached(0)
	require.False(t, canFastAuth(t, tk, "tracked", "%", "secret"))
	require.Error(t, fastAuthAs(t, tk, "tracked", "%", "secret", fastAuthNonce))
}

// TestCachingSha2FastAuthPrune checks that privilege reloads drop the digests that can
// no longer be used, and only those.
func TestCachingSha2FastAuthPrune(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	handle := domain.GetDomain(tk.Session()).PrivilegeHandle()
	requireCached := func(user string, wantEntries, wantAccounts int) {
		t.Helper()
		entries, accounts := handle.CachingSha2FastAuthEntryCount(user, "%")
		require.Equal(t, wantEntries, entries, "digests of %s", user)
		require.Equal(t, wantAccounts, accounts, "accounts")
	}

	tk.MustExec("CREATE USER prune1 IDENTIFIED WITH caching_sha2_password BY 'p1'")
	tk.MustExec("CREATE USER prune2 IDENTIFIED WITH caching_sha2_password BY 'p2'")
	require.NoError(t, fullAuthAs(t, tk, "prune1", "%", "p1"))
	require.NoError(t, fullAuthAs(t, tk, "prune2", "%", "p2"))
	requireCached("prune1", 1, 2)
	requireCached("prune2", 1, 2)

	// A replaced password leaves nothing behind and other accounts are untouched.
	tk.MustExec("ALTER USER prune1 IDENTIFIED BY 'p1a'")
	requireCached("prune1", 0, 1)
	requireCached("prune2", 1, 1)

	// DISCARD OLD PASSWORD drops only the secondary digest.
	require.NoError(t, fullAuthAs(t, tk, "prune1", "%", "p1a"))
	tk.MustExec("ALTER USER prune1 IDENTIFIED BY 'p1b' RETAIN CURRENT PASSWORD")
	require.NoError(t, fullAuthAs(t, tk, "prune1", "%", "p1b"))
	requireCached("prune1", 2, 2)
	tk.MustExec("ALTER USER prune1 DISCARD OLD PASSWORD")
	requireCached("prune1", 1, 2)
	require.True(t, canFastAuth(t, tk, "prune1", "%", "p1b"))

	// Reloads that leave the credentials alone keep the digests.
	tk.MustExec("GRANT SELECT ON *.* TO prune1")
	tk.MustExec("FLUSH PRIVILEGES")
	require.NoError(t, handle.UpdateAll())
	requireCached("prune1", 1, 2)
	requireCached("prune2", 1, 2)

	tk.MustExec("ALTER USER prune1 IDENTIFIED WITH mysql_native_password BY 'p1c'")
	requireCached("prune1", 0, 1)

	tk.MustExec("RENAME USER prune2 TO prune3")
	requireCached("prune2", 0, 0)
	require.NoError(t, fullAuthAs(t, tk, "prune3", "%", "p2"))
	tk.MustExec("DROP USER prune3")
	requireCached("prune3", 0, 0)

	// A full reload also notices an account that was removed without a notification.
	tk.MustExec("CREATE USER prune4 IDENTIFIED WITH caching_sha2_password BY 'p4'")
	require.NoError(t, fullAuthAs(t, tk, "prune4", "%", "p4"))
	tk.MustExec("DELETE FROM mysql.user WHERE user = 'prune4'")
	requireCached("prune4", 1, 1)
	require.NoError(t, handle.UpdateAll())
	requireCached("prune4", 0, 0)
}

// TestCachingSha2FastAuthSecondaryLog checks that a fast authentication with the retained
// password is reported like a full one.
func TestCachingSha2FastAuthSecondaryLog(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	defer privileges.SetDualPasswordFallbackLoggerForTest(zap.New(core))()
	const msg = "authenticated using retained (secondary) password"

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("CREATE USER dplog IDENTIFIED WITH caching_sha2_password BY 'old'")
	tk.MustExec("ALTER USER dplog IDENTIFIED BY 'new' RETAIN CURRENT PASSWORD")

	require.NoError(t, fullAuthAs(t, tk, "dplog", "%", "old"))
	require.Equal(t, 1, logs.FilterMessage(msg).Len())
	require.NoError(t, fastAuthAs(t, tk, "dplog", "%", "old", fastAuthNonce))
	require.Equal(t, 2, logs.FilterMessage(msg).Len())

	require.NoError(t, fullAuthAs(t, tk, "dplog", "%", "new"))
	require.NoError(t, fastAuthAs(t, tk, "dplog", "%", "new", fastAuthNonce))
	require.Equal(t, 2, logs.FilterMessage(msg).Len())
}
