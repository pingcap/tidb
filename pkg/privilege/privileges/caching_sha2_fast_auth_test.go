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
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// The tests in this file mirror the fast authentication coverage of MySQL 8.0:
// unittest/gunit/sha2_password-t.cc (Caching_sha2_password_authenticate_fast_authenticate,
// Caching_sha2_password_authenticate_sanity) and
// mysql-test/suite/auth_sec/include/plugin_auth_caching_sha2_password_tests{,_qa}.inc and
// multiple_passwords.inc. Scenario map:
//
//	full auth primes the cache, fast auth, wrong password     TestCachingSha2FastAuth
//	SET PASSWORD / ALTER USER password change                 TestCachingSha2FastAuth
//	RENAME USER, DROP USER                                    TestCachingSha2FastAuth
//	PASSWORD EXPIRE                                           TestCachingSha2FastAuth
//	non-credential ALTER USER / GRANT / failed DDL keep cache TestCachingSha2FastAuthCacheKept
//	users of other plugins are never checked against cache   TestCachingSha2FastAuthOtherPlugins
//	RETAIN CURRENT PASSWORD / DISCARD OLD PASSWORD            TestCachingSha2FastAuthDualPassword
//
// Not applicable to TiDB: RSA key exchange, caching_sha2_password_* system variables,
// FLUSH PRIVILEGES clearing the cache (entries are bound to the stored hash instead).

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

	// The cache is keyed by user@host, so a renamed account starts empty.
	tk.MustExec("RENAME USER sha2fast TO sha2renamed")
	require.False(t, canFastAuth(t, tk, "sha2renamed", "%", "set"))
	require.NoError(t, fullAuthAs(t, tk, "sha2renamed", "%", "set"))
	require.True(t, canFastAuth(t, tk, "sha2renamed", "%", "set"))
	// Renaming back revives the old entry: same user@host, same stored hash.
	tk.MustExec("RENAME USER sha2renamed TO sha2fast")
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
