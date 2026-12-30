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

package privileges

import (
	"crypto/sha256"
	"slices"
	"sync"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// cachingSha2FastAuthCache holds the per-instance SHA256(SHA256(password)) digests used by
// caching_sha2_password fast authentication, like the cache in MySQL.
//
// MySQL removes an entry when the account's credentials change and empties the cache on
// FLUSH PRIVILEGES. TiDB reloads privileges periodically and on notifications from other
// instances, so each entry instead records the authentication_string it was derived from
// and is only used while that hash is still one of the account's current passwords.
// Two cases therefore keep working here but need a new full authentication in MySQL:
// a login after FLUSH PRIVILEGES, and a login with the password kept by
// RETAIN CURRENT PASSWORD.
type cachingSha2FastAuthCache struct {
	mu      sync.RWMutex
	entries map[cachingSha2FastAuthKey][]cachingSha2FastAuthEntry
}

// cachingSha2FastAuthKey is the user and host of the matched mysql.user record.
type cachingSha2FastAuthKey struct {
	user string
	host string
}

type cachingSha2FastAuthEntry struct {
	storedHash string
	digest     [sha256.Size]byte
}

// maxCachingSha2FastAuthEntries is the primary password plus the secondary retained by RETAIN CURRENT PASSWORD.
const maxCachingSha2FastAuthEntries = 2

func newCachingSha2FastAuthCache() *cachingSha2FastAuthCache {
	return &cachingSha2FastAuthCache{entries: make(map[cachingSha2FastAuthKey][]cachingSha2FastAuthEntry)}
}

// cachingSha2FastAuthEnabled reports whether fast authentication is used for the account.
// It is not used with failed-login tracking. The reply to the scramble tells a client
// whether its password is right before a failed login is counted, and a client that
// keeps the connection open after fastAuthFail is not counted at all, so any number of
// passwords could be tried against an account with FAILED_LOGIN_ATTEMPTS.
func cachingSha2FastAuthEnabled(record *UserRecord) bool {
	return record.AuthPlugin == mysql.AuthCachingSha2Password &&
		(record.FailedLoginAttempts == 0 || record.PasswordLockTimeDays == 0)
}

// cachingSha2CurrentHashes returns the primary hash followed by the secondary one.
func cachingSha2CurrentHashes(record *UserRecord) []string {
	hashes := make([]string, 0, maxCachingSha2FastAuthEntries)
	if record.AuthenticationString != "" {
		hashes = append(hashes, record.AuthenticationString)
	}
	if record.AdditionalAuthString != "" {
		hashes = append(hashes, record.AdditionalAuthString)
	}
	return hashes
}

// verify reports whether scramble matches a cached digest that is still valid for record,
// and returns the stored hash of that digest. The primary password is checked first.
func (c *cachingSha2FastAuthCache) verify(authUser, authHost string, record *UserRecord, nonce, scramble []byte) (hash string, ok bool) {
	c.mu.RLock()
	entries := c.entries[cachingSha2FastAuthKey{user: authUser, host: authHost}]
	c.mu.RUnlock()

	for _, current := range cachingSha2CurrentHashes(record) {
		for _, entry := range entries {
			if entry.storedHash == current && auth.CheckCachingSha2FastAuth(entry.digest, nonce, scramble) {
				return current, true
			}
		}
	}
	return "", false
}

// store caches the digest of password, which has been verified against storedHash.
// Entries of other hashes are left to prune: the caller's record can be older than the
// one another login stored its digest for.
func (c *cachingSha2FastAuthCache) store(authUser, authHost, storedHash, password string) {
	key := cachingSha2FastAuthKey{user: authUser, host: authHost}
	entry := cachingSha2FastAuthEntry{storedHash: storedHash, digest: auth.CachingSha2FastAuthDigest(password)}

	c.mu.Lock()
	defer c.mu.Unlock()
	// verify reads the slice without the lock, so build a new one instead of updating in place.
	entries := slices.DeleteFunc(slices.Clone(c.entries[key]), func(e cachingSha2FastAuthEntry) bool {
		return e.storedHash == storedHash
	})
	c.entries[key] = append(entries, entry)
}

// prune drops the entries that are no longer valid in the privilege data, so that dropped
// or renamed accounts and replaced passwords do not accumulate. users limits the scan to
// the accounts of the user names that were just reloaded; nil scans every entry.
// getPriv is called with the cache locked. Privilege data read before that could be older
// than the data a login that stored its digest in between was checked against.
func (c *cachingSha2FastAuthCache) prune(getPriv func() *MySQLPrivilege, users map[string]struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	priv := getPriv()
	for key, entries := range c.entries {
		if users != nil {
			if _, ok := users[key.user]; !ok {
				continue
			}
		}
		record := priv.connectionVerification(key.user, key.host)
		if record == nil || !cachingSha2FastAuthEnabled(record) {
			delete(c.entries, key)
			continue
		}
		current := cachingSha2CurrentHashes(record)
		kept := slices.DeleteFunc(slices.Clone(entries), func(entry cachingSha2FastAuthEntry) bool {
			return !slices.Contains(current, entry.storedHash)
		})
		switch {
		case len(kept) == 0:
			delete(c.entries, key)
		case len(kept) != len(entries):
			c.entries[key] = kept
		}
	}
}
