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

// verify returns the stored hash whose cached digest matches scramble, or "" if no digest
// that is still valid for record matches. The primary password is checked first.
func (c *cachingSha2FastAuthCache) verify(authUser, authHost string, record *UserRecord, nonce, scramble []byte) string {
	if c == nil || record == nil || len(scramble) != sha256.Size {
		return ""
	}

	c.mu.RLock()
	entries := c.entries[cachingSha2FastAuthKey{user: authUser, host: authHost}]
	c.mu.RUnlock()

	for _, hash := range cachingSha2CurrentHashes(record) {
		for _, entry := range entries {
			if entry.storedHash == hash && auth.CheckCachingSha2FastAuth(entry.digest, nonce, scramble) {
				return hash
			}
		}
	}
	return ""
}

// store caches the digest of password, which has been verified against storedHash,
// and drops entries that are no longer valid for record.
func (c *cachingSha2FastAuthCache) store(authUser, authHost string, record *UserRecord, storedHash, password string) {
	if c == nil || record == nil || storedHash == "" {
		return
	}
	current := cachingSha2CurrentHashes(record)
	if !slices.Contains(current, storedHash) {
		return
	}
	key := cachingSha2FastAuthKey{user: authUser, host: authHost}
	digest := auth.CachingSha2FastAuthDigest(password)

	c.mu.Lock()
	defer c.mu.Unlock()
	kept := make([]cachingSha2FastAuthEntry, 0, maxCachingSha2FastAuthEntries)
	for _, entry := range c.entries[key] {
		if entry.storedHash != storedHash && slices.Contains(current, entry.storedHash) {
			kept = append(kept, entry)
		}
	}
	kept = append(kept, cachingSha2FastAuthEntry{storedHash: storedHash, digest: digest})
	c.entries[key] = kept
}

// prune drops the entries that are no longer valid in priv, so that dropped or renamed
// accounts and replaced passwords do not accumulate. users limits the check to the
// accounts of these user names, which must be the ones priv was just reloaded for:
// an account of a user that is not loaded is indistinguishable from a dropped one.
// A nil users checks every entry and requires priv to hold all users.
func (c *cachingSha2FastAuthCache) prune(priv *MySQLPrivilege, users map[string]struct{}) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, entries := range c.entries {
		if users != nil {
			if _, ok := users[key.user]; !ok {
				continue
			}
		}
		record := priv.connectionVerification(key.user, key.host)
		if record == nil || record.AuthPlugin != mysql.AuthCachingSha2Password {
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
