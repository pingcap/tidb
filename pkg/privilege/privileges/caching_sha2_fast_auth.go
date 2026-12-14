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
)

// cachingSha2FastAuthCache holds the per-instance SHA256(SHA256(password)) digests used by
// caching_sha2_password fast authentication, like the cache in MySQL.
//
// The cache is not flushed on privilege reloads, which happen periodically in TiDB. Instead
// each entry records the authentication_string it was derived from and is only used while
// that hash is still one of the account's current passwords. Changing or discarding a
// password therefore invalidates its entry as soon as the privilege cache is updated.
type cachingSha2FastAuthCache struct {
	mu sync.RWMutex
	// entries is keyed by user@host of the matched mysql.user record.
	entries map[string][]cachingSha2FastAuthEntry
}

type cachingSha2FastAuthEntry struct {
	storedHash string
	digest     [sha256.Size]byte
}

// maxCachingSha2FastAuthEntries is the primary password plus the secondary retained by RETAIN CURRENT PASSWORD.
const maxCachingSha2FastAuthEntries = 2

func newCachingSha2FastAuthCache() *cachingSha2FastAuthCache {
	return &cachingSha2FastAuthCache{entries: make(map[string][]cachingSha2FastAuthEntry)}
}

func cachingSha2FastAuthKey(authUser, authHost string) string {
	return authUser + "@" + authHost
}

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

// verify checks scramble against the cached digests that are still valid for record.
func (c *cachingSha2FastAuthCache) verify(authUser, authHost string, record *UserRecord, nonce, scramble []byte) bool {
	if c == nil || record == nil || len(scramble) != sha256.Size {
		return false
	}
	current := cachingSha2CurrentHashes(record)
	if len(current) == 0 {
		return false
	}

	c.mu.RLock()
	entries := c.entries[cachingSha2FastAuthKey(authUser, authHost)]
	c.mu.RUnlock()

	for _, entry := range entries {
		if !slices.Contains(current, entry.storedHash) {
			continue
		}
		if auth.CheckCachingSha2FastAuth(entry.digest, nonce, scramble) {
			return true
		}
	}
	return false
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
	key := cachingSha2FastAuthKey(authUser, authHost)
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
