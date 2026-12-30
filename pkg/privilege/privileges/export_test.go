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

import "go.uber.org/zap"

// SetDualPasswordFallbackLoggerForTest replaces the sampled logger of
// retained-password logins and returns a function that restores it.
func SetDualPasswordFallbackLoggerForTest(logger *zap.Logger) func() {
	old := dualPasswordFallbackLogger
	dualPasswordFallbackLogger = func() *zap.Logger { return logger }
	return func() { dualPasswordFallbackLogger = old }
}

// CachingSha2FastAuthEntryCount returns the number of digests cached for user@host
// and the number of accounts that have a cached digest.
func (h *Handle) CachingSha2FastAuthEntryCount(user, host string) (entries, accounts int) {
	c := h.cachingSha2FastAuth
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries[cachingSha2FastAuthKey{user: user, host: host}]), len(c.entries)
}
