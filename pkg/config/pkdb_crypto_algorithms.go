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

	"github.com/pingcap/tidb/pkg/util/logutil"
)

// MinRSAKeySize is the smallest RSA key size allowed by the secure policy.
const MinRSAKeySize = 2048

// ValidCryptoAlgorithms validates the security switch.
func (s *Security) ValidCryptoAlgorithms() error {
	if s.DisableInsecureAlgorithms && s.RSAKeySize < MinRSAKeySize {
		return fmt.Errorf(
			"security.rsa-key-size must be at least %d when security.disable-insecure-algorithms is enabled", MinRSAKeySize)
	}
	return nil
}

// InsecureAlgorithmsDisabled reports whether insecure algorithms are disabled by
// the global configuration. It is safe to call before the global configuration
// has been initialized, in which case it reports false.
func InsecureAlgorithmsDisabled() bool {
	cfg := GetGlobalConfig()
	if cfg == nil {
		logutil.BgLogger().Warn("global configuration is unavailable while checking insecure algorithm policy")
		return false
	}
	return cfg.Security.DisableInsecureAlgorithms
}
