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

package variable

import (
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// blockEncryptionModeDefaultWhenECBDisabled is used for new clusters when
// AES ECB is disabled. CBC keeps AES_ENCRYPT()/AES_DECRYPT() usable.
const blockEncryptionModeDefaultWhenECBDisabled = "aes-128-cbc"

// validateBlockEncryptionMode rejects ECB modes when insecure algorithms are disabled.
func validateBlockEncryptionMode(_ *SessionVars, _, value string, _ ScopeFlag) (string, error) {
	if strings.HasSuffix(strings.ToLower(strings.TrimSpace(value)), "-ecb") &&
		config.InsecureAlgorithmsDisabled() {
		return value, fmt.Errorf(
			"block_encryption_mode %q is disabled by security.disable-insecure-algorithms", value)
	}
	return value, nil
}

// validateDefaultAuthPlugin rejects mysql_native_password when SHA-1 is disabled.
func validateDefaultAuthPlugin(_ *SessionVars, _, value string, _ ScopeFlag) (string, error) {
	if value == mysql.AuthNativePassword && config.InsecureAlgorithmsDisabled() {
		return value, fmt.Errorf(
			"default_authentication_plugin %q uses SHA-1 and is disabled by security.disable-insecure-algorithms", value)
	}
	return value, nil
}

// blockEncryptionModeInitialValue returns the initial value for
// block_encryption_mode on new clusters.
func blockEncryptionModeInitialValue(defaultValue string) string {
	if config.InsecureAlgorithmsDisabled() {
		return blockEncryptionModeDefaultWhenECBDisabled
	}
	return defaultValue
}
