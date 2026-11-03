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

package expression

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
)

// checkInsecureCryptoAlgorithm rejects insecure cryptography when configured.
func checkInsecureCryptoAlgorithm() error {
	if config.InsecureAlgorithmsDisabled() {
		return errors.Errorf(
			"insecure cryptographic algorithms are disabled by security.disable-insecure-algorithms")
	}
	return nil
}

// secureShardHashUint64 hashes a shard key without the legacy DES construction.
func secureShardHashUint64(shardKey uint64) uint64 {
	var input [8]byte
	binary.BigEndian.PutUint64(input[:], shardKey)
	hash := sha256.Sum256(input[:])
	return binary.BigEndian.Uint64(hash[:8])
}
