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

package util

import (
	"crypto/rsa"
	"crypto/tls"
	"math/big"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestTLSKeyStrengthPolicy(t *testing.T) {
	defer config.RestoreFunc()()
	for _, enabled := range []bool{false, true} {
		config.UpdateGlobal(func(cfg *config.Config) { cfg.Security.DisableInsecureAlgorithms = enabled })
		for _, bits := range []int{1024, 2048, 4096} {
			key := &rsa.PrivateKey{PublicKey: rsa.PublicKey{N: new(big.Int).Lsh(big.NewInt(1), uint(bits-1)), E: 65537}}
			err := checkTLSKeyStrength(tls.Certificate{PrivateKey: key})
			if enabled && bits < 2048 {
				require.ErrorContains(t, err, "at least 2048 bits")
			} else {
				require.NoError(t, err)
			}
		}
	}
}
