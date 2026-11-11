//go:build linux && arm64 && cgo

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

package smcrypto

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestHMACSM3HardwareConcurrent runs against a real crypto card and is skipped
// unless TIDB_TEST_SM_CRYPTO=1. Set TIDB_TEST_SM_CRYPTO_SDF_LIB and
// TIDB_TEST_SM_CRYPTO_CPC_LIB when the vendor libraries are not on the default
// loader path.
func TestHMACSM3HardwareConcurrent(t *testing.T) {
	if os.Getenv("TIDB_TEST_SM_CRYPTO") != "1" {
		t.Skip("set TIDB_TEST_SM_CRYPTO=1 to run against a crypto card")
	}

	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto = config.SMCrypto{
		Enabled: true,
		Backend: config.SMCryptoBackendFisecCryptoCard,
		FisecCryptoCard: config.SMCryptoFisecCryptoCard{
			SDFLibraryPath: os.Getenv("TIDB_TEST_SM_CRYPTO_SDF_LIB"),
			CPCLibraryPath: os.Getenv("TIDB_TEST_SM_CRYPTO_CPC_LIB"),
		},
	}
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()

	keys := make([][]byte, 3)
	keys[0] = bytes.Repeat([]byte{0x0b}, 16)
	keys[1] = make([]byte, 64)
	keys[2] = make([]byte, 65)
	for i := range keys[1] {
		keys[1][i] = byte(i)
	}
	for i := range keys[2] {
		keys[2][i] = byte(i)
	}

	const workers = 16
	const rounds = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for round := 0; round < rounds; round++ {
				key := keys[(worker+round)%len(keys)]
				data := []byte(fmt.Sprintf("hmac-sm3-concurrent-%d-%d", worker, round))
				want, err := softwareHMACSM3(key, data)
				if err != nil {
					errs <- fmt.Errorf("worker %d round %d: software HMAC-SM3: %w", worker, round, err)
					return
				}
				got, err := hmacSM3WithKey(key, data)
				if err != nil {
					errs <- fmt.Errorf("worker %d round %d: %w", worker, round, err)
					return
				}
				if !bytes.Equal(got, want) {
					errs <- fmt.Errorf("worker %d round %d: hardware digest does not match software", worker, round)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}
