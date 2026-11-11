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

package encryptionselfcheck

import (
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/stretchr/testify/require"
)

func TestHardwareKAT(t *testing.T) {
	if os.Getenv("PKDB_CRYPTO_LOADER_TEST_CHILD") != "1" {
		t.Skip("requires an explicitly authorized hardware device")
	}
	require.NoError(t, sdfapi.LoadLibraries(os.Getenv("PKDB_CRYPTO_KAT_SDF"), os.Getenv("PKDB_CRYPTO_KAT_CPC")))
	require.NoError(t, runKAT())
	original := sm2KAT[0][2]
	sm2KAT[0][2] = "004E1122856F92586BE2B9CE79CFA18BB8952F47CB9B875C6D14FE7E9D0C8C1E"
	err := runKAT()
	sm2KAT[0][2] = original
	require.Error(t, err, "card accepted mismatched SM2 e")
	require.NoError(t, runKAT(), "retry after mismatch")
}

func TestKATRetryAndConcurrentSuccess(t *testing.T) {
	katState.passed = false
	t.Cleanup(func() { katState.passed = false })
	require.Error(t, cacheKAT(func() error { return errors.New("mismatch") }), "failed KAT accepted")
	var calls atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 32 {
		wg.Go(func() {
			errs <- cacheKAT(func() error { calls.Add(1); return nil })
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), calls.Load(), "successful KAT must run once")
}

func TestSoftwareKAT(t *testing.T) {
	require.NoError(t, runSoftwareKAT())

	originalSM2 := sm2KAT[0][2]
	sm2KAT[0][2] = "004E1122856F92586BE2B9CE79CFA18BB8952F47CB9B875C6D14FE7E9D0C8C1E"
	err := runSoftwareKAT()
	sm2KAT[0][2] = originalSM2
	require.Error(t, err, "software KAT accepted mismatched SM2 e")

	originalSM3 := sm3KAT[0][1]
	sm3KAT[0][1] = strings.Repeat("0", 64)
	err = runSoftwareKAT()
	sm3KAT[0][1] = originalSM3
	require.Error(t, err, "software KAT accepted mismatched SM3 digest")

	originalSM4 := sm4KAT[0][3]
	sm4KAT[0][3] = "00000000000000000000000000000000"
	err = runSoftwareKAT()
	sm4KAT[0][3] = originalSM4
	require.Error(t, err, "software KAT accepted mismatched SM4 ciphertext")

	require.NoError(t, runSoftwareKAT(), "retry after mismatch")
}
