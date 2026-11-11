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
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	"github.com/stretchr/testify/require"
)

// hardwareTestKeyIndex is the device key index used by hardware tests. It is
// separate from the production default so tests never touch real keys.
const hardwareTestKeyIndex uint32 = 6143

// hardwareTestEnv is the single environment variable that gates all crypto
// card tests. TIDB_TEST_SM_CRYPTO=1 runs them with a random seed; setting it
// to another positive integer reruns with that seed to reproduce a failure.
const hardwareTestEnv = "TIDB_TEST_SM_CRYPTO"

// hardwareTestSeed reports the seed for randomized test keys, skipping the
// test when the crypto card tests are not enabled. The seed is logged so a
// failing run can be reproduced with TIDB_TEST_SM_CRYPTO=<seed>.
func hardwareTestSeed(t *testing.T) int64 {
	t.Helper()
	raw := os.Getenv(hardwareTestEnv)
	if raw == "" {
		t.Skipf("set %s=1 to run against a crypto card", hardwareTestEnv)
	}
	seed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || seed <= 0 {
		t.Fatalf("%s must be 1 or a positive seed, got %q", hardwareTestEnv, raw)
	}
	if seed == 1 {
		seed = time.Now().UnixNano()
		t.Logf("crypto card test seed: %d (reproduce with %s=%d)", seed, hardwareTestEnv, seed)
	} else {
		t.Logf("crypto card test seed: %d (fixed)", seed)
	}
	return seed
}

// hardwareTestKey derives randomized key material of size bytes from the seed
// and label, so each run uses fresh keys but a logged seed reproduces the
// exact keys.
func hardwareTestKey(seed int64, label string, size int) []byte {
	key := make([]byte, 0, size)
	for counter := 0; len(key) < size; counter++ {
		block, err := softwareHMACSM3(
			[]byte(fmt.Sprintf("pkdb-smcrypto-hardware-test-%s-%d-%d", label, seed, counter)),
			[]byte{byte(counter)},
		)
		if err != nil {
			panic(err)
		}
		key = append(key, block...)
	}
	return key[:size]
}

// TestHMACSM3HardwareConcurrent runs against a real crypto card and is skipped
// unless TIDB_TEST_SM_CRYPTO is set. The vendor libraries must be on the
// default loader path.
func TestHMACSM3HardwareConcurrent(t *testing.T) {
	seed := hardwareTestSeed(t)

	keyIndex := hardwareTestKeyIndex
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto = config.SMCrypto{
		Enabled: true,
		Backend: config.SMCryptoBackendFisecCryptoCard,
		FisecCryptoCard: config.SMCryptoFisecCryptoCard{
			HMACSM3KeyIndex: keyIndex,
		},
		Keyring: config.SMCryptoKeyring{AutoCreate: true},
	}
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()

	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		t.Fatal(err)
	}
	device, err := openHardwareDevice()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, sdfapi.FMCPCDeleteKey(device, uint(keyIndex)))
	}()

	// Import random keys so the card result can be checked against software.
	for _, size := range []int{16, 32} {
		key := hardwareTestKey(seed, fmt.Sprintf("compare-%d", size), size)
		require.NoError(t, sdfapi.FMCPCImportKey(device, uint(keyIndex), key))
		data := []byte(fmt.Sprintf("hmac-sm3-key-%d", size))
		want, err := softwareHMACSM3(key, data)
		require.NoError(t, err)
		got, err := hardwareHMACSM3(keyIndex, data)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	key := hardwareTestKey(seed, "concurrent", 32)
	require.NoError(t, sdfapi.FMCPCImportKey(device, uint(keyIndex), key))

	const workers = 16
	const rounds = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for round := 0; round < rounds; round++ {
				data := []byte(fmt.Sprintf("hmac-sm3-concurrent-%d-%d", worker, round))
				want, err := softwareHMACSM3(key, data)
				if err != nil {
					errs <- fmt.Errorf("worker %d round %d: software HMAC-SM3: %w", worker, round, err)
					return
				}
				got, version, err := HMACSM3Managed(context.Background(), data)
				if err != nil {
					errs <- fmt.Errorf("worker %d round %d: %w", worker, round, err)
					return
				}
				if version != keyIndex {
					errs <- fmt.Errorf("worker %d round %d: version %d, want %d", worker, round, version, keyIndex)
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

// TestHMACSM3HardwareAutoCreate checks the auto-create and explicit init paths
// on a real card. It uses a different index from the previous test.
func TestHMACSM3HardwareAutoCreate(t *testing.T) {
	hardwareTestSeed(t)

	keyIndex := hardwareTestKeyIndex - 1
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto = config.SMCrypto{
		Enabled: true,
		Backend: config.SMCryptoBackendFisecCryptoCard,
		FisecCryptoCard: config.SMCryptoFisecCryptoCard{
			HMACSM3KeyIndex: keyIndex,
		},
		Keyring: config.SMCryptoKeyring{AutoCreate: false},
	}
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()

	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		t.Fatal(err)
	}
	device, err := openHardwareDevice()
	require.NoError(t, err)
	_ = sdfapi.FMCPCDeleteKey(device, uint(keyIndex))
	defer func() {
		require.NoError(t, sdfapi.FMCPCDeleteKey(device, uint(keyIndex)))
	}()

	// Auto creation is disabled and the index is empty.
	_, _, err = HMACSM3Managed(context.Background(), []byte("data"))
	require.ErrorIs(t, err, ErrKeyNotInitialized)

	// Explicit initialization does not depend on the auto-create setting.
	version, err := InitializeHardwareKey()
	require.NoError(t, err)
	require.Equal(t, keyIndex, version)
	first, version, err := HMACSM3Managed(context.Background(), []byte("data"))
	require.NoError(t, err)
	require.Equal(t, keyIndex, version)
	second, _, err := HMACSM3Managed(context.Background(), []byte("data"))
	require.NoError(t, err)
	require.Equal(t, first, second)
}
