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

package sdfapi

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadLibrariesAndCallVendorAPIs(t *testing.T) {
	// A subprocess keeps this process-lifetime cache isolated from other tests
	// and from repeated test runs in the same process.
	if os.Getenv("PKDB_CRYPTO_LOADER_TEST_CHILD") != "1" {
		executable, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.Command(executable, "-test.run=^TestLoadLibrariesAndCallVendorAPIs$", "-test.v")
		cmd.Env = append(os.Environ(), "PKDB_CRYPTO_LOADER_TEST_CHILD=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		return
	}
	dir := t.TempDir()
	compileMock := func(name string, flags ...string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		args := []string{"-shared", "-fPIC"}
		args = append(args, "-I.", "-Iinclude", "testdata/pkdb_mock_crypto.c", "-o", path)
		args = append(args, flags...)
		output, err := exec.Command("cc", args...).CombinedOutput()
		require.NoError(t, err, string(output))
		return path
	}
	cpc := compileMock("libcpc.so")
	brokenSDF := compileMock("libbroken-sdf.so", "-DPKDB_OMIT_HASH_FINAL")
	sdf := compileMock("libsdf.so")

	// A failed attempt must not poison the loader or publish a partial API.
	require.ErrorContains(t, LoadLibraries(sdf, filepath.Join(dir, "missing.so")), "CPC library")
	require.ErrorContains(t, LoadLibraries(filepath.Join(dir, "missing.so"), cpc), "SDF library")
	require.ErrorContains(t, LoadLibraries(brokenSDF, cpc), "SDF_HashFinal")
	require.NoError(t, LoadLibraries(sdf, cpc))

	// Repeated concurrent callers reuse the same handles.
	var wg sync.WaitGroup
	errors := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errors <- LoadLibraries(sdf, cpc)
		}()
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	require.ErrorContains(t, LoadLibraries("different.so", cpc), "restart")

	device, err := OpenSDFDev()
	require.NoError(t, err)
	session, err := OpenSDFSession(device)
	require.NoError(t, err)
	random, err := SDFRandom(session, 16)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x5a}, 16), []byte(random))
	require.NoError(t, CloseSDFSession(session))
	require.NoError(t, CloseSDFDev(device))
	cpcDevice, err := OpenCpCDev()
	require.NoError(t, err)
	// The mock FM_CPC_Decrypt copies its input to the output and reports the
	// copied length, so the "plaintext" here equals the "ciphertext" on purpose.
	// This asserts that the result is taken from the returned length rather than
	// being cut off at an embedded NUL byte; it is not a test of SM4 itself.
	binary := string([]byte{0, 1, 0, 2, 3, 0, 4, 5, 6, 7, 8, 9, 0, 10, 11, 0})
	plain, err := FMCPCDecrypt(cpcDevice, FM_USE_IMPORT_KEY, FM_ALG_SM4, FM_ALGMODE_ECB, binary, make([]byte, 16), "")
	require.NoError(t, err)
	require.Equal(t, binary, plain)

	// HMAC-SM3 reads the key from the device index and never from the host.
	const keyIndex = 42
	// Delete first so a stale key left in the environment cannot make the
	// not-exist assertion below fail.
	require.NoError(t, FMCPCDeleteKey(cpcDevice, keyIndex))
	_, err = FMCPCHMACSM3WithKeyIndex(cpcDevice, keyIndex, []byte("data"))
	require.True(t, IsKeyNotExist(err))
	require.NoError(t, FMCPCImportKey(cpcDevice, keyIndex, []byte("key")))
	digest, err := FMCPCHMACSM3WithKeyIndex(cpcDevice, keyIndex, []byte("data"))
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x5a}, 32), digest)

	require.NoError(t, FMCPCDeleteKey(cpcDevice, keyIndex))
	_, err = FMCPCHMACSM3WithKeyIndex(cpcDevice, keyIndex, nil)
	require.True(t, IsKeyNotExist(err))
	require.NoError(t, FMCPCGenerateKey(cpcDevice, keyIndex, 32))
	_, err = FMCPCHMACSM3WithKeyIndex(cpcDevice, keyIndex, nil)
	require.NoError(t, err)
	require.NoError(t, FMCPCDeleteKey(cpcDevice, keyIndex))
	require.NoError(t, CloseCpCDev(cpcDevice))
}
