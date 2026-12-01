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
// See the License for the specific language governing permissions and
// limitations under the License.

package smcrypto

import (
	"fmt"
	"testing"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/auth"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"github.com/stretchr/testify/require"
)

// TestAuthPasswordHardware verifies tidb_hmac_sm3_password hashes against a
// real crypto card: digests come from the device key slot, match an
// independent software HMAC over the same message, and verify through
// CheckAuthPassword. Skipped unless TIDB_TEST_SM_CRYPTO is set.
func TestAuthPasswordHardware(t *testing.T) {
	seed := hardwareTestSeed(t)

	keyIndex := hardwareTestKeyIndex
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto = config.SMCrypto{
		Backend:    config.SMCryptoBackendFisecCryptoCard,
		AutoCreate: true,
		FisecCryptoCard: config.SMCryptoFisecCryptoCard{
			HMACSM3KeyIndex: keyIndex,
		},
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

	key := hardwareTestKey(seed, "auth-password", 32)
	require.NoError(t, sdfapi.FMCPCImportKey(device, uint(keyIndex), key))

	ctx := t.Context()
	const pwd = "Ue7@11111"
	stored, err := NewAuthPassword(ctx, pwd)
	require.NoError(t, err)
	require.True(t, auth.ValidHMACSM3PasswordHash(stored))

	// The stored key version is the device key index, and the digest must
	// equal an independent software HMAC over the same domain-separated
	// message with the imported key material.
	version, salt, digest, err := auth.ParseHMACSM3Password(stored)
	require.NoError(t, err)
	require.Equal(t, keyIndex, version)
	msg := append(append([]byte(DomainAuthPassword), salt...), pwd...)
	want, err := smsoft.HMACSM3(key, msg)
	require.NoError(t, err)
	require.Equal(t, want, digest)

	ok, err := CheckAuthPassword(ctx, stored, pwd)
	require.NoError(t, err)
	require.True(t, ok)

	for _, wrong := range []string{"", "wrong password", "Ue7@1111"} {
		ok, err := CheckAuthPassword(ctx, stored, wrong)
		require.NoError(t, err)
		require.False(t, ok, fmt.Sprintf("password %q must not verify", wrong))
	}

	// A second hash has a fresh salt and both remain verifiable.
	other, err := NewAuthPassword(ctx, pwd)
	require.NoError(t, err)
	require.NotEqual(t, stored, other)
	ok, err = CheckAuthPassword(ctx, other, pwd)
	require.NoError(t, err)
	require.True(t, ok)
}
