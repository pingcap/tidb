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
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/stretchr/testify/require"
)

func usePasswordStore(t *testing.T) {
	useSoftwareConfig(t, true)
	SetStore(newMemStore())
	resetKeyringForTest()
	t.Cleanup(resetKeyringForTest)
}

func TestNewAuthPasswordUniqueSalts(t *testing.T) {
	usePasswordStore(t)
	ctx := t.Context()

	first, err := NewAuthPassword(ctx, "same password")
	require.NoError(t, err)
	second, err := NewAuthPassword(ctx, "same password")
	require.NoError(t, err)
	// Per-account salts must keep digests unique for equal passwords.
	require.NotEqual(t, first, second)

	for _, stored := range []string{first, second} {
		ok, err := CheckAuthPassword(ctx, stored, "same password")
		require.NoError(t, err)
		require.True(t, ok)
	}
}

func TestCheckAuthPasswordStoredKeyVersion(t *testing.T) {
	usePasswordStore(t)
	ctx := t.Context()

	stored, err := NewAuthPassword(ctx, "s3cret")
	require.NoError(t, err)

	// Tamper with the stored key version: the digest stays authoritative,
	// so the correct password still verifies and a wrong one is a plain
	// mismatch without any error.
	version, salt, digest, err := auth.ParseHMACSM3Password(stored)
	require.NoError(t, err)
	bumped, err := auth.EncodeHMACSM3Password(version+1000, salt, digest)
	require.NoError(t, err)

	ok, err := CheckAuthPassword(ctx, bumped, "s3cret")
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = CheckAuthPassword(ctx, bumped, "wrong password")
	require.NoError(t, err)
	require.False(t, ok)
}
