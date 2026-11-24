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

package auth

import (
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func repeatHex(n int) string {
	return strings.Repeat("0", n)
}

func TestEncodeAndParseHMACSM3Password(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed: %d", seed)
	r := rand.New(rand.NewSource(seed))
	salt := make([]byte, HMACSM3PasswordSaltSize)
	r.Read(salt)
	digest := make([]byte, HMACSM3PasswordDigestSize)
	r.Read(digest)

	stored, err := EncodeHMACSM3Password(7, salt, digest)
	require.NoError(t, err)
	require.NotEmpty(t, stored)

	version, gotSalt, gotDigest, err := ParseHMACSM3Password(stored)
	require.NoError(t, err)
	require.Equal(t, uint32(7), version)
	require.Equal(t, salt, gotSalt)
	require.Equal(t, digest, gotDigest)
	require.True(t, ValidHMACSM3PasswordHash(stored))
}

func TestParseHMACSM3PasswordBadInputs(t *testing.T) {
	_, _, _, err := ParseHMACSM3Password("")
	require.ErrorContains(t, err, "failed to decode hmac-sm3 password hash parts")
	_, _, _, err = ParseHMACSM3Password("$A$005$abcdefgh")
	require.ErrorContains(t, err, "failed to decode hmac-sm3 password hash parts")
	// Wrong tag.
	_, _, _, err = ParseHMACSM3Password("$A2$1$00$00")
	require.ErrorContains(t, err, "digest type is incompatible with tidb_hmac_sm3_password")
	// Non-numeric key version.
	_, _, _, err = ParseHMACSM3Password("$H1$xx$00$00")
	require.ErrorContains(t, err, "failed to decode hmac-sm3 password key version")
	// Non-hex salt.
	_, _, _, err = ParseHMACSM3Password("$H1$1$zz$00")
	require.ErrorContains(t, err, "failed to decode hmac-sm3 password salt")
	// Salt too short.
	_, _, _, err = ParseHMACSM3Password("$H1$1$abcd$" + repeatHex(64))
	require.ErrorContains(t, err, "hmac-sm3 password salt has wrong length")
	// A well-known plain SM3 hash must not parse.
	_, _, _, err = ParseHMACSM3Password(string(foobarPwdSM3Hash))
	require.ErrorContains(t, err, "failed to decode hmac-sm3 password hash parts")
	require.False(t, ValidHMACSM3PasswordHash(""))
}

func TestEncodeHMACSM3PasswordBadSizes(t *testing.T) {
	_, err := EncodeHMACSM3Password(1, make([]byte, 8), make([]byte, HMACSM3PasswordDigestSize))
	require.ErrorContains(t, err, "hmac-sm3 password salt must be 16 bytes, got 8")
	_, err = EncodeHMACSM3Password(1, make([]byte, HMACSM3PasswordSaltSize), make([]byte, 8))
	require.ErrorContains(t, err, "hmac-sm3 password digest must be 32 bytes, got 8")
}
