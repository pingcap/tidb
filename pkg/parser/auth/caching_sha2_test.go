// Copyright 2021 PingCAP, Inc.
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
	"encoding/hex"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

var foobarPwdSHA2Hash, _ = hex.DecodeString("24412430303524031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537")

func TestCheckShaPasswordGood(t *testing.T) {
	pwd := "foobar"
	r, err := CheckHashingPassword(foobarPwdSHA2Hash, pwd, mysql.AuthCachingSha2Password)
	require.NoError(t, err)
	require.True(t, r)
}

func TestCheckShaPasswordBad(t *testing.T) {
	pwd := "not_foobar"
	pwhash, _ := hex.DecodeString("24412430303524031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537")
	r, err := CheckHashingPassword(pwhash, pwd, mysql.AuthCachingSha2Password)
	require.NoError(t, err)
	require.False(t, r)
}

func TestCheckShaPasswordShort(t *testing.T) {
	pwd := "not_foobar"
	pwhash, _ := hex.DecodeString("aaaaaaaa")
	_, err := CheckHashingPassword(pwhash, pwd, mysql.AuthCachingSha2Password)
	require.Error(t, err)
}

func TestCheckShaPasswordDigestTypeIncompatible(t *testing.T) {
	pwd := "not_foobar"
	pwhash, _ := hex.DecodeString("24422430303524031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537")
	_, err := CheckHashingPassword(pwhash, pwd, mysql.AuthCachingSha2Password)
	require.Error(t, err)
}

func TestCheckShaPasswordIterationsInvalid(t *testing.T) {
	pwd := "not_foobar"
	pwhash, _ := hex.DecodeString("24412430304724031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537")
	_, err := CheckHashingPassword(pwhash, pwd, mysql.AuthCachingSha2Password)
	require.Error(t, err)
}

// The output from NewHashPassword is not stable as the hash is based on the generated salt.
// This is why CheckHashingPassword is used here.
func TestNewSha2Password(t *testing.T) {
	pwd := "testpwd"
	pwhash := NewHashPassword(pwd, mysql.AuthCachingSha2Password)
	r, err := CheckHashingPassword([]byte(pwhash), pwd, mysql.AuthCachingSha2Password)
	require.NoError(t, err)
	require.True(t, r)

	for r := range pwhash {
		require.Less(t, pwhash[r], uint8(128))
		require.NotEqual(t, pwhash[r], 0)  // NUL
		require.NotEqual(t, pwhash[r], 36) // '$'
	}
}

func BenchmarkShaPassword(b *testing.B) {
	for i := 0; i < b.N; i++ {
		m, err := CheckHashingPassword(foobarPwdSHA2Hash, "foobar", mysql.AuthCachingSha2Password)
		require.Nil(b, err)
		require.True(b, m)
	}
}

// TestCachingSha2FastAuthMySQLVectors uses the vectors from MySQL's unittest/gunit/sha2_password-t.cc
// (GenerateScramble, ValidateScramble and Caching_sha2_password_generate_fast_digest).
func TestCachingSha2FastAuthMySQLVectors(t *testing.T) {
	nonce := []byte("eF!@34gH%^78")
	scramble := []byte{
		0x6a, 0x45, 0x37, 0x96, 0x6b, 0x29, 0x63, 0x59, 0x24, 0x8d, 0x64,
		0x86, 0x0a, 0xd6, 0xcc, 0x2a, 0x06, 0x47, 0x8c, 0x26, 0xea, 0xaa,
		0x3b, 0x02, 0x69, 0x4c, 0x85, 0x02, 0xf5, 0x5b, 0xc8, 0xdc}
	require.Equal(t, scramble, CachingSha2Scramble("Ab12#$Cd56&*", nonce))
	require.True(t, CheckCachingSha2FastAuth(CachingSha2FastAuthDigest("Ab12#$Cd56&*"), nonce, scramble))

	digest := CachingSha2FastAuthDigest("HahaH0hO1234#$@#%")
	require.Equal(t, []byte{
		0x00, 0x3c, 0x20, 0x68, 0xb3, 0x6b, 0xc9, 0xb7, 0x18, 0x75, 0xb3,
		0x38, 0x7d, 0x2f, 0x86, 0xf9, 0xe3, 0x3a, 0xb3, 0x83, 0x11, 0x6b,
		0xd9, 0x57, 0xf1, 0x73, 0x46, 0x9b, 0x1f, 0x38, 0xf2, 0xdf}, digest[:])
	digest = CachingSha2FastAuthDigest(";bCdEF34^i9&*\":({\\56\"")
	require.Equal(t, []byte{
		0x36, 0x87, 0x98, 0x1f, 0xd5, 0x1f, 0xcb, 0x29, 0x66, 0x12, 0x71,
		0x51, 0x2c, 0x84, 0xc5, 0x7e, 0x9f, 0xca, 0x6a, 0xf1, 0xb9, 0x4d,
		0x33, 0x74, 0x8e, 0x38, 0xfe, 0x83, 0x8c, 0x45, 0x2c, 0x51}, digest[:])
}

func TestCachingSha2FastAuth(t *testing.T) {
	// Nonce and scramble captured from libmysqlclient for the password "abc".
	nonce, err := hex.DecodeString("6d642b676464321c561d476e094c316d05180b16")
	require.NoError(t, err)
	scramble, err := hex.DecodeString("3455aae998ae2959d7170229375c9626735bf545d2a828a7d45f94f9b2cf19f4")
	require.NoError(t, err)

	require.Equal(t, scramble, CachingSha2Scramble("abc", nonce))

	digest := CachingSha2FastAuthDigest("abc")
	require.True(t, CheckCachingSha2FastAuth(digest, nonce, scramble))

	require.False(t, CheckCachingSha2FastAuth(CachingSha2FastAuthDigest("abd"), nonce, scramble))
	otherNonce := append([]byte{}, nonce...)
	otherNonce[0] ^= 0xff
	require.False(t, CheckCachingSha2FastAuth(digest, otherNonce, scramble))
	tampered := append([]byte{}, scramble...)
	tampered[5] ^= 0x01
	require.False(t, CheckCachingSha2FastAuth(digest, nonce, tampered))
	require.False(t, CheckCachingSha2FastAuth(digest, nonce, scramble[:31]))
	require.False(t, CheckCachingSha2FastAuth(digest, nonce, nil))

	nonce2 := []byte("01234567890123456789")
	pwd := "a much longer password with spaces and ünïcödé"
	require.True(t, CheckCachingSha2FastAuth(CachingSha2FastAuthDigest(pwd), nonce2, CachingSha2Scramble(pwd, nonce2)))
	require.False(t, CheckCachingSha2FastAuth(CachingSha2FastAuthDigest(pwd), nonce, CachingSha2Scramble(pwd, nonce2)))
}
