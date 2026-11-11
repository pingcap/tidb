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
	crand "crypto/rand"
	"encoding/binary"
	mrand "math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// randomSeed returns a random seed for generating test data. It is logged so a
// failing case can be reproduced by rerunning with SMCRYPTO_TEST_SEED=<seed>.
func randomSeed(t *testing.T) uint64 {
	if v := os.Getenv("SMCRYPTO_TEST_SEED"); v != "" {
		seed, err := strconv.ParseUint(v, 10, 64)
		require.NoError(t, err)
		t.Logf("using seed from SMCRYPTO_TEST_SEED: %d", seed)
		return seed
	}

	var buf [8]byte
	_, err := crand.Read(buf[:])
	require.NoError(t, err)
	seed := binary.BigEndian.Uint64(buf[:])
	t.Logf("random seed: %d", seed)
	return seed
}

// seededBytes deterministically generates size random bytes from seed.
func seededBytes(seed uint64, size int) []byte {
	r := mrand.New(mrand.NewPCG(seed, seed))
	buf := make([]byte, size)
	for i := 0; i < len(buf); i += 8 {
		var u [8]byte
		binary.BigEndian.PutUint64(u[:], r.Uint64())
		copy(buf[i:], u[:])
	}
	return buf
}

func testRecord(kek, dataKey []byte) *Record {
	rec := &Record{
		Version:        initialKeyVersion,
		KEKVersion:     currentKEKVersion,
		KEKFingerprint: []byte("12345678"),
	}
	iv, ciphertext, digest, err := wrapKey(kek, dataKey, recordAAD(rec))
	if err != nil {
		panic(err)
	}
	rec.IV = iv
	rec.Ciphertext = ciphertext
	rec.Digest = digest
	return rec
}

func TestEncryptDecrypt(t *testing.T) {
	seed := randomSeed(t)
	kek := seededBytes(seed, kekSize)
	dataKey := seededBytes(seed+1, dataKeySize)
	rec := testRecord(kek, dataKey)

	got, err := unwrapKey(kek, rec)
	require.NoError(t, err)
	require.Equal(t, dataKey, got)
}

func TestDecryptRejectsTampering(t *testing.T) {
	seed := randomSeed(t)
	kek := seededBytes(seed, kekSize)
	dataKey := seededBytes(seed+1, dataKeySize)

	t.Run("ciphertext", func(t *testing.T) {
		rec := testRecord(kek, dataKey)
		rec.Ciphertext[0] ^= 0x01
		_, err := unwrapKey(kek, rec)
		require.ErrorIs(t, err, ErrDecrypt)
	})

	t.Run("digest", func(t *testing.T) {
		rec := testRecord(kek, dataKey)
		rec.Digest[0] ^= 0x01
		_, err := unwrapKey(kek, rec)
		require.ErrorIs(t, err, ErrDecrypt)
	})

	t.Run("metadata binding", func(t *testing.T) {
		rec := testRecord(kek, dataKey)
		rec.Version++
		_, err := unwrapKey(kek, rec)
		require.ErrorIs(t, err, ErrDecrypt)
	})

	t.Run("wrong kek", func(t *testing.T) {
		rec := testRecord(kek, dataKey)
		_, err := unwrapKey(seededBytes(seed+2, kekSize), rec)
		require.ErrorIs(t, err, ErrDecrypt)
	})

	t.Run("unsupported algorithm", func(t *testing.T) {
		rec := testRecord(kek, dataKey)
		rec.Version++
		_, err := unwrapKey(kek, rec)
		require.ErrorIs(t, err, ErrDecrypt)
	})
}

func TestDeriveKEKDeterministic(t *testing.T) {
	seed := randomSeed(t)
	id := seededBytes(seed, identifierSize)
	salt := seededBytes(seed+1, saltSize)

	a := deriveKEK(id, salt)
	b := deriveKEK(id, salt)
	require.Equal(t, a, b)
	require.Len(t, a, kekSize)

	otherSalt := slices.Clone(salt)
	otherSalt[0] ^= 0x01
	c := deriveKEK(id, otherSalt)
	require.NotEqual(t, a, c)
	require.NotEqual(t, deriveKEKFingerprint(id, salt), deriveKEKFingerprint(id, otherSalt))
}
