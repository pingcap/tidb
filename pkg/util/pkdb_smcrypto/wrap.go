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
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"slices"

	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
)

// recordAAD encodes the Additional Authenticated Data (AAD): metadata that is
// authenticated by the digest but not encrypted. It binds the data key to its
// version and KEK so a row cannot be moved to different metadata.
func recordAAD(rec *Record) []byte {
	buf := make([]byte, 0, len(wrapAADLabel)+4+4+len(rec.KEKFingerprint))
	buf = append(buf, wrapAADLabel...)
	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], rec.Version)
	buf = append(buf, u32[:]...)
	binary.BigEndian.PutUint32(u32[:], rec.KEKVersion)
	buf = append(buf, u32[:]...)
	buf = append(buf, rec.KEKFingerprint...)
	return buf
}

// deriveSubkey derives a purpose-separated subkey from the KEK using an SM3
// KDF over the KEK and a domain label. Different labels produce independent
// subkeys, so the encryption and authentication keys never repeat.
func deriveSubkey(kek []byte, label []byte, size int) []byte {
	z := slices.Concat(kek, label)
	key := smsoft.Kdf(z, size)
	clearBytes(z)
	return key
}

// wrappingDigest computes the HMAC-SM3 digest that authenticates the
// initialization vector, ciphertext and additional authenticated data. The
// authenticationKey is derived from the KEK and is not the data key.
func wrappingDigest(authenticationKey, aad, iv, ciphertext []byte) ([]byte, error) {
	return smsoft.HMACSM3(authenticationKey, slices.Concat(aad, iv, ciphertext))
}

// wrapKey encrypts the data key with SM4-CBC and authenticates the result with
// HMAC-SM3. Both the encryption key and the authentication key are subkeys
// derived from the KEK.
func wrapKey(kek, dataKey []byte, aad []byte) (iv, ciphertext, digest []byte, err error) {
	encryptionKey := deriveSubkey(kek, []byte(encryptionKeyLabel), kekSize)
	defer clearBytes(encryptionKey)
	authenticationKey := deriveSubkey(kek, []byte(authenticationKeyLabel), digestSize)
	defer clearBytes(authenticationKey)

	block, err := smsoft.NewSM4Block(encryptionKey)
	if err != nil {
		return nil, nil, nil, err
	}
	iv = make([]byte, ivSize)
	if _, err = rand.Read(iv); err != nil {
		return nil, nil, nil, err
	}
	padded := smsoft.PKCS7Pad(dataKey, block.BlockSize())
	ciphertext = make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)
	clearBytes(padded)
	digest, err = wrappingDigest(authenticationKey, aad, iv, ciphertext)
	return iv, ciphertext, digest, err
}

// unwrapKey authenticates then decrypts a stored data key.
func unwrapKey(kek []byte, rec *Record) ([]byte, error) {
	if rec.Version != initialKeyVersion {
		return nil, fmt.Errorf("%w: unsupported key version %d", ErrDecrypt, rec.Version)
	}
	encryptionKey := deriveSubkey(kek, []byte(encryptionKeyLabel), kekSize)
	defer clearBytes(encryptionKey)
	authenticationKey := deriveSubkey(kek, []byte(authenticationKeyLabel), digestSize)
	defer clearBytes(authenticationKey)

	aad := recordAAD(rec)
	digest, err := wrappingDigest(authenticationKey, aad, rec.IV, rec.Ciphertext)
	if err != nil {
		return nil, err
	}
	if !hmac.Equal(digest, rec.Digest) {
		return nil, ErrDecrypt
	}
	block, err := smsoft.NewSM4Block(encryptionKey)
	if err != nil {
		return nil, err
	}
	if len(rec.IV) != ivSize || len(rec.Ciphertext) == 0 || len(rec.Ciphertext)%block.BlockSize() != 0 {
		return nil, ErrDecrypt
	}
	dataKey := make([]byte, len(rec.Ciphertext))
	cipher.NewCBCDecrypter(block, rec.IV).CryptBlocks(dataKey, rec.Ciphertext)
	unpadded, err := smsoft.PKCS7Unpad(dataKey, block.BlockSize())
	if err != nil {
		clearBytes(dataKey)
		return nil, ErrDecrypt
	}
	// unpadded aliases dataKey, which is wiped before returning, so the data
	// key must be copied out first.
	out := slices.Clone(unpadded)
	clearBytes(dataKey)
	return out, nil
}
