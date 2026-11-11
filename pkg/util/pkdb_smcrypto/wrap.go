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

	"github.com/emmansun/gmsm/kdf"
	"github.com/emmansun/gmsm/padding"
	"github.com/emmansun/gmsm/sm3"
	"github.com/emmansun/gmsm/sm4"
)

// Key hierarchy used by the keyring:
//
//	KEK: key-encryption key derived from the keyring identifier and salt.
//	data key: the managed HMAC-SM3 key, which is further wrapped and persisted
//		in the keyring system table (mysql.tidb_keyring).
//	encryption key: KEK subkey that encrypts the data key with SM4.
//	authentication key: KEK subkey that authenticates the encrypted data key.
//	digest: HMAC-SM3 output stored next to the encrypted data key.
const (
	wrapAADLabel           = "SMCRYPTO/WRAP/v1"
	encryptionKeyLabel     = "wrap-key"
	authenticationKeyLabel = "wrap-mac"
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
	key := kdf.Kdf(sm3.New, z, size)
	clearBytes(z)
	return key
}

// wrappingDigest computes the HMAC-SM3 digest that authenticates the
// initialization vector, ciphertext and additional authenticated data. The
// authenticationKey is derived from the KEK and is not the data key.
func wrappingDigest(authenticationKey, aad, iv, ciphertext []byte) []byte {
	mac := hmac.New(sm3.New, authenticationKey)
	mac.Write(aad)
	mac.Write(iv)
	mac.Write(ciphertext)
	return mac.Sum(nil)
}

// wrapKey encrypts the data key with SM4-CBC and authenticates the result with
// HMAC-SM3. Both the encryption key and the authentication key are subkeys
// derived from the KEK.
func wrapKey(kek, dataKey []byte, aad []byte) (iv, ciphertext, digest []byte, err error) {
	encryptionKey := deriveSubkey(kek, []byte(encryptionKeyLabel), kekSize)
	defer clearBytes(encryptionKey)
	authenticationKey := deriveSubkey(kek, []byte(authenticationKeyLabel), digestSize)
	defer clearBytes(authenticationKey)

	block, err := sm4.NewCipher(encryptionKey)
	if err != nil {
		return nil, nil, nil, err
	}
	iv = make([]byte, ivSize)
	if _, err = rand.Read(iv); err != nil {
		return nil, nil, nil, err
	}
	pad := padding.NewPKCS7Padding(uint(block.BlockSize()))
	padded := pad.Pad(dataKey)
	ciphertext = make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)
	clearBytes(padded)
	digest = wrappingDigest(authenticationKey, aad, iv, ciphertext)
	return iv, ciphertext, digest, nil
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
	if !hmac.Equal(wrappingDigest(authenticationKey, aad, rec.IV, rec.Ciphertext), rec.Digest) {
		return nil, ErrDecrypt
	}
	block, err := sm4.NewCipher(encryptionKey)
	if err != nil {
		return nil, err
	}
	if len(rec.IV) != ivSize || len(rec.Ciphertext) == 0 || len(rec.Ciphertext)%block.BlockSize() != 0 {
		return nil, ErrDecrypt
	}
	dataKey := make([]byte, len(rec.Ciphertext))
	cipher.NewCBCDecrypter(block, rec.IV).CryptBlocks(dataKey, rec.Ciphertext)
	unpadded, err := padding.NewPKCS7Padding(uint(block.BlockSize())).ConstantTimeUnpad(dataKey)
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
