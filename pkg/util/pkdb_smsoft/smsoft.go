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

// Package smsoft provides the software SM cryptographic primitives shared by
// the SM software backend and its callers: SM3 hashing, HMAC-SM3, the SM4
// block cipher, and raw-coordinate SM2 public key validation and signature
// verification. It also owns the constructions built on those primitives
// that define persisted formats: the SM3-based key derivation function and
// PKCS #7 padding.
//
// The primitives are implemented by the GmSSL 3.2.0 C library through cgo.
// Build the library first with `go generate ./pkg/util/pkdb_smsoft/...`
// (or `make gmssl-build`); see gmssl-libs/README.md in this directory.
package smsoft

import (
	"encoding/binary"
	"errors"
)

// SM3Size is the SM3 digest length in bytes.
const SM3Size = 32

// sm3BlockSize is the SM3 compression block size in bytes.
const sm3BlockSize = 64

// ErrInvalidPadding reports PKCS #7 padding that is malformed or truncated.
var ErrInvalidPadding = errors.New("smsoft: invalid PKCS7 padding")

// Kdf derives keyLen bytes from z with the SM3-based key derivation function
// of GB/T 32918.4-2016 section 5.4.3 (the ANSI X9.63 KDF): each 32-byte block
// of output is SM3(z || counter) with a big-endian 32-bit counter starting
// at 1, truncated to keyLen bytes.
//
// This defines the keyring key-wrapping format: keys already persisted by
// the keyring were derived with this function, so it must stay
// byte-compatible with kdf.Kdf from gmsm.
func Kdf(z []byte, keyLen int) []byte {
	blocks := (keyLen + SM3Size - 1) / SM3Size
	out := make([]byte, 0, blocks*SM3Size)
	var ctr [4]byte
	for i := uint32(1); i <= uint32(blocks); i++ {
		binary.BigEndian.PutUint32(ctr[:], i)
		h := NewSM3()
		h.Write(z)
		h.Write(ctr[:])
		out = h.Sum(out)
	}
	return out[:keyLen]
}

// PKCS7Pad appends PKCS #7 padding so the result is a multiple of blockSize.
func PKCS7Pad(data []byte, blockSize int) []byte {
	if blockSize < 1 || blockSize > 255 {
		// Unreachable for SM4 (blockSize 16); guard against misuse rather
		// than produce padding that PKCS7Unpad would reject.
		return append([]byte{}, data...)
	}
	padLen := blockSize - len(data)%blockSize
	padded := make([]byte, len(data)+padLen)
	copy(padded, data)
	for i := len(data); i < len(padded); i++ {
		padded[i] = byte(padLen)
	}
	return padded
}

// PKCS7Unpad validates and strips PKCS #7 padding. The check is constant
// time over the padding bytes: every candidate padding byte is compared
// before the accept/reject decision. The returned slice aliases data, so
// callers must not clear data before copying the result out.
func PKCS7Unpad(data []byte, blockSize int) ([]byte, error) {
	n := len(data)
	if blockSize < 1 || blockSize > 255 || n == 0 || n%blockSize != 0 {
		return nil, ErrInvalidPadding
	}
	b := data[n-1]
	var bad byte
	if b == 0 || b > byte(blockSize) {
		bad = 1
	}
	// Clamp to a safe index in [1, blockSize] before the branch-free scan.
	padLen := int(b)
	if padLen < 1 {
		padLen = 1
	}
	if padLen > blockSize {
		padLen = blockSize
	}
	for _, c := range data[n-padLen:] {
		bad |= c ^ b
	}
	if bad != 0 {
		return nil, ErrInvalidPadding
	}
	return data[:n-padLen], nil
}
