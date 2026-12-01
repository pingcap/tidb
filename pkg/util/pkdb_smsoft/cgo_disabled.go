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

//go:build !cgo

package smsoft

// This file keeps builds with CGO_ENABLED=0 compiling (lint, static
// analysis, cross-tooling). Native GmSSL operation needs
// `go generate ./pkg/util/pkdb_smsoft/...` (or `make gmssl-build`) first;
// see gmssl-libs/README.md in this directory.

import (
	"crypto/cipher"
	"hash"
	"math/big"
)

const errCGORequired = "smsoft: the native GmSSL backend requires CGO_ENABLED=1; build with cgo enabled and run `go generate ./pkg/util/pkdb_smsoft/...` (or `make gmssl-build`) first"

// NewSM3 returns a hash.Hash computing SM3 digests.
func NewSM3() hash.Hash {
	panic(errCGORequired)
}

// Sum returns the SM3 digest of data.
func Sum(data []byte) []byte {
	panic(errCGORequired)
}

// HMACSM3 returns the SM3-HMAC of data under the key.
func HMACSM3(key, data []byte) ([]byte, error) {
	panic(errCGORequired)
}

// NewSM4Block returns a cipher.Block for SM4 encryption under key.
func NewSM4Block(key []byte) (cipher.Block, error) {
	panic(errCGORequired)
}

// SM2ValidatePublicKey checks the 64-byte X||Y public key is a valid point.
func SM2ValidatePublicKey(pubXY []byte) error {
	panic(errCGORequired)
}

// SM2VerifyRS verifies the r,s signature over the precomputed e-value.
func SM2VerifyRS(pubXY, e []byte, r, s *big.Int) bool {
	panic(errCGORequired)
}

// SM2Digest returns e = SM3(ZA || message) for the 64-byte public key.
func SM2Digest(pubXY, message []byte) ([]byte, error) {
	panic(errCGORequired)
}
