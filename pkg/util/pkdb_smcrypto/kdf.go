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
	"slices"

	"github.com/emmansun/gmsm/kdf"
	"github.com/emmansun/gmsm/sm3"
)

// The labels keep the key derivation domain separated. Changing any of them
// changes every derived key, so they are versioned.
var (
	kekKDFLabel       = []byte("SMCRYPTO/KEK/v1")
	kekFingerprintTag = []byte("SMCRYPTO/KEKFP/v1")
)

// deriveKEK derives the 16-byte SM4 key encryption key from the keyring
// identifier and salt. Both inputs are public; the KEK only prevents the data
// key from being readable without access to both stores.
func deriveKEK(identifier, salt []byte) []byte {
	z := slices.Concat(kekKDFLabel, identifier, salt)
	kek := kdf.Kdf(sm3.New, z, kekSize)
	clearBytes(z)
	return kek
}

// deriveKEKFingerprint returns a short, non-secret digest of the KEK inputs.
// It is stored alongside a wrapped key so that a wrong identifier or salt is
// reported as missing KEK material instead of an opaque authentication error.
func deriveKEKFingerprint(identifier, salt []byte) []byte {
	h := sm3.New()
	h.Write(kekFingerprintTag)
	h.Write(identifier)
	h.Write(salt)
	return h.Sum(nil)[:fingerprintSize]
}
