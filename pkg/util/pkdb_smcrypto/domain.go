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

// Domain labels separate uses of digests and derived keys. Keep their bytes
// stable: changing a label changes the corresponding persisted MAC or key.
const (
	// DomainAuditLog prefixes canonical log seals before HMAC-SM3, binding
	// their MACs to this purpose. V1 identifies the seal payload format.
	DomainAuditLog = "TIDB-AUDIT-LOG-INTEGRITY-V1"
	// DomainPrivilegeRecord separates privilege signatures from other managed HMACs.
	DomainPrivilegeRecord = "TIDB-PRIVILEGE-RECORD-V1"
	// DomainAuthPassword separates login password MACs from other managed
	// HMACs. V1 identifies the tidb_hmac_sm3_password payload format.
	DomainAuthPassword = "TIDB-AUTH-PASSWORD-V1"
)

// The labels keep the key derivation domain separated. Changing any of them
// changes every derived key, so they are versioned.
var (
	kekKDFLabel       = []byte("SMCRYPTO/KEK/v1")
	kekFingerprintTag = []byte("SMCRYPTO/KEKFP/v1")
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
