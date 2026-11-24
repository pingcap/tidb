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
	"context"
	"crypto/hmac"

	"github.com/pingcap/tidb/pkg/parser/auth"
)

// The tidb_hmac_sm3_password plugin stores HMAC-SM3 digests keyed by the
// cluster managed key (software keyring or crypto card, see keyring.go).
// Unlike plain SM3, the digest cannot be recomputed by an attacker who only
// reads mysql.user: the key never leaves the card or the keyring.
//
// The message is DomainAuthPassword || salt || password. The per-account
// random salt keeps digests unique per account even for equal passwords.

// NewAuthPassword returns a new tidb_hmac_sm3_password authentication string
// for pwd. It fails when no SM crypto backend is configured or the managed
// key cannot be initialized, which surfaces to CREATE/ALTER USER.
func NewAuthPassword(ctx context.Context, pwd string) (string, error) {
	salt, err := randomBytes(auth.HMACSM3PasswordSaltSize)
	if err != nil {
		return "", err
	}
	defer clearBytes(salt)
	digest, keyVersion, err := HMACSM3Managed(ctx, hmacSM3PasswordMessage(salt, pwd))
	if err != nil {
		return "", err
	}
	return auth.EncodeHMACSM3Password(keyVersion, salt, digest)
}

// CheckAuthPassword reports whether pwd matches the stored tidb_hmac_sm3_password
// authentication string. The stored digest is authoritative: verification
// compares it against a fresh digest under the active managed key.
func CheckAuthPassword(ctx context.Context, stored, pwd string) (bool, error) {
	_, salt, want, err := auth.ParseHMACSM3Password(stored)
	if err != nil {
		return false, err
	}
	digest, _, err := HMACSM3Managed(ctx, hmacSM3PasswordMessage(salt, pwd))
	if err != nil {
		return false, err
	}
	return hmac.Equal(digest, want), nil
}

func hmacSM3PasswordMessage(salt []byte, pwd string) []byte {
	msg := make([]byte, 0, len(DomainAuthPassword)+len(salt)+len(pwd))
	msg = append(msg, DomainAuthPassword...)
	msg = append(msg, salt...)
	msg = append(msg, pwd...)
	return msg
}
