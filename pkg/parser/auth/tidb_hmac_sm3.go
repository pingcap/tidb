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
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The tidb_hmac_sm3_password plugin stores authentication strings produced by
// HMAC-SM3 with the cluster managed key. The parser only owns the string
// format; computing and verifying digests requires the managed key and lives
// in pkg/util/pkdb_smcrypto.
//
// Format:
// Split on '$':
// - algorithm tag ("H1", HMAC-SM3 password format version 1)
// - managed key version that produced the digest (decimal)
// - salt (hex encoded)
// - digest (hex encoded)
const (
	// HMACSM3PasswordTag identifies the tidb_hmac_sm3_password hash format.
	HMACSM3PasswordTag = "H1"
	// HMACSM3PasswordSaltSize is the per-account salt length in bytes.
	HMACSM3PasswordSaltSize = 16
	// HMACSM3PasswordDigestSize is the HMAC-SM3 digest length in bytes.
	HMACSM3PasswordDigestSize = 32
)

// EncodeHMACSM3Password renders a tidb_hmac_sm3_password authentication
// string from its components. The salt must be HMACSM3PasswordSaltSize bytes
// and the digest HMACSM3PasswordDigestSize bytes.
func EncodeHMACSM3Password(keyVersion uint32, salt, digest []byte) (string, error) {
	if len(salt) != HMACSM3PasswordSaltSize {
		return "", fmt.Errorf("hmac-sm3 password salt must be %d bytes, got %d", HMACSM3PasswordSaltSize, len(salt))
	}
	if len(digest) != HMACSM3PasswordDigestSize {
		return "", fmt.Errorf("hmac-sm3 password digest must be %d bytes, got %d", HMACSM3PasswordDigestSize, len(digest))
	}
	var sb strings.Builder
	sb.Grow(len(HMACSM3PasswordTag) + HMACSM3PasswordSaltSize*2 + HMACSM3PasswordDigestSize*2 + 16)
	sb.WriteByte('$')
	sb.WriteString(HMACSM3PasswordTag)
	sb.WriteByte('$')
	sb.WriteString(strconv.FormatUint(uint64(keyVersion), 10))
	sb.WriteByte('$')
	sb.WriteString(hex.EncodeToString(salt))
	sb.WriteByte('$')
	sb.WriteString(hex.EncodeToString(digest))
	return sb.String(), nil
}

// ParseHMACSM3Password decodes a tidb_hmac_sm3_password authentication
// string into the managed key version, salt and digest it stores.
func ParseHMACSM3Password(stored string) (keyVersion uint32, salt, digest []byte, err error) {
	parts := strings.Split(stored, "$")
	if len(parts) != 5 || parts[0] != "" {
		return 0, nil, nil, errors.New("failed to decode hmac-sm3 password hash parts")
	}
	if parts[1] != HMACSM3PasswordTag {
		return 0, nil, nil, errors.New("digest type is incompatible with tidb_hmac_sm3_password")
	}
	version, err := strconv.ParseUint(parts[2], 10, 32)
	if err != nil {
		return 0, nil, nil, errors.New("failed to decode hmac-sm3 password key version")
	}
	salt, err = hex.DecodeString(parts[3])
	if err != nil {
		return 0, nil, nil, errors.New("failed to decode hmac-sm3 password salt")
	}
	if len(salt) != HMACSM3PasswordSaltSize {
		return 0, nil, nil, errors.New("hmac-sm3 password salt has wrong length")
	}
	digest, err = hex.DecodeString(parts[4])
	if err != nil {
		return 0, nil, nil, errors.New("failed to decode hmac-sm3 password digest")
	}
	if len(digest) != HMACSM3PasswordDigestSize {
		return 0, nil, nil, errors.New("hmac-sm3 password digest has wrong length")
	}
	return uint32(version), salt, digest, nil
}

// ValidHMACSM3PasswordHash reports whether stored is a well-formed
// tidb_hmac_sm3_password authentication string.
func ValidHMACSM3PasswordHash(stored string) bool {
	_, _, _, err := ParseHMACSM3Password(stored)
	return err == nil
}
