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

package privileges

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
)

func privilegeIntegrityEnabled() bool { return config.GetGlobalConfig().Security.SMCrypto.IsEnabled() }

// integritySigner computes HMAC-SM3 over a canonical payload and returns the
// digest with its managed key version (software) or device key index (card).
type integritySigner func(context.Context, []byte) ([]byte, uint32, error)

// encodeCanonicalPrivilegeRecord encodes the record type and fields in the
// supplied sequence, using uint64 big-endian byte lengths after the fixed
// domain prefix. It does not sort fields or interpret their contents.
// decodeCanonicalPrivilegeRecord reverses this format.
func encodeCanonicalPrivilegeRecord(recordType string, fields ...string) []byte {
	out := []byte(smcrypto.DomainPrivilegeRecord)
	appendField := func(field string) {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		out = append(out, length[:]...)
		out = append(out, field...)
	}
	appendField(recordType)
	for _, field := range fields {
		appendField(field)
	}
	return out
}

func decodeCanonicalPrivilegeRecord(encoded []byte) (recordType string, fields []string, err error) {
	remaining, ok := bytes.CutPrefix(encoded, []byte(smcrypto.DomainPrivilegeRecord))
	if !ok {
		return "", nil, errors.New("invalid privilege record domain")
	}
	var parts []string
	for len(remaining) > 0 {
		if len(remaining) < 8 {
			return "", nil, errors.New("truncated privilege record length")
		}
		n := binary.BigEndian.Uint64(remaining[:8])
		remaining = remaining[8:]
		if n > uint64(len(remaining)) {
			return "", nil, errors.New("truncated privilege record value")
		}
		parts = append(parts, string(remaining[:n]))
		remaining = remaining[n:]
	}
	if len(parts) == 0 {
		return "", nil, errors.New("missing privilege record type")
	}
	return parts[0], parts[1:], nil
}

// signPrivilegeRecord returns a 32-byte HMAC-SM3 and its managed key version
// (or card slot) using the cluster managed key.
func signPrivilegeRecord(ctx context.Context, recordType string, fields ...string) ([]byte, uint32, error) {
	return signPrivilegeRecordWith(ctx, smcrypto.HMACSM3Managed, recordType, fields...)
}

func signPrivilegeRecordWith(ctx context.Context, signer integritySigner, recordType string, fields ...string) ([]byte, uint32, error) {
	mac, version, err := signer(ctx, encodeCanonicalPrivilegeRecord(recordType, fields...))
	if err != nil {
		return nil, 0, err
	}
	return mac, version, nil
}

// verifyPrivilegeRecord checks a digest and key version against the currently
// managed key, not historical keys. MACs of the expected length and versions
// are compared in constant time.
func verifyPrivilegeRecord(ctx context.Context, mac []byte, version uint32, recordType string, fields ...string) (bool, error) {
	return verifyPrivilegeRecordWith(ctx, smcrypto.HMACSM3Managed, mac, version, recordType, fields...)
}

func verifyPrivilegeRecordWith(ctx context.Context, signer integritySigner, mac []byte, version uint32, recordType string, fields ...string) (bool, error) {
	expected, currentVersion, err := signPrivilegeRecordWith(ctx, signer, recordType, fields...)
	if err != nil {
		return false, err
	}
	var suppliedVersion, expectedVersion [4]byte
	binary.BigEndian.PutUint32(suppliedVersion[:], version)
	binary.BigEndian.PutUint32(expectedVersion[:], currentVersion)
	macOK := subtle.ConstantTimeCompare(expected, mac)
	versionOK := subtle.ConstantTimeCompare(expectedVersion[:], suppliedVersion[:])
	return macOK&versionOK == 1, nil
}
