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
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/stretchr/testify/require"
)

func TestCanonicalPrivilegeRecord(t *testing.T) {
	// Exercise byte encoding, including an empty string, an embedded NUL
	// and non-ASCII text. Field order is supplied by the caller.
	fields := []string{"", "\x00中", "a"}
	encoded := encodeCanonicalPrivilegeRecord("user/v1", fields...)
	require.Equal(t,
		"544944422d50524956494c4547452d5245434f52442d5631"+
			"0000000000000007757365722f7631"+
			"0000000000000000"+
			"000000000000000400e4b8ad"+
			"000000000000000161",
		hex.EncodeToString(encoded))
	require.Equal(t, encoded, encodeCanonicalPrivilegeRecord("user/v1", fields...))
	require.NotEqual(t, encoded, encodeCanonicalPrivilegeRecord("user/v2", fields...))
	// Distinct field sequences must stay distinct even when their concatenated
	// bytes would be identical without length prefixes.
	require.NotEqual(t,
		encodeCanonicalPrivilegeRecord("user/v1", "", "ab", "c"),
		encodeCanonicalPrivilegeRecord("user/v1", "", "a", "bc"))
}

func TestCanonicalPrivilegeRecordRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name       string
		recordType string
		fields     []string
	}{
		{"no fields", "user/v1", []string{}},
		{"empty strings", "", []string{"", ""}},
		{"arbitrary bytes", "user/v1", []string{"", "\x00中", "\xff\x80", "A", " ", "B", "C"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded := encodeCanonicalPrivilegeRecord(tc.recordType, tc.fields...)
			recordType, fields, err := decodeCanonicalPrivilegeRecord(encoded)
			require.NoError(t, err)
			require.Equal(t, tc.recordType, recordType)
			require.Equal(t, tc.fields, fields)
			require.Equal(t, encoded, encodeCanonicalPrivilegeRecord(recordType, fields...))
		})
	}
}

func TestDecodeCanonicalPrivilegeRecordInvalid(t *testing.T) {
	// One case per error branch: bad domain, empty parts, a length prefix
	// shorter than 8 bytes, and a value shorter than its length prefix.
	withField := encodeCanonicalPrivilegeRecord("user/v1", "alice")
	for _, tc := range []struct {
		name    string
		wantErr string
		encoded []byte
	}{
		{"wrong domain", "invalid privilege record domain", []byte("unknown-domain")},
		{"missing record type", "missing privilege record type", []byte(smcrypto.DomainPrivilegeRecord)},
		{"truncated length", "truncated privilege record length", append([]byte(smcrypto.DomainPrivilegeRecord), 0)},
		{"truncated field", "truncated privilege record value", withField[:len(withField)-1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := decodeCanonicalPrivilegeRecord(tc.encoded)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestPrivilegeIntegrity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signer := func(gotCtx context.Context, data []byte) ([]byte, uint32, error) {
		require.Equal(t, ctx, gotCtx)
		// A deterministic test signer avoids requiring a keyring or a card.
		mac := hmac.New(sha256.New, []byte("test-key"))
		_, err := mac.Write(data)
		require.NoError(t, err)
		return mac.Sum(nil), 7, nil
	}
	fields := []string{"host=value:%", "select_priv=value:Y", "user=value:alice"}
	mac, version, err := signPrivilegeRecordWith(ctx, signer, "user/v1", fields...)
	require.NoError(t, err)
	require.Equal(t, uint32(7), version)
	changedMAC := append([]byte(nil), mac...)
	changedMAC[0] ^= 1
	// The signer is trusted; persisted fields, MACs and key versions can be corrupt.
	for _, tc := range []struct {
		name       string
		mac        []byte
		version    uint32
		recordType string
		fields     []string
		valid      bool
	}{
		{"valid", mac, version, "user/v1", fields, true},
		{"changed field", mac, version, "user/v1", []string{"host=value:%", "select_priv=value:N", "user=value:alice"}, false},
		{"changed schema version", mac, version, "user/v2", fields, false},
		{"changed key version", mac, version + 1, "user/v1", fields, false},
		{"changed MAC", changedMAC, version, "user/v1", fields, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			valid, err := verifyPrivilegeRecordWith(ctx, signer, tc.mac, tc.version, tc.recordType, tc.fields...)
			require.NoError(t, err)
			require.Equal(t, tc.valid, valid)
		})
	}
}

func TestPrivilegeIntegritySignerFailure(t *testing.T) {
	// The signer is trusted to return valid HMACs on success. Keyring or card
	// failures must still propagate to callers and prevent successful verification.
	ctx := context.Background()
	fields := []string{"host=value:%", "select_priv=value:Y", "user=value:alice"}
	wantErr := errors.New("signer unavailable")
	signer := func(context.Context, []byte) ([]byte, uint32, error) {
		return nil, 0, wantErr
	}
	mac, version, err := signPrivilegeRecordWith(ctx, signer, "user/v1", fields...)
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, mac)
	require.Zero(t, version)
	valid, err := verifyPrivilegeRecordWith(ctx, signer, make([]byte, 32), 7, "user/v1", fields...)
	require.ErrorIs(t, err, wantErr)
	require.False(t, valid)
}

func TestPrivilegeIntegrityAccountKey(t *testing.T) {
	// These accounts would collide if user and host were joined with a NUL.
	user, host := "a\x00b", "c"
	for _, key := range []PrivilegeRecordKey{
		UserPrivilegeKey(user, host),
		RoleEdgePrivilegeKey("reader", "%", user, host),
	} {
		t.Run(string(key.table), func(t *testing.T) {
			p := immutable{integrityDenied: make(map[auth.RoleIdentity]bool)}
			require.True(t, p.denyIntegrityKey(string(key.table)+privilegeKeyRecordTypeSuffix, key.values))
			require.False(t, p.integrityUnavailable)
			require.True(t, p.integrityBlocked(user, host))
			require.False(t, p.integrityBlocked("a", "b\x00c"))
			require.False(t, p.integrityBlocked("reader", "%"))
		})
	}
}

func TestPrivilegeIntegrityInvalidRecordKey(t *testing.T) {
	// recordType and fields can come from untrusted persisted metadata.
	for _, tc := range []struct {
		name       string
		recordType string
		fields     []string
	}{
		{"unknown table", "unknown/key/v1", []string{"%", "alice"}},
		{"missing key suffix", "user", []string{"%", "alice"}},
		{"wrong key length", "user/key/v1", []string{"%"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p immutable
			require.False(t, p.denyIntegrityKey(tc.recordType, tc.fields))
			require.True(t, p.integrityUnavailable)
			require.True(t, p.integrityBlocked("alice", "%"))
			// Once unavailable, even a valid key returns false without touching
			// the account map, allowing callers to stop their loops immediately.
			require.False(t, p.denyIntegrityKey("user/key/v1", []string{"%", "alice"}))
		})
	}
}
