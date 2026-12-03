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

package audit_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/extension/enterprise/audit"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/logintegrity"
	smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/stretchr/testify/require"
)

// TestAuditLogIntegrityVerifiesAndDetectsTampering exercises the whole path
// with the software SM crypto backend: audit logging is enabled on a running
// server, entries are written, the file is rotated so it gets a final seal,
// and AUDIT_LOG both accepts the sealed file and rejects it after a byte is
// flipped.
func TestAuditLogIntegrityVerifiesAndDetectsTampering(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		cfg.Security.SMCrypto.AutoCreate = true
	})

	audit.Register4Test()
	tempDir := t.TempDir()
	logPath := filepath.Join(tempDir, audit.DefAuditLogName)

	// The domain installs the keyring store while the software backend is
	// configured, so the store must be created after updating the config.
	store := testkit.CreateMockStore(t)
	srv := server.CreateMockServer(t, store)
	defer srv.Close()
	conn := server.CreateMockConn(t, srv)
	defer conn.Close()

	// The software keyring normally keeps the cluster identifier in PD and the
	// wrapped data key in mysql.tidb_keyring. A mock store has no PD/etcd, so
	// keep the keyring material in memory: key derivation, wrapping, HMAC-SM3,
	// sealing and verification still run through the production code.
	smcrypto.SetStore(newMemKeyringStore())
	defer smcrypto.SetStore(nil)

	// tidb-server wires this hook at startup; tests run without main.
	executor.GetGlobalAuditLogPathAndType = func() (string, string) {
		return audit.GlobalLogManager.GetLogPath(), audit.GlobalLogManager.GetLogFormat()
	}
	defer func() { executor.GetGlobalAuditLogPathAndType = nil }()

	tk := testkit.NewTestKit(t, store)
	_, err := privileges.InitializePrivilegeIntegrity(context.Background(), tk.Session().GetRestrictedSQLExecutor())
	require.NoError(t, err)
	tk.MustExec("flush privileges")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))

	ctx := context.Background()
	require.NoError(t, conn.HandleQuery(ctx, fmt.Sprintf("SET global tidb_audit_log = '%s'", logPath)))
	require.NoError(t, conn.HandleQuery(ctx, "SET global tidb_audit_enabled = 1"))
	for range 5 {
		require.NoError(t, conn.HandleQuery(ctx, "SELECT 1"))
	}
	// Rotation seals the file and appends a rotate seal that names it.
	require.NoError(t, audit.GlobalLogManager.RotateLog())
	for range 2 {
		require.NoError(t, conn.HandleQuery(ctx, "SELECT 2"))
	}

	manifestPath := filepath.Join(tempDir, "log-integrity", audit.DefAuditLogName+".manifest")
	records, err := logintegrity.ReadManifest(manifestPath)
	require.NoError(t, err)
	require.NotEmpty(t, records, "enabling audit logging with SM crypto must produce seals")

	rotated := findSealedRotatedAuditLog(t, tempDir, audit.DefAuditLogName, records)
	signer := func(data []byte) ([]byte, uint32, error) {
		return smcrypto.HMACSM3Managed(ctx, data)
	}
	res, err := logintegrity.VerifyFile(rotated, records, signer, logintegrity.FileVerifyOptions{})
	require.NoError(t, err)
	require.True(t, res.Verified)
	require.Positive(t, res.SealedSize)

	// The sealed rotated file is served by AUDIT_LOG.
	rows := tk.MustQuery("SELECT id FROM information_schema.audit_log").Rows()
	require.NotEmpty(t, rows)

	// Flip a byte inside the sealed region but keep the first line and the
	// file size intact, so only the digest can catch it.
	data, err := os.ReadFile(rotated)
	require.NoError(t, err)
	require.Greater(t, len(data), 2)
	data[len(data)/2] ^= 0xff
	require.NoError(t, os.WriteFile(rotated, data, 0o600))

	_, err = logintegrity.VerifyFile(rotated, records, signer, logintegrity.FileVerifyOptions{})
	require.ErrorContains(t, err, "digest mismatch")

	// QueryToErr drains the result set, where read errors surface.
	err = tk.QueryToErr("SELECT id FROM information_schema.audit_log")
	require.ErrorContains(t, err, "digest mismatch")
}

// findSealedRotatedAuditLog returns the rotated file named by a rotation seal.
// Starting the sealing writer on a non-empty log also rotates it, but that
// earlier copy has no seal on purpose, so it is not the file to check.
func findSealedRotatedAuditLog(t *testing.T, dir, base string, records []logintegrity.Record) string {
	t.Helper()
	sealed := make(map[string]struct{})
	for _, rec := range records {
		if rec.Reason == logintegrity.ReasonRotate {
			sealed[rec.File] = struct{}{}
		}
	}
	ext := filepath.Ext(base)
	prefix := strings.TrimSuffix(base, ext) + "-"
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		name := entry.Name()
		if _, ok := sealed[name]; !ok {
			continue
		}
		if entry.IsDir() || !strings.HasPrefix(name, prefix) || filepath.Ext(name) != ext {
			continue
		}
		return filepath.Join(dir, name)
	}
	t.Fatalf("no sealed rotated audit log in %s (sealed: %v)", dir, sealed)
	return ""
}

type memKeyringStore struct {
	mu               sync.Mutex
	identifier, salt []byte
	keys             map[uint32]*smcrypto.Record
}

func newMemKeyringStore() *memKeyringStore {
	return &memKeyringStore{keys: make(map[uint32]*smcrypto.Record)}
}

func (s *memKeyringStore) Identifier(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.identifier), nil
}

func (s *memKeyringStore) PutIdentifier(_ context.Context, value []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.identifier == nil {
		s.identifier = slices.Clone(value)
	}
	return slices.Clone(s.identifier), nil
}

func (s *memKeyringStore) Salt(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.salt), nil
}

func (s *memKeyringStore) PutSalt(_ context.Context, value []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.salt == nil {
		s.salt = slices.Clone(value)
	}
	return slices.Clone(s.salt), nil
}

func (s *memKeyringStore) Key(_ context.Context, version uint32) (*smcrypto.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneKeyringRecord(s.keys[version]), nil
}

func (s *memKeyringStore) PutKeyIfAbsent(_ context.Context, rec *smcrypto.Record) (*smcrypto.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[rec.Version]; !ok {
		s.keys[rec.Version] = cloneKeyringRecord(rec)
	}
	return cloneKeyringRecord(s.keys[rec.Version]), nil
}

func cloneKeyringRecord(r *smcrypto.Record) *smcrypto.Record {
	if r == nil {
		return nil
	}
	return &smcrypto.Record{
		Version:        r.Version,
		KEKVersion:     r.KEKVersion,
		KEKFingerprint: slices.Clone(r.KEKFingerprint),
		IV:             slices.Clone(r.IV),
		Ciphertext:     slices.Clone(r.Ciphertext),
		Digest:         slices.Clone(r.Digest),
	}
}
