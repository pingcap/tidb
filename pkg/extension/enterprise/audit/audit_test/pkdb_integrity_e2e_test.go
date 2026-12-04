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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/extension/enterprise/audit"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/logintegrity"
	smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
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

	// The logger starts on the default path before the test moves it, and
	// seals whatever it finds there: keep that path out of the source tree.
	defaultDir := t.TempDir()
	config.GetGlobalConfig().Log.File.Filename = filepath.Join(defaultDir, "tidb.log")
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
	verified, err := logintegrity.VerifyFile(rotated, records)
	require.NoError(t, err)
	require.True(t, verified)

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

	_, err = logintegrity.VerifyFile(rotated, records)
	require.ErrorContains(t, err, "digest mismatch")

	// QueryToErr drains the result set, where read errors surface.
	err = tk.QueryToErr("SELECT id FROM information_schema.audit_log")
	require.ErrorContains(t, err, "digest mismatch")
}

// TestAuditLogReaderFollowsTheManifest: once a directory is sealed, the
// manifest alone decides what AUDIT_LOG accepts. A file no seal covers is
// rejected whatever it looks like, a file a seal names must be there and match
// it, and only the tail of the active file may sit beyond a seal. The one thing
// that is reported rather than rejected is a tail that was sealed as found after
// an unclean stop. Every case restores the directory and checks that the log is
// served again.
func TestAuditLogReaderFollowsTheManifest(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
		cfg.Security.SMCrypto.AutoCreate = true
	})

	// The logger starts on the default path before the test moves it, and
	// seals whatever it finds there: keep that path out of the source tree.
	defaultDir := t.TempDir()
	config.GetGlobalConfig().Log.File.Filename = filepath.Join(defaultDir, "tidb.log")
	audit.Register4Test()
	tempDir := t.TempDir()
	logPath := filepath.Join(tempDir, audit.DefAuditLogName)
	manifestPath := filepath.Join(tempDir, "log-integrity", audit.DefAuditLogName+".manifest")

	store := testkit.CreateMockStore(t)
	srv := server.CreateMockServer(t, store)
	defer srv.Close()
	conn := server.CreateMockConn(t, srv)
	defer conn.Close()
	smcrypto.SetStore(newMemKeyringStore())
	defer smcrypto.SetStore(nil)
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
	exec := func(sql string) error { return conn.HandleQuery(ctx, sql) }
	// query reads the whole log. The error of a rejected directory surfaces
	// when the statement starts; a read error surfaces when the rows are fetched.
	query := func() (err error, warnings []string) {
		res, err := tk.Exec("SELECT id FROM information_schema.audit_log")
		if err != nil {
			return err, nil
		}
		_, err = session.GetRows4Test(ctx, tk.Session(), res)
		require.NoError(t, res.Close())
		for _, w := range tk.Session().GetSessionVars().StmtCtx.GetWarnings() {
			warnings = append(warnings, w.Err.Error())
		}
		return err, warnings
	}
	require.NoError(t, exec(fmt.Sprintf("SET global tidb_audit_log = '%s'", logPath)))
	require.NoError(t, exec("SET global tidb_audit_enabled = 1"))
	// Seals on a timer would race with the tampering below: the checkpoints
	// that are needed are asked for one by one.
	require.NoError(t, exec("SET global tidb_audit_log_integrity_checkpoint_interval = 0"))
	time.Sleep(200 * time.Millisecond)
	for range 5 {
		require.NoError(t, exec("SELECT 1"))
	}
	require.NoError(t, audit.GlobalLogManager.RotateLog())

	records, err := logintegrity.ReadManifest(manifestPath)
	require.NoError(t, err)
	rotated := findSealedRotatedAuditLog(t, tempDir, audit.DefAuditLogName, records)
	orig, err := os.ReadFile(rotated)
	require.NoError(t, err)
	require.Greater(t, len(orig), 32)
	manifestRecords := func() []logintegrity.Record {
		recs, err := logintegrity.ReadManifest(manifestPath)
		require.NoError(t, err)
		return recs
	}

	_, warnings := query()
	require.Empty(t, warnings, "a sealed directory is served without warnings")
	err, _ = query()
	require.NoError(t, err)

	writeFile := func(path string, data []byte) {
		require.NoError(t, os.WriteFile(path, data, 0o600))
	}
	forgedLine := func(id int) string {
		return fmt.Sprintf("[2026/11/20 10:00:0%d.000 +08:00] [INFO] [ID=forged-%d] [EVENT=\"QUERY\"] [USER=\"forged\"] [ROLES=\"[]\"] [CONNECTION_ID=1] [TABLES=\"[]\"] [STATUS_CODE=1] [CURRENT_DB=] [SQL_TEXT=\"drop table important\"] [EXECUTE_PARAMS=\"[]\"] [AFFECTED_ROWS=\"0\"] [INFO]\n", id, id)
	}
	// forgedName sorts after every sealed file, so it is read as the newest one.
	const forgedName = "tidb-audit-2099-01-01T00-00-00.000.log"
	forgedPath := filepath.Join(tempDir, forgedName)
	var forged []byte
	for len(forged) < len(orig) {
		forged = append(forged, forgedLine(len(forged))...)
	}
	forged = forged[:len(orig)]
	restore := func() {
		writeFile(rotated, orig)
		_ = os.Remove(forgedPath)
	}

	for _, tt := range []struct {
		name   string
		tamper func()
		want   string
	}{
		{"one byte changed", func() {
			changed := append([]byte{}, orig...)
			changed[len(changed)/2] ^= 0xff
			writeFile(rotated, changed)
		}, "digest mismatch"},
		{"replaced by forged records of the same size", func() {
			writeFile(rotated, forged)
		}, "digest mismatch"},
		{"a record appended after the seal", func() {
			writeFile(rotated, append(append([]byte{}, orig...), forgedLine(99)...))
		}, "content was appended after the file was sealed"},
		{"cut short", func() {
			writeFile(rotated, orig[:len(orig)-1])
		}, "bytes were removed after the seal was written"},
		{"emptied", func() {
			writeFile(rotated, nil)
		}, "is missing"},
		{"taken away", func() {
			require.NoError(t, os.Remove(rotated))
		}, "is missing"},
		{"a copy of the sealed file under another name", func() {
			writeFile(forgedPath, orig)
		}, "is not covered by an integrity seal"},
		{"seal cut off the head of the manifest", func() {
			// The chain verifies from any record on, so dropping the leading
			// records is not a chain error. What catches it is the file left
			// without a seal.
			// Rewrite the manifest from the first record after the rotation seal.
			raw, err := os.ReadFile(manifestPath)
			require.NoError(t, err)
			lines := strings.SplitAfter(string(raw), "\n")
			var out []byte
			dropped := false
			for _, line := range lines {
				if strings.Contains(line, "\"reason\":\"rotate\"") {
					dropped = true
					continue
				}
				if !dropped {
					continue
				}
				out = append(out, line...)
			}
			writeFile(manifestPath, out)
		}, "is not covered by an integrity seal"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manifest, err := os.ReadFile(manifestPath)
			require.NoError(t, err)
			tt.tamper()
			err, _ = query()
			require.ErrorContains(t, err, tt.want)
			restore()
			writeFile(manifestPath, manifest)
			err, _ = query()
			require.NoError(t, err, "the log is served again once the file is back")
		})
	}

	// A file no seal names is rejected, empty or not.
	writeFile(forgedPath, forged)
	err, _ = query()
	require.ErrorContains(t, err, "is not covered by an integrity seal")
	require.NoError(t, os.Remove(forgedPath))
	err, _ = query()
	require.NoError(t, err)

	// The active file only grows: bytes removed after its last seal are
	// reported, even though what is left matches an older seal. A checkpoint is
	// asked for by restarting the timer, then the timer is stopped again and an
	// audited statement writes past the seal.
	require.NoError(t, exec("SET global tidb_audit_log_integrity_checkpoint_interval = 1"))
	active := logPath
	require.Eventually(t, func() bool {
		recs := manifestRecords()
		return len(recs) > 0 && recs[len(recs)-1].File == audit.DefAuditLogName
	}, 10*time.Second, 100*time.Millisecond, "a checkpoint seals the active file")
	require.NoError(t, exec("SET global tidb_audit_log_integrity_checkpoint_interval = 0"))
	time.Sleep(200 * time.Millisecond)
	data, err := os.ReadFile(active)
	require.NoError(t, err)
	recs := manifestRecords()
	sealed := recs[len(recs)-1].Size
	require.Less(t, sealed, int64(len(data)), "the statement that stopped the timer wrote past the last seal")
	writeFile(active, data[:sealed-1])
	err, _ = query()
	require.ErrorContains(t, err, "bytes were removed after the seal was written")
	writeFile(active, data)
	err, _ = query()
	require.NoError(t, err)

	// Changing a setting of the file rebuilds the writer on the same directory:
	// the file it was writing is closed, rotated and sealed by name, and
	// nothing of it was ever without a seal.
	require.NoError(t, exec("SET global tidb_audit_log_max_filesize = 200"))
	recs = manifestRecords()
	final := logintegrity.FinalSeals(recs)
	var adopted string
	for name, rec := range final {
		if rec.Reason == logintegrity.ReasonAdopt && logintegrity.UnsealedBytes(recs, rec) > 0 {
			adopted = name
		}
	}
	require.Empty(t, adopted, "a file closed by its writer needs no seal as found")
	err, warnings = query()
	require.NoError(t, err)
	for _, w := range warnings {
		require.NotContains(t, w, "sealed as found")
	}

	// A tail sealed as found after an unclean stop is served with a warning
	// that says how many bytes were not protected. The seal is crafted here with
	// the key of the instance, the way the writer crafts it, because the writer
	// of a live server cannot be made to crash.
	// The crafted file extends the file the last seal of the manifest names.
	extra := []byte("extra tail")
	recs = manifestRecords()
	last := recs[len(recs)-1]
	require.Equal(t, logintegrity.ReasonRotate, last.Reason)
	sealedContent, err := os.ReadFile(filepath.Join(tempDir, last.File))
	require.NoError(t, err)
	require.Equal(t, int64(len(sealedContent)), last.Size)
	craftedName := "tidb-audit-2098-01-01T00-00-00.000.log"
	crafted := append(append([]byte{}, sealedContent...), extra...)
	group := last
	require.NoError(t, os.WriteFile(filepath.Join(tempDir, craftedName), crafted, 0o600))
	sum := smsoft.Sum(crafted)
	payload := logintegrity.Payload{
		Version: logintegrity.FormatVersion, Reason: logintegrity.ReasonAdopt,
		File: craftedName, FileID: group.FileID, Size: int64(len(crafted)), Digest: hex.EncodeToString(sum[:]),
		Seq: last.Seq + 1, PrevMAC: last.MAC, SealedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	canonical, err := json.Marshal(payload)
	require.NoError(t, err)
	mac, keyVersion, err := smcrypto.HMACSM3Managed(ctx, append(append([]byte(smcrypto.DomainAuditLog), '\n'), canonical...))
	require.NoError(t, err)
	line, err := json.Marshal(logintegrity.Record{Payload: payload, KeyVersion: keyVersion, MAC: hex.EncodeToString(mac)})
	require.NoError(t, err)
	f, err := os.OpenFile(manifestPath, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = f.Write(append(line, '\n'))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	err, warnings = query()
	require.NoError(t, err)
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0], fmt.Sprintf("%d byte(s) that no seal covered", len(extra)))
	require.Contains(t, warnings[0], "sealed as found")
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
