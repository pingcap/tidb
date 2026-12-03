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

package audit

import (
	"bytes"
	"crypto/cipher"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/logcrypt"
	"github.com/pingcap/tidb/pkg/util/logintegrity"
	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"github.com/stretchr/testify/require"
)

func TestAuditLogCompressionDisabled(t *testing.T) {
	writer := newAuditLogWriter("tidb-audit.log", 100, 3, 7)
	require.False(t, writer.Compress, "compression would change the sealed file bytes")
}

func TestEnablingAuditInstallsSealingWriter(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	})

	dir := t.TempDir()
	cfg := LoggerConfig{}
	cfg.LogFormat = LogFormatText
	cfg.FileMaxSize = 100
	cfg.Filepath = filepath.Join(dir, "tidb-audit.log")

	ctx := t.Context()
	logger, err := LoggerWithConfig(ctx, cfg, nil)
	require.NoError(t, err)

	// The manager creates the logger while audit logging is disabled and only
	// flips Enabled afterwards. Reusing the plain writer would make integrity
	// checkpoints no-ops, so enabling must rebuild it.
	cfg.Enabled = true
	logger, err = LoggerWithConfig(ctx, cfg, logger)
	require.NoError(t, err)
	require.NoError(t, logger.Checkpoint())
	require.NoError(t, logger.Close())

	_, err = os.Stat(integrityManifestPath(cfg.Filepath))
	require.NoError(t, err, "enabling audit logging must install the sealing writer")
}

func encryptedAuditConfig(t *testing.T) LoggerConfig {
	t.Helper()
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendFisecCryptoCard
		cfg.Security.SMCrypto.AuditLogEncrypted = true
	})
	return LoggerConfig{
		Enabled: true,
		zapLoggerConfig: zapLoggerConfig{
			Filepath:    filepath.Join(t.TempDir(), "audit.log"),
			LogFormat:   LogFormatText,
			FileMaxSize: 100,
		},
	}
}

func auditTestSigner(data []byte) ([]byte, uint32, error) {
	mac, err := smsoft.HMACSM3([]byte("audit log test key"), data)
	return mac, 1, err
}

func auditTestEncryptor(out io.Writer) (*logcrypt.Writer, error) {
	block, err := smsoft.NewSM4Block(make([]byte, logcrypt.BlockSize))
	if err != nil {
		return nil, err
	}
	return logcrypt.NewWriterWith(out, func(iv, data []byte) ([]byte, error) {
		ciphertext := make([]byte, len(data))
		cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, data)
		return ciphertext, nil
	}), nil
}

func readEncryptedAuditFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	block, err := smsoft.NewSM4Block(make([]byte, logcrypt.BlockSize))
	require.NoError(t, err)
	reader, err := logcrypt.NewReaderWith(bytes.NewReader(data), func(iv, data []byte) ([]byte, error) {
		plain := make([]byte, len(data))
		cipher.NewCBCDecrypter(block, iv).CryptBlocks(plain, data)
		return plain, nil
	})
	require.NoError(t, err)
	plain, err := io.ReadAll(reader)
	require.NoError(t, err)
	return bytes.TrimRight(plain, "\x00")
}

func verifyAuditFiles(t *testing.T, path string, want ...string) {
	t.Helper()
	records, err := logintegrity.ReadManifest(integrityManifestPath(path))
	require.NoError(t, err)
	require.NoError(t, logintegrity.VerifyManifest(records, auditTestSigner))
	files, err := filepath.Glob(filepath.Join(filepath.Dir(path), "*.log"))
	require.NoError(t, err)
	var contents []string
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		if len(data) == 0 {
			continue
		}
		result, err := logintegrity.VerifyFile(file, records, auditTestSigner, logintegrity.FileVerifyOptions{})
		require.NoError(t, err)
		require.True(t, result.Verified, file)
		require.EqualValues(t, len(data), result.SealedSize)
		contents = append(contents, string(readEncryptedAuditFile(t, file)))
	}
	require.ElementsMatch(t, want, contents)
}

func TestEncryptedAuditLogLifecycle(t *testing.T) {
	for _, finish := range []string{"close", "manager_close", "rotate", "size"} {
		t.Run(finish, func(t *testing.T) {
			cfg := encryptedAuditConfig(t)
			w, err := newZapLoggerWith(cfg, auditTestSigner, auditTestEncryptor)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, w.Close()) })
			first := "first audit record\n"
			second := "second audit record\n"
			last := "last audit record\n"
			_, err = w.Write([]byte(first))
			require.NoError(t, err)
			require.NoError(t, w.Checkpoint())
			// Checkpoints cover durable ciphertext without padding the live stream.
			records, err := logintegrity.ReadManifest(integrityManifestPath(cfg.Filepath))
			require.NoError(t, err)
			result, err := logintegrity.VerifyFile(cfg.Filepath, records, auditTestSigner, logintegrity.FileVerifyOptions{})
			require.NoError(t, err)
			require.True(t, result.Verified)
			require.Equal(t, first[:len(first)/logcrypt.BlockSize*logcrypt.BlockSize], string(readEncryptedAuditFile(t, cfg.Filepath)))
			_, err = w.Write([]byte(second))
			require.NoError(t, err)
			want := []string{first + second}
			switch finish {
			case "close":
				require.NoError(t, w.Close())
			case "manager_close":
				m := &LogManager{}
				m.loggerRef.Store(&Logger{writers: w})
				m.Close()
			case "rotate":
				require.NoError(t, w.Rotate())
			case "size":
				w.maxSize = int64(len(first) + len(second))
			}
			if finish != "close" && finish != "manager_close" {
				_, err = w.Write([]byte(last))
				require.NoError(t, err)
				require.NoError(t, w.Close())
				want = append(want, last)
			}
			verifyAuditFiles(t, cfg.Filepath, want...)
		})
	}
}

func TestEncryptedAuditCheckpointDuringRotation(t *testing.T) {
	cfg := encryptedAuditConfig(t)
	sealing := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	w, err := newZapLoggerWith(cfg, func(data []byte) ([]byte, uint32, error) {
		once.Do(func() { close(sealing); <-resume })
		return auditTestSigner(data)
	}, auditTestEncryptor)
	require.NoError(t, err)
	_, err = w.Write([]byte("before rotation\n"))
	require.NoError(t, err)
	rotated := make(chan error, 1)
	checkpointed := make(chan error, 1)
	written := make(chan error, 1)
	go func() { rotated <- w.Rotate() }()
	<-sealing
	go func() { checkpointed <- w.Checkpoint() }()
	go func() { _, err := w.Write([]byte("after rotation\n")); written <- err }()
	close(resume)
	for _, done := range []chan error{rotated, checkpointed, written} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("audit writer deadlocked during rotation")
		}
	}
	require.NoError(t, w.Close())
	verifyAuditFiles(t, cfg.Filepath, "before rotation\n", "after rotation\n")
}

func TestEncryptedAuditLogDetectsTampering(t *testing.T) {
	cfg := encryptedAuditConfig(t)
	w, err := newZapLoggerWith(cfg, auditTestSigner, auditTestEncryptor)
	require.NoError(t, err)
	_, err = w.Write([]byte("audit record with a partial block\n"))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	data, err := os.ReadFile(cfg.Filepath)
	require.NoError(t, err)
	data[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(cfg.Filepath, data, 0o600))
	records, err := logintegrity.ReadManifest(integrityManifestPath(cfg.Filepath))
	require.NoError(t, err)
	_, err = logintegrity.VerifyFile(cfg.Filepath, records, auditTestSigner, logintegrity.FileVerifyOptions{})
	require.ErrorContains(t, err, "digest mismatch")
}

func TestEncryptedAuditFailedRotationRetry(t *testing.T) {
	cfg := encryptedAuditConfig(t)
	w, err := newZapLoggerWith(cfg, auditTestSigner, auditTestEncryptor)
	require.NoError(t, err)
	fail := true
	rotate := w.rotate
	w.rotate = func() error {
		if fail {
			return errors.New("rotation failed")
		}
		return rotate()
	}
	_, err = w.Write([]byte("before failed rotation\n"))
	require.NoError(t, err)
	require.ErrorContains(t, w.Rotate(), "rotation failed")
	fail = false
	// The padded file must be rotated before this record is accepted.
	_, err = w.Write([]byte("after retry\n"))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	verifyAuditFiles(t, cfg.Filepath, "before failed rotation\n", "after retry\n")
}
