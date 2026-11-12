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
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestAuditLogCompressionDisabled guards the assumption logintegrity relies on.
// Audit log seals are computed over the plain bytes written by the process and
// the verifier reads rotated files as-is, without decompressing .gz. Enabling
// compression changes rotated files to gzip and makes integrity verification
// fail, so the integrity code must be extended before this test is updated.
func TestAuditLogCompressionDisabled(t *testing.T) {
	writer := newAuditLogWriter("tidb-audit.log", 100, 3, 7)
	require.False(t, writer.Compress,
		"audit log compression is enabled: logintegrity seals and verifies plain files only, "+
			"add .gz support to pkg/util/logintegrity before enabling compression")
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

	_, err = os.Stat(integrityManifestPath(cfg.Filepath))
	require.NoError(t, err, "enabling audit logging must install the sealing writer")
}
