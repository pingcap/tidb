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
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"os"

	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// procSelfExe always resolves to the inode of the running executable, even
// when the file at the original path was replaced or unlinked after start.
const procSelfExe = "/proc/self/exe"

// ErrSelfIntegrityMismatch means the running image does not match the
// first-run baseline recorded for its build identity.
var ErrSelfIntegrityMismatch = errors.New("sm crypto self check integrity mismatch")

// SelfCheckRecord is a persisted self-check baseline row of
// mysql.tidb_code_integrity.
type SelfCheckRecord struct {
	Version    string
	Digest     []byte // HMAC-SM3 of the tidb-server image under the managed key.
	KeyVersion uint32 // Keyring version (software) or device key index (card).
	FileSize   int64  // Image size in bytes, kept for diagnostics.
}

// SelfCheckStore persists self-check baselines in mysql.tidb_code_integrity.
type SelfCheckStore interface {
	// SelfCheckBaseline returns the stored baseline for the build version,
	// or nil when no baseline exists yet.
	SelfCheckBaseline(ctx context.Context, version string) (*SelfCheckRecord, error)
	// PutSelfCheckBaselineIfAbsent inserts a baseline and returns the
	// authoritative row. When a concurrent writer already inserted one, it
	// returns that row so every node converges to the same digest.
	PutSelfCheckBaselineIfAbsent(ctx context.Context, rec *SelfCheckRecord) (*SelfCheckRecord, error)
}

// VerifySelfIntegrity computes HMAC-SM3 of the tidb-server image at path with
// the managed SM crypto key and compares it against the baseline stored for
// the build version. The caller passes the image path from RunningImagePath.
//
// The first run of a build version records its digest (trust on first use);
// later runs must reproduce it exactly. This detects post-first-run
// replacement of the on-disk binary, but it cannot detect a tampered binary
// that runs first in the cluster, and a binary whose self-check code itself
// was removed can always skip the call.
//
// The residual security hole is the baseline itself: it lives in the same
// cluster it protects, so it is only as strong as access control on
// mysql.tidb_code_integrity. The managed key never passes through SQL, so an
// attacker cannot forge a digest matching a tampered binary without running
// the check; however, any account with DML privileges on mysql.* system
// tables — by default only the root-style administrator accounts, and any
// account explicitly granted such privileges — can DELETE the row, and the
// next startup then re-records a baseline for whatever binary is on disk
// (a TOFU reset). Such statements are ordinary auditable SQL.
func VerifySelfIntegrity(ctx context.Context, store SelfCheckStore, version, path string) error {
	image, err := readSelfImage(path)
	if err != nil {
		return err
	}
	fileSize := int64(len(image))

	digest, keyVersion, err := HMACSM3Managed(ctx, image)
	image = nil
	if err != nil {
		return fmt.Errorf("sm crypto self check failed to compute digest for %s: %w", version, err)
	}

	stored, err := store.SelfCheckBaseline(ctx, version)
	if err != nil {
		return err
	}
	if stored == nil {
		rec := &SelfCheckRecord{
			Version:    version,
			Digest:     digest,
			KeyVersion: keyVersion,
			FileSize:   fileSize,
		}
		authoritative, err := store.PutSelfCheckBaselineIfAbsent(ctx, rec)
		if err != nil {
			return err
		}
		if authoritative == nil {
			return fmt.Errorf("sm crypto self check store returned no baseline row for %s", version)
		}
		logutil.BgLogger().Info(
			"sm crypto self check recorded first-run baseline",
			zap.String("version", version),
			zap.Uint32("keyVersion", authoritative.KeyVersion),
			zap.Int64("fileSize", authoritative.FileSize),
		)
		// Another program may have won the insert race, so the
		// authoritative row must still be verified below instead of
		// trusting our own digest.
		stored = authoritative
	}

	if !hmac.Equal(stored.Digest, digest) {
		var err error
		if stored.KeyVersion != keyVersion {
			err = fmt.Errorf(
				"sm crypto self check mismatch for %s and the baseline was computed under key version %d while the current key is version %d: %w",
				version, stored.KeyVersion, keyVersion, ErrSelfIntegrityMismatch,
			)
		} else {
			err = fmt.Errorf(
				"sm crypto self check mismatch for %s: running image (file size %d) does not match its first-run baseline (file size %d): %w",
				version, fileSize, stored.FileSize, ErrSelfIntegrityMismatch,
			)
		}
		// The binary may have been replaced; leave a trace in the log even
		// if the caller goes on to swallow the error.
		logutil.BgLogger().Error(
			"sm crypto self check mismatch, the running image may have been replaced",
			zap.String("version", version),
			zap.Error(err),
		)
		return err
	}
	return nil
}

// RunningImagePath returns the image path of the running executable, the
// path callers should pass to VerifySelfIntegrity.
func RunningImagePath() (string, error) {
	_, statErr := os.Stat(procSelfExe)
	if statErr == nil {
		return procSelfExe, nil
	}
	// /proc/self/exe missing is unexpected on the supported platforms.
	// os.Executable may return the original command line, which can
	// already point at a replaced file, so log why we fell back.
	logutil.BgLogger().Warn(
		"sm crypto self check cannot stat /proc/self/exe, falling back to os.Executable; the fallback path may point at a replaced file",
		zap.Error(statErr),
	)
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locate the running executable for self check: %w", err)
	}
	return exe, nil
}

// readSelfImage loads the image to verify.
func readSelfImage(path string) ([]byte, error) {
	// gosec G304 flags reads through a variable path; the path is produced
	// by RunningImagePath or by server startup code, never from user input,
	// so the flagged risk does not apply here.
	data, err := os.ReadFile(path) //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("read image %s for self check: %w", path, err)
	}
	return data, nil
}
