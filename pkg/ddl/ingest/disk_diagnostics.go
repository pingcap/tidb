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

package ingest

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// logDiskUsageDiagnostics temporarily collects metadata for diagnosing #74022.
// It reads no file contents and does not descend into child directory symlinks. Sizes
// are logical file sizes, not allocated disk usage (for example, sparse files,
// hard links, and deleted open files can make them differ).
func logDiskUsageDiagnostics(ctx context.Context, jobID int64, stage string, fields ...zap.Field) {
	const maxEntries = 1000
	const readBatchSize = 64
	const timeout = 15 * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	root := config.GetGlobalConfig().TempDir
	logger := logutil.Logger(ctx).With(
		zap.String("root", storage.RedactURL(root)),
		zap.Int64("jobID", jobID),
		zap.String("stage", stage),
	).With(fields...)
	var entries, files, directories, symlinks, others, scanErrors int
	var observedLogicalFileBytes int64
	var truncated bool
	var reason string
	defer func() {
		if err := ctx.Err(); err != nil {
			truncated, reason = true, err.Error()
		}
		logger.Warn("ingest disk usage diagnostic summary",
			zap.Int("entries", entries),
			zap.Int("files", files),
			zap.Int("directories", directories),
			zap.Int("symlinks", symlinks),
			zap.Int("others", others),
			zap.Int64("observedLogicalFileBytes", observedLogicalFileBytes),
			zap.Bool("truncated", truncated),
			zap.Bool("partial", truncated || scanErrors > 0),
			zap.Int("errors", scanErrors),
			zap.String("reason", reason))
	}()
	stopped := func() bool {
		if err := ctx.Err(); err != nil {
			truncated, reason = true, err.Error()
			return true
		}
		return false
	}
	logError := func(path string, err error) {
		scanErrors++
		// PathError includes the original path, which can contain credentials.
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			err = pathErr.Err
		}
		logger.Warn("ingest disk usage diagnostic error",
			zap.String("path", storage.RedactURL(path)),
			zap.String("error", storage.RedactURL(err.Error())))
	}
	// Keep both the directory queue and ReadDir batches bounded. WalkDir reads
	// an entire directory before visiting its entries, which can be very large.
	dirs := []string{"."}
	scanDir := func(path string) bool {
		fullPath := filepath.Join(root, path)
		var info os.FileInfo
		var err error
		if path == "." {
			// The configured temporary directory may itself be a symlink.
			info, err = os.Stat(fullPath)
		} else {
			info, err = os.Lstat(fullPath)
		}
		if err != nil {
			logError(path, err)
			return true
		}
		if !info.IsDir() {
			logError(path, errors.New("not a directory"))
			return true
		}
		if stopped() {
			return false
		}
		dir, err := os.Open(fullPath)
		if err != nil {
			logError(path, err)
			return true
		}
		defer func() {
			if err := dir.Close(); err != nil {
				logError(path, err)
			}
		}()
		for !stopped() {
			batch, readErr := dir.ReadDir(readBatchSize)
			for _, entry := range batch {
				if stopped() {
					return false
				}
				if entries == maxEntries {
					truncated, reason = true, "entry limit"
					return false
				}
				entries++
				relPath := filepath.Join(path, entry.Name())
				info, err := entry.Info()
				if err != nil {
					logError(relPath, err)
					continue
				}
				kind := "other"
				switch {
				case info.Mode().IsRegular():
					kind = "file"
					files++
					observedLogicalFileBytes += info.Size()
				case info.IsDir():
					kind = "dir"
					directories++
					dirs = append(dirs, relPath)
				case info.Mode()&os.ModeSymlink != 0:
					kind = "symlink"
					symlinks++
				default:
					others++
				}
				logger.Warn("ingest disk usage diagnostic entry",
					zap.String("path", storage.RedactURL(relPath)),
					zap.String("kind", kind),
					zap.Int64("logicalSizeBytes", info.Size()))
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					logError(path, readErr)
				}
				return true
			}
		}
		return false
	}
	// Filesystem calls themselves cannot be canceled; the deadline is checked
	// between calls and entries to limit this best-effort diagnostic.
	for i := 0; i < len(dirs); i++ {
		if stopped() || !scanDir(dirs[i]) {
			break
		}
	}
}
